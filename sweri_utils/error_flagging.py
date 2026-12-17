from sweri_utils.sweri_logging import log_this
from sweri_utils.sql import connect_to_pg_db, postgres_create_index
import os
import logging
from dotenv import load_dotenv
import watchtower


@log_this
def flag_duplicate_ids(conn, schema, table_name):
    # Sets DUPLICATE_ID Flag for all entries where the id appears in the table more than once

    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''

            UPDATE {schema}.{table_name} tid
             SET error = 
                    CASE
                        WHEN tid.error IS NULL THEN 'DUPLICATE_ID'
                        ELSE tid.error || ';DUPLICATE_ID'
                    END
            WHERE unique_id IN (
                SELECT unique_id
                FROM {schema}.{table_name}
                GROUP BY unique_id
                HAVING COUNT(*) > 1
            );

        ''')


@log_this
def create_duplicate_table(conn, schema, table_name):
    cursor = conn.cursor()
    with conn.transaction():
        # Makes space for duplicate table
        cursor.execute(f'''

           DROP TABLE IF EXISTS
           {schema}.treatment_index_duplicates;

        ''')

        # Creates a table of duplicates
        cursor.execute(f'''

            CREATE TABLE {schema}.treatment_index_duplicates AS 
            SELECT * 
            FROM {schema}.{table_name}
            WHERE shape IS NOT NULL
              AND (treatment_date, activity, ST_AsEWKB(ST_Normalize(shape))) IN (
                  SELECT treatment_date, activity, ST_AsEWKB(ST_Normalize(shape))
                  FROM {schema}.{table_name}
                  WHERE shape IS NOT NULL
                  GROUP BY treatment_date, activity, ST_AsEWKB(ST_Normalize(shape))
                  HAVING COUNT(*) > 1);

        ''')

        # logging.info(f'Duplicates table created at {schema}.treatment_index_duplicates')

        cursor.execute(f'''

            CREATE INDEX
            ON {schema}.treatment_index_duplicates
            USING GIST (shape);

        ''')

    postgres_create_index(conn, schema, 'treatment_index_duplicates', 'activity')
    postgres_create_index(conn, schema, 'treatment_index_duplicates', 'treatment_date')


@log_this
def flag_duplicate_table(conn, schema, table_name):
    # Creates partitions of each group of duplicates and ranks them
    # Changes rank 1 to DUPLICATE_KEEP, and all others to DUPLICATE_DROP
    # Ensures 1 record kept and all others dropped for each group of duplicates
    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''
            WITH ranking_treatment_duplicates AS (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY treatment_date, activity, ST_AsEWKB(ST_Normalize(shape))
                        ORDER BY 
                            num_nonnulls( --top entry has most non-null fields
                                name, state, acres, date_current, activity_code,
                                method, equipment, category, type, twig_category,
                                agency, fund_source, fund_code, cost_per_uom, 
                                uom, status, total_cost, fallon_category       
                            ) DESC, 
                            objectid ASC -- use objectid for tiebreak
                    ) AS row_num
                FROM {schema}.treatment_index_duplicates
            )

            UPDATE {schema}.treatment_index_duplicates tid
                SET error =
                    CASE
                        WHEN ranking_treatment_duplicates.row_num = 1 THEN 
                            CASE
                                WHEN tid.error IS NULL THEN 'DUPLICATE_KEEP'
                                ELSE tid.error || ';DUPLICATE_KEEP'
                            END
                        ELSE 
                            CASE
                                WHEN tid.error IS NULL THEN 'DUPLICATE_DROP'
                                ELSE tid.error || ';DUPLICATE_DROP'
                            END
                    END	
                FROM ranking_treatment_duplicates
                WHERE tid.unique_id = ranking_treatment_duplicates.unique_id;

        ''')
    # logging.info(f'Duplicates flagged in {schema}.treatment_index_duplicates')


@log_this
def update_treatment_index_duplicates(conn, schema, table_name):
    # Updates treatment index table to match duplicate flags in duplicate table
    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''

            UPDATE {schema}.{table_name} ti
            SET error = dup.error
            FROM {schema}.treatment_index_duplicates dup
            WHERE ti.unique_id = dup.unique_id;

        ''')
    # logging.info(f'Duplicates updated in {schema}.{table_name}')


@log_this
def flag_duplicates(cursor, schema, table_name):
    # Create a table of all duplicates
    # Flag table with DUPLICATE_KEEP or DUPLICATE_DROP for each record
    # Update treatment index with duplicate flags from duplicate table

    create_duplicate_table(cursor, schema, table_name)
    flag_duplicate_table(cursor, schema, table_name)
    update_treatment_index_duplicates(cursor, schema, table_name)


@log_this
def flag_high_cost(conn, schema, table_name):
    # Flags treatments with more than $10,000 spent per acre of treatment
    # 0 values are set to null to avoid division by zero errors
    # division by null sets value to null

    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''
        
            UPDATE {schema}.{table_name}
            SET error =            
                CASE
                    WHEN error IS NULL THEN 'HIGH_COST'
                    ELSE error || ';HIGH_COST'
                END
            WHERE 
                total_cost / NULLIF(acres, 0) > 10000;
            
        ''')


@log_this
def flag_uom_outliers(conn, schema, table_name):
    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''
            UPDATE {schema}.{table_name}
            SET error = 
                CASE
                    WHEN error IS NULL THEN 'CHECK_UOM'
                    ELSE error || ';CHECK_UOM'
                END
            WHERE
            uom = 'MILES' 
            OR
            uom = 'EACH';
        ''')


@log_this
def flag_spatial_errors(conn, schema, table_name):
    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''
            UPDATE {schema}.{table_name} ti
            SET error =
                CASE
                  WHEN ti.error IS NULL THEN 'SPATIAL'
                  ELSE ti.error || ';SPATIAL'
                END
            FROM {schema}.states s
            WHERE ti.state = s.stusps
            AND NOT ST_Intersects(ti.shape, s.shape);
        ''')

def flag_large_area(conn, schema, table_name):
    cursor = conn.cursor()
    with conn.transaction():
        cursor.execute(f'''
            UPDATE {schema}.{table_name} ti
            SET error =
                CASE
                  WHEN ti.error IS NULL THEN 'LARGE_AREA'
                  ELSE ti.error || ';LARGE_AREA'
                END
            WHERE ti.acres > 3000000;
        ''')