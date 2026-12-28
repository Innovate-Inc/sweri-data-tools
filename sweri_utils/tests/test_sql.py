from unittest import TestCase
from unittest.mock import patch, Mock, call, MagicMock

from sweri_utils import sql
from sweri_utils.tests.db_support import DbTestCase


class SqlTests(TestCase):

    def setUp(self):
        self.conn = MagicMock()
        self.cursor = MagicMock()
        self.conn.cursor.return_value = self.cursor
        self.transaction = MagicMock()
        self.conn.transaction.return_value.__enter__.return_value = self.transaction

    @patch('psycopg.connection')
    def test_rename_postgres_table(self, mock_connection):
        # Mock the connection and cursor
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        # Call the function with test data
        sql.rename_postgres_table(
            mock_connection, "public", "old_table", "new_table")

        # Assert the execute method was called with the correct SQL
        mock_cursor.execute.assert_has_calls(
            [
                call('ALTER TABLE public.old_table RENAME TO new_table;'),
            ]
        )
        mock_connection.transaction.assert_called_once()

    def test_run_vacuum_analyze(self):
        # Arrange
        mock_connection = Mock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor

        schema = 'public'
        table = 'test_table'

        # Act
        sql.run_vacuum_analyze(mock_connection, schema, table)

        # Assert
        mock_cursor.execute.assert_has_calls([
            call(f'VACUUM ANALYZE {schema}.{table};')
        ])

    def test_delete_from_table(self):
        # Arrange
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        schema = 'public'
        table = 'test_table'
        where = 'id = 1'

        # Act
        sql.delete_from_table(mock_connection, schema, table, where)

        # Assert
        expected_calls = [
            call(f'DELETE FROM {schema}.{table} WHERE {where};'),
        ]
        mock_cursor.execute.assert_has_calls(expected_calls)
        mock_connection.transaction.assert_called_once()

    def test_rotate_tables_drop(self):
        with (patch.object(sql, 'rename_postgres_table') as mock_rename,
              patch.object(sql, 'drop_temp_table') as mock_drop):
            conn = MagicMock()
            schema = 'public'
            main_table_name = 'main_table'
            backup_table_name = 'backup_table'
            new_table_name = 'new_table'

            sql.rotate_tables(conn, schema, main_table_name, backup_table_name, new_table_name)

            mock_rename.assert_has_calls(
                [
                    call(conn, schema, backup_table_name, f'{backup_table_name}_temp'),
                    call(conn, schema, main_table_name, backup_table_name),
                    call(conn, schema, new_table_name, main_table_name)
                ]
            )
            mock_drop.assert_has_calls(
                [
                    call(conn, schema, backup_table_name),
                    call(conn, schema, backup_table_name)
                ]
            )

    def test_rotate_tables_keep(self):
        with (patch.object(sql, 'rename_postgres_table') as mock_rename,
              patch.object(sql, 'drop_temp_table') as mock_drop):
            conn = MagicMock()
            schema = 'public'
            main_table_name = 'main_table'
            backup_table_name = 'backup_table'
            new_table_name = 'new_table'
            sql.rotate_tables(conn, schema, main_table_name, backup_table_name, new_table_name, False)
            mock_rename.assert_has_calls(
                [
                    call(conn, schema, backup_table_name, f'{backup_table_name}_temp'),
                    call(conn, schema, main_table_name, backup_table_name),
                    call(conn, schema, new_table_name, main_table_name),
                    call(conn, schema, f'{backup_table_name}_temp', new_table_name)
                ]
            )
            mock_drop.assert_called_once_with(conn, schema, backup_table_name)

    def test_refresh_spatial_index(self):
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        schema = 'public'
        table = 'test_table'

        sql.refresh_spatial_index(mock_connection, schema, table)

        mock_cursor.execute.assert_called_once_with(f'CREATE INDEX ON {schema}.{table} USING GIST (shape);')
        mock_connection.transaction.assert_called_once()

    @patch('psycopg.connect')
    def test_connect_to_pg_db(self, mock_connect):
        # Arrange
        mock_connection = MagicMock()
        mock_connect.return_value = mock_connection

        db_host = 'localhost'
        db_port = 5432
        db_name = 'test_db'
        db_user = 'test_user'
        db_password = 'test_password'

        # Act
        connection = sql.connect_to_pg_db(db_host, db_port, db_name, db_user, db_password)

        # Assert
        mock_connect.assert_called_once_with(
            host=db_host,
            port=db_port,
            dbname=db_name,
            user=db_user,
            password=db_password,
            autocommit=True
        )

        self.assertEqual(connection, mock_connection)

    def test_insert_from_db(self):
        # Mock the connection and transaction context
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        # Define the parameters
        schema = 'public'
        insert_table = 'target_table'
        insert_fields = ['field1', 'field2']
        from_table = 'source_table'
        from_fields = ['field1', 'field2']
        batch_size = 5000

        # Create expected queries
        # 1. First batch max id query
        select_max_q_1 = f"""
                SELECT max(objectid) 
                FROM (
                    SELECT objectid 
                    FROM {schema}.{from_table} 
                    WHERE objectid > 0 AND (1=1)
                    ORDER BY objectid ASC 
                    LIMIT {batch_size}
                ) sub
            """

        # 2. Insert query for first batch
        insert_q = f'''INSERT INTO {schema}.{insert_table} (objectid, shape, {','.join(insert_fields)}) 
                SELECT sde.next_rowid('{schema}', '{insert_table}'),ST_MakeValid(ST_TRANSFORM(shape, 4326)), {','.join(from_fields)} 
                FROM {schema}.{from_table}
                WHERE objectid > 0 AND objectid <= 100 AND (1=1);'''

        # 3. Second batch max id query (returns None to stop loop)
        select_max_q_2 = f"""
                SELECT max(objectid) 
                FROM (
                    SELECT objectid 
                    FROM {schema}.{from_table} 
                    WHERE objectid > 100 AND (1=1)
                    ORDER BY objectid ASC 
                    LIMIT {batch_size}
                ) sub
            """

        # Mock fetchone return values: (100,) for first batch, (None,) for second batch check
        mock_cursor.fetchone.side_effect = [(100,), (None,)]

        # Call the function
        sql.insert_from_db(mock_connection, schema, insert_table, insert_fields, from_table, from_fields)

        # Check if the correct SQL commands were executed
        # We expect 3 execute calls
        self.assertEqual(mock_cursor.execute.call_count, 3)

        # Check calls args
        mock_cursor.execute.assert_has_calls([
            call(select_max_q_1),
            call(insert_q),
            call(select_max_q_2)
        ])

        # We expect 3 transaction contexts (2 for select max, 1 for insert)
        self.assertEqual(mock_connection.transaction.call_count, 2)

    def test_copy_table_across_servers(self):
        from_mock_connection = MagicMock()
        from_mock_cursor = MagicMock()
        from_mock_connection.cursor.return_value = from_mock_cursor
        from_mock_transaction = MagicMock()
        from_mock_connection.transaction.return_value.__enter__.return_value = from_mock_transaction

        to_mock_connection = MagicMock()
        to_mock_cursor = MagicMock()
        to_mock_connection.cursor.return_value = to_mock_cursor
        to_mock_transaction = MagicMock()
        to_mock_connection.transaction.return_value.__enter__.return_value = to_mock_transaction

        from_schema = 'public'
        from_table = 'source_table'
        to_schema = 'public'
        to_table = 'destination_table'
        from_columns = ['field1', 'field2']
        to_columns = ['field1', 'field2']

        sql.copy_table_across_servers(from_mock_connection, from_schema, from_table, to_mock_connection, to_schema,
                                      to_table, from_columns,
                                      to_columns)

        from_mock_cursor.copy.assert_called_once_with(
            f"COPY (SELECT field1,field2 FROM {from_schema}.{from_table}) TO STDOUT (FORMAT BINARY)")
        assert call(f"DELETE FROM {to_schema}.{to_table};") not in to_mock_cursor.execute.call_args_list
        to_mock_cursor.copy.assert_called_once_with(
            f"COPY {to_schema}.{to_table} (field1,field2) FROM STDIN (FORMAT BINARY)")
        from_mock_connection.transaction.assert_called_once()
        to_mock_connection.transaction.assert_called_once()

    def test_copy_table_across_servers_with_delete(self):
        from_mock_connection = MagicMock()
        from_mock_cursor = MagicMock()
        from_mock_connection.cursor.return_value = from_mock_cursor
        from_mock_transaction = MagicMock()
        from_mock_connection.transaction.return_value.__enter__.return_value = from_mock_transaction

        to_mock_connection = MagicMock()
        to_mock_cursor = MagicMock()
        to_mock_connection.cursor.return_value = to_mock_cursor
        to_mock_transaction = MagicMock()
        to_mock_connection.transaction.return_value.__enter__.return_value = to_mock_transaction

        from_schema = 'public'
        from_table = 'source_table'
        to_schema = 'public'
        to_table = 'destination_table'
        from_columns = ['field1', 'field2']
        to_columns = ['field1', 'field2']

        sql.copy_table_across_servers(from_mock_connection, from_schema, from_table, to_mock_connection, to_schema,
                                      to_table, from_columns,
                                      to_columns, True)

        from_mock_cursor.copy.assert_called_once_with(
            f"COPY (SELECT field1,field2 FROM {from_schema}.{from_table}) TO STDOUT (FORMAT BINARY)")
        to_mock_cursor.execute.assert_any_call(f"DELETE FROM {to_schema}.{to_table}")
        to_mock_cursor.copy.assert_called_once_with(
            f"COPY {to_schema}.{to_table} (field1,field2) FROM STDIN (FORMAT BINARY)")
        to_mock_connection.transaction.assert_called_once()
        from_mock_connection.transaction.assert_called_once()

    def test_copy_table_across_servers_with_delete_with_where(self):
        from_mock_connection = MagicMock()
        from_mock_cursor = MagicMock()
        from_mock_connection.cursor.return_value = from_mock_cursor
        from_mock_transaction = MagicMock()
        from_mock_connection.transaction.return_value.__enter__.return_value = from_mock_transaction

        to_mock_connection = MagicMock()
        to_mock_cursor = MagicMock()
        to_mock_connection.cursor.return_value = to_mock_cursor
        to_mock_transaction = MagicMock()
        to_mock_connection.transaction.return_value.__enter__.return_value = to_mock_transaction

        from_schema = 'public'
        from_table = 'source_table'
        to_schema = 'public'
        to_table = 'destination_table'
        from_columns = ['field1', 'field2']
        to_columns = ['field1', 'field2']

        sql.copy_table_across_servers(from_mock_connection, from_schema, from_table, to_mock_connection, to_schema,
                                      to_table, from_columns,
                                      to_columns, True, 'field1 = 1')

        from_mock_cursor.copy.assert_called_once_with(
            f"COPY (SELECT field1,field2 FROM {from_schema}.{from_table} WHERE field1 = 1) TO STDOUT (FORMAT BINARY)")
        to_mock_cursor.execute.assert_any_call(f"DELETE FROM {to_schema}.{to_table} WHERE field1 = 1")
        to_mock_cursor.copy.assert_called_once_with(
            f"COPY {to_schema}.{to_table} (field1,field2) FROM STDIN (FORMAT BINARY)")

        to_mock_connection.transaction.assert_called_once()
        from_mock_connection.transaction.assert_called_once()

    def test_calculate_index_for_fields(self):
        with (patch.object(sql, 'refresh_spatial_index') as mock_refresh,
              patch.object(sql, 'postgres_create_index') as mock_index):
            mock_conn = MagicMock()
            mock_cursor = MagicMock()
            mock_conn.cursor.return_value = mock_cursor
            schema = 'public'
            table = 'test_table'
            fields = ['field1', 'field2']
            spatial = True

            sql.calculate_index_for_fields(mock_conn, schema, table, fields, spatial)

            mock_refresh.assert_called_once_with(mock_conn, schema, table)
            mock_index.assert_has_calls(
                [
                    call(mock_conn, schema, table, 'field1'),
                    call(mock_conn, schema, table, 'field2')
                ]
            )
        # Arrange
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        schema = "public"
        table = "test_table"
        fields = ["field1", "field2"]
        spatial = True

    def test_truncate_and_insert(self):
        sql.truncate_and_insert('myschema', 'src', 'dst', self.conn, ['field1', 'field2'])
        self.cursor.execute.assert_has_calls([
            call("TRUNCATE TABLE myschema.dst;"),
            call(
                "INSERT INTO myschema.dst (objectid,field1, field2) SELECT sde.next_rowid('myschema', 'dst') AS objectid, field1, field2 FROM myschema.src;")
        ])

    def test_switch_autovacuum_and_triggers_enable(self):
        sql.switch_autovacuum_and_triggers(True, self.conn, 'myschema', ['t1', 't2'])
        self.cursor.execute.assert_has_calls([
            call("ALTER TABLE myschema.t1 SET (autovacuum_enabled = true);"),
            call("ALTER TABLE myschema.t1 ENABLE TRIGGER ALL;"),
            call("ALTER TABLE myschema.t2 SET (autovacuum_enabled = true);"),
            call("ALTER TABLE myschema.t2 ENABLE TRIGGER ALL;"),
        ])

    def test_switch_autovacuum_and_triggers_disable(self):
        sql.switch_autovacuum_and_triggers(False, self.conn, 'myschema', ['t1'])
        self.cursor.execute.assert_has_calls([
            call("ALTER TABLE myschema.t1 SET (autovacuum_enabled = false);"),
            call("ALTER TABLE myschema.t1 DISABLE TRIGGER ALL;"),
        ])

    def test_delete_duplicate_records(self):
        sql.delete_duplicate_records('myschema', 'mytable', self.conn, ['f1', 'f2'], 'oid')
        expected_query = '''
                         delete
                         from myschema.mytable
                         where ctid in (select ctid
                                        from (select ctid,
                                                     row_number() over (
                               partition by f1, f2
                               order by oid
                           ) as rn
                                              from myschema.mytable) t
                                        where t.rn > 1); \
                         '''

        # Remove whitespace, newlines, and special characters for comparison
        def normalize(s):
            import re
            return re.sub(r'[\s\\;]+', '', s.lower())

        actual_query = self.cursor.execute.call_args[0][0]
        self.assertEqual(normalize(actual_query), normalize(expected_query))


    def test_remove_blank_strings(self):
        # Arrange
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        schema = 'public'
        table = 'test_table'
        fields = ['test1', 'test2']

        # Act
        sql.remove_blank_strings(mock_connection, schema, table, fields)

        # Assert
        expected_calls = [
            call(f'''

                UPDATE {schema}.{table}
                SET test1 = NULLIF(test1, '');

            '''),
            call(f'''

                UPDATE {schema}.{table}
                SET test2 = NULLIF(test2, '');

            ''')
        ]

        mock_cursor.execute.assert_has_calls(expected_calls)
        mock_connection.transaction.assert_called_once()

    def test_simplify_large_polygons(self):
        # Arrange
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        schema = 'public'
        table = 'test_table'
        resolution = 0.000000001
        points_cutoff = 10000
        tolerance = .0000009

        expected_sql = f"""
        
            UPDATE {schema}.{table}
			set shape = 
                    ST_UnaryUnion(      -- combines overlapping or touching geometries into single shapes
                      ST_MakeValid(     -- ensures shape validity for successful union
                        ST_SnapToGrid(  -- snaps to grid to emulate ESRI resolutoin
                          ST_SimplifyPreserveTopology(shape, {tolerance}), -- simplify, but preserve topology (holes, boundaries)
                          {resolution}  -- set to resolution of feature class
                        ), 'method=structure' -- stucture makevalid prevents overlaps from being interpreted as holes
                      )
                    ),
              error = CASE
                        WHEN error IS NULL THEN 'MODIFIED_SHAPE'
                        ELSE error || ';MODIFIED_SHAPE'
                      END
            WHERE ST_NPoints(shape) > {points_cutoff}; -- all shapes with more than points_cutoff points will be simplified
        """

        # Act
        sql.simplify_large_polygons(mock_connection, schema, table)

        # Assert
        mock_connection.transaction.assert_called_once()
        mock_cursor.execute.assert_called_once_with(expected_sql)

    def test_simplify_large_polygons(self):
        # Arrange
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        schema = 'public'
        table = 'test_table'

        expected_sql = f"""
            WITH polygons AS (
              SELECT
                objectid,
                (ST_Dump(shape)).geom::geometry(Polygon,4326) AS geom
              FROM {schema}.{table}
              WHERE ST_NumGeometries(shape) = 1
                AND ST_GeometryType(shape) = 'ST_MultiPolygon'
            )
            UPDATE {schema}.{table} AS t
            SET shape = p.geom
            FROM polygons AS p
            WHERE t.objectid = p.objectid;
        """

        # Act
        sql.revert_multi_to_poly(mock_connection, schema, table)

        # Assert
        mock_connection.transaction.assert_called_once()
        mock_cursor.execute.assert_called_once_with(expected_sql)

    def test_makevalid_shapes(self):
        # Arrange
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_conn.transaction.return_value.__enter__.return_value = mock_transaction

        schema = "public"
        table = "test_table"
        shape_field = "shape"
        resolution = 0.000000001

        sql_call_one = f"""
        
            UPDATE {schema}.{table}    -- PostGIS repair, method structure ensures overlaps are not interpreted as holes
            SET {shape_field} = ST_MakeValid({shape_field}, 'method=structure') 
            WHERE NOT ST_IsValid({shape_field});                   
            
        """

        sql_call_two = f"""

            UPDATE {schema}.{table}
            SET {shape_field} =
                            ST_MakeValid(                                   -- Repair geometries after snapping to grid
                                ST_SnapToGrid({shape_field}, {resolution})  -- Snap to ESRI feature class grid
                            , 'method=structure'                            -- Ensures overlaps are not interpreted as holes
                            )
            WHERE NOT ST_IsValid(ST_SnapToGrid({shape_field}, {resolution}));   -- Check validity using ESRI-like resolution

        """

        # Act
        sql.makevalid_shapes(mock_conn, schema, table, shape_field, resolution)

        # Assert
        mock_conn.transaction.assert_called_once_with()
        assert mock_cursor.execute.call_count == 2
        mock_cursor.execute.assert_any_call(sql_call_one)
        mock_cursor.execute.assert_any_call(sql_call_two)

    def test_extract_geometry_collections(self):
        # Arrange
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_conn.transaction.return_value.__enter__.return_value = mock_transaction

        schema = "public"
        table = "test_table"
        resolution = 0.000000001

        sql_call = f"""
            UPDATE {schema}.{table}
            SET shape =
                ST_MakeValid(            -- Repair geometries after snapping to grid and union
                    ST_UnaryUnion(       -- Unions geoms to ensure makvalid does not revert back to geometry collection
                        ST_SnapToGrid(                    -- Snap to ESRI feature class grid  
                          ST_CollectionExtract(shape, 3), -- Extracts geometry collections to polygon
                          {resolution}
                        )                                    
                  ),
                  'method=structure'
                )
            WHERE ST_GeometryType(shape) = 'ST_GeometryCollection';

        """


        sql.extract_geometry_collections(mock_conn, schema, table)

        # Assert
        mock_conn.transaction.assert_called_once()
        mock_cursor.execute.assert_called_once_with(sql_call)



    def test_update_fallon_category_lookup_new_values(self):
        # Arrange
        schema = 'myschema'
        self.cursor.rowcount = 3

        expected_create = f'''

                CREATE TABLE IF NOT EXISTS {schema}.fallon_category_lookup_new_values
                (
                    activity character varying(255),
                    method character varying(255),
                    equipment character varying(255),
                    type character varying(255),
                    category character varying(255),
                    identifier_database character varying(255),
                    total_count bigint,
                    insert_date date
                );

            '''

        expected_insert = f'''
            INSERT INTO {schema}.fallon_category_lookup_new_values
                (activity, method, equipment, type, category, identifier_database, total_count, insert_date)
            SELECT activity, method, equipment, type, category, identifier_database,
                   COUNT(*) AS total_count, CURRENT_DATE AS insert_date
            FROM {schema}.treatment_index AS ti
            WHERE fallon_category IS NULL
              AND identifier_database IN ('FACTS Common Attributes', 'FACTS Hazardous Fuels', 'NFPORS', 'IFPRS')
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.fallon_category_lookup_new_values nv
                  WHERE nv.activity IS NOT DISTINCT FROM ti.activity
                    AND nv.method IS NOT DISTINCT FROM ti.method
                    AND nv.equipment IS NOT DISTINCT FROM ti.equipment
                    AND nv.type IS NOT DISTINCT FROM ti.type
                    AND nv.category IS NOT DISTINCT FROM ti.category
                    AND nv.identifier_database IS NOT DISTINCT FROM ti.identifier_database
              )
            GROUP BY activity, method, equipment, type, category, identifier_database
            ORDER BY insert_date DESC, total_count DESC;
        '''

        # Act
        result = sql.update_fallon_category_lookup_new_values(self.conn, schema)

        # Assert
        self.assertEqual(result, 3)
        self.assertEqual(self.conn.transaction.call_count, 2)
        self.assertEqual(self.cursor.execute.call_count, 2)
        actual_create, actual_insert = [
            call.args[0] for call in self.cursor.execute.call_args_list
        ]
        self.assertEqual(' '.join(actual_create.split()), ' '.join(expected_create.split()))
        self.assertEqual(' '.join(actual_insert.split()), ' '.join(expected_insert.split()))

    def test_update_twig_category_lookup_new_values(self):
        # Arrange
        schema = 'myschema'
        self.cursor.rowcount = 3

        expected_create = f'''

                CREATE TABLE IF NOT EXISTS {schema}.twig_category_lookup_new_values
                (
                    activity character varying(255),
                    method character varying(255),
                    equipment character varying(255),
                    type character varying(255),
                    category character varying(255),
                    identifier_database character varying(255),
                    twig_category character varying(255),
                    total_count bigint,
                    insert_date date
                );

            '''

        expected_insert = f'''
            INSERT INTO {schema}.twig_category_lookup_new_values
                (activity, method, equipment, type, category, identifier_database, twig_category, total_count, insert_date)
            SELECT ti.activity, ti.method, ti.equipment, ti.type, ti.category,
                   ti.identifier_database, ti.twig_category,
                   COUNT(*) AS total_count, CURRENT_DATE as insert_date
            FROM {schema}.treatment_index AS ti
            WHERE (ti.twig_category = 'Other' OR ti.twig_category IS NULL)
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.twig_category_lookup_new_values AS nv
                  WHERE nv.activity IS NOT DISTINCT FROM ti.activity
                    AND nv.method IS NOT DISTINCT FROM ti.method
                    AND nv.equipment IS NOT DISTINCT FROM ti.equipment
                    AND nv.type IS NOT DISTINCT FROM ti.type
                    AND nv.category IS NOT DISTINCT FROM ti.category
                    AND nv.identifier_database IS NOT DISTINCT FROM ti.identifier_database
                    AND nv.twig_category IS NOT DISTINCT FROM ti.twig_category
              )
            GROUP BY ti.activity, ti.method, ti.equipment, ti.type, ti.category,
                     ti.identifier_database, ti.twig_category
            ORDER BY insert_date DESC, total_count DESC;
        '''

        # Act
        result = sql.update_twig_category_lookup_new_values(self.conn, schema)

        # Assert
        self.assertEqual(result, 3)
        self.assertEqual(self.conn.transaction.call_count, 2)
        self.assertEqual(self.cursor.execute.call_count, 2)
        actual_create, actual_insert = [
            call.args[0] for call in self.cursor.execute.call_args_list
        ]
        self.assertEqual(' '.join(actual_create.split()), ' '.join(expected_create.split()))
        self.assertEqual(' '.join(actual_insert.split()), ' '.join(expected_insert.split()))

    def test_update_fund_source_lookup_new_values(self):
        # Arrange
        schema = 'myschema'
        counts = iter([0, 2, 5])
        self.cursor.execute.side_effect = lambda query: setattr(
            self.cursor, 'rowcount', next(counts)
        )

        expected_create = f'''

                CREATE TABLE IF NOT EXISTS {schema}.fund_source_lookup_new_values
                (
                    fund_code character varying(255),
                    fund_source character varying(255),
                    date_added date,
                    identifier_database text,
                    total_count bigint,
                    insert_date date
                );

            '''
        expected_facts = f'''
            INSERT INTO {schema}.fund_source_lookup_new_values
                (identifier_database, fund_code, fund_source, total_count, insert_date)
            SELECT ti.identifier_database, ti.fund_code, ti.fund_source,
                   COUNT(*) AS total_count, CURRENT_DATE AS insert_date
            FROM {schema}.treatment_index AS ti
            WHERE (ti.identifier_database IN ('FACTS Common Attributes', 'FACTS Hazardous Fuels', 'NASF')
                   AND ti.fund_source = 'Other')
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.fund_source_lookup_new_values AS nv
                  WHERE nv.identifier_database IS NOT DISTINCT FROM ti.identifier_database
                    AND nv.fund_code IS NOT DISTINCT FROM ti.fund_code
                    AND nv.fund_source IS NOT DISTINCT FROM ti.fund_source
              )
            GROUP BY ti.fund_code, ti.identifier_database, ti.fund_source
            ORDER BY insert_date DESC, total_count DESC;
        '''
        expected_ifprs = f'''
            INSERT INTO {schema}.fund_source_lookup_new_values (identifier_database, fund_code, fund_source, total_count, insert_date)
            SELECT 'IFPRS' AS identifier_database, i.fundingsourcecategory AS fund_code,
                   ti.fund_source AS fund_source, COUNT(*) AS total_count,
                   CURRENT_DATE as insert_date
            FROM {schema}.ifprs AS i
            JOIN {schema}.treatment_index AS ti ON i.id::TEXT = ti.unique_id
            WHERE ti.fund_source = 'Other'
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.fund_source_lookup_new_values nv
                  WHERE nv.identifier_database IS NOT DISTINCT FROM 'IFPRS'
                    AND nv.fund_code IS NOT DISTINCT FROM i.fundingsourcecategory
                    AND nv.fund_source IS NOT DISTINCT FROM ti.fund_source
              )
            GROUP BY i.fundingsourcecategory, ti.fund_source
            ORDER BY insert_date DESC, total_count DESC;
        '''

        # Act
        result = sql.update_fund_source_lookup_new_values(self.conn, schema)

        # Assert
        self.assertEqual(result, 7)
        self.assertEqual(self.conn.transaction.call_count, 2)
        self.assertEqual(self.cursor.execute.call_count, 3)
        actual_create, actual_facts, actual_ifprs = [
            call.args[0] for call in self.cursor.execute.call_args_list
        ]
        self.assertEqual(' '.join(actual_create.split()), ' '.join(expected_create.split()))
        self.assertEqual(' '.join(actual_facts.split()), ' '.join(expected_facts.split()))
        self.assertEqual(' '.join(actual_ifprs.split()), ' '.join(expected_ifprs.split()))

    def test_update_common_attributes_lookup_new_values(self):
        counts = iter([0] + list(range(1, 19)))
        self.cursor.execute.side_effect = lambda query: setattr(self.cursor, 'rowcount', next(counts))

        result = sql.update_common_attributes_lookup_new_values(self.conn, 'myschema')

        self.assertEqual(result, sum(range(1, 19)))
        self.assertEqual(self.conn.transaction.call_count, 10)
        self.assertEqual(self.cursor.execute.call_count, 19)
        queries = [' '.join(c.args[0].split()) for c in self.cursor.execute.call_args_list]
        self.assertIn('CREATE TABLE IF NOT EXISTS myschema.common_attributes_lookup_new_values', queries[0])
        for index, region in enumerate(('01', '02', '03', '04', '05', '06', '08', '09', '10')):
            for offset, field in enumerate(('method', 'equipment')):
                insert = queries[1 + 2 * index + offset]
                self.assertIn('INSERT INTO myschema.common_attributes_lookup_new_values', insert)
                self.assertIn(f'FROM myschema.common_attributes_{region} AS ca', insert)
                self.assertIn(f'ca.{field} IS NOT NULL', insert)
                self.assertIn(f"cal.filter = '{field}' AND cal.value = ca.{field}", insert)
                self.assertIn(f"nv.filter = '{field}' AND nv.value = ca.{field}", insert)
                self.assertIn('FROM myschema.common_attributes_lookup AS cal', insert)
                self.assertIn('FROM myschema.common_attributes_lookup_new_values AS nv', insert)
                self.assertIn('COUNT(*) AS total_count', insert)
                self.assertIn(f'GROUP BY ca.{field}', insert)

    def test_update_common_attributes_lookup_new_values(self):
        # Arrange
        schema = 'myschema'
        regions = ('01', '02', '03', '04', '05', '06', '08', '09', '10')
        counts = iter([0] + list(range(1, 19)))
        self.cursor.execute.side_effect = lambda query: setattr(
            self.cursor, 'rowcount', next(counts)
        )

        expected_create = f'''

                CREATE TABLE IF NOT EXISTS {schema}.common_attributes_lookup_new_values
                (
                    objectid integer,
                    value character varying(8000),
                    include character varying(8000),
                    activity character varying(255),
                    filter character varying(255),
                    date_added date,
                    total_count bigint,
                    insert_date date
                );

            '''

        # Act
        result = sql.update_common_attributes_lookup_new_values(self.conn, schema)

        # Assert
        self.assertEqual(result, sum(range(1, 19)))
        self.assertEqual(self.conn.transaction.call_count, 10)
        self.assertEqual(self.cursor.execute.call_count, 19)

        queries = [call.args[0] for call in self.cursor.execute.call_args_list]
        self.assertEqual(' '.join(queries[0].split()), ' '.join(expected_create.split()))

        for index, region in enumerate(regions):
            for offset, field in enumerate(('method', 'equipment')):
                with self.subTest(region=region, field=field):
                    expected_insert = f'''
                        INSERT INTO {schema}.common_attributes_lookup_new_values
                            (value, filter, total_count, insert_date)
                        SELECT ca.{field} AS value, '{field}' AS filter,
                               COUNT(*) AS total_count, CURRENT_DATE AS insert_date
                        FROM {schema}.common_attributes_{region} AS ca
                        WHERE ca.{field} IS NOT NULL
                          AND NOT EXISTS (
                              SELECT 1
                              FROM {schema}.common_attributes_lookup AS cal
                              WHERE cal.filter = '{field}' AND cal.value = ca.{field}
                          )
                          AND NOT EXISTS (
                              SELECT 1
                              FROM {schema}.common_attributes_lookup_new_values AS nv
                              WHERE nv.filter = '{field}' AND nv.value = ca.{field}
                          )
                        GROUP BY ca.{field}
                        ORDER BY insert_date DESC, total_count DESC;
                    '''
                    actual_insert = queries[1 + 2 * index + offset]
                    self.assertEqual(
                        ' '.join(actual_insert.split()),
                        ' '.join(expected_insert.split())
                    )
class SqlIntegrationTests(DbTestCase):
    def test_delete_from_table_preserves_nonmatching_rows(self):
        conn = self.test_database.connection
        conn.execute(
            """
            INSERT INTO query_test.treatments (objectid, category, status, shape)
            VALUES
                (1, 'Mechanical', 'Completed', ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 1,0 0))', 4326)),
                (2, 'Chemical', 'Planned', ST_GeomFromText('POLYGON((2 2,3 2,3 3,2 3,2 2))', 4326)),
                (3, NULL, 'Completed', NULL)
            """
        )

        sql.delete_from_table(conn, "query_test", "treatments", "status = 'Planned'")

        self.assertEqual(conn.execute(
            "SELECT objectid, category, ST_SRID(shape) FROM query_test.treatments ORDER BY objectid"
        ).fetchall(), [(1, "Mechanical", 4326), (3, None, None)])

    def test_each_test_starts_with_an_empty_database(self):
        conn = self.test_database.connection
        self.assertEqual(conn.execute("SELECT count(*) FROM query_test.treatments").fetchone(), (0,))
        with self.test_database.connect() as second_connection:
            self.assertEqual(
                second_connection.execute("SELECT current_database()").fetchone(),
                (self.test_database.settings["dbname"],),
            )

    def test_remove_repeated_points(self):
        conn = self.test_database.connection
        conn.execute(
            """
            INSERT INTO query_test.treatments (objectid, shape)
            VALUES (
                1,
                ST_GeomFromText(
                    'POLYGON((0 0, 1 0, 2 0, 2 1, 2 1, 2 2, 0 2, 0 0))',
                    4326
                )
            )
            """
        )

        self.assertEqual(conn.execute(
            "SELECT ST_NPoints(shape) FROM query_test.treatments WHERE objectid = 1"
        ).fetchone(), (8,))

        sql.remove_repeated_points(conn, "query_test", "treatments")

        self.assertEqual(conn.execute(
            "SELECT ST_NPoints(shape) FROM query_test.treatments WHERE objectid = 1"
        ).fetchone(), (7,))