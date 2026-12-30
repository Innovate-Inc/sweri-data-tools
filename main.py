import logging
import os
import signal
import sys
from datetime import datetime

from dotenv import load_dotenv

from intersections.sweri_intersections import run_intersections
from sweri_utils.sql import connect_to_pg_db
from sweri_utils.sweri_logging import ProcessingStatusLogger
from sweri_utils.monitoring import monitor_services
from treatment_index.sweri_treatment_index import run_treatment_index
from daily_progression import run_daily_progressions


def register_shutdown_handlers(status_logging):
    def handle_shutdown(signum, frame):
        signal_name = signal.Signals(signum).name
        # Avoid interrupting status reporting with a second shutdown signal.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        logging.error('Data processing interrupted by %s; shutting down', signal_name)
        try:
            status_logging.fail(f'{signal_name} shutdown')
        except Exception:
            logging.exception('Failed to report processing shutdown')
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)


if __name__ == "__main__":
    logging.info('starting data processing')
    load_dotenv('.env')
    script_start = datetime.now()
    sr_wkid = 4326

    # GIS user credentials
    portal_url = os.getenv('ESRI_PORTAL_URL')
    portal_user = os.getenv('ESRI_USER')
    portal_password = os.getenv('ESRI_PW')

    # treatment index specific environment variables
    facts_haz_gdb_url = os.getenv('FACTS_GDB_URL')
    ifprs_url = os.getenv('IFPRS_URL')
    nfpors_url = os.getenv('NFPORS_URL')
    state_data_url = os.getenv('STATE_DATA_URL')


    #intersection specific environment variables
    intersection_src_url = os.getenv('INTERSECTION_SOURCES_URL')
    intersection_src_view_url = os.getenv('INTERSECTION_SOURCES_VIEW_URL')

    # views and data sources
    intersections_view_id = os.getenv('INTERSECTIONS_VIEW_ID')
    intersections_data_ids = [os.getenv('INTERSECTIONS_DATA_ID_1'), os.getenv('INTERSECTIONS_DATA_ID_2')]

    treatment_index_view_id = os.getenv('TREATMENT_INDEX_VIEW_ID')
    treatment_index_data_ids = [os.getenv('TREATMENT_INDEX_DATA_ID_1'), os.getenv('TREATMENT_INDEX_DATA_ID_2')]
    additional_polygon_view_ids = os.getenv('TI_ADDITIONAL_POLYGON_VIEW_IDS', '').split(',')

    treatment_index_points_view_id = os.getenv('TREATMENT_INDEX_POINTS_VIEW_ID')
    treatment_index_points_data_ids = [os.getenv('TREATMENT_INDEX_POINTS_DATA_ID_1'),
                                       os.getenv('TREATMENT_INDEX_POINTS_DATA_ID_2')]
    additional_point_view_ids = os.getenv('TI_ADDITIONAL_POINT_VIEW_IDS', '').split(',')

    include_state_data = os.getenv('STATE_DATA_INCLUSION_FLAG')

    # s3 details for filegdb export
    s3_bucket = os.getenv('S3_BUCKET')
    s3_obj_name = os.getenv('S3_OBJ_NAME')

    # cache info for treatment index
    cache_bucket_name = os.getenv('RESPONSE_CACHE_BUCKET_NAME')
    ti_cache_prefix = os.getenv('TREATMENT_INDEX_RESPONSE_CACHE_PREFIX')
    ti_points_cache_prefix = os.getenv('TREATMENT_INDEX_POINTS_RESPONSE_CACHE_PREFIX')

    # daily progressions envs
    run_sync_hosted_upload = os.getenv('DAILY_PROG_RUN_SYNC_HOSTED_UPLOAD').lower() == 'true'
    daily_progression_data_ids = os.getenv('DAILY_PROGRESSION_DATA_ID_1')
    daily_progression_view_id = os.getenv('DAILY_PROGRESSION_VIEW_ID')
    wfigs_current_fires_url = os.getenv('CURRENT_FIRES')

    # Only construct cache info if a valid bucket name is configured
    response_cache_info = None
    if cache_bucket_name:
        cache_prefixes = []
        if ti_cache_prefix:
            cache_prefixes.append(ti_cache_prefix)
        if ti_points_cache_prefix:
            cache_prefixes.append(ti_points_cache_prefix)
        if cache_prefixes:
            response_cache_info = {cache_bucket_name: cache_prefixes}
    ############### database connections ################
    # local docker db environment variables
    db_schema = os.getenv('SCHEMA')

    ogr_db_string = f"PG:dbname={os.getenv('DB_NAME')} user={os.getenv('DB_USER')} password={os.getenv('DB_PASSWORD')} port={os.getenv('DB_PORT')} host={os.getenv('DB_HOST')}"
    insert_table = 'treatment_index'
    treatment_index_points_table = 'treatment_index_points'

    ############## processing in docker ################
    status_logging = ProcessingStatusLogger('Core Data Processing', steps={
        'daily_progressions': 'Not Started',
        'treatment_index': 'Not Started',
        'intersections': 'Not Started',
        'supporting_services': 'Not Started'
    })
    register_shutdown_handlers(status_logging)

    processing_failed = False
    try:
        status_logging.update_step('daily_progressions', 'Running')
        daily_progressions_pg_conn = connect_to_pg_db(os.getenv('DB_HOST'),
                                                      int(os.getenv('DB_PORT')) if os.getenv('DB_PORT') else 5432,
                                                      os.getenv('DB_NAME'), os.getenv('DB_USER'),
                                                      os.getenv('DB_PASSWORD'))
        run_daily_progressions(wfigs_current_fires_url, sr_wkid, ogr_db_string, daily_progressions_pg_conn, db_schema,
                               portal_url, portal_user, portal_password,
                               daily_progression_view_id, daily_progression_data_ids,
                               run_sync_hosted_upload)
        status_logging.update_step('daily_progressions', 'Completed')

    except Exception as e:
        logging.error(f'ERROR - daily progression data processing failed: {e}')
        status_logging.update_step('daily_progressions', 'Failed')
        processing_failed = True
    try:
        # Get current day and env run day for treatment index
        ti_run_day = os.getenv('TI_RUN_DAY')
        day_of_week = datetime.now().strftime('%a').upper()

        # If today is run day
        if ti_run_day == day_of_week:
            status_logging.update_step('treatment_index', 'Running')
            treatments_pg_conn = connect_to_pg_db(os.getenv('DB_HOST'),
                                                  int(os.getenv('DB_PORT')) if os.getenv('DB_PORT') else 5432,
                                                  os.getenv('DB_NAME'), os.getenv('DB_USER'), os.getenv('DB_PASSWORD'))
            run_treatment_index(treatments_pg_conn, db_schema, insert_table, ogr_db_string, sr_wkid, facts_haz_gdb_url,
                                nfpors_url, ifprs_url, state_data_url, portal_url, portal_user, portal_password,
                                treatment_index_view_id, treatment_index_data_ids, additional_polygon_view_ids,
                                treatment_index_points_view_id, treatment_index_points_data_ids,
                                additional_point_view_ids,
                                include_state_data, s3_bucket, s3_obj_name, response_cache_info=response_cache_info)
            status_logging.update_step('treatment_index', 'Completed')
        else:
            logging.info(f"Skipping treatment index processing, today is {day_of_week} and run day is {ti_run_day}")
            status_logging.update_step('treatment_index', 'Skipped')

        status_logging.update_step('intersections', 'Running')
        # reconnect to db after treatment index processing to avoid any connection issues for intersection processing
        intersections_pg_conn = connect_to_pg_db(os.getenv('DB_HOST'),
                                                 int(os.getenv('DB_PORT')) if os.getenv('DB_PORT') else 5432,
                                                 os.getenv('DB_NAME'), os.getenv('DB_USER'), os.getenv('DB_PASSWORD'))
        intersection_features_gdb_bucket = os.getenv('INTERSECTION_FEATURES_GDB_BUCKET')
        intersection_features_gdb_s3_obj = os.getenv('INTERSECTION_FEATURES_GDB_S3_OBJ')

        run_intersections(intersections_pg_conn, db_schema,
                          script_start, sr_wkid, intersection_src_url, intersection_src_view_url,
                          portal_url,
                          portal_user,
                          portal_password, intersections_view_id, intersections_data_ids,
                          intersection_features_gdb_bucket, intersection_features_gdb_s3_obj)
        status_logging.update_step('intersections', 'Completed')
        logging.info(f'completed intersection processing, total runtime: {datetime.now() - script_start}')

    except Exception as e:
        logging.error(f'ERROR - data processing failed: {e}')
        processing_failed = True
    finally:
        if status_logging.status != 'Failed':
            status_logging.update_step('supporting_services', 'Running')
            try:
                issues = monitor_services(portal_url, os.getenv('WEBMAP_ITEM_ID'), intersection_src_view_url,
                                          os.getenv('BOUNDARY_LAYER_GROUP', 'Administrative Boundaries'),
                                          os.getenv('PORTAL_API_KEY'))
                summary = '; '.join(issue.replace('|', '/').replace('\n', ' ') for issue in issues[:3])
                status_logging.update_step('supporting_services',
                                           f'{len(issues)} issue(s): {summary[:300]}; see logs'
                                           if issues else 'All checks passed')
            except Exception:
                logging.exception('Supporting service monitoring failed')
                status_logging.update_step('supporting_services', 'Monitoring failed; see logs')

            if processing_failed:
                status_logging.fail()
            else:
                status_logging.complete()

    if processing_failed:
        sys.exit(1)
