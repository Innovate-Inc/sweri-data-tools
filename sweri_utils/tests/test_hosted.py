import datetime
import json
import geopandas as gpd
import pandas as pd
from arcgis.geometry import _types as geometry_types
from celery.backends.cache import CacheBackend
from unittest import TestCase
from unittest.mock import patch
from unittest.mock import MagicMock
from sweri_utils import hosted
from sweri_utils.tests.db_support import DbTestCase


class HostedTests(TestCase):
    def setUp(self):
        hosted.global_engine = None

    def test_gdf_to_features_normalizes_only_datetime_columns(self):
        for has_shape in (False, True):
            with self.subTest(has_shape=has_shape):
                df = pd.DataFrame({
                    'nanoseconds': pd.Series(['2024-01-02 03:04:05.123456789', None],
                                             dtype='datetime64[ns]'),
                    'seconds': pd.Series(['2024-01-02', None], dtype='datetime64[s]'),
                    'aware': pd.Series(['2024-01-02', None], dtype='datetime64[ns, UTC]'),
                    'objects': pd.Series([datetime.datetime(2555, 1, 9), None], dtype=object),
                    'aware_objects': pd.Series([
                        datetime.datetime(2555, 1, 9, tzinfo=datetime.timezone.utc), None
                    ], dtype=object),
                    'dates': pd.Series([datetime.date(2024, 1, 2), None], dtype=object),
                    'empty_objects': pd.Series([None, None], dtype=object),
                    'strings': pd.Series(['2024-01-02', None], dtype=object),
                    'mixed': pd.Series([datetime.date(2024, 1, 2), 'not a date'], dtype=object),
                })
                if has_shape:
                    df = gpd.GeoDataFrame(df, geometry=gpd.points_from_xy([0, 1], [0, 1]))

                with (
                    patch.object(geometry_types, 'HAS_ARCPY', False),
                    patch.object(hosted.GeoAccessor, 'to_featureset', autospec=True) as to_featureset,
                ):
                    features = hosted.gdf_to_features(df, has_shape)

                self.assertIs(features, to_featureset.return_value.features)
                result = to_featureset.call_args.args[0]._data
                for col in ('nanoseconds', 'seconds', 'objects', 'dates'):
                    self.assertEqual(str(result[col].dtype), 'datetime64[us]')
                self.assertEqual(str(result['aware'].dtype), 'datetime64[us, UTC]')
                self.assertEqual(str(result['aware_objects'].dtype), 'datetime64[us, UTC]')
                self.assertEqual(result['nanoseconds'].iloc[0], pd.Timestamp('2024-01-02 03:04:05.123456'))
                self.assertEqual(result['objects'].iloc[0].year, 2555)
                for col in ('empty_objects', 'strings', 'mixed'):
                    self.assertEqual(result[col].dtype, object)
                self.assertEqual(result['mixed'].iloc[1], 'not a date')

    def test_gdf_to_features_preserves_empty_object_columns(self):
        df = pd.DataFrame({'empty_objects': pd.Series(dtype=object)})
        with patch.object(hosted.GeoAccessor, 'to_featureset', autospec=True):
            hosted.gdf_to_features(df, has_shape=False)
        self.assertEqual(df['empty_objects'].dtype, object)

    @patch.object(hosted.requests, 'post')
    @patch.object(hosted, 'multipart_upload')
    @patch.object(hosted, 'gdf_to_features')
    @patch.object(hosted, 'postgis_query_to_gdf')
    @patch.object(hosted, 'build_postgis_chunk_query')
    @patch.object(hosted, 'get_token')
    def test_upload_chunk_success_converts_nan_and_applies_edits(
            self, mock_get_token, mock_build_query, mock_postgis_query,
            mock_gdf_to_features, mock_multipart_upload, mock_post):
        mock_get_token.return_value = 'test-token'
        mock_build_query.return_value = 'SELECT test'

        engine = MagicMock()
        engine_conn = MagicMock()
        engine.connect.return_value.__enter__.return_value = engine_conn
        hosted.global_engine = engine

        mock_gdf = MagicMock()
        mock_postgis_query.return_value = mock_gdf

        feature = MagicMock()
        feature.attributes = {'name': 'Test', 'value': float('nan')}
        feature.as_dict = {'name': 'Test', 'value': float('nan')}
        mock_gdf_to_features.return_value = [feature]
        mock_multipart_upload.return_value = 'upload-id'

        response = mock_post.return_value
        response.request.body = b'{}'
        response.json.return_value = {
            'addResults': [{'objectId': 1, 'success': True}]
        }

        hosted.upload_chunk_to_feature_layer.run(
            'http://example.com/FeatureServer/0',
            'public',
            'treatments',
            [10, 11],
            True,
            ['gdb_geomattr_data']
        )

        mock_build_query.assert_called_once_with('public', 'treatments', [10, 11])
        mock_postgis_query.assert_called_once_with(
            'SELECT test', engine_conn, 'shape', ['gdb_geomattr_data'])
        mock_gdf_to_features.assert_called_once_with(mock_gdf, True)
        self.assertIsNone(feature.attributes['value'])
        mock_multipart_upload.assert_called_once_with(
            'http://example.com/FeatureServer/0',
            {'adds': [feature.as_dict]},
            'test-token'
        )
        mock_post.assert_called_once()

    @patch.object(hosted.requests, 'post')
    @patch.object(hosted, 'multipart_upload')
    @patch.object(hosted, 'gdf_to_features')
    @patch.object(hosted, 'postgis_query_to_gdf')
    @patch.object(hosted, 'build_postgis_chunk_query')
    @patch.object(hosted, 'get_token')
    def test_upload_chunk_without_shape_queries_dataframe_and_initializes_engine(
            self, mock_get_token, mock_build_query, mock_postgis_query,
            mock_gdf_to_features, mock_multipart_upload, mock_post):
        mock_get_token.return_value = 'test-token'
        mock_build_query.return_value = 'SELECT test'
        mock_postgis_query.return_value = MagicMock()
        mock_gdf_to_features.return_value = []
        mock_multipart_upload.return_value = 'upload-id'

        engine = MagicMock()
        engine_conn = MagicMock()
        engine.connect.return_value.__enter__.return_value = engine_conn
        mock_post.return_value.request.body = b'{}'
        mock_post.return_value.json.return_value = {'addResults': []}

        with patch.object(hosted, 'get_sql_alchemy_engine_from_envs', return_value=engine) as mock_get_engine:
            hosted.upload_chunk_to_feature_layer.run(
                'http://example.com/FeatureServer/0',
                'public',
                'treatments',
                [10],
                False,
                ['gdb_geomattr_data']
            )

        mock_get_engine.assert_called_once_with()
        mock_postgis_query.assert_called_once_with(
            'SELECT test', engine_conn, None, ['gdb_geomattr_data'])
        mock_gdf_to_features.assert_called_once_with(
            mock_postgis_query.return_value, False)

    @patch.object(hosted, 'get_sql_alchemy_engine_from_envs')
    @patch.object(hosted, 'build_postgis_chunk_query', side_effect=RuntimeError('query failed'))
    @patch.object(hosted, 'get_token', return_value='test-token')
    def test_upload_chunk_replaces_failure_with_smaller_chunk_group(
            self, mock_get_token, mock_build_query, mock_get_engine):
        engine = MagicMock()
        hosted.global_engine = engine
        mock_get_engine.return_value = engine
        task = hosted.upload_chunk_to_feature_layer
        signatures = []

        def make_signature(*args):
            signatures.append(args)
            return args

        with patch.object(task, 'replace', return_value='replacement') as mock_replace, \
                patch.object(task, 's', side_effect=make_signature), \
                patch.object(hosted, 'group', side_effect=lambda generator: list(generator)) as mock_group:
            task.push_request(id='task-id', called_directly=False, is_eager=False)
            try:
                result = task.run(
                    'http://example.com/FeatureServer/0',
                    'public',
                    'treatments',
                    [1, 2, 3, 4],
                    True,
                    []
                )
            finally:
                task.pop_request()

        self.assertEqual(result, 'replacement')
        self.assertEqual(signatures, [
            ('http://example.com/FeatureServer/0', 'public', 'treatments', [1, 2], True, []),
            ('http://example.com/FeatureServer/0', 'public', 'treatments', [3, 4], True, [])
        ])
        mock_group.assert_called_once()
        mock_replace.assert_called_once()

    def test_synchronous_upload_splits_failed_chunks_and_continues_after_single_failure(self):
        engine = MagicMock()
        hosted.global_engine = engine
        attempted_chunks = []

        def build_query(schema, table, object_ids):
            attempted_chunks.append(object_ids)
            if len(object_ids) > 1 or object_ids == [1]:
                raise RuntimeError('query failed')
            return 'SELECT test'

        with (
            patch.object(hosted, 'create_db_conn_from_envs'),
            patch.object(hosted, 'get_sql_alchemy_engine_from_envs', return_value=engine),
            patch.object(hosted, 'get_object_id_chunks', return_value=iter([[1, 2, 3, 4, 5]])),
            patch.object(hosted, 'get_token', return_value='test-token'),
            patch.object(hosted, 'build_postgis_chunk_query', side_effect=build_query),
            patch.object(hosted, 'postgis_query_to_gdf'),
            patch.object(hosted, 'gdf_to_features', return_value=[]),
            patch.object(hosted, 'multipart_upload', return_value='upload-id') as upload,
            patch.object(hosted.requests, 'post') as post,
            patch.object(hosted.upload_chunk_to_feature_layer, 'replace') as replace,
            patch.object(hosted, 'group') as group,
            patch.object(hosted.logging, 'error') as log_error,
        ):
            post.return_value.request.body = b'{}'
            post.return_value.json.return_value = {'addResults': []}
            hosted.hosted_upload_from_postgres(
                'http://example.com/FeatureServer/0',
                'public', 'treatments', 100, 5, shape=False, drop_cols=[], sync=True
            )

        self.assertEqual(attempted_chunks, [
            [1, 2, 3, 4, 5], [1, 2, 3], [1, 2], [1], [2], [3], [4, 5], [4], [5]
        ])
        self.assertEqual(upload.call_count, 4)
        self.assertEqual(post.call_count, 4)
        replace.assert_not_called()
        group.assert_not_called()
        log_error.assert_called_once()
        self.assertIn('ids: [1]', log_error.call_args.args[0])

    def test_eager_celery_task_replaces_failed_chunks(self):
        engine = MagicMock()
        hosted.global_engine = engine
        attempted_chunks = []
        app = hosted.upload_chunk_to_feature_layer.app
        backend = CacheBackend(app=app, backend='memory')

        def build_query(schema, table, object_ids):
            attempted_chunks.append(object_ids)
            if len(object_ids) > 1:
                raise RuntimeError('query failed')
            return 'SELECT test'

        with (
            patch.object(app, '_backend_cache', None),
            patch.object(app._local, 'backend', backend, create=True),
            patch.object(app, '_get_backend', side_effect=AssertionError('Unexpected external result backend')),
            patch.object(hosted, 'get_sql_alchemy_engine_from_envs', return_value=engine),
            patch.object(hosted, 'get_token', return_value='test-token'),
            patch.object(hosted, 'build_postgis_chunk_query', side_effect=build_query),
            patch.object(hosted, 'postgis_query_to_gdf'),
            patch.object(hosted, 'gdf_to_features', return_value=[]),
            patch.object(hosted, 'multipart_upload', return_value='upload-id') as upload,
            patch.object(hosted.requests, 'post') as post,
        ):
            post.return_value.request.body = b'{}'
            post.return_value.json.return_value = {'addResults': []}
            result = hosted.upload_chunk_to_feature_layer.apply(
                args=('http://example.com/FeatureServer/0', 'public', 'treatments', [1, 2, 3], True, []),
                throw=True,
            )
            result.get()

        self.assertEqual(attempted_chunks, [[1, 2, 3], [1, 2], [1], [2], [3]])
        self.assertEqual(upload.call_count, 3)
        self.assertEqual(post.call_count, 3)

    @patch.object(hosted, 'build_postgis_chunk_query', side_effect=RuntimeError('query failed'))
    @patch.object(hosted, 'get_token', return_value='test-token')
    def test_upload_single_id_failure_does_not_retry(
            self, mock_get_token, mock_build_query):
        hosted.global_engine = MagicMock()
        task = hosted.upload_chunk_to_feature_layer

        with patch.object(task, 'replace') as mock_replace:
            result = task.run(
                'http://example.com/FeatureServer/0',
                'public',
                'treatments',
                [1],
                True,
                []
            )

        self.assertIsNone(result)
        mock_replace.assert_not_called()
    @patch.object(hosted, 'get_count')
    def test_verify_feature_same_count(self, mock_get_count):

        mock_conn = MagicMock()
        mock_fl = MagicMock()
        mock_get_count.return_value = 1400000
        mock_fl.query.return_value = 1400000

        hosted.verify_feature_count(mock_conn, 'schema', 'table', mock_fl)

    @patch.object(hosted, 'get_count')
    def test_verify_feature_mismatched_count(self, mock_get_count):

        mock_conn = MagicMock()
        mock_fl = MagicMock()
        mock_get_count.return_value = 1400000
        mock_fl.query.return_value = 1000000

        with self.assertRaises(ValueError):
            hosted.verify_feature_count(mock_conn, 'schema', 'table', mock_fl)

class DbBackedHostedTests(DbTestCase):
    @patch.object(hosted, 'get_token', return_value='test-token')
    def test_upload_chunk_to_feature_layer_with_real_db(self, mock_token):
        conn = self.test_database.connection
        conn.execute(
            """
            INSERT INTO query_test.treatments (objectid, total_cost, acres, error, treatment_date, shape)
            VALUES
                (9, 0, 1, NULL, '2555-01-09 00:00:00', 'POLYGON ((-122.345 47.661, -122.335 47.661, -122.335 47.668, -122.345 47.668, -122.345 47.661))')
            """
        )

        url = 'http://example.com/FeatureServer/0'
        engine = hosted.get_sql_alchemy_engine_from_envs()
        self.addCleanup(engine.dispose)
        with (
            patch.object(hosted, 'global_engine', engine),
            # fake-arcpy is importable but does not implement ArcGIS geometry methods.
            patch.object(geometry_types, 'HAS_ARCPY', False),
            patch.object(hosted, 'gdf_to_features', wraps=hosted.gdf_to_features) as convert,
            patch.object(hosted, 'multipart_upload', return_value='upload-id') as upload,
            patch.object(hosted.requests, 'post') as post,
        ):
            post.return_value.request.body = b'{}'
            post.return_value.json.return_value = {
                'addResults': [{'objectId': 1, 'success': True}]
            }
            hosted.upload_chunk_to_feature_layer.run(
                url,
                'query_test',
                'treatments',
                [9],
                True,
                ['gdb_geomattr_data']
            )

        convert.assert_called_once()
        self.assertTrue(convert.call_args.args[1])
        upload.assert_called_once()
        upload_url, payload, token = upload.call_args.args
        self.assertEqual(upload_url, url)
        self.assertEqual(token, 'test-token')
        self.assertEqual(len(payload['adds']), 1)
        self.assertEqual(payload['adds'][0]['attributes']['objectid'], 9)
        self.assertEqual(payload['adds'][0]['attributes']['acres'], 1)
        self.assertTrue(payload['adds'][0]['geometry']['rings'])
        json.dumps(payload)
        post.assert_called_once_with(
            url + '/applyEdits',
            data={
                'editsUploadId': 'upload-id',
                'editsUploadFormat': 'json',
                'rollbackOnFailure': True,
                'f': 'json',
                'token': 'test-token',
            },
            params={'f': 'json', 'token': 'test-token'},
        )