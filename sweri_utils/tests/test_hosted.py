import json
from unittest import TestCase
from unittest.mock import patch
from unittest.mock import MagicMock
from sweri_utils import hosted
from sweri_utils.tests.db_support import DbTestCase


class HostedTests(TestCase):
    def setUp(self):
        hosted.global_engine = None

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
            result = task.run(
                'http://example.com/FeatureServer/0',
                'public',
                'treatments',
                [1, 2, 3, 4],
                True,
                []
            )

        self.assertEqual(result, 'replacement')
        self.assertEqual(signatures, [
            ('http://example.com/FeatureServer/0', 'public', 'treatments', [1, 2], True, []),
            ('http://example.com/FeatureServer/0', 'public', 'treatments', [3, 4], True, [])
        ])
        mock_group.assert_called_once()
        mock_replace.assert_called_once()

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
                'rollbackOnFailure': False,
                'f': 'json',
                'token': 'test-token',
            },
            params={'f': 'json', 'token': 'test-token'},
        )