import json
from unittest import TestCase
from unittest.mock import patch
from unittest.mock import MagicMock
from sweri_utils import hosted
from sweri_utils.tests.db_support import DbTestCase


class HostedTests(TestCase):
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