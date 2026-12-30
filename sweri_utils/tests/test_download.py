from unittest import TestCase
from unittest.mock import patch
from unittest.mock import Mock
from unittest.mock import call
from unittest.mock import MagicMock
from sweri_utils import download
from sweri_utils import conversion


class DownloadTests(TestCase):
    def setUp(self):
        self.retry_count = 0

    @patch('requests.get')
    def test_get_fields_no_fields(self, mock_get):
        mockresponse = Mock()
        mockresponse.json = lambda: {}
        mock_get.return_value = mockresponse

        try:
            download.get_fields('http://test.url')
        except KeyError:
            self.assertTrue(True)

    @patch('requests.get')
    def test_get_fields_with_fields(self, mock_get):
        mockresponse = Mock()
        fields = "lots of great field details"
        mockresponse.json = lambda: {"fields": fields}
        mock_get.return_value = mockresponse
        r = download.get_fields('http://test.url')
        self.assertEqual(r, fields)

    @patch('requests.post')
    def test_get_ids_without_geom(self, mock_post):
        mockresponse = Mock()
        mockresponse.json = lambda: {"objectIds": ["peach", "orange"]}
        mockresponse.status_code = 200
        mock_post.return_value = mockresponse
        r = conversion.get_ids('http://test.url', '46=2')
        mock_post.assert_called_once_with('http://test.url/query',
                                          data={'where': '46=2', 'returnIdsOnly': 'true', 'f': 'json'})
        self.assertEqual(r, ["peach", "orange"])

    @patch('requests.post')
    def test_get_ids_with_geom(self, mock_post):
        mockresponse = Mock()
        mockresponse.json = lambda: {"objectIds": ["peach", "orange"]}
        mockresponse.status_code = 200
        mock_post.return_value = mockresponse

        r = conversion.get_ids('http://test.url', '46=2', {'some': 'shape'}, 'extent')
        mock_post.assert_called_once_with('http://test.url/query',
                                          data={'where': '46=2', 'returnIdsOnly': 'true', 'f': 'json',
                                                'geometry': {'some': 'shape'},
                                                'geometryType': 'esriGeometryEnvelope',
                                                'spatialRel': 'esriSpatialRelIntersects'
                                                })
        self.assertEqual(r, ["peach", "orange"])

    @patch.object(download, 'sleep')
    @patch('requests.post')
    def test_get_ids_fails_no_ids(self, mock_post, mock_sleep):
        mockresponse = Mock()
        mockresponse.json = lambda: {}
        mockresponse.status_code = 200
        mock_post.return_value = mockresponse

        with self.assertRaisesRegex(Exception, 'Retries exceeded'):
            conversion.get_ids('http://test.url', '46=2', {'some': 'shape'}, 'extent')
        mock_post.assert_called_with('http://test.url/query',
                                     data={'where': '46=2', 'returnIdsOnly': 'true', 'f': 'json',
                                           'geometry': {'some': 'shape'},
                                           'geometryType': 'esriGeometryEnvelope',
                                           'spatialRel': 'esriSpatialRelIntersects'
                                           })
        self.assertEqual(mock_post.call_count, 2)
        mock_sleep.assert_called_once_with(40)

    @patch.object(download, 'sleep')
    @patch('requests.post')
    def test_get_ids_fails_bad_response(self, mock_post, mock_sleep):
        mockresponse = Mock()
        mockresponse.json = lambda: {"objectIds": ["a", "b"]}
        mockresponse.status_code = 400
        mock_post.return_value = mockresponse

        with self.assertRaisesRegex(Exception, 'Retries exceeded'):
            conversion.get_ids('http://test.url', '46=2', {'some': 'shape'}, 'extent')
        mock_post.assert_called_with('http://test.url/query',
                                     data={'where': '46=2', 'returnIdsOnly': 'true', 'f': 'json',
                                           'geometry': {'some': 'shape'},
                                           'geometryType': 'esriGeometryEnvelope',
                                           'spatialRel': 'esriSpatialRelIntersects'
                                           })
        self.assertEqual(mock_post.call_count, 2)
        mock_sleep.assert_called_once_with(40)

    @patch('osgeo.gdal.VectorTranslate')
    @patch.object(download, 'get_fields')
    @patch.object(download, 'get_all_features')
    @patch.object(download, 'get_ids')
    def test_service_to_postgres(self, get_ids_mock, get_feat_mock, get_fields_mock, mock_VectorTranslate):
        url = 'http://test.url'
        where = '1=1'
        geom = {'rings': []}
        get_ids_mock.return_value = [1, 2, 3]
        get_feat_mock.return_value = yield {'features': [{'attributes': {'hello': 'there'}}, {
            'attributes': {'another': 'feature'}}],
                                            'fields': []}
        get_fields_mock.return_value = []
        mock_VectorTranslate.return_value = None

        conn = MagicMock()
        download.service_to_postgres(url, where, 4326, 'PG:', 'test', 'dest_tabl',
                                     conn, 1)

        get_feat_mock.assert_called_once_with(url, where, 102100, None)
        get_ids_mock.assert_called_once_with(url, where, geom, 'polygon', )
        get_fields_mock.assert_called_once_with(url)

    @patch.object(download, 'sleep')
    def test_retry_calls_num_times_calls_failure_callback(self, mock_sleep):
        i_failed = Mock(side_effect=Exception('retries exceeded'))

        @download.retry(2, i_failed)
        def decorate_me():
            self.retry_count += 1
            raise Exception

        with self.assertRaisesRegex(Exception, 'Retries exceeded: retries exceeded'):
            decorate_me()
        self.assertEqual(self.retry_count, 2)
        i_failed.assert_called_once()
        mock_sleep.assert_called_once_with(40)

    def test_fetch_failure(self):
        func = Mock()
        try:
            download.fetch_failure(func, 'url', {'objectIds': '1,2'})
        except:
            self.assertEqual(func.call_args_list, [
                call('url', {'objectIds': '1,2', 'limit': 1, 'offset': 0}),
                call('url', {'objectIds': '1,2', 'limit': 1, 'offset': 1})
            ])

    def test_get_all_features(self):
        with patch.object(download, 'fetch_features') as ff_mock:
            ff_mock.return_value = [{'attributes': {'hello': 'there'}}]
        r = yield conversion.get_all_features('http://some.url', ['a', 1, 'c', 'd'], 102100, ['id', 'color'], 2)

        self.assertEqual(ff_mock.call_args_list, [
            call('http://some.url/query',
                 {'f': 'json', 'outSR': 102100, 'outFields': 'id,color', 'returnGeometry': 'true',
                  'objectIds': ['a', '1']}),
            call('http://some.url/query',
                 {'f': 'json', 'outSR': 102100, 'outFields': 'id,color', 'returnGeometry': 'true',
                  'objectIds': ['c', 'd']})
        ])
        self.assertEqual(len(r), 4)

    @patch('requests.post')
    def test_fetch_features(self, mock_post):
        mockresponse = Mock()
        f = [{"attributes": {'something': 'hello'}},
             {"attributes": {'something': 'new'}}]
        mockresponse.json = lambda: {"features": f}
        mock_post.return_value = mockresponse
        r = download.fetch_features('http://test.url/query', {'where': '1=1'})
        self.assertEqual(r, f)
