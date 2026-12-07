from unittest import TestCase
from unittest.mock import patch
from unittest.mock import MagicMock
from sweri_utils import hosted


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
