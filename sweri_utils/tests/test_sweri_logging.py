from unittest import TestCase
from unittest.mock import patch

from sweri_utils import sweri_logging


class SweriLoggingTests(TestCase):
    @patch('sweri_utils.sweri_logging.ProcessingStatusLogger.log_status')
    def test_no_envs_does_not_raise(self, mock_log_status):
        try:
            logger = sweri_logging.ProcessingStatusLogger()
            mock_log_status.assert_called()
        except Exception as e:
            self.fail(f"ProcessingStatusLogger raised an exception unexpectedly: {e}")
