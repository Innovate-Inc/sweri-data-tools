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

    @patch('sweri_utils.sweri_logging.ProcessingStatusLogger.log_status')
    def test_fail_marks_running_steps_and_preserves_other_steps(self, mock_log_status):
        steps = {
            'first': 'Running',
            'second': 'Running',
            'completed': 'Completed',
            'skipped': 'Skipped',
            'pending': 'Not Started',
        }
        status = sweri_logging.ProcessingStatusLogger(steps=steps)
        mock_log_status.reset_mock()

        status.fail()

        self.assertEqual(steps, {
            'first': 'Failed',
            'second': 'Failed',
            'completed': 'Completed',
            'skipped': 'Skipped',
            'pending': 'Not Started',
        })
        self.assertEqual(status.status, 'Failed')
        self.assertIsNotNone(status.stop)
        mock_log_status.assert_called_once_with()

    @patch('sweri_utils.sweri_logging.ProcessingStatusLogger.log_status')
    def test_fail_records_optional_reason(self, mock_log_status):
        status = sweri_logging.ProcessingStatusLogger(steps={'active': 'Running'})
        mock_log_status.reset_mock()

        status.fail('SIGTERM shutdown')

        self.assertEqual(status.steps, {'active': 'Failed (SIGTERM shutdown)'})
        self.assertEqual(status.status, 'Failed')
        self.assertIsNotNone(status.stop)
        mock_log_status.assert_called_once_with()
