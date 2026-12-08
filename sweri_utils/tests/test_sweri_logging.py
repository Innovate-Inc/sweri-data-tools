from unittest import TestCase
from sweri_utils import sweri_logging


class SweriLoggingTests(TestCase):
    def test_no_envs_does_not_raise(self):
        try:
            logger = sweri_logging.ProcessingStatusLogger()
        except Exception as e:
            self.fail(f"ProcessingStatusLogger raised an exception unexpectedly: {e}")
