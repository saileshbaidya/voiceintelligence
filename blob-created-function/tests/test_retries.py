import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from azure.core.exceptions import HttpResponseError, ResourceExistsError, ResourceModifiedError, ServiceRequestError

from retries import call_with_retry


class RetryTests(unittest.TestCase):
    def call(self, operation):
        return call_with_retry(operation, stage="test", event_id="event1")

    @patch("retries.time.sleep")
    def test_transient_failure_recovers(self, sleep):
        operation = Mock(side_effect=[ServiceRequestError("secret"), "result"])
        self.assertEqual(self.call(operation), "result")
        self.assertEqual(operation.call_count, 2)
        sleep.assert_called_once()

    @patch("retries.time.sleep")
    def test_exhaustion_preserves_error(self, sleep):
        error = ServiceRequestError("secret")
        operation = Mock(side_effect=error)
        with self.assertRaises(ServiceRequestError) as caught:
            self.call(operation)
        self.assertIs(caught.exception, error)
        self.assertEqual(operation.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    @patch("retries.time.sleep")
    def test_permanent_and_version_errors_are_not_retried(self, sleep):
        for error in [ValueError("invalid"), ResourceExistsError("exists"), ResourceModifiedError("changed")]:
            operation = Mock(side_effect=error)
            with self.assertRaises(type(error)):
                self.call(operation)
            operation.assert_called_once()
        sleep.assert_not_called()

    @patch("retries.time.sleep")
    def test_retry_after_and_safe_logging(self, sleep):
        error = HttpResponseError("SECRET_RESPONSE")
        error.status_code = 429
        error.response = SimpleNamespace(headers={"retry-after": "5"})
        with self.assertLogs(level="WARNING") as logs:
            self.call(Mock(side_effect=[error, None]))
        sleep.assert_called_once_with(5.0)
        self.assertNotIn("SECRET_RESPONSE", "\n".join(logs.output))

    @patch("retries.time.sleep")
    def test_long_service_delay_propagates(self, sleep):
        error = HttpResponseError("busy")
        error.status_code = 503
        error.response = SimpleNamespace(headers={"retry-after": "120"})
        operation = Mock(side_effect=error)
        with self.assertRaises(HttpResponseError):
            self.call(operation)
        operation.assert_called_once()
        sleep.assert_not_called()
