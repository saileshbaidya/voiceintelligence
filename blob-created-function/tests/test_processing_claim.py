import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from unittest.mock import MagicMock, patch
from types import SimpleNamespace

from azure.core.exceptions import HttpResponseError, ResourceExistsError, ServiceRequestError

from processing_claim import ProcessingBusy, ProcessingClaim, ProcessingClaimLost


class LeaseBlob:
    """Storage fake with atomic acquisition and a controllable expiry clock."""

    def __init__(self):
        self.mutex = Lock()
        self.exists = False
        self.now = 0
        self.deadline = 0
        self.owner = None
        self.renewed = Event()

    def upload_blob(self, *args, **kwargs):
        with self.mutex:
            if self.exists:
                raise ResourceExistsError("exists")
            self.exists = True

    def acquire_lease(self, lease_duration, **kwargs):
        with self.mutex:
            if self.owner is not None and self.now < self.deadline:
                error = HttpResponseError(message="leased")
                error.status_code = 409
                error.error_code = "LeaseAlreadyPresent"
                raise error
            lease = MagicMock()
            self.owner = lease
            self.deadline = self.now + lease_duration

            def renew(**kwargs):
                with self.mutex:
                    if self.owner is not lease:
                        raise ServiceRequestError("lost ownership")
                    self.deadline = self.now + lease_duration
                    self.renewed.set()

            def release(**kwargs):
                with self.mutex:
                    if self.owner is lease:
                        self.owner = None

            lease.renew.side_effect = renew
            lease.release.side_effect = release
            return lease


class ClaimTests(unittest.TestCase):
    def test_concurrent_workers_only_one_enters(self):
        blob = LeaseBlob()
        entered, finish = Event(), Event()
        calls = MagicMock()

        def owner():
            with ProcessingClaim(blob, "first") as claim:
                claim.call(calls)
                entered.set()
                self.assertTrue(finish.wait(3))

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(owner)
            try:
                self.assertTrue(entered.wait(3))
                with self.assertRaises(ProcessingBusy):
                    with ProcessingClaim(blob, "duplicate") as claim:
                        claim.call(calls)
                calls.assert_called_once()
            finally:
                finish.set()
            future.result(timeout=3)

    def test_crashed_owner_expires_and_stale_owner_cannot_continue(self):
        blob = LeaseBlob()
        abandoned_lease = blob.acquire_lease(lease_duration=60)
        with self.assertRaises(ProcessingBusy):
            with ProcessingClaim(blob, "early"):
                self.fail("Must not acquire a live lease")
        blob.now = 60
        with ProcessingClaim(blob, "recovery") as claim:
            claim.check()
            with self.assertRaises(ServiceRequestError):
                abandoned_lease.renew()

    def test_background_renewal_keeps_claim_alive(self):
        blob = LeaseBlob()
        claim = ProcessingClaim(blob, "owner")
        claim.RENEW_SECONDS = 0.01
        with claim:
            blob.now = 50
            self.assertTrue(blob.renewed.wait(3))
            self.assertEqual(blob.deadline, 110)
            blob.now = 61
            with self.assertRaises(ProcessingBusy):
                with ProcessingClaim(blob, "duplicate"):
                    self.fail("Renewed lease must exclude duplicates")
        self.assertFalse(claim._thread.is_alive())

    @patch("processing_claim.time.sleep")
    @patch("processing_claim.time.monotonic")
    def test_failed_renewal_blocks_operation_even_if_service_recovers(self, clock, sleep):
        now = [0.0]
        clock.side_effect = lambda: now[0]
        sleep.side_effect = lambda seconds: now.__setitem__(0, now[0] + seconds)
        blob = LeaseBlob()
        operation = MagicMock()
        with ProcessingClaim(blob, "owner") as claim:
            claim._lease.renew.side_effect = ServiceRequestError("unreachable")
            with self.assertRaises(ProcessingClaimLost):
                claim.call(operation)
            claim._lease.renew.side_effect = None
            with self.assertRaises(ProcessingClaimLost):
                claim.call(operation)
        operation.assert_not_called()
        self.assertLess(now[0], claim.LEASE_SECONDS - claim.SAFETY_SECONDS)

    @patch("processing_claim.time.sleep")
    @patch("processing_claim.time.monotonic", return_value=0.0)
    def test_transient_renewal_recovers_before_operation(self, clock, sleep):
        with ProcessingClaim(LeaseBlob(), "owner") as claim:
            claim._lease.renew.side_effect = [ServiceRequestError("temporary"), None]
            operation = MagicMock(return_value="saved progress")
            self.assertEqual(claim.call(operation), "saved progress")
            self.assertEqual(claim._lease.renew.call_count, 2)
            operation.assert_called_once()
            self.assertFalse(claim._lost)
            sleep.assert_called_once_with(1.0)

    @patch("processing_claim.time.sleep")
    def test_ownership_conflict_is_not_retried(self, sleep):
        with ProcessingClaim(LeaseBlob(), "owner") as claim:
            error = HttpResponseError(message="lease lost")
            error.status_code = 409
            claim._lease.renew.side_effect = error
            operation = MagicMock()
            with self.assertRaises(ProcessingClaimLost):
                claim.call(operation)
            claim._lease.renew.assert_called_once()
            operation.assert_not_called()
            sleep.assert_not_called()

    @patch("processing_claim.time.sleep")
    @patch("processing_claim.time.monotonic", return_value=0.0)
    def test_retry_hint_beyond_budget_is_not_slept(self, clock, sleep):
        with ProcessingClaim(LeaseBlob(), "owner") as claim:
            error = HttpResponseError(message="throttled")
            error.status_code = 429
            error.response = SimpleNamespace(headers={"retry-after": "60"})
            claim._lease.renew.side_effect = error
            with self.assertRaises(ProcessingClaimLost):
                claim.check()
            claim._lease.renew.assert_called_once()
            sleep.assert_not_called()

    @patch("processing_claim.time.monotonic")
    def test_slow_acquisition_and_late_renewal_are_conservative(self, clock):
        now = [0.0]
        clock.side_effect = lambda: now[0]
        blob = LeaseBlob()
        acquire = blob.acquire_lease

        def slow_acquire(**kwargs):
            now[0] = 10.0
            return acquire(**kwargs)

        blob.acquire_lease = slow_acquire
        with ProcessingClaim(blob, "owner") as claim:
            self.assertEqual(claim._deadline, 50.0)
            claim._lease.renew.side_effect = lambda **kwargs: now.__setitem__(0, 51.0)
            with self.assertRaises(ProcessingClaimLost):
                claim.check()
            self.assertTrue(claim._lost)

    @patch("processing_claim.time.sleep")
    def test_foreground_waits_for_background_recovery(self, sleep):
        entered, finish, foreground_started = Event(), Event(), Event()
        operation = MagicMock()
        claim = ProcessingClaim(LeaseBlob(), "owner")
        claim.RENEW_SECONDS = 0.01
        with claim:
            def renew(**kwargs):
                if claim._lease.renew.call_count == 1:
                    raise ServiceRequestError("temporary")
                entered.set()
                self.assertTrue(finish.wait(3))

            claim._lease.renew.side_effect = renew
            self.assertTrue(entered.wait(3))

            def foreground():
                foreground_started.set()
                claim.call(operation)

            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(foreground)
                try:
                    self.assertTrue(foreground_started.wait(3))
                    operation.assert_not_called()
                finally:
                    finish.set()
                future.result(timeout=3)
            operation.assert_called_once()
            sleep.assert_called_once_with(1.0)

    def test_release_failure_preserves_processing_exception(self):
        blob = LeaseBlob()
        with self.assertRaisesRegex(ValueError, "processing failed"):
            with ProcessingClaim(blob, "owner") as claim:
                claim._lease.release.side_effect = ServiceRequestError("unreachable")
                raise ValueError("processing failed")
        blob.now = 60
        with ProcessingClaim(blob, "recovery"):
            pass

    def test_non_contention_acquisition_error_propagates(self):
        blob = MagicMock()
        error = HttpResponseError(message="forbidden")
        error.status_code = 403
        blob.acquire_lease.side_effect = error
        with self.assertRaises(HttpResponseError):
            with ProcessingClaim(blob, "owner"):
                pass


if __name__ == "__main__":
    unittest.main()
