import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from unittest.mock import MagicMock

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

    def test_failed_renewal_blocks_operation_even_if_service_recovers(self):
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
