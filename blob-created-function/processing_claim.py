"""Per-revision distributed exclusion using an expiring Azure blob lease."""

import logging
from threading import Event, Lock, Thread

from azure.core.exceptions import HttpResponseError, ResourceExistsError

from retries import call_with_retry


class ProcessingBusy(RuntimeError):
    """Another worker owns this revision; delivery must be retried."""


class ProcessingClaimLost(RuntimeError):
    """Ownership is uncertain; stop issuing further work."""


class ProcessingClaim:
    # Finite leases recover after a killed worker without manual cleanup.
    LEASE_SECONDS = 60
    RENEW_SECONDS = 15
    REQUEST_OPTIONS = {"timeout": 5, "connection_timeout": 5, "read_timeout": 5}

    def __init__(self, blob, event_id):
        self.blob = blob
        self.event_id = event_id
        self._stop = Event()
        self._mutex = Lock()
        self._lost = False
        self._lease = None
        self._thread = None

    def __enter__(self):
        try:
            call_with_retry(
                lambda: self.blob.upload_blob(b"", overwrite=False, **self.REQUEST_OPTIONS),
                stage="claim_create", event_id=self.event_id,
            )
        except ResourceExistsError:
            pass
        try:
            # Do not retry an ambiguous acquisition: it may have succeeded.
            # In that case the lease expires and a later delivery recovers.
            self._lease = self.blob.acquire_lease(
                lease_duration=self.LEASE_SECONDS, **self.REQUEST_OPTIONS,
            )
        except HttpResponseError as error:
            if error.status_code == 409 and error.error_code == "LeaseAlreadyPresent":
                raise ProcessingBusy("Revision is already being processed") from error
            raise
        self._thread = Thread(target=self._keep_alive, daemon=True)
        try:
            self._thread.start()
        except Exception:
            self._release()
            raise
        return self

    def check(self):
        """Confirm ownership before each service attempt, including retries."""
        with self._mutex:
            if self._lost:
                raise ProcessingClaimLost("Processing lease was lost")
            try:
                self._lease.renew(**self.REQUEST_OPTIONS)
            except Exception as error:
                self._lost = True
                raise ProcessingClaimLost("Unable to confirm processing lease") from error

    def call(self, operation):
        self.check()
        return operation()

    def _keep_alive(self):
        while not self._stop.wait(self.RENEW_SECONDS):
            try:
                self.check()
            except ProcessingClaimLost:
                logging.warning("Processing lease lost event_id=%s", self.event_id)
                return

    def _release(self):
        try:
            self._lease.release(**self.REQUEST_OPTIONS)
        except Exception as error:
            # Never mask the processing exception or a successfully saved result.
            # If release failed, the finite lease expires automatically.
            logging.warning("Processing lease release failed event_id=%s error_type=%s",
                            self.event_id, type(error).__name__)

    def __exit__(self, exc_type, exc_value, tb):
        self._stop.set()
        self._thread.join()
        self._release()
