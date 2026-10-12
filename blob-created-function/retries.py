"""Bounded retries for individual service operations, without logging payloads."""

import logging
import random
import time
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone

from azure.core.exceptions import HttpResponseError, ServiceRequestError, ServiceResponseError
from openai import APIConnectionError, APIStatusError


def is_retryable(error):
    if isinstance(error, (ServiceRequestError, ServiceResponseError, APIConnectionError)):
        return True
    if isinstance(error, (HttpResponseError, APIStatusError)):
        status = error.status_code
        return status in (408, 429) or (isinstance(status, int) and 500 <= status < 600)
    return False


def retry_after(error):
    """Read service delay hints; ignore malformed values."""
    headers = getattr(getattr(error, "response", None), "headers", {}) or {}
    for name, divisor in (("retry-after-ms", 1000), ("x-ms-retry-after-ms", 1000), ("retry-after", 1)):
        value = headers.get(name)
        if value is None:
            continue
        try:
            return max(0.0, float(value) / divisor)
        except (ValueError, TypeError):
            if name == "retry-after":
                try:
                    return max(0.0, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
                except (ValueError, TypeError, OverflowError):
                    pass
    return None


def call_with_retry(operation, *, stage, event_id, max_attempts=3, base_delay=1.0, max_delay=30.0):
    """Call a zero-argument operation; attempts include the initial call.

    Delays use exponential backoff with jitter. If a service asks for a delay
    beyond our bound, propagate the error rather than retrying too early.
    Exhausted and permanent failures propagate to the event handler.
    """
    if max_attempts < 1 or base_delay < 0 or max_delay < 0:
        raise ValueError("Invalid retry policy")
    for attempt in range(1, max_attempts + 1):
        try:
            return operation()
        except Exception as error:
            if attempt == max_attempts or not is_retryable(error):
                raise
            suggested = retry_after(error)
            if suggested is not None and suggested > max_delay:
                raise
            delay = random.uniform(0, min(max_delay, base_delay * 2 ** (attempt - 1)))
            if suggested is not None:
                delay = max(delay, suggested)
            logging.warning(
                "Audio retry event_id=%s stage=%s attempt=%s max_attempts=%s delay_seconds=%.2f error_type=%s",
                event_id, stage, attempt, max_attempts, delay, type(error).__name__,
            )
            time.sleep(delay)
