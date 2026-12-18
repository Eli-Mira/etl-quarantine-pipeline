"""Extraction primitives: typed errors, retry policy, and timestamp helpers."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any


class ExtractionError(RuntimeError):
    """Base error for failed extraction. Never retried unless subclassed."""


class RetryableError(ExtractionError):
    """Transient failure (network error, 5xx). Retried with exponential backoff."""


class RateLimitError(RetryableError):
    """HTTP 429. ``retry_after`` is honoured when the server sends Retry-After."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_seconds: float = 0.5
    max_delay_seconds: float = 8.0

    def backoff(self, attempt: int) -> float:
        """Delay before retry number ``attempt`` (1-based): base * 2^(attempt-1), capped."""
        return min(self.max_delay_seconds, self.base_delay_seconds * (2 ** (attempt - 1)))


def call_with_retry[T](
    call: Callable[[], T],
    policy: RetryPolicy,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Run ``call`` with bounded retries. Sleep is injectable so tests need no real waiting."""
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return call()
        except RateLimitError as exc:
            if attempt >= policy.max_attempts:
                raise
            delay = exc.retry_after if exc.retry_after is not None else policy.backoff(attempt)
            sleep(min(delay, policy.max_delay_seconds))
        except RetryableError:
            if attempt >= policy.max_attempts:
                raise
            sleep(policy.backoff(attempt))
    raise AssertionError("retry loop exited without returning or raising")


def parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp into an aware UTC datetime, or None if unusable."""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def is_newer_than_watermark(value: Any, watermark: datetime | None) -> bool:
    """Rows with unparseable timestamps are kept so validation can quarantine them."""
    timestamp = parse_timestamp(value)
    if timestamp is None:
        return True
    if watermark is None:
        return True
    return timestamp > watermark


def is_at_watermark(value: Any, watermark: datetime | None) -> bool:
    """True when ``value`` parses to exactly the watermark (a boundary row)."""
    if watermark is None:
        return False
    timestamp = parse_timestamp(value)
    return timestamp is not None and timestamp == watermark


def apply_lookback(watermark: datetime | None, lookback_seconds: float) -> datetime | None:
    """Widen ``watermark`` by ``lookback_seconds`` so late and equal-timestamp rows re-read.

    The extractors still filter strictly ``>`` against the returned watermark, so a
    lookback of zero preserves the exact old behavior.
    """
    if watermark is None or lookback_seconds <= 0:
        return watermark
    return watermark - timedelta(seconds=lookback_seconds)


def max_watermark(records: tuple[dict[str, Any], ...]) -> datetime | None:
    stamps = [ts for record in records if (ts := parse_timestamp(record.get("updated_at")))]
    return max(stamps) if stamps else None
