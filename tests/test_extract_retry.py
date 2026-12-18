"""Retry policy, backoff, rate-limit handling, and timestamp helpers with a fake clock."""

from __future__ import annotations

import email.message
import urllib.error
from datetime import UTC, datetime

import pytest

from extract.http_source import translate_http_error
from extract.retry import (
    ExtractionError,
    RateLimitError,
    RetryableError,
    RetryPolicy,
    apply_lookback,
    call_with_retry,
    is_at_watermark,
    is_newer_than_watermark,
    max_watermark,
    parse_timestamp,
)


def test_backoff_is_exponential_and_capped() -> None:
    policy = RetryPolicy(max_attempts=5, base_delay_seconds=0.5, max_delay_seconds=1.5)
    assert [policy.backoff(n) for n in (1, 2, 3, 4)] == [0.5, 1.0, 1.5, 1.5]


def test_success_first_attempt_never_sleeps() -> None:
    slept: list[float] = []
    calls = 0

    def call() -> str:
        nonlocal calls
        calls += 1
        return "ok"

    result = call_with_retry(call, RetryPolicy(max_attempts=3), sleep=slept.append)
    assert result == "ok"
    assert calls == 1
    assert slept == []


def test_retryable_errors_use_exponential_backoff() -> None:
    slept: list[float] = []
    attempts = 0

    def call() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RetryableError("boom")
        return "ok"

    policy = RetryPolicy(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=8.0)
    assert call_with_retry(call, policy, sleep=slept.append) == "ok"
    assert attempts == 3
    assert slept == [0.5, 1.0]


def test_retryable_error_exhausts_attempts() -> None:
    slept: list[float] = []

    def call() -> str:
        raise RetryableError("still down")

    policy = RetryPolicy(max_attempts=3, base_delay_seconds=1.0, max_delay_seconds=8.0)
    with pytest.raises(RetryableError, match="still down"):
        call_with_retry(call, policy, sleep=slept.append)
    assert slept == [1.0, 2.0]


def test_non_retryable_error_is_not_retried() -> None:
    slept: list[float] = []
    attempts = 0

    def call() -> str:
        nonlocal attempts
        attempts += 1
        raise ExtractionError("bad input")

    with pytest.raises(ExtractionError, match="bad input"):
        call_with_retry(call, RetryPolicy(max_attempts=3), sleep=slept.append)
    assert attempts == 1
    assert slept == []


def test_rate_limit_honours_retry_after_and_caps_it() -> None:
    slept: list[float] = []
    outcomes: list[object] = [
        RateLimitError("slow down", retry_after=2.5),
        RateLimitError("slow down", retry_after=99.0),
        "ok",
    ]

    def call() -> object:
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    policy = RetryPolicy(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=5.0)
    assert call_with_retry(call, policy, sleep=slept.append) == "ok"
    assert slept == [2.5, 5.0]


def test_rate_limit_without_retry_after_falls_back_to_backoff() -> None:
    slept: list[float] = []
    attempts = 0

    def call() -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RateLimitError("429")
        return "ok"

    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.25, max_delay_seconds=5.0)
    assert call_with_retry(call, policy, sleep=slept.append) == "ok"
    assert slept == [0.25]


def test_rate_limit_exhaustion_raises() -> None:
    slept: list[float] = []

    def call() -> str:
        raise RateLimitError("429", retry_after=0.0)

    with pytest.raises(RateLimitError):
        call_with_retry(call, RetryPolicy(max_attempts=2), sleep=slept.append)
    assert slept == [0.0]


def _http_error(code: int, retry_after: str | None = None) -> urllib.error.HTTPError:
    headers = email.message.Message()
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return urllib.error.HTTPError("http://example.test/x", code, "err", headers, None)


def test_translate_http_error_429_with_seconds() -> None:
    error = translate_http_error(_http_error(429, "4"), "http://x")
    assert isinstance(error, RateLimitError)
    assert error.retry_after == 4.0


@pytest.mark.parametrize("header", [None, "not-a-number", "-3"])
def test_translate_http_error_429_without_usable_header(header: str | None) -> None:
    error = translate_http_error(_http_error(429, header), "http://x")
    assert isinstance(error, RateLimitError)
    assert error.retry_after is None


@pytest.mark.parametrize("code", [500, 502, 503])
def test_translate_http_error_5xx_is_retryable(code: int) -> None:
    error = translate_http_error(_http_error(code), "http://x")
    assert isinstance(error, RetryableError)
    assert not isinstance(error, RateLimitError)
    assert str(code) in str(error)


@pytest.mark.parametrize("code", [400, 403, 404, 422])
def test_translate_http_error_4xx_is_not_retryable(code: int) -> None:
    error = translate_http_error(_http_error(code), "http://x")
    assert type(error) is ExtractionError


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-01-10T09:00:00Z", datetime(2026, 1, 10, 9, 0, tzinfo=UTC)),
        ("2026-01-10T11:00:00+02:00", datetime(2026, 1, 10, 9, 0, tzinfo=UTC)),
        (datetime(2026, 1, 10, 9, 0, tzinfo=UTC), datetime(2026, 1, 10, 9, 0, tzinfo=UTC)),
    ],
)
def test_parse_timestamp_returns_utc(raw: object, expected: datetime) -> None:
    assert parse_timestamp(raw) == expected


@pytest.mark.parametrize("raw", [None, "", "not-a-date", "2026-01-10T09:00:00", 123])
def test_parse_timestamp_rejects_naive_or_garbage(raw: object) -> None:
    assert parse_timestamp(raw) is None


def test_watermark_comparisons() -> None:
    watermark = datetime(2026, 1, 10, 9, 0, tzinfo=UTC)
    assert is_newer_than_watermark("2026-01-10T09:00:01Z", watermark) is True
    assert is_newer_than_watermark("2026-01-10T09:00:00Z", watermark) is False
    assert is_newer_than_watermark("2026-01-10T08:59:59Z", watermark) is False
    assert is_newer_than_watermark("2026-01-10T09:00:01Z", None) is True
    # Unparseable timestamps are kept so validation can quarantine them.
    assert is_newer_than_watermark("garbage", watermark) is True


def test_lookback_widens_watermark_and_boundary_detection() -> None:
    watermark = datetime(2026, 1, 10, 9, 0, tzinfo=UTC)
    assert apply_lookback(watermark, 60) == datetime(2026, 1, 10, 8, 59, tzinfo=UTC)
    assert apply_lookback(watermark, 0) is watermark
    assert apply_lookback(None, 60) is None
    # Boundary rows are exactly at the watermark; they are dropped by the strict ">".
    assert is_at_watermark("2026-01-10T09:00:00Z", watermark) is True
    assert is_at_watermark("2026-01-10T09:00:01Z", watermark) is False
    assert is_at_watermark("garbage", watermark) is False
    assert is_at_watermark("2026-01-10T09:00:00Z", None) is False


def test_max_watermark_ignores_bad_timestamps() -> None:
    records = (
        {"updated_at": "2026-01-10T09:00:00Z"},
        {"updated_at": "garbage"},
        {"updated_at": "2026-01-10T09:05:00Z"},
        {"order_id": "missing-ts"},
    )
    assert max_watermark(records) == datetime(2026, 1, 10, 9, 5, tzinfo=UTC)
    assert max_watermark(({"updated_at": "garbage"},)) is None
