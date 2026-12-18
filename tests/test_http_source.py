"""HTTP JSON extractor: pluggable client, pagination, retries, and 429 backoff."""

from __future__ import annotations

import json
import threading
import urllib.parse
from datetime import UTC
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from extract.http_source import HttpJsonSource, UrllibClient
from extract.retry import ExtractionError, RateLimitError, RetryableError, RetryPolicy
from tests.conftest import FIXTURES


class FakeClient:
    """Scripted client: each GET returns the next item, or raises it if an exception."""

    def __init__(self, responses: list[object]) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, float]] = []

    def get_json(self, url: str, timeout: float) -> dict[str, Any]:
        self.calls.append((url, timeout))
        if not self._responses:
            raise AssertionError("fake client received more calls than scripted")
        outcome = self._responses.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome  # type: ignore[return-value]


def _page(records: list[dict[str, Any]], next_page: int | None) -> dict[str, Any]:
    return {"records": records, "next_page": next_page}


def _row(index: int, ts_minute: int) -> dict[str, Any]:
    return {
        "order_id": f"ORD-{index:06d}",
        "updated_at": f"2026-05-01T09:{ts_minute:02d}:00Z",
    }


def test_paginates_and_applies_watermark() -> None:
    from datetime import datetime

    client = FakeClient(
        [
            _page([_row(1, 1), _row(2, 2)], 2),
            _page([_row(3, 3), _row(4, 4)], None),
        ]
    )
    source = HttpJsonSource(
        "https://api.example.test/orders",
        client,
        page_size=2,
        timeout=4.0,
        name="orders_http",
    )
    watermark = datetime(2026, 5, 1, 9, 2, tzinfo=UTC)
    result = source.fetch(watermark)
    assert [record["order_id"] for record in result.records] == ["ORD-000003", "ORD-000004"]
    assert result.filtered_rows == 2
    # The row exactly at the watermark is a boundary row: dropped, but counted.
    assert result.boundary_rows == 1
    assert result.pages == 2
    assert result.requests == 2
    assert result.max_watermark == datetime(2026, 5, 1, 9, 4, tzinfo=UTC)
    first_url, first_timeout = client.calls[0]
    assert "page=1" in first_url and "page_size=2" in first_url
    assert "since=2026-05-01T09%3A02%3A00Z" in first_url
    assert first_timeout == 4.0
    assert "page=2" in client.calls[1][0]


def test_first_run_omits_since_parameter() -> None:
    client = FakeClient([_page([], None)])
    source = HttpJsonSource("https://api.example.test/orders", client)
    result = source.fetch(None)
    assert result.records == ()
    assert result.pages == 1
    assert "since=" not in client.calls[0][0]


def test_transient_503_is_retried_with_fake_sleep() -> None:
    slept: list[float] = []
    client = FakeClient(
        [
            RetryableError("HTTP 503"),
            RetryableError("HTTP 503"),
            _page([_row(1, 1)], None),
        ]
    )
    policy = RetryPolicy(max_attempts=3, base_delay_seconds=0.5, max_delay_seconds=8.0)
    source = HttpJsonSource(
        "https://api.example.test/orders", client, policy=policy, sleep=slept.append
    )
    result = source.fetch(None)
    assert len(result.records) == 1
    # requests counts every HTTP attempt, including the two retries.
    assert result.requests == 3
    assert slept == [0.5, 1.0]


def test_exhausted_retries_raise_retryable_error() -> None:
    slept: list[float] = []
    client = FakeClient([RetryableError("down"), RetryableError("down")])
    policy = RetryPolicy(max_attempts=2, base_delay_seconds=1.0)
    source = HttpJsonSource(
        "https://api.example.test/orders", client, policy=policy, sleep=slept.append
    )
    with pytest.raises(RetryableError, match="down"):
        source.fetch(None)
    assert slept == [1.0]


def test_rate_limit_uses_retry_after_with_fake_sleep() -> None:
    slept: list[float] = []
    client = FakeClient(
        [
            RateLimitError("429", retry_after=1.5),
            _page([_row(1, 1)], None),
        ]
    )
    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.5, max_delay_seconds=2.0)
    source = HttpJsonSource(
        "https://api.example.test/orders", client, policy=policy, sleep=slept.append
    )
    assert len(source.fetch(None).records) == 1
    assert slept == [1.5]


def test_non_retryable_client_error_is_raised_immediately() -> None:
    slept: list[float] = []
    client = FakeClient([ExtractionError("HTTP 404")])
    source = HttpJsonSource("https://api.example.test/orders", client, sleep=slept.append)
    with pytest.raises(ExtractionError, match="404"):
        source.fetch(None)
    assert slept == []


@pytest.mark.parametrize(
    "payload",
    [
        "not-a-dict",
        {"records": "nope", "next_page": None},
        {"records": [], "next_page": True},
        {"records": [], "next_page": "2"},
        {"records": ["not-an-object"], "next_page": None},
    ],
)
def test_malformed_pages_raise_extraction_error(payload: object) -> None:
    client = FakeClient([payload])
    source = HttpJsonSource("https://api.example.test/orders", client)
    with pytest.raises(ExtractionError, match="malformed page"):
        source.fetch(None)


def test_invalid_page_size_rejected() -> None:
    with pytest.raises(ValueError, match="page_size"):
        HttpJsonSource("https://x.test", FakeClient([]), page_size=0)


# --- Local loopback server: exercises UrllibClient and the real request path. ---


class _Handler(BaseHTTPRequestHandler):
    calls: list[str] = []
    rate_limited_once = True

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - stdlib signature
        return

    def _send(
        self, status: int, payload: dict[str, Any], headers: dict[str, str] | None = None
    ) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        type(self).calls.append(self.path)
        parsed = urllib.parse.urlparse(self.path)
        query = urllib.parse.parse_qs(parsed.query)
        if parsed.path == "/missing":
            self._send(404, {"error": "not found"})
            return
        if parsed.path == "/ratelimited" and type(self).rate_limited_once:
            type(self).rate_limited_once = False
            self._send(429, {"error": "slow down"}, {"Retry-After": "0"})
            return
        if parsed.path == "/ratelimited":
            self._send(200, _page([_row(9, 9)], None))
            return
        page = int(query.get("page", ["1"])[0])
        if page == 1:
            self._send(200, _page([_row(1, 1), _row(2, 2)], 2))
        else:
            self._send(200, _page([_row(3, 3)], None))


@pytest.fixture
def loopback_url():
    _Handler.calls = []
    _Handler.rate_limited_once = True
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    try:
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_urllib_client_fetches_paginated_json_offline(loopback_url: str) -> None:
    source = HttpJsonSource(
        f"{loopback_url}/orders",
        UrllibClient(),
        page_size=2,
        timeout=3.0,
        name="orders_http",
    )
    result = source.fetch(None)
    assert [row["order_id"] for row in result.records] == ["ORD-000001", "ORD-000002", "ORD-000003"]
    assert result.pages == 2
    assert result.requests == 2
    assert any("page=2" in path for path in _Handler.calls)


def test_urllib_client_translates_404_to_non_retryable(loopback_url: str) -> None:
    slept: list[float] = []
    source = HttpJsonSource(
        f"{loopback_url}/missing", UrllibClient(), timeout=3.0, sleep=slept.append
    )
    with pytest.raises(ExtractionError, match="HTTP 404"):
        source.fetch(None)
    assert slept == []


def test_urllib_client_retries_429_with_injected_sleep(loopback_url: str) -> None:
    slept: list[float] = []
    policy = RetryPolicy(max_attempts=2, base_delay_seconds=1.0)
    source = HttpJsonSource(
        f"{loopback_url}/ratelimited",
        UrllibClient(),
        timeout=3.0,
        policy=policy,
        sleep=slept.append,
    )
    result = source.fetch(None)
    assert len(result.records) == 1
    assert slept == [0.0]


def test_urllib_client_unreachable_host_is_retryable() -> None:
    """Connection failure to a closed loopback port maps to RetryableError."""
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    client = UrllibClient()
    with pytest.raises(RetryableError):
        client.get_json(f"http://127.0.0.1:{port}/orders", timeout=1.0)


def test_http_fixture_pages_can_be_served_by_fake_client() -> None:
    fixtures = FIXTURES / "http"
    pages = [
        json.loads((fixtures / name).read_text(encoding="utf-8"))
        for name in ("orders_page1.json", "orders_page2.json")
    ]
    client = FakeClient(pages)
    source = HttpJsonSource("https://api.example.test/orders", client)
    result = source.fetch(None)
    assert len(result.records) == 4
    assert result.pages == 2
