"""HTTP JSON extractor with a pluggable client, pagination, retries, and 429 backoff."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Protocol

from extract.base import ExtractResult
from extract.retry import (
    ExtractionError,
    RateLimitError,
    RetryableError,
    RetryPolicy,
    call_with_retry,
    is_at_watermark,
    is_newer_than_watermark,
    max_watermark,
)

MAX_PAGES = 1000


class HttpClient(Protocol):
    def get_json(self, url: str, timeout: float) -> dict[str, Any]:
        """GET ``url`` and decode a JSON object. Raises ExtractionError subclasses."""
        ...


def translate_http_error(exc: urllib.error.HTTPError, url: str) -> ExtractionError:
    if exc.code == 429:
        retry_after = _parse_retry_after(exc.headers.get("Retry-After") if exc.headers else None)
        return RateLimitError(f"rate limited (HTTP 429) by {url}", retry_after=retry_after)
    if exc.code >= 500:
        return RetryableError(f"upstream error HTTP {exc.code} from {url}")
    return ExtractionError(f"HTTP {exc.code} from {url}")


def _parse_retry_after(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None
    return seconds if seconds >= 0 else None


class UrllibClient:
    """Default client built on the standard library. No third-party HTTP dependency."""

    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self._headers = {"Accept": "application/json", "User-Agent": "etl-quarantine-pipeline"}
        if headers:
            self._headers.update(headers)

    def get_json(self, url: str, timeout: float) -> dict[str, Any]:
        request = urllib.request.Request(url, headers=self._headers)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise translate_http_error(exc, url) from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise RetryableError(f"request to {url} failed: {exc}") from exc
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ExtractionError(f"invalid JSON response from {url}") from exc
        if not isinstance(payload, dict):
            raise ExtractionError(f"expected a JSON object from {url}")
        return payload


class HttpJsonSource:
    """Paginated JSON source.

    Request shape: ``GET {base_url}?since=<iso8601|omitted>&page=<n>&page_size=<k>``.
    Response shape: ``{"records": [...], "next_page": <int|null>}``.
    """

    def __init__(
        self,
        base_url: str,
        client: HttpClient,
        *,
        page_size: int = 100,
        timeout: float = 10.0,
        policy: RetryPolicy | None = None,
        sleep: Callable[[float], None] = time.sleep,
        name: str = "http",
    ) -> None:
        if page_size < 1:
            raise ValueError("page_size must be >= 1")
        self.base_url = base_url
        self.client = client
        self.page_size = page_size
        self.timeout = timeout
        self.policy = policy or RetryPolicy()
        self._sleep = sleep
        self.name = name

    def fetch(self, watermark: datetime | None) -> ExtractResult:
        selected: list[dict[str, Any]] = []
        filtered = 0
        boundary = 0
        attempts = 0
        page: int | None = 1
        pages = 0
        while page is not None:
            if pages >= MAX_PAGES:
                raise ExtractionError(f"pagination exceeded {MAX_PAGES} pages for {self.base_url}")
            url = self._page_url(page, watermark)

            def get(url: str = url) -> dict[str, Any]:
                nonlocal attempts
                attempts += 1
                return self.client.get_json(url, self.timeout)

            payload = call_with_retry(get, self.policy, self._sleep)
            raw_records, next_page = self._parse_page(payload, url)
            pages += 1
            for record in raw_records:
                if is_newer_than_watermark(record.get("updated_at"), watermark):
                    selected.append(record)
                else:
                    filtered += 1
                    if is_at_watermark(record.get("updated_at"), watermark):
                        boundary += 1
            page = next_page
        records = tuple(selected)
        return ExtractResult(
            records=records,
            pages=pages,
            requests=attempts,
            max_watermark=max_watermark(records),
            filtered_rows=filtered,
            boundary_rows=boundary,
        )

    def _page_url(self, page: int, watermark: datetime | None) -> str:
        params: dict[str, str] = {"page": str(page), "page_size": str(self.page_size)}
        if watermark is not None:
            params["since"] = watermark.astimezone(UTC).isoformat().replace("+00:00", "Z")
        separator = "&" if "?" in self.base_url else "?"
        return f"{self.base_url}{separator}{urllib.parse.urlencode(params)}"

    @staticmethod
    def _parse_page(payload: Any, url: str) -> tuple[list[dict[str, Any]], int | None]:
        if not isinstance(payload, dict):
            raise ExtractionError(f"malformed page from {url}: expected an object")
        raw_records = payload.get("records")
        next_page = payload.get("next_page")
        if not isinstance(raw_records, list):
            raise ExtractionError(f"malformed page from {url}: 'records' must be a list")
        if next_page is not None and (
            not isinstance(next_page, int) or isinstance(next_page, bool)
        ):
            raise ExtractionError(f"malformed page from {url}: 'next_page' must be an int or null")
        records: list[dict[str, Any]] = []
        for item in raw_records:
            if not isinstance(item, dict):
                raise ExtractionError(f"malformed page from {url}: records must be objects")
            records.append(item)
        return records, next_page
