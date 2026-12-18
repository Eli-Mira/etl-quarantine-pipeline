"""CSV extractor: filtering, paging, and read failures."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from extract.csv_source import CsvSource
from extract.retry import ExtractionError, apply_lookback
from tests.conftest import FIXTURES


def test_reads_fixture_and_reports_counts() -> None:
    source = CsvSource(FIXTURES / "orders.csv", page_size=8, name="orders_csv")
    result = source.fetch(None)
    assert len(result.records) == 21
    assert result.pages == 3
    assert result.requests == 0
    assert result.filtered_rows == 0
    assert result.max_watermark is not None
    assert result.max_watermark.isoformat() == "2026-01-10T09:21:00+00:00"


def test_watermark_filters_old_rows_and_advances() -> None:
    source = CsvSource(FIXTURES / "orders_incremental.csv")
    old = source.fetch(None)
    assert len(old.records) == 4
    assert old.max_watermark is not None
    newer = source.fetch(old.max_watermark)
    assert newer.records == ()
    assert newer.filtered_rows == 4
    assert newer.pages == 0
    assert newer.max_watermark is None


def test_incremental_fixture_keeps_only_newer_rows() -> None:
    source = CsvSource(FIXTURES / "orders_incremental.csv")
    watermark = source.fetch(None).max_watermark
    # Re-read from a watermark earlier than most rows.
    from datetime import datetime

    earlier = datetime(2026, 1, 10, 9, 21, tzinfo=UTC)
    assert watermark is not None and watermark > earlier
    result = source.fetch(earlier)
    assert result.filtered_rows == 1
    assert [row["order_id"] for row in result.records] == [
        "ORD-000001",
        "ORD-000020",
        "ORD-000022",
    ]


def test_pages_are_slices_of_filtered_rows() -> None:
    source = CsvSource(FIXTURES / "orders.csv", page_size=5)
    result = source.fetch(None)
    assert result.pages == 5  # 21 rows -> 5 pages of max 5
    assert len(result.records) == 21


def test_equal_timestamp_rows_are_counted_and_reread_with_lookback(tmp_path: Path) -> None:
    path = tmp_path / "same_ts.csv"
    path.write_text(
        "order_id,updated_at\n"
        "ORD-000001,2026-01-10T09:00:00Z\n"
        "ORD-000002,2026-01-10T09:00:00Z\n",
        encoding="utf-8",
    )
    watermark = datetime(2026, 1, 10, 9, 0, tzinfo=UTC)
    strict = CsvSource(path).fetch(watermark)
    assert strict.records == ()
    assert strict.boundary_rows == 2
    overlapped = CsvSource(path).fetch(apply_lookback(watermark, 60))
    assert [row["order_id"] for row in overlapped.records] == ["ORD-000001", "ORD-000002"]
    assert overlapped.filtered_rows == 0
    assert overlapped.boundary_rows == 0


def test_missing_file_raises_extraction_error(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="not found"):
        CsvSource(tmp_path / "missing.csv").fetch(None)


def test_empty_file_without_header_raises(tmp_path: Path) -> None:
    path = tmp_path / "empty.csv"
    path.write_text("", encoding="utf-8")
    with pytest.raises(ExtractionError, match="no header"):
        CsvSource(path).fetch(None)


def test_header_only_file_returns_no_records(tmp_path: Path) -> None:
    path = tmp_path / "header.csv"
    path.write_text("order_id,updated_at\n", encoding="utf-8")
    result = CsvSource(path).fetch(None)
    assert result.records == ()
    assert result.pages == 0
    assert result.max_watermark is None


def test_bom_is_tolerated(tmp_path: Path) -> None:
    path = tmp_path / "bom.csv"
    row = {
        "order_id": "ORD-000001",
        "updated_at": "2026-01-10T09:00:00Z",
    }
    path.write_text(
        "\ufefforder_id,updated_at\nORD-000001,2026-01-10T09:00:00Z\n", encoding="utf-8"
    )
    result = CsvSource(path).fetch(None)
    assert result.records == (row,)


def test_invalid_page_size_rejected() -> None:
    with pytest.raises(ValueError, match="page_size"):
        CsvSource(Path("x.csv"), page_size=0)


def test_http_fixture_pages_are_valid_json() -> None:
    page1 = json.loads((FIXTURES / "http" / "orders_page1.json").read_text(encoding="utf-8"))
    page2 = json.loads((FIXTURES / "http" / "orders_page2.json").read_text(encoding="utf-8"))
    assert page1["next_page"] == 2
    assert page2["next_page"] is None
    assert len(page1["records"]) + len(page2["records"]) == 4
