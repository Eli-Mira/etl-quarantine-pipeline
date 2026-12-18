"""CSV extractor: watermark filtering and explicit page slicing over a local file."""

from __future__ import annotations

import csv
from datetime import datetime
from pathlib import Path

from extract.base import ExtractResult
from extract.retry import (
    ExtractionError,
    is_at_watermark,
    is_newer_than_watermark,
    max_watermark,
)


class CsvSource:
    """Reads a CSV file, keeps rows newer than the watermark, and yields them in pages.

    Pages are slices of the filtered rows. A single file read is the "fetch"; the
    page count is reported so the batch shape matches the HTTP source.
    """

    def __init__(self, path: Path, *, page_size: int = 100, name: str = "csv") -> None:
        if page_size < 1:
            raise ValueError("page_size must be >= 1")
        self.path = path
        self.page_size = page_size
        self.name = name

    def fetch(self, watermark: datetime | None) -> ExtractResult:
        rows = self._read_rows()
        selected: list[dict[str, str]] = []
        filtered = 0
        boundary = 0
        for row in rows:
            if is_newer_than_watermark(row.get("updated_at"), watermark):
                selected.append(row)
            else:
                filtered += 1
                if is_at_watermark(row.get("updated_at"), watermark):
                    boundary += 1
        pages = self._slice_pages(selected)
        records = tuple(row for page in pages for row in page)
        return ExtractResult(
            records=records,
            pages=len(pages),
            requests=0,
            max_watermark=max_watermark(records),
            filtered_rows=filtered,
            boundary_rows=boundary,
        )

    def _read_rows(self) -> list[dict[str, str]]:
        if not self.path.is_file():
            raise ExtractionError(f"CSV input not found: {self.path}")
        try:
            with self.path.open("r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                if reader.fieldnames is None:
                    raise ExtractionError(f"CSV has no header row: {self.path}")
                return [dict(row) for row in reader]
        except (OSError, UnicodeDecodeError, csv.Error) as exc:
            raise ExtractionError(f"cannot read CSV {self.path}: {exc}") from exc

    def _slice_pages(self, rows: list[dict[str, str]]) -> list[list[dict[str, str]]]:
        return [rows[i : i + self.page_size] for i in range(0, len(rows), self.page_size)]
