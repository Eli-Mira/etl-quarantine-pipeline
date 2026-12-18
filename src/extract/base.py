"""Source protocol and shared result type for all extractors."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class ExtractResult:
    records: tuple[dict[str, Any], ...]
    pages: int
    requests: int
    max_watermark: datetime | None
    filtered_rows: int
    boundary_rows: int = 0


class Source(Protocol):
    """Anything the pipeline can pull a batch from."""

    name: str

    def fetch(self, watermark: datetime | None) -> ExtractResult:
        """Return records strictly newer than ``watermark`` (or all records if None)."""
        ...
