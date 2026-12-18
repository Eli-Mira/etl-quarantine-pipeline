"""Shared test fixtures and builders. No network and no Docker required."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from pipeline.config import Settings
from pipeline.contract import SchemaContract

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PATH = REPO_ROOT / "data" / "contracts" / "orders.json"
FIXTURES = REPO_ROOT / "data" / "fixtures"


def make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    base = Settings(
        db_path=tmp_path / "pipeline.duckdb",
        artifact_dir=tmp_path / "artifacts",
        contract_path=CONTRACT_PATH,
        quarantine_threshold=0.05,
        max_attempts=3,
        backoff_base_seconds=0.5,
        backoff_max_seconds=8.0,
        http_timeout_seconds=5.0,
    )
    return replace(base, **overrides) if overrides else base


def order_row(index: int, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "order_id": f"ORD-{index:06d}",
        "customer_id": f"CUST-{(index % 9) + 1:04d}",
        "amount": "10.00",
        "currency": "USD",
        "status": "placed",
        "quantity": "1",
        "updated_at": f"2026-01-10T09:{index % 60:02d}:00Z",
    }
    row.update(overrides)
    return row


class FakeClock:
    """Deterministic clock returning a new timestamp on each call."""

    def __init__(
        self,
        start: datetime = datetime(2026, 2, 1, tzinfo=UTC),
        step: timedelta = timedelta(milliseconds=250),
    ) -> None:
        self._current = start
        self._step = step

    def __call__(self) -> datetime:
        now = self._current
        self._current = self._current + self._step
        return now


@pytest.fixture
def contract() -> SchemaContract:
    return SchemaContract.load(CONTRACT_PATH)


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return make_settings(tmp_path)
