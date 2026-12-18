"""Reports: Markdown rendering, artifacts, and DB-to-summary parity."""

from __future__ import annotations

import csv
import json
import uuid
from pathlib import Path

import pytest

from extract.csv_source import CsvSource
from load import store
from pipeline.report import build_report, render_markdown, status_exit_code, write_artifacts
from pipeline.runner import run_pipeline
from tests.conftest import FIXTURES, FakeClock, make_settings, order_row


def test_status_exit_code_mapping() -> None:
    assert status_exit_code("completed") == 0
    assert status_exit_code("failed_extraction") == 1
    assert status_exit_code("aborted_circuit_breaker") == 2
    assert status_exit_code("aborted_schema_drift") == 3
    assert status_exit_code("something_new") == 1


def test_build_report_matches_live_summary(contract, tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    source = CsvSource(FIXTURES / "orders.csv", name="orders_csv")
    with store.connect(settings.db_path) as conn:
        outcome = run_pipeline(
            source,
            source_name="orders_csv",
            conn=conn,
            settings=settings,
            contract=contract,
            clock=FakeClock(),
        )
        rebuilt = build_report(conn, uuid.UUID(outcome.summary["run_id"]))

    assert rebuilt == outcome.summary
    assert rebuilt["status"] == "completed"
    assert rebuilt["rows_read"] == 21
    assert rebuilt["quarantine_rate"] == round(1 / 21, 6)


def test_build_report_matches_live_summary_for_multi_column_drift(
    contract, tmp_path: Path
) -> None:
    rows = []
    for index in range(1, 4):
        row = order_row(index)
        row["amount"] = "not-a-number"
        del row["currency"]
        rows.append(row)
    csv_path = tmp_path / "multi_drift.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    settings = make_settings(tmp_path)
    with store.connect(settings.db_path) as conn:
        outcome = run_pipeline(
            CsvSource(csv_path, name="orders_drift"),
            source_name="orders_drift",
            conn=conn,
            settings=settings,
            contract=contract,
            clock=FakeClock(),
        )
        rebuilt = build_report(conn, uuid.UUID(outcome.summary["run_id"]))

    # Live and rebuilt drift events share one order: column name, then drift type.
    assert [event["column"] for event in outcome.summary["drift_events"]] == [
        "amount",
        "currency",
    ]
    assert rebuilt == outcome.summary


def test_build_report_unknown_run_raises(tmp_path: Path) -> None:
    with store.connect(tmp_path / "empty.duckdb") as conn:
        with pytest.raises(LookupError):
            build_report(conn, uuid.uuid4())


def test_markdown_for_completed_run_with_quarantine(contract, tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    source = CsvSource(FIXTURES / "orders.csv", name="orders_csv")
    with store.connect(settings.db_path) as conn:
        outcome = run_pipeline(
            source,
            source_name="orders_csv",
            conn=conn,
            settings=settings,
            contract=contract,
            clock=FakeClock(),
        )
    summary = outcome.summary
    markdown = render_markdown(summary)

    assert "# ETL Run Report" in markdown
    assert f"**Run ID:** `{summary['run_id']}`" in markdown
    assert "**Status:** `completed` (exit code 0)" in markdown
    assert "| Rows read | 21 |" in markdown
    assert "| Quarantined rows | 1 |" in markdown
    assert "| Quarantine rate | 4.76% |" in markdown
    assert "## Quarantine breakdown" in markdown
    assert "## Schema drift detected" not in markdown
    assert "## Error" not in markdown


def test_markdown_renders_breaker_error_and_breakdown(contract, tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    source = CsvSource(FIXTURES / "orders_dirty.csv", name="orders_dirty")
    with store.connect(settings.db_path) as conn:
        outcome = run_pipeline(
            source,
            source_name="orders_dirty",
            conn=conn,
            settings=settings,
            contract=contract,
            clock=FakeClock(),
        )
    markdown = render_markdown(outcome.summary)

    assert "**Status:** `aborted_circuit_breaker` (exit code 2)" in markdown
    assert "## Error" in markdown
    assert "exceeded threshold 5.00%" in markdown
    assert "## Quarantine breakdown" in markdown
    assert "| 30.00% |" in markdown
    assert f"- After: `{outcome.summary['checkpoint_after']}`" in markdown


def test_markdown_renders_drift_table(contract, tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    source = CsvSource(FIXTURES / "orders_missing_currency.csv", name="orders_drift")
    with store.connect(settings.db_path) as conn:
        outcome = run_pipeline(
            source,
            source_name="orders_drift",
            conn=conn,
            settings=settings,
            contract=contract,
            clock=FakeClock(),
        )
    markdown = render_markdown(outcome.summary)

    assert "**Status:** `aborted_schema_drift` (exit code 3)" in markdown
    assert "## Schema drift detected" in markdown
    assert "| `currency` | missing_column | string | (absent) |" in markdown
    assert "- After: `(none)`" in markdown


def test_markdown_handles_missing_optional_extract_fields_and_escapes_pipe() -> None:
    summary = {
        "run_id": "00000000-0000-0000-0000-000000000000",
        "source": "s",
        "status": "completed",
        "exit_code": 0,
        "rows_read": 0,
        "valid_rows": 0,
        "loaded_rows": 0,
        "quarantined_rows": 0,
        "quarantine_rate": 0.0,
        "drift_detected": False,
        "drift_events": [],
        "quarantine_breakdown": [{"reason": "a|b", "count": 1}],
        "checkpoint_before": None,
        "checkpoint_after": None,
        "started_at": "2026-01-01T00:00:00+00:00",
        "finished_at": "2026-01-01T00:00:00+00:00",
        "duration_ms": 0,
        "error_message": None,
    }
    markdown = render_markdown(summary)
    assert "| Pages read |" not in markdown
    assert "| a\\|b | 1 |" in markdown


def test_write_artifacts_creates_json_and_markdown(tmp_path: Path) -> None:
    summary = {
        "run_id": "11111111-1111-1111-1111-111111111111",
        "source": "s",
        "status": "completed",
        "exit_code": 0,
        "rows_read": 1,
        "valid_rows": 1,
        "loaded_rows": 1,
        "quarantined_rows": 0,
        "quarantine_rate": 0.0,
        "drift_detected": False,
        "drift_events": [],
        "quarantine_breakdown": [],
        "checkpoint_before": None,
        "checkpoint_after": None,
        "started_at": "2026-01-01T00:00:00+00:00",
        "finished_at": "2026-01-01T00:00:00+00:00",
        "duration_ms": 0,
        "error_message": None,
    }
    artifact_dir = tmp_path / "nested" / "artifacts"
    json_path, md_path = write_artifacts(summary, artifact_dir)

    assert json_path == artifact_dir / f"{summary['run_id']}.json"
    assert md_path == artifact_dir / f"{summary['run_id']}.md"
    assert json.loads(json_path.read_text(encoding="utf-8")) == summary
    assert md_path.read_text(encoding="utf-8") == render_markdown(summary)
