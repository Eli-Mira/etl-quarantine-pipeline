"""End-to-end orchestration: checkpointing, breaker, drift, extraction failure, replay."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest

from extract.base import ExtractResult
from extract.retry import ExtractionError, RateLimitError
from load import store
from pipeline.contract import SchemaContract
from pipeline.runner import (
    EXIT_CIRCUIT_BREAKER,
    EXIT_EXTRACTION_FAILED,
    EXIT_OK,
    EXIT_SCHEMA_DRIFT,
    MAX_WATERMARK_SKEW_SECONDS,
    STATUS_BREAKER,
    STATUS_COMPLETED,
    STATUS_DRIFT,
    STATUS_FAILED,
    RunOutcome,
    run_pipeline,
)
from tests.conftest import CONTRACT_PATH, FIXTURES, FakeClock, make_settings, order_row

T_0921 = datetime(2026, 1, 10, 9, 21, tzinfo=UTC)


class ScriptedSource:
    """Source returning a pre-built ExtractResult or raising a scripted exception."""

    def __init__(self, result: ExtractResult | Exception, name: str = "scripted") -> None:
        self._result = result
        self.name = name
        self.calls: list[datetime | None] = []

    def fetch(self, watermark: datetime | None) -> ExtractResult:
        self.calls.append(watermark)
        if isinstance(self._result, Exception):
            raise self._result
        return self._result


def _extract(
    records: list[dict[str, Any]],
    *,
    pages: int = 1,
    requests: int = 0,
    filtered: int = 0,
    boundary: int = 0,
    max_wm: datetime | None = None,
) -> ExtractResult:
    return ExtractResult(
        records=tuple(records),
        pages=pages,
        requests=requests,
        max_watermark=max_wm,
        filtered_rows=filtered,
        boundary_rows=boundary,
    )


@pytest.fixture
def conn(tmp_path: Path):
    connection = store.connect(tmp_path / "run.duckdb")
    try:
        yield connection
    finally:
        connection.close()


def _run(
    conn: duckdb.DuckDBPyConnection,
    settings,
    contract: SchemaContract,
    source: ScriptedSource,
    *,
    source_name: str = "orders_csv",
    run_id: uuid.UUID | None = None,
) -> RunOutcome:
    return run_pipeline(
        source,
        source_name=source_name,
        conn=conn,
        settings=settings,
        contract=contract,
        run_id=run_id,
        clock=FakeClock(),
    )


def test_completed_run_loads_orders_advances_checkpoint_and_writes_artifacts(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(1), order_row(2), order_row(3)]
    source = ScriptedSource(_extract(rows, max_wm=T_0921))
    outcome = _run(conn, settings, contract, source)

    assert outcome.exit_code == EXIT_OK
    summary = outcome.summary
    assert summary["status"] == STATUS_COMPLETED
    assert summary["rows_read"] == 3
    assert summary["valid_rows"] == 3
    assert summary["loaded_rows"] == 3
    assert summary["quarantined_rows"] == 0
    assert summary["quarantine_rate"] == 0.0
    assert summary["checkpoint_before"] is None
    assert summary["checkpoint_after"] == "2026-01-10T09:21:00+00:00"
    assert summary["drift_detected"] is False
    assert summary["drift_events"] == []
    assert summary["error_message"] is None
    assert summary["pages_read"] == 1
    assert summary["filtered_rows"] == 0

    assert store.count_orders(conn) == 3
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None
    assert checkpoint.last_watermark == T_0921
    assert checkpoint.last_run_id == uuid.UUID(summary["run_id"])

    run_row = store.get_run(conn, uuid.UUID(summary["run_id"]))
    assert run_row is not None
    assert run_row["status"] == STATUS_COMPLETED
    assert run_row["loaded_rows"] == 3

    json_path = settings.artifact_dir / f"{summary['run_id']}.json"
    md_path = settings.artifact_dir / f"{summary['run_id']}.md"
    assert json_path.is_file() and md_path.is_file()
    assert json.loads(json_path.read_text(encoding="utf-8")) == summary
    assert "# ETL Run Report" in md_path.read_text(encoding="utf-8")


def test_watermark_filters_prior_rows_and_advances_from_previous_checkpoint(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    first = _run(
        conn,
        settings,
        contract,
        ScriptedSource(_extract([order_row(1)], max_wm=T_0921)),
    )
    assert first.exit_code == EXIT_OK

    newer = datetime(2026, 1, 10, 9, 24, tzinfo=UTC)
    second_source = ScriptedSource(
        _extract([order_row(2)], max_wm=newer, pages=2, requests=2, filtered=5)
    )
    second = _run(conn, settings, contract, second_source)

    assert second_source.calls == [T_0921]
    summary = second.summary
    assert summary["checkpoint_before"] == "2026-01-10T09:21:00+00:00"
    assert summary["checkpoint_after"] == "2026-01-10T09:24:00+00:00"
    assert summary["filtered_rows"] == 5
    assert summary["pages_read"] == 2
    assert summary["requests_made"] == 2
    assert store.count_orders(conn) == 2


def test_lookback_widens_the_fetch_watermark(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    _run(conn, settings, contract, ScriptedSource(_extract([order_row(1)], max_wm=T_0921)))
    overlapping = ScriptedSource(_extract([], max_wm=None))
    outcome = run_pipeline(
        overlapping,
        source_name="orders_csv",
        conn=conn,
        settings=settings,
        contract=contract,
        clock=FakeClock(),
        lookback_seconds=60.0,
    )
    assert overlapping.calls == [datetime(2026, 1, 10, 9, 20, tzinfo=UTC)]
    assert outcome.exit_code == EXIT_OK


def test_boundary_rows_at_the_watermark_are_reported(
    conn: duckdb.DuckDBPyConnection,
    settings,
    contract: SchemaContract,
    capsys: pytest.CaptureFixture[str],
) -> None:
    outcome = _run(
        conn, settings, contract, ScriptedSource(_extract([], filtered=2, boundary=2))
    )
    assert outcome.exit_code == EXIT_OK
    assert "2 row(s) at the watermark boundary" in capsys.readouterr().err


def test_replay_before_rewinds_extraction_and_reloads_quarantined_row(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    bad = _run(
        conn,
        settings,
        contract,
        ScriptedSource(_extract([order_row(1, amount="-1")], max_wm=T_0921)),
    )
    assert bad.exit_code == EXIT_CIRCUIT_BREAKER
    assert store.count_quarantine(conn, uuid.UUID(bad.summary["run_id"])) == 1
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None and checkpoint.last_watermark == T_0921

    replay_from = datetime(2026, 1, 10, 9, 0, tzinfo=UTC)
    fixed = ScriptedSource(_extract([order_row(1, amount="10.00")], max_wm=T_0921))
    outcome = run_pipeline(
        fixed,
        source_name="orders_csv",
        conn=conn,
        settings=settings,
        contract=contract,
        clock=FakeClock(),
        replay_before=replay_from,
    )
    assert fixed.calls == [replay_from]
    assert outcome.exit_code == EXIT_OK
    assert store.count_orders(conn) == 1
    # The rewind is one-run only: the stored checkpoint never moves backwards.
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None and checkpoint.last_watermark == T_0921


def test_far_future_timestamp_is_clamped_to_now_plus_skew(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    future = datetime(2035, 1, 1, tzinfo=UTC)
    outcome = run_pipeline(
        ScriptedSource(
            _extract([order_row(1, updated_at="2035-01-01T00:00:00Z")], max_wm=future)
        ),
        source_name="orders_csv",
        conn=conn,
        settings=settings,
        contract=contract,
        clock=FakeClock(start=datetime(2026, 1, 1, tzinfo=UTC)),
    )
    summary = outcome.summary
    assert outcome.exit_code == EXIT_OK
    assert summary["watermark_clamped"] is True
    finished = datetime.fromisoformat(summary["finished_at"])
    ceiling = finished + timedelta(seconds=MAX_WATERMARK_SKEW_SECONDS)
    assert datetime.fromisoformat(summary["checkpoint_after"]) == ceiling
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None and checkpoint.last_watermark == ceiling
    # The clamp is persisted for the report and rendered in the artifact.
    run_row = store.get_run(conn, uuid.UUID(summary["run_id"]))
    assert run_row["watermark_clamped"] is True
    markdown = (settings.artifact_dir / f"{summary['run_id']}.md").read_text(encoding="utf-8")
    assert "Clamped to now + allowed clock skew" in markdown
    # Only the checkpoint is clamped; the row itself still loads.
    assert store.count_orders(conn) == 1


def test_repeated_rows_collapse_to_one_loaded_row(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    outcome = _run(
        conn,
        settings,
        contract,
        ScriptedSource(_extract([order_row(1), order_row(1)], max_wm=T_0921)),
    )
    summary = outcome.summary
    assert summary["valid_rows"] == 2
    # loaded_rows counts distinct order keys actually stored, matching orders.
    assert summary["loaded_rows"] == 1
    assert store.count_orders(conn) == 1


def test_checkpoint_never_moves_backwards(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    _run(conn, settings, contract, ScriptedSource(_extract([order_row(1)], max_wm=T_0921)))
    older = datetime(2026, 1, 10, 9, 0, tzinfo=UTC)
    outcome = _run(conn, settings, contract, ScriptedSource(_extract([], max_wm=older)))
    assert outcome.summary["checkpoint_after"] == "2026-01-10T09:21:00+00:00"
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None and checkpoint.last_watermark == T_0921


def test_exactly_five_percent_quarantine_stays_below_breaker(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(i) for i in range(1, 20)]
    rows.append(order_row(20, amount="-1"))
    outcome = _run(conn, settings, contract, ScriptedSource(_extract(rows, max_wm=T_0921)))

    summary = outcome.summary
    assert outcome.exit_code == EXIT_OK
    assert summary["status"] == STATUS_COMPLETED
    assert summary["rows_read"] == 20
    assert summary["valid_rows"] == 19
    assert summary["loaded_rows"] == 19
    assert summary["quarantined_rows"] == 1
    assert summary["quarantine_rate"] == 0.05
    assert store.count_orders(conn) == 19
    assert store.count_quarantine(conn) == 1


def test_above_threshold_trips_breaker_but_commits_quarantine_and_checkpoint(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(i) for i in range(1, 8)]
    rows += [
        order_row(8, amount="-1"),
        order_row(9, currency="JPY"),
        order_row(10, quantity="0"),
    ]
    outcome = _run(conn, settings, contract, ScriptedSource(_extract(rows, max_wm=T_0921)))

    summary = outcome.summary
    assert outcome.exit_code == EXIT_CIRCUIT_BREAKER
    assert summary["status"] == STATUS_BREAKER
    assert summary["rows_read"] == 10
    assert summary["valid_rows"] == 7
    assert summary["loaded_rows"] == 0
    assert summary["quarantined_rows"] == 3
    assert summary["quarantine_rate"] == 0.3
    assert "exceeded threshold" in summary["error_message"]
    assert summary["checkpoint_before"] is None
    assert summary["checkpoint_after"] == "2026-01-10T09:21:00+00:00"
    assert summary["drift_detected"] is False

    # Valid rows from an aborted batch are deliberately not written.
    assert store.count_orders(conn) == 0
    # Quarantine evidence and checkpoint are still committed despite exit code 2.
    assert store.count_quarantine(conn, uuid.UUID(summary["run_id"])) == 3
    assert store.get_quarantine_breakdown(conn, uuid.UUID(summary["run_id"])) == [
        {"reason": "amount: Input should be greater than 0", "count": 1},
        {"reason": "currency: Input should be 'USD', 'EUR' or 'GBP'", "count": 1},
        {"reason": "quantity: Input should be greater than or equal to 1", "count": 1},
    ]
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None
    assert checkpoint.last_watermark == T_0921
    assert store.get_run(conn, uuid.UUID(summary["run_id"]))["status"] == STATUS_BREAKER
    assert (settings.artifact_dir / f"{summary['run_id']}.md").is_file()


def test_breaker_threshold_is_configurable(
    tmp_path: Path, contract: SchemaContract
) -> None:
    settings = make_settings(tmp_path, quarantine_threshold=0.5)
    rows = [order_row(1), order_row(2, amount="-1")]
    with store.connect(tmp_path / "pipeline.duckdb") as conn:
        outcome = _run(conn, settings, contract, ScriptedSource(_extract(rows)))
        assert outcome.exit_code == EXIT_OK
        assert outcome.summary["quarantined_rows"] == 1
        assert outcome.summary["loaded_rows"] == 1
        assert store.count_orders(conn) == 1


def test_drift_missing_column_halts_without_loading_or_advancing_checkpoint(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(1), order_row(2)]
    for row in rows:
        del row["currency"]
    outcome = _run(conn, settings, contract, ScriptedSource(_extract(rows, max_wm=T_0921)))

    summary = outcome.summary
    assert outcome.exit_code == EXIT_SCHEMA_DRIFT
    assert summary["status"] == STATUS_DRIFT
    assert summary["drift_detected"] is True
    assert summary["drift_events"] == [
        {
            "column": "currency",
            "drift_type": "missing_column",
            "expected_type": "string",
            "observed_types": [],
        }
    ]
    assert summary["rows_read"] == 2
    assert summary["valid_rows"] == 0
    assert summary["loaded_rows"] == 0
    assert summary["quarantined_rows"] == 0
    assert summary["checkpoint_before"] is None
    assert summary["checkpoint_after"] is None
    assert summary["error_message"] is None
    assert store.count_orders(conn) == 0
    assert store.count_quarantine(conn) == 0
    assert store.get_checkpoint(conn, "orders_csv") is None
    assert store.get_drift_events(conn, uuid.UUID(summary["run_id"])) == summary["drift_events"]
    run_row = store.get_run(conn, uuid.UUID(summary["run_id"]))
    assert run_row is not None and run_row["drift_detected"] is True
    markdown = (settings.artifact_dir / f"{summary['run_id']}.md").read_text(encoding="utf-8")
    assert "## Schema drift detected" in markdown
    assert "`currency`" in markdown
    assert "missing_column" in markdown


def test_drift_type_mutation_on_real_fixture_keeps_checkpoint(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    from extract.csv_source import CsvSource

    # Establish a checkpoint first.
    _run(
        conn,
        settings,
        contract,
        ScriptedSource(_extract([order_row(1)], max_wm=T_0921)),
    )
    source = CsvSource(FIXTURES / "orders_amount_text.csv", name="orders_csv")
    outcome = run_pipeline(
        source,
        source_name="orders_csv",
        conn=conn,
        settings=settings,
        contract=contract,
        clock=FakeClock(),
    )
    assert outcome.exit_code == EXIT_SCHEMA_DRIFT
    assert outcome.summary["drift_events"] == [
        {
            "column": "amount",
            "drift_type": "type_mutation",
            "expected_type": "number",
            "observed_types": ["string"],
        }
    ]
    assert outcome.summary["checkpoint_before"] == "2026-01-10T09:21:00+00:00"
    assert outcome.summary["checkpoint_after"] == "2026-01-10T09:21:00+00:00"
    assert store.count_orders(conn) == 1


def test_single_corrupt_cell_is_quarantined_not_drift(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(i) for i in range(1, 21)]
    rows.append(order_row(21, amount="oops"))
    outcome = _run(conn, settings, contract, ScriptedSource(_extract(rows, max_wm=T_0921)))
    assert outcome.exit_code == EXIT_OK
    assert outcome.summary["drift_detected"] is False
    assert outcome.summary["quarantined_rows"] == 1
    assert outcome.summary["loaded_rows"] == 20


def test_extraction_failure_records_run_and_preserves_checkpoint(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    _run(conn, settings, contract, ScriptedSource(_extract([order_row(1)], max_wm=T_0921)))
    failing = ScriptedSource(RateLimitError("rate limited (HTTP 429)"))
    outcome = _run(conn, settings, contract, failing)

    summary = outcome.summary
    assert outcome.exit_code == EXIT_EXTRACTION_FAILED
    assert summary["status"] == STATUS_FAILED
    assert summary["rows_read"] == 0
    assert summary["loaded_rows"] == 0
    assert "429" in summary["error_message"]
    assert summary["checkpoint_before"] == "2026-01-10T09:21:00+00:00"
    assert summary["checkpoint_after"] == "2026-01-10T09:21:00+00:00"
    checkpoint = store.get_checkpoint(conn, "orders_csv")
    assert checkpoint is not None and checkpoint.last_watermark == T_0921
    assert store.get_run(conn, uuid.UUID(summary["run_id"]))["status"] == STATUS_FAILED
    markdown = (settings.artifact_dir / f"{summary['run_id']}.md").read_text(encoding="utf-8")
    assert "## Error" in markdown


def test_missing_csv_input_fails_as_extraction_error(
    tmp_path: Path, settings, contract: SchemaContract
) -> None:
    from extract.csv_source import CsvSource

    source = CsvSource(tmp_path / "does-not-exist.csv")
    with store.connect(tmp_path / "pipeline.duckdb") as conn:
        outcome = _run(conn, settings, contract, source)  # type: ignore[arg-type]
        assert outcome.exit_code == EXIT_EXTRACTION_FAILED
        assert outcome.summary["status"] == STATUS_FAILED
        assert "not found" in outcome.summary["error_message"]


def test_empty_extract_completes_without_moving_checkpoint(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    outcome = _run(conn, settings, contract, ScriptedSource(_extract([], pages=0)))
    summary = outcome.summary
    assert outcome.exit_code == EXIT_OK
    assert summary["status"] == STATUS_COMPLETED
    assert summary["rows_read"] == 0
    assert summary["quarantine_rate"] == 0.0
    assert summary["checkpoint_after"] is None
    assert store.get_checkpoint(conn, "orders_csv") is None


def test_garbage_timestamps_are_kept_for_validation_and_ignored_for_watermark(
    tmp_path: Path, contract: SchemaContract
) -> None:
    import csv

    from extract.csv_source import CsvSource

    rows = [order_row(i) for i in range(1, 21)]
    rows.append(order_row(21, updated_at="not-a-timestamp"))
    csv_path = tmp_path / "garbage_ts.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    settings = make_settings(tmp_path)
    source = CsvSource(csv_path, name="orders_csv")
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
        # The unparseable row passes the watermark filter but fails validation;
        # the valid rows dominate so this is a row rejection, not type drift.
        assert outcome.exit_code == EXIT_OK
        assert summary["status"] == STATUS_COMPLETED
        assert summary["rows_read"] == 21
        assert summary["quarantined_rows"] == 1
        assert summary["loaded_rows"] == 20
        assert summary["drift_detected"] is False
        # Watermark comes only from parseable timestamps: 2026-01-10T09:20:00Z.
        assert summary["checkpoint_after"] == datetime(
            2026, 1, 10, 9, 20, tzinfo=UTC
        ).isoformat()


def test_replay_same_batch_with_new_run_upserts_orders_without_duplicates(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(1, amount="10.00"), order_row(2, amount="20.00")]
    first = _run(conn, settings, contract, ScriptedSource(_extract(rows, max_wm=T_0921)))
    assert first.exit_code == EXIT_OK

    # Re-deliver the same keys (e.g. replay from an archive) with updated values
    # and a fresh run id.
    replay_rows = [order_row(1, amount="11.00", status="paid"), order_row(2, amount="20.00")]
    second = _run(
        conn,
        settings,
        contract,
        ScriptedSource(_extract(replay_rows, max_wm=T_0921)),
    )
    assert second.exit_code == EXIT_OK
    assert store.count_orders(conn) == 2
    amount = conn.execute(
        "SELECT amount, status FROM orders WHERE order_id='ORD-000001'"
    ).fetchone()
    assert amount == (11.00, "paid") or (str(amount[0]) == "11.00" and amount[1] == "paid")


def test_replaying_same_run_id_is_idempotent_for_orders_and_quarantine(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    run_id = uuid.uuid4()
    rows = [order_row(i) for i in range(1, 20)] + [order_row(20, amount="-1")]
    payload = _extract(rows, max_wm=T_0921)
    first = _run(conn, settings, contract, ScriptedSource(payload), run_id=run_id)
    assert first.exit_code == EXIT_OK
    assert store.count_orders(conn) == 19
    assert store.count_quarantine(conn, run_id) == 1

    # Move the checkpoint back to simulate a replay of the same run_id.
    store.set_checkpoint(
        conn, source_name="orders_csv", watermark=None, run_id=run_id, updated_at=T_0921
    )
    second = _run(conn, settings, contract, ScriptedSource(payload), run_id=run_id)
    assert second.exit_code == EXIT_OK
    assert store.count_orders(conn) == 19
    assert store.count_quarantine(conn, run_id) == 1
    assert conn.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0] == 1
    assert store.get_run(conn, run_id)["loaded_rows"] == 19


def test_shipped_drift_fixture_exits_with_drift_code(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    from extract.csv_source import CsvSource

    source = CsvSource(FIXTURES / "orders_missing_currency.csv", name="orders_csv_drift")
    outcome = run_pipeline(
        source,
        source_name="orders_csv_drift",
        conn=conn,
        settings=settings,
        contract=contract,
        clock=FakeClock(),
    )
    assert outcome.exit_code == EXIT_SCHEMA_DRIFT
    assert outcome.summary["status"] == STATUS_DRIFT
    assert outcome.summary["drift_events"][0]["drift_type"] == "missing_column"
    assert outcome.summary["drift_events"][0]["column"] == "currency"
    # A drifted source checks in under its own name and gets no checkpoint.
    assert store.get_checkpoint(conn, "orders_csv_drift") is None


def test_breaker_uses_extract_metadata_in_summary(
    conn: duckdb.DuckDBPyConnection, settings, contract: SchemaContract
) -> None:
    rows = [order_row(1), order_row(2, amount="-1")]
    outcome = _run(
        conn,
        settings,
        contract,
        ScriptedSource(_extract(rows, pages=3, requests=3, filtered=2, max_wm=T_0921)),
    )
    assert outcome.exit_code == EXIT_CIRCUIT_BREAKER
    assert outcome.summary["pages_read"] == 3
    assert outcome.summary["requests_made"] == 3
    assert outcome.summary["filtered_rows"] == 2
    assert store.get_run(conn, uuid.UUID(outcome.summary["run_id"]))["pages_read"] == 3


def test_contract_and_settings_are_loaded_from_real_files(
    tmp_path: Path, contract: SchemaContract
) -> None:
    assert contract.table == "orders"
    settings = make_settings(tmp_path)
    assert settings.contract_path == CONTRACT_PATH
    # A failing extraction is recorded as failed_extraction instead of being raised.
    with store.connect(tmp_path / "c.duckdb") as conn:
        outcome = run_pipeline(
            ScriptedSource(ExtractionError("bad csv")),
            source_name="x",
            conn=conn,
            settings=settings,
            contract=contract,
            clock=FakeClock(),
        )
    assert outcome.exit_code == EXIT_EXTRACTION_FAILED
