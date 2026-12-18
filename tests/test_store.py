"""DuckDB storage guarantees: schema, checkpoints, upserts, quarantine, drift, runs."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from load import store
from pipeline.contract import DriftEvent
from pipeline.models import FieldIssue, Order, RejectedRecord

T0 = datetime(2026, 1, 10, 9, 0, tzinfo=UTC)
T1 = datetime(2026, 1, 10, 9, 5, tzinfo=UTC)


def _order(order_id: str = "ORD-000001", **overrides: object) -> Order:
    values: dict[str, object] = {
        "order_id": order_id,
        "customer_id": "CUST-0001",
        "amount": Decimal("19.99"),
        "currency": "USD",
        "status": "paid",
        "quantity": 2,
        "updated_at": T0,
    }
    values.update(overrides)
    return Order.model_validate(values)


def _rejected(payload: dict[str, object], digest: str = "abc123") -> RejectedRecord:
    issue = FieldIssue(field="amount", reason="Input should be greater than 0", type="greater_than")
    return RejectedRecord(
        raw=payload,
        reason="amount: Input should be greater than 0",
        errors=(issue,),
        record_hash=digest,
    )


def _run_record(run_id: uuid.UUID, **overrides: object) -> store.RunRecord:
    values: dict[str, object] = {
        "run_id": run_id,
        "source_name": "orders_csv",
        "status": "completed",
        "rows_read": 5,
        "pages_read": 1,
        "requests_made": 0,
        "filtered_rows": 0,
        "valid_rows": 4,
        "loaded_rows": 4,
        "quarantined_rows": 1,
        "drift_detected": False,
        "checkpoint_before": None,
        "checkpoint_after": T1,
        "started_at": T0,
        "finished_at": T1,
        "duration_ms": 300000,
        "error_message": None,
    }
    values.update(overrides)
    return store.RunRecord(**values)  # type: ignore[arg-type]


@pytest.fixture
def conn(tmp_path: Path):
    connection = store.connect(tmp_path / "test.duckdb")
    try:
        yield connection
    finally:
        connection.close()


def test_connect_creates_all_tables_with_expected_columns(conn: duckdb.DuckDBPyConnection) -> None:
    tables = {
        row[0]
        for row in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
    }
    assert tables == {
        "pipeline_checkpoints",
        "quarantine_records",
        "orders",
        "pipeline_runs",
        "schema_drift_events",
    }
    checkpoint_cols = {
        row[0] for row in conn.execute("DESCRIBE pipeline_checkpoints").fetchall()
    }
    assert checkpoint_cols == {"source_name", "last_watermark", "last_run_id", "updated_at"}
    quarantine_cols = {
        row[0] for row in conn.execute("DESCRIBE quarantine_records").fetchall()
    }
    assert {"id", "run_id", "source_name", "raw_payload", "rejection_reason",
            "quarantined_at", "field_errors", "record_hash"} <= quarantine_cols


def test_session_timezone_is_utc(conn: duckdb.DuckDBPyConnection) -> None:
    assert conn.execute("SELECT current_setting('TimeZone')").fetchone()[0] == "UTC"


def test_checkpoint_is_absent_then_upserted(conn: duckdb.DuckDBPyConnection) -> None:
    assert store.get_checkpoint(conn, "orders_csv") is None
    run_a = uuid.uuid4()
    store.set_checkpoint(conn, source_name="orders_csv", watermark=T0, run_id=run_a, updated_at=T1)
    first = store.get_checkpoint(conn, "orders_csv")
    assert first is not None
    assert first.last_watermark == T0
    assert first.last_run_id == run_a
    assert first.updated_at == T1

    run_b = uuid.uuid4()
    store.set_checkpoint(conn, source_name="orders_csv", watermark=T1, run_id=run_b, updated_at=T1)
    second = store.get_checkpoint(conn, "orders_csv")
    assert second is not None
    assert second.last_watermark == T1
    assert second.last_run_id == run_b
    assert conn.execute("SELECT COUNT(*) FROM pipeline_checkpoints").fetchone()[0] == 1

    # Sources checkpoint independently.
    assert store.get_checkpoint(conn, "orders_http") is None


def test_checkpoint_accepts_null_watermark(conn: duckdb.DuckDBPyConnection) -> None:
    run_id = uuid.uuid4()
    store.set_checkpoint(conn, source_name="empty", watermark=None, run_id=run_id, updated_at=T0)
    checkpoint = store.get_checkpoint(conn, "empty")
    assert checkpoint is not None
    assert checkpoint.last_watermark is None


def test_upsert_orders_is_idempotent_and_updates_on_conflict(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    assert store.upsert_orders(conn, [_order("ORD-000001", status="placed")]) == 1
    assert store.count_orders(conn) == 1

    # Replay the same key with newer values: row count stays 1 and values change.
    updated = _order("ORD-000001", status="shipped", amount=Decimal("25.50"), quantity=4)
    store.upsert_orders(conn, [updated])
    assert store.count_orders(conn) == 1
    row = conn.execute(
        "SELECT status, amount, quantity FROM orders WHERE order_id = 'ORD-000001'"
    ).fetchone()
    assert row == ("shipped", Decimal("25.50"), 4)


def test_upsert_orders_does_not_regress_newer_row_on_older_replay(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    store.upsert_orders(conn, [_order("ORD-000001", status="shipped", updated_at=T1)])
    store.upsert_orders(conn, [_order("ORD-000001", status="placed", updated_at=T0)])
    row = conn.execute(
        "SELECT status, updated_at FROM orders WHERE order_id = 'ORD-000001'"
    ).fetchone()
    assert row == ("shipped", T1)


def test_upsert_orders_empty_is_noop(conn: duckdb.DuckDBPyConnection) -> None:
    assert store.upsert_orders(conn, []) == 0
    assert store.count_orders(conn) == 0


def test_quarantine_replay_same_run_is_idempotent(conn: duckdb.DuckDBPyConnection) -> None:
    run_id = uuid.uuid4()
    rejected = [_rejected({"order_id": "ORD-1", "amount": "-1"})]
    assert store.insert_quarantine(
        conn, run_id=run_id, source_name="s", rejected=rejected, quarantined_at=T0
    ) == 1
    assert store.count_quarantine(conn) == 1

    # Same run_id + same payload hash: DO NOTHING, no duplicate row and no error.
    assert store.insert_quarantine(
        conn, run_id=run_id, source_name="s", rejected=rejected, quarantined_at=T1
    ) == 0
    assert store.count_quarantine(conn) == 1
    stored_id = conn.execute("SELECT id FROM quarantine_records").fetchone()[0]
    assert stored_id == store.quarantine_id(run_id, "abc123")


def test_insert_quarantine_returns_actual_inserted_count(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    run_id = uuid.uuid4()
    duplicate = _rejected({"order_id": "ORD-1"}, digest="same")
    # Two identical rows in one batch collapse to one stored row.
    assert store.insert_quarantine(
        conn,
        run_id=run_id,
        source_name="s",
        rejected=[duplicate, duplicate],
        quarantined_at=T0,
    ) == 1
    assert store.insert_quarantine(
        conn, run_id=run_id, source_name="s", rejected=[duplicate], quarantined_at=T1
    ) == 0
    assert store.count_quarantine(conn, run_id) == 1


def test_quarantine_different_payload_or_run_creates_new_rows(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    run_id = uuid.uuid4()
    store.insert_quarantine(
        conn,
        run_id=run_id,
        source_name="s",
        rejected=[_rejected({"order_id": "ORD-1"}, digest="hash1")],
        quarantined_at=T0,
    )
    store.insert_quarantine(
        conn,
        run_id=run_id,
        source_name="s",
        rejected=[_rejected({"order_id": "ORD-2"}, digest="hash2")],
        quarantined_at=T0,
    )
    store.insert_quarantine(
        conn,
        run_id=uuid.uuid4(),
        source_name="s",
        rejected=[_rejected({"order_id": "ORD-1"}, digest="hash1")],
        quarantined_at=T0,
    )
    assert store.count_quarantine(conn) == 3


def test_quarantine_stores_parsable_json_and_breakdown(
    conn: duckdb.DuckDBPyConnection,
) -> None:
    run_id = uuid.uuid4()
    rejected = [
        _rejected({"order_id": "ORD-1", "amount": "-1"}, digest="h1"),
        _rejected({"order_id": "ORD-2", "amount": "-2"}, digest="h2"),
    ]
    store.insert_quarantine(
        conn, run_id=run_id, source_name="s", rejected=rejected, quarantined_at=T0
    )
    records = store.get_quarantine_records(conn, run_id)
    assert len(records) == 2
    assert records[0]["raw_payload"] == {"order_id": "ORD-1", "amount": "-1"}
    assert records[0]["field_errors"] == [
        {
            "field": "amount",
            "reason": "Input should be greater than 0",
            "type": "greater_than",
        }
    ]
    breakdown = store.get_quarantine_breakdown(conn, run_id)
    assert breakdown == [
        {"reason": "amount: Input should be greater than 0", "count": 2}
    ]


def test_record_drift_events_is_idempotent(conn: duckdb.DuckDBPyConnection) -> None:
    run_id = uuid.uuid4()
    events = [
        DriftEvent("currency", "missing_column", "string", ()),
        DriftEvent("amount", "type_mutation", "number", ("string",)),
    ]
    store.record_drift_events(
        conn, run_id=run_id, source_name="s", events=events, detected_at=T0
    )
    store.record_drift_events(
        conn, run_id=run_id, source_name="s", events=events, detected_at=T0
    )
    assert store.get_drift_events(conn, run_id) == [
        {
            "column": "amount",
            "drift_type": "type_mutation",
            "expected_type": "number",
            "observed_types": ["string"],
        },
        {
            "column": "currency",
            "drift_type": "missing_column",
            "expected_type": "string",
            "observed_types": [],
        },
    ]


def test_record_run_roundtrip_and_latest(conn: duckdb.DuckDBPyConnection) -> None:
    first = uuid.uuid4()
    second = uuid.uuid4()
    store.record_run(conn, _run_record(first, started_at=T0, finished_at=T1))
    store.record_run(
        conn,
        _run_record(
            second,
            source_name="orders_http",
            started_at=T1,
            finished_at=datetime(2026, 1, 10, 9, 6, tzinfo=UTC),
            requests_made=2,
            pages_read=2,
        ),
    )
    row = store.get_run(conn, first)
    assert row is not None
    assert row["source_name"] == "orders_csv"
    assert row["status"] == "completed"
    assert row["loaded_rows"] == 4
    assert row["requests_made"] == 0
    assert store.latest_run_id(conn) == second
    assert store.get_run(conn, uuid.uuid4()) is None


def test_record_run_replay_with_same_run_id_keeps_original(conn: duckdb.DuckDBPyConnection) -> None:
    run_id = uuid.uuid4()
    store.record_run(conn, _run_record(run_id))
    store.record_run(
        conn,
        _run_record(
            run_id,
            status="aborted_circuit_breaker",
            filtered_rows=99,
        ),
    )
    assert conn.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0] == 1
    row = store.get_run(conn, run_id)
    assert row is not None
    assert row["status"] == "completed"
    assert row["filtered_rows"] == 0


def test_transaction_rolls_back_on_error(conn: duckdb.DuckDBPyConnection) -> None:
    run_id = uuid.uuid4()
    with pytest.raises(RuntimeError, match="abort"):
        with store.transaction(conn):
            store.upsert_orders(conn, [_order("ORD-000001")])
            raise RuntimeError("abort")
    assert store.count_orders(conn) == 0
    # Connection remains usable after rollback.
    with store.transaction(conn):
        store.upsert_orders(conn, [_order("ORD-000001")])
    assert store.count_orders(conn) == 1
    assert store.get_run(conn, run_id) is None
