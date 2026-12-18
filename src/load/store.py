"""DuckDB storage: schema, checkpoints, idempotent upserts, quarantine, and run records."""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from pipeline.contract import DriftEvent
from pipeline.models import Checkpoint, Order, RejectedRecord

_QUARANTINE_NAMESPACE = uuid.UUID("6f1d7a8e-2b4c-5d9e-8f00-112233445566")

SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS pipeline_checkpoints (
        source_name VARCHAR PRIMARY KEY,
        last_watermark TIMESTAMPTZ,
        last_run_id UUID,
        updated_at TIMESTAMPTZ NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS quarantine_records (
        id UUID PRIMARY KEY,
        run_id UUID NOT NULL,
        source_name VARCHAR NOT NULL,
        raw_payload JSON NOT NULL,
        rejection_reason VARCHAR NOT NULL,
        field_errors JSON NOT NULL,
        record_hash VARCHAR NOT NULL,
        quarantined_at TIMESTAMPTZ NOT NULL,
        UNIQUE (run_id, record_hash)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS orders (
        order_id VARCHAR PRIMARY KEY,
        customer_id VARCHAR NOT NULL,
        amount DECIMAL(12, 2) NOT NULL,
        currency VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        quantity INTEGER NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        run_id UUID PRIMARY KEY,
        source_name VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        rows_read INTEGER NOT NULL,
        pages_read INTEGER NOT NULL,
        requests_made INTEGER NOT NULL,
        filtered_rows INTEGER NOT NULL,
        valid_rows INTEGER NOT NULL,
        loaded_rows INTEGER NOT NULL,
        quarantined_rows INTEGER NOT NULL,
        drift_detected BOOLEAN NOT NULL,
        checkpoint_before TIMESTAMPTZ,
        checkpoint_after TIMESTAMPTZ,
        watermark_clamped BOOLEAN NOT NULL,
        started_at TIMESTAMPTZ NOT NULL,
        finished_at TIMESTAMPTZ NOT NULL,
        duration_ms INTEGER NOT NULL,
        error_message VARCHAR
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS schema_drift_events (
        run_id UUID NOT NULL,
        source_name VARCHAR NOT NULL,
        column_name VARCHAR NOT NULL,
        drift_type VARCHAR NOT NULL,
        expected_type VARCHAR NOT NULL,
        observed_types JSON NOT NULL,
        detected_at TIMESTAMPTZ NOT NULL,
        UNIQUE (run_id, column_name, drift_type)
    )
    """,
)


@dataclass(frozen=True, slots=True)
class RunRecord:
    run_id: uuid.UUID
    source_name: str
    status: str
    rows_read: int
    pages_read: int
    requests_made: int
    filtered_rows: int
    valid_rows: int
    loaded_rows: int
    quarantined_rows: int
    drift_detected: bool
    checkpoint_before: datetime | None
    checkpoint_after: datetime | None
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    error_message: str | None = None
    watermark_clamped: bool = False


def connect(db_path: Path) -> duckdb.DuckDBPyConnection:
    """Open (creating if needed) a DuckDB file with a UTC session and the pipeline schema."""
    if str(db_path) != ":memory:":
        db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    conn.execute("SET TimeZone='UTC'")
    init_schema(conn)
    return conn


def init_schema(conn: duckdb.DuckDBPyConnection) -> None:
    for statement in SCHEMA_STATEMENTS:
        conn.execute(statement)


@contextmanager
def transaction(conn: duckdb.DuckDBPyConnection) -> Iterator[None]:
    conn.execute("BEGIN TRANSACTION")
    try:
        yield
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def get_checkpoint(conn: duckdb.DuckDBPyConnection, source_name: str) -> Checkpoint | None:
    row = conn.execute(
        "SELECT last_watermark, last_run_id, updated_at FROM pipeline_checkpoints "
        "WHERE source_name = ?",
        [source_name],
    ).fetchone()
    if row is None:
        return None
    return Checkpoint(
        source_name=source_name,
        last_watermark=row[0],
        last_run_id=row[1],
        updated_at=row[2],
    )


def set_checkpoint(
    conn: duckdb.DuckDBPyConnection,
    *,
    source_name: str,
    watermark: datetime | None,
    run_id: uuid.UUID,
    updated_at: datetime,
) -> None:
    conn.execute(
        """
        INSERT INTO pipeline_checkpoints (source_name, last_watermark, last_run_id, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (source_name) DO UPDATE SET
            last_watermark = excluded.last_watermark,
            last_run_id = excluded.last_run_id,
            updated_at = excluded.updated_at
        """,
        [source_name, watermark, run_id, updated_at],
    )


def upsert_orders(conn: duckdb.DuckDBPyConnection, orders: Sequence[Order]) -> int:
    """Upsert orders by key, never regressing a newer stored row.

    Returns the number of distinct order keys persisted, which is what the
    ``orders`` table holds afterwards even when a batch repeats a key.
    """
    if not orders:
        return 0
    rows = [
        (
            order.order_id,
            order.customer_id,
            order.amount,
            order.currency,
            order.status,
            order.quantity,
            order.updated_at,
        )
        for order in orders
    ]
    conn.executemany(
        """
        INSERT INTO orders (order_id, customer_id, amount, currency, status, quantity, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (order_id) DO UPDATE SET
            customer_id = excluded.customer_id,
            amount = excluded.amount,
            currency = excluded.currency,
            status = excluded.status,
            quantity = excluded.quantity,
            updated_at = excluded.updated_at
        WHERE excluded.updated_at >= orders.updated_at
        """,
        rows,
    )
    return len({order.order_id for order in orders})


def quarantine_id(run_id: uuid.UUID, record_hash: str) -> uuid.UUID:
    return uuid.uuid5(_QUARANTINE_NAMESPACE, f"{run_id}:{record_hash}")


def insert_quarantine(
    conn: duckdb.DuckDBPyConnection,
    *,
    run_id: uuid.UUID,
    source_name: str,
    rejected: Sequence[RejectedRecord],
    quarantined_at: datetime,
) -> int:
    """Insert rejected rows and return how many were actually stored.

    A replay with the same run_id and payload inserts nothing, so the return
    value is the real inserted count, not the number of rows attempted.
    """
    if not rejected:
        return 0
    before = count_quarantine(conn, run_id)
    rows = [
        (
            quarantine_id(run_id, record.record_hash),
            run_id,
            source_name,
            json.dumps(record.raw, sort_keys=True, default=str),
            record.reason,
            json.dumps([issue.to_dict() for issue in record.errors]),
            record.record_hash,
            quarantined_at,
        )
        for record in rejected
    ]
    conn.executemany(
        """
        INSERT INTO quarantine_records
            (id, run_id, source_name, raw_payload, rejection_reason, field_errors,
             record_hash, quarantined_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, record_hash) DO NOTHING
        """,
        rows,
    )
    return count_quarantine(conn, run_id) - before


def record_drift_events(
    conn: duckdb.DuckDBPyConnection,
    *,
    run_id: uuid.UUID,
    source_name: str,
    events: Sequence[DriftEvent],
    detected_at: datetime,
) -> None:
    if not events:
        return
    rows = [
        (
            run_id,
            source_name,
            event.column,
            event.drift_type,
            event.expected_type,
            json.dumps(list(event.observed_types)),
            detected_at,
        )
        for event in events
    ]
    conn.executemany(
        """
        INSERT INTO schema_drift_events
            (run_id, source_name, column_name, drift_type, expected_type, observed_types,
             detected_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, column_name, drift_type) DO NOTHING
        """,
        rows,
    )


def record_run(conn: duckdb.DuckDBPyConnection, run: RunRecord) -> None:
    conn.execute(
        """
        INSERT INTO pipeline_runs
            (run_id, source_name, status, rows_read, pages_read, requests_made, filtered_rows,
             valid_rows, loaded_rows, quarantined_rows, drift_detected, checkpoint_before,
             checkpoint_after, watermark_clamped, started_at, finished_at, duration_ms,
             error_message)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id) DO NOTHING
        """,
        [
            run.run_id,
            run.source_name,
            run.status,
            run.rows_read,
            run.pages_read,
            run.requests_made,
            run.filtered_rows,
            run.valid_rows,
            run.loaded_rows,
            run.quarantined_rows,
            run.drift_detected,
            run.checkpoint_before,
            run.checkpoint_after,
            run.watermark_clamped,
            run.started_at,
            run.finished_at,
            run.duration_ms,
            run.error_message,
        ],
    )


def _fetch_one_dict(
    conn: duckdb.DuckDBPyConnection, sql: str, params: Sequence[Any]
) -> dict[str, Any] | None:
    cursor = conn.execute(sql, list(params))
    columns = [description[0] for description in cursor.description]
    row = cursor.fetchone()
    return dict(zip(columns, row, strict=True)) if row is not None else None


def get_run(conn: duckdb.DuckDBPyConnection, run_id: uuid.UUID) -> dict[str, Any] | None:
    return _fetch_one_dict(conn, "SELECT * FROM pipeline_runs WHERE run_id = ?", [run_id])


def latest_run_id(conn: duckdb.DuckDBPyConnection) -> uuid.UUID | None:
    row = conn.execute(
        "SELECT run_id FROM pipeline_runs ORDER BY started_at DESC, run_id DESC LIMIT 1"
    ).fetchone()
    return row[0] if row is not None else None


def get_drift_events(conn: duckdb.DuckDBPyConnection, run_id: uuid.UUID) -> list[dict[str, Any]]:
    cursor = conn.execute(
        """
        SELECT column_name, drift_type, expected_type, observed_types
        FROM schema_drift_events WHERE run_id = ?
        ORDER BY column_name, drift_type
        """,
        [run_id],
    )
    return [
        {
            "column": column,
            "drift_type": drift_type,
            "expected_type": expected_type,
            "observed_types": json.loads(observed_types),
        }
        for column, drift_type, expected_type, observed_types in cursor.fetchall()
    ]


def get_quarantine_breakdown(
    conn: duckdb.DuckDBPyConnection, run_id: uuid.UUID
) -> list[dict[str, Any]]:
    cursor = conn.execute(
        """
        SELECT rejection_reason, COUNT(*) AS rejected
        FROM quarantine_records WHERE run_id = ?
        GROUP BY rejection_reason
        ORDER BY rejected DESC, rejection_reason
        """,
        [run_id],
    )
    return [{"reason": reason, "count": count} for reason, count in cursor.fetchall()]


def get_quarantine_records(
    conn: duckdb.DuckDBPyConnection, run_id: uuid.UUID
) -> list[dict[str, Any]]:
    cursor = conn.execute(
        """
        SELECT raw_payload, rejection_reason, field_errors
        FROM quarantine_records WHERE run_id = ?
        ORDER BY record_hash
        """,
        [run_id],
    )
    return [
        {
            "raw_payload": json.loads(raw),
            "rejection_reason": reason,
            "field_errors": json.loads(errors),
        }
        for raw, reason, errors in cursor.fetchall()
    ]


def count_orders(conn: duckdb.DuckDBPyConnection) -> int:
    return conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]


def count_quarantine(conn: duckdb.DuckDBPyConnection, run_id: uuid.UUID | None = None) -> int:
    if run_id is None:
        return conn.execute("SELECT COUNT(*) FROM quarantine_records").fetchone()[0]
    return conn.execute(
        "SELECT COUNT(*) FROM quarantine_records WHERE run_id = ?", [run_id]
    ).fetchone()[0]
