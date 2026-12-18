"""Pipeline orchestration: extract, drift check, validate, quarantine/load, checkpoint."""

from __future__ import annotations

import sys
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import duckdb

from extract.base import ExtractResult, Source
from extract.retry import ExtractionError, apply_lookback
from load import store
from pipeline.config import Settings
from pipeline.contract import DriftEvent, SchemaContract, detect_drift
from pipeline.models import Order, RejectedRecord, utc_now
from validate.partition import partition_records

EXIT_OK = 0
EXIT_EXTRACTION_FAILED = 1
EXIT_CIRCUIT_BREAKER = 2
EXIT_SCHEMA_DRIFT = 3

STATUS_COMPLETED = "completed"
STATUS_BREAKER = "aborted_circuit_breaker"
STATUS_DRIFT = "aborted_schema_drift"
STATUS_FAILED = "failed_extraction"

MAX_WATERMARK_SKEW_SECONDS = 300


@dataclass(frozen=True, slots=True)
class RunOutcome:
    summary: dict[str, Any]
    exit_code: int


def _later(left: datetime | None, right: datetime | None) -> datetime | None:
    if left is None:
        return right
    if right is None:
        return left
    return max(left, right)


def _fetch_watermark(
    checkpoint: datetime | None,
    *,
    lookback_seconds: float,
    replay_before: datetime | None,
) -> datetime | None:
    """Watermark sent to the source: checkpoint minus lookback, or an explicit rewind."""
    watermark = apply_lookback(checkpoint, lookback_seconds)
    if replay_before is not None and (watermark is None or replay_before < watermark):
        watermark = replay_before
    return watermark


def _advance_watermark(
    checkpoint_before: datetime | None,
    batch_max: datetime | None,
    ceiling: datetime,
) -> tuple[datetime | None, bool]:
    """Next checkpoint, clamped to ``ceiling`` so a far-future row cannot poison it.

    Never moves the checkpoint backwards: if it is already past the ceiling it is
    kept as-is and no clamp is recorded.
    """
    candidate = _later(checkpoint_before, batch_max)
    if candidate is None or candidate <= ceiling:
        return candidate, False
    clamped = _later(checkpoint_before, ceiling)
    return clamped, clamped != candidate


def _build_summary(
    *,
    run_id: uuid.UUID,
    source_name: str,
    status: str,
    exit_code: int,
    rows_read: int,
    valid_rows: int,
    loaded_rows: int,
    quarantined_rows: int,
    drift_detected: bool,
    drift_events: list[dict[str, Any]],
    quarantine_breakdown: list[dict[str, Any]],
    checkpoint_before: datetime | None,
    checkpoint_after: datetime | None,
    watermark_clamped: bool,
    started_at: datetime,
    finished_at: datetime,
    duration_ms: int,
    error_message: str | None,
    extract_meta: dict[str, Any],
) -> dict[str, Any]:
    rate = (quarantined_rows / rows_read) if rows_read else 0.0
    return {
        "run_id": str(run_id),
        "source": source_name,
        "status": status,
        "exit_code": exit_code,
        "rows_read": rows_read,
        "pages_read": int(extract_meta["pages"]),
        "requests_made": int(extract_meta["requests"]),
        "filtered_rows": int(extract_meta["filtered_rows"]),
        "valid_rows": valid_rows,
        "loaded_rows": loaded_rows,
        "quarantined_rows": quarantined_rows,
        "quarantine_rate": round(rate, 6),
        "drift_detected": drift_detected,
        "drift_events": drift_events,
        "quarantine_breakdown": quarantine_breakdown,
        "checkpoint_before": checkpoint_before.isoformat() if checkpoint_before else None,
        "checkpoint_after": checkpoint_after.isoformat() if checkpoint_after else None,
        "watermark_clamped": watermark_clamped,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_ms": duration_ms,
        "error_message": error_message,
    }


def run_pipeline(
    source: Source,
    *,
    source_name: str,
    conn: duckdb.DuckDBPyConnection,
    settings: Settings,
    contract: SchemaContract,
    run_id: uuid.UUID | None = None,
    clock: Callable[[], datetime] = utc_now,
    lookback_seconds: float = 0.0,
    replay_before: datetime | None = None,
) -> RunOutcome:
    """Execute one incremental run and persist run evidence, checkpoint, and artifacts."""
    from pipeline.report import write_artifacts

    resolved_run_id = run_id or uuid.uuid4()
    started_at = clock()
    checkpoint = store.get_checkpoint(conn, source_name)
    checkpoint_before = checkpoint.last_watermark if checkpoint else None
    fetch_watermark = _fetch_watermark(
        checkpoint_before, lookback_seconds=lookback_seconds, replay_before=replay_before
    )
    extract_meta: dict[str, Any] = {"pages": 0, "requests": 0, "filtered_rows": 0}
    drift_events: list[dict[str, Any]] = []
    rows_read = valid_rows = loaded_rows = quarantined_rows = 0
    drift_detected = False
    checkpoint_after = checkpoint_before
    watermark_clamped = False
    error_message: str | None = None
    extract: ExtractResult | None = None

    try:
        extract = source.fetch(fetch_watermark)
        extract_meta = {
            "pages": extract.pages,
            "requests": extract.requests,
            "filtered_rows": extract.filtered_rows,
        }
        if extract.boundary_rows:
            print(
                f"warning: {extract.boundary_rows} row(s) at the watermark boundary were "
                "filtered; increase --lookback to re-read them",
                file=sys.stderr,
            )
    except ExtractionError as exc:
        error_message = str(exc)

    if extract is None:
        status = STATUS_FAILED
        exit_code = EXIT_EXTRACTION_FAILED
        finished_at = clock()
        _persist(
            conn,
            run_id=resolved_run_id,
            source_name=source_name,
            status=status,
            rows_read=0,
            valid_rows=0,
            loaded_rows=0,
            quarantined_rows=0,
            drift_detected=False,
            checkpoint_before=checkpoint_before,
            checkpoint_after=checkpoint_before,
            started_at=started_at,
            finished_at=finished_at,
            error_message=error_message,
            drift_events=(),
            rejected=(),
            advance_checkpoint=False,
            watermark=None,
            extract_meta=extract_meta,
        )
    else:
        records = extract.records
        rows_read = len(records)
        drift = detect_drift(contract, records)
        drift_events = (
            [event.to_dict() for event in sorted(drift, key=lambda e: (e.column, e.drift_type))]
            if drift
            else []
        )
        if drift:
            drift_detected = True
            status = STATUS_DRIFT
            exit_code = EXIT_SCHEMA_DRIFT
            finished_at = clock()
            _persist(
                conn,
                run_id=resolved_run_id,
                source_name=source_name,
                status=status,
                rows_read=rows_read,
                valid_rows=0,
                loaded_rows=0,
                quarantined_rows=0,
                drift_detected=True,
                checkpoint_before=checkpoint_before,
                checkpoint_after=checkpoint_before,
                started_at=started_at,
                finished_at=finished_at,
                error_message=None,
                drift_events=drift,
                rejected=(),
                advance_checkpoint=False,
                watermark=None,
                extract_meta=extract_meta,
            )
        else:
            partition = partition_records(records)
            valid_rows = len(partition.valid)
            quarantined_rows = len(partition.invalid)
            rate = quarantined_rows / rows_read if rows_read else 0.0
            finished_at = clock()
            if rows_read > 0 and rate > settings.quarantine_threshold:
                status = STATUS_BREAKER
                exit_code = EXIT_CIRCUIT_BREAKER
                checkpoint_after, watermark_clamped = _advance_watermark(
                    checkpoint_before,
                    extract.max_watermark,
                    finished_at + timedelta(seconds=MAX_WATERMARK_SKEW_SECONDS),
                )
                error_message = (
                    f"quarantine rate {rate:.2%} exceeded threshold "
                    f"{settings.quarantine_threshold:.2%}"
                )
                _persist(
                    conn,
                    run_id=resolved_run_id,
                    source_name=source_name,
                    status=status,
                    rows_read=rows_read,
                    valid_rows=valid_rows,
                    loaded_rows=0,
                    quarantined_rows=quarantined_rows,
                    drift_detected=False,
                    checkpoint_before=checkpoint_before,
                    checkpoint_after=checkpoint_after,
                    started_at=started_at,
                    finished_at=finished_at,
                    error_message=error_message,
                    drift_events=(),
                    rejected=partition.invalid,
                    advance_checkpoint=True,
                    watermark=checkpoint_after,
                    extract_meta=extract_meta,
                    watermark_clamped=watermark_clamped,
                )
            else:
                status = STATUS_COMPLETED
                exit_code = EXIT_OK
                loaded_rows = len({order.order_id for order in partition.valid})
                checkpoint_after, watermark_clamped = _advance_watermark(
                    checkpoint_before,
                    extract.max_watermark,
                    finished_at + timedelta(seconds=MAX_WATERMARK_SKEW_SECONDS),
                )
                _persist(
                    conn,
                    run_id=resolved_run_id,
                    source_name=source_name,
                    status=status,
                    rows_read=rows_read,
                    valid_rows=valid_rows,
                    loaded_rows=valid_rows,
                    quarantined_rows=quarantined_rows,
                    drift_detected=False,
                    checkpoint_before=checkpoint_before,
                    checkpoint_after=checkpoint_after,
                    started_at=started_at,
                    finished_at=finished_at,
                    error_message=None,
                    drift_events=(),
                    rejected=partition.invalid,
                    advance_checkpoint=checkpoint_after is not None,
                    watermark=checkpoint_after,
                    extract_meta=extract_meta,
                    orders=partition.valid,
                    watermark_clamped=watermark_clamped,
                )

    summary = _build_summary(
        run_id=resolved_run_id,
        source_name=source_name,
        status=status,
        exit_code=exit_code,
        rows_read=rows_read,
        valid_rows=valid_rows,
        loaded_rows=loaded_rows,
        quarantined_rows=quarantined_rows,
        drift_detected=drift_detected,
        drift_events=drift_events,
        quarantine_breakdown=store.get_quarantine_breakdown(conn, resolved_run_id),
        checkpoint_before=checkpoint_before,
        checkpoint_after=checkpoint_after,
        watermark_clamped=watermark_clamped,
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=max(0, int((finished_at - started_at).total_seconds() * 1000)),
        error_message=error_message,
        extract_meta=extract_meta,
    )
    write_artifacts(summary, settings.artifact_dir)
    return RunOutcome(summary=summary, exit_code=exit_code)


def _persist(
    conn: duckdb.DuckDBPyConnection,
    *,
    run_id: uuid.UUID,
    source_name: str,
    status: str,
    rows_read: int,
    valid_rows: int,
    loaded_rows: int,
    quarantined_rows: int,
    drift_detected: bool,
    checkpoint_before: datetime | None,
    checkpoint_after: datetime | None,
    started_at: datetime,
    finished_at: datetime,
    error_message: str | None,
    drift_events: Sequence[DriftEvent],
    rejected: Sequence[RejectedRecord],
    advance_checkpoint: bool,
    watermark: datetime | None,
    extract_meta: dict[str, Any],
    orders: Sequence[Order] = (),
    watermark_clamped: bool = False,
) -> None:
    """Commit all writes for a run atomically in one transaction."""
    duration_ms = max(0, int((finished_at - started_at).total_seconds() * 1000))
    with store.transaction(conn):
        if orders:
            store.upsert_orders(conn, orders)
        if rejected:
            store.insert_quarantine(
                conn,
                run_id=run_id,
                source_name=source_name,
                rejected=rejected,
                quarantined_at=finished_at,
            )
        if drift_events:
            store.record_drift_events(
                conn,
                run_id=run_id,
                source_name=source_name,
                events=drift_events,
                detected_at=finished_at,
            )
        if advance_checkpoint:
            store.set_checkpoint(
                conn,
                source_name=source_name,
                watermark=watermark,
                run_id=run_id,
                updated_at=finished_at,
            )
        store.record_run(
            conn,
            store.RunRecord(
                run_id=run_id,
                source_name=source_name,
                status=status,
                rows_read=rows_read,
                pages_read=int(extract_meta["pages"]),
                requests_made=int(extract_meta["requests"]),
                filtered_rows=int(extract_meta["filtered_rows"]),
                valid_rows=valid_rows,
                loaded_rows=loaded_rows,
                quarantined_rows=quarantined_rows,
                drift_detected=drift_detected,
                checkpoint_before=checkpoint_before,
                checkpoint_after=checkpoint_after,
                started_at=started_at,
                finished_at=finished_at,
                duration_ms=duration_ms,
                error_message=error_message,
                watermark_clamped=watermark_clamped,
            ),
        )
