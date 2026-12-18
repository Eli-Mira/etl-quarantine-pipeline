"""Run summaries: assemble from storage, render Markdown, and write artifacts."""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from load import store


def _iso(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def build_report(conn: duckdb.DuckDBPyConnection, run_id: uuid.UUID) -> dict[str, Any]:
    """Rebuild the same summary shape as a live run, sourced from DuckDB."""
    row = store.get_run(conn, run_id)
    if row is None:
        raise LookupError(f"no run found for run_id {run_id}")
    rows_read = int(row["rows_read"])
    quarantined = int(row["quarantined_rows"])
    summary: dict[str, Any] = {
        "run_id": str(row["run_id"]),
        "source": row["source_name"],
        "status": row["status"],
        "exit_code": status_exit_code(row["status"]),
        "rows_read": rows_read,
        "pages_read": int(row["pages_read"]),
        "requests_made": int(row["requests_made"]),
        "filtered_rows": int(row["filtered_rows"]),
        "valid_rows": int(row["valid_rows"]),
        "loaded_rows": int(row["loaded_rows"]),
        "quarantined_rows": quarantined,
        "quarantine_rate": round(quarantined / rows_read, 6) if rows_read else 0.0,
        "drift_detected": bool(row["drift_detected"]),
        "drift_events": store.get_drift_events(conn, run_id),
        "quarantine_breakdown": store.get_quarantine_breakdown(conn, run_id),
        "checkpoint_before": _iso(row["checkpoint_before"]),
        "checkpoint_after": _iso(row["checkpoint_after"]),
        "watermark_clamped": bool(row["watermark_clamped"]),
        "started_at": _iso(row["started_at"]),
        "finished_at": _iso(row["finished_at"]),
        "duration_ms": int(row["duration_ms"]),
        "error_message": row["error_message"],
    }
    return summary


def status_exit_code(status: str) -> int:
    return {
        "completed": 0,
        "failed_extraction": 1,
        "aborted_circuit_breaker": 2,
        "aborted_schema_drift": 3,
    }.get(status, 1)


def render_markdown(summary: dict[str, Any]) -> str:
    lines: list[str] = [
        "# ETL Run Report",
        "",
        f"- **Run ID:** `{summary['run_id']}`",
        f"- **Source:** `{summary['source']}`",
        f"- **Status:** `{summary['status']}` (exit code {summary['exit_code']})",
        f"- **Started:** {summary['started_at']}",
        f"- **Duration:** {summary['duration_ms']} ms",
        "",
        "## Row accounting",
        "",
        "| Metric | Value |",
        "| --- | ---: |",
        f"| Rows read | {summary['rows_read']} |",
        f"| Valid rows | {summary['valid_rows']} |",
        f"| Loaded rows | {summary['loaded_rows']} |",
        f"| Quarantined rows | {summary['quarantined_rows']} |",
        f"| Quarantine rate | {summary['quarantine_rate']:.2%} |",
    ]
    if "pages_read" in summary:
        lines.append(f"| Pages read | {summary['pages_read']} |")
        lines.append(f"| Requests made | {summary['requests_made']} |")
        lines.append(f"| Rows filtered by watermark | {summary['filtered_rows']} |")
    lines += [
        "",
        "## Checkpoint",
        "",
        f"- Before: `{summary['checkpoint_before'] or '(none)'}`",
        f"- After: `{summary['checkpoint_after'] or '(none)'}`",
        "",
    ]
    if summary.get("watermark_clamped"):
        lines.insert(
            -1,
            "- Clamped to now + allowed clock skew: a far-future `updated_at` "
            "was ignored for the checkpoint",
        )
    if summary["error_message"]:
        lines += ["## Error", "", f"`{summary['error_message']}`", ""]
    if summary["drift_events"]:
        lines += [
            "## Schema drift detected",
            "",
            "| Column | Drift | Expected | Observed |",
            "| --- | --- | --- | --- |",
        ]
        for event in summary["drift_events"]:
            observed = ", ".join(event["observed_types"]) or "(absent)"
            lines.append(
                f"| `{event['column']}` | {event['drift_type']} | "
                f"{event['expected_type']} | {observed} |"
            )
        lines.append("")
    if summary["quarantine_breakdown"]:
        lines += [
            "## Quarantine breakdown",
            "",
            "| Rejection reason | Rows |",
            "| --- | ---: |",
        ]
        for entry in summary["quarantine_breakdown"]:
            reason = str(entry["reason"]).replace("|", "\\|")
            lines.append(f"| {reason} | {entry['count']} |")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def write_artifacts(summary: dict[str, Any], artifact_dir: Path) -> tuple[Path, Path]:
    artifact_dir.mkdir(parents=True, exist_ok=True)
    json_path = artifact_dir / f"{summary['run_id']}.json"
    md_path = artifact_dir / f"{summary['run_id']}.md"
    json_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(summary), encoding="utf-8")
    return json_path, md_path
