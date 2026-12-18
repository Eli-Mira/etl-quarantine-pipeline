"""Row-level validation: split a batch into valid orders and rejected records."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError

from pipeline.models import FieldIssue, Order, RejectedRecord, hash_record

MAX_REASON_PARTS = 3


@dataclass(frozen=True, slots=True)
class PartitionResult:
    valid: tuple[Order, ...]
    invalid: tuple[RejectedRecord, ...]


def field_issues(exc: ValidationError) -> tuple[FieldIssue, ...]:
    issues: list[FieldIssue] = []
    for error in exc.errors():
        location = ".".join(str(part) for part in error["loc"]) or "__root__"
        issues.append(FieldIssue(field=location, reason=error["msg"], type=error["type"]))
    return tuple(issues)


def summarize_issues(issues: tuple[FieldIssue, ...]) -> str:
    parts = [f"{issue.field}: {issue.reason}" for issue in issues[:MAX_REASON_PARTS]]
    remaining = len(issues) - MAX_REASON_PARTS
    if remaining > 0:
        parts.append(f"+{remaining} more")
    return "; ".join(parts) or "validation failed"


def partition_records(records: Iterable[Mapping[str, Any]]) -> PartitionResult:
    """Validate each record independently. One bad row never aborts the batch."""
    valid: list[Order] = []
    invalid: list[RejectedRecord] = []
    for raw in records:
        data = dict(raw)
        try:
            valid.append(Order.model_validate(data))
        except ValidationError as exc:
            issues = field_issues(exc)
            invalid.append(
                RejectedRecord(
                    raw=data,
                    reason=summarize_issues(issues),
                    errors=issues,
                    record_hash=hash_record(data),
                )
            )
    return PartitionResult(valid=tuple(valid), invalid=tuple(invalid))
