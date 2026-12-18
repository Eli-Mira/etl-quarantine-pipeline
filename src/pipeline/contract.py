"""Versioned schema contract and drift detection over raw batches."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

TYPE_NAMES = frozenset({"string", "integer", "number", "boolean", "timestamp"})
_INT_RE = re.compile(r"^[+-]?\d+$")
_DECIMAL_RE = re.compile(r"^[+-]?(?:\d+\.\d*|\.\d+|\d+)$")


class ContractError(ValueError):
    """Raised when a contract file is missing or malformed."""


@dataclass(frozen=True, slots=True)
class ColumnContract:
    name: str
    type: str


@dataclass(frozen=True, slots=True)
class SchemaContract:
    version: int
    table: str
    columns: tuple[ColumnContract, ...]

    @classmethod
    def load(cls, path: Path) -> SchemaContract:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ContractError(f"contract not found: {path}") from exc
        except json.JSONDecodeError as exc:
            raise ContractError(f"contract is not valid JSON: {path}") from exc
        return cls.from_dict(raw, origin=str(path))

    @classmethod
    def from_dict(cls, raw: Any, origin: str = "<memory>") -> SchemaContract:
        if not isinstance(raw, Mapping):
            raise ContractError(f"{origin}: contract must be a JSON object")
        version = raw.get("version")
        table = raw.get("table")
        required = raw.get("required_columns")
        if not isinstance(version, int) or isinstance(version, bool) or version < 1:
            raise ContractError(f"{origin}: version must be a positive integer")
        if not isinstance(table, str) or not table:
            raise ContractError(f"{origin}: table must be a non-empty string")
        if not isinstance(required, Mapping) or not required:
            raise ContractError(f"{origin}: required_columns must be a non-empty object")
        columns: list[ColumnContract] = []
        for name, declared in required.items():
            if not isinstance(name, str) or not name:
                raise ContractError(f"{origin}: column names must be non-empty strings")
            if declared not in TYPE_NAMES:
                raise ContractError(
                    f"{origin}: column {name!r} has unknown type {declared!r}; "
                    f"expected one of {sorted(TYPE_NAMES)}"
                )
            columns.append(ColumnContract(name=name, type=declared))
        return cls(version=version, table=table, columns=tuple(columns))


@dataclass(frozen=True, slots=True)
class DriftEvent:
    column: str
    drift_type: str
    expected_type: str
    observed_types: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "column": self.column,
            "drift_type": self.drift_type,
            "expected_type": self.expected_type,
            "observed_types": list(self.observed_types),
        }


_COMPATIBLE: dict[str, frozenset[str]] = {
    "string": frozenset({"string"}),
    "integer": frozenset({"integer"}),
    "number": frozenset({"integer", "number"}),
    "boolean": frozenset({"boolean"}),
    "timestamp": frozenset({"timestamp"}),
}


def infer_type(value: Any, expected_type: str | None = None) -> str:
    """Infer a contract type from a raw value. Strings are parsed conservatively.

    When the contract expects ``string``, a string value is never reclassified as a
    number/boolean/timestamp: numeric-looking ids such as ``"123456"`` stay strings.
    """
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, (float, Decimal)):
        return "number"
    if isinstance(value, datetime):
        return "timestamp"
    if not isinstance(value, str):
        return "string"
    text = value.strip()
    if expected_type == "string":
        return "string"
    if _INT_RE.match(text):
        return "integer"
    if _DECIMAL_RE.match(text):
        return "number"
    try:
        Decimal(text)
    except InvalidOperation:
        pass
    else:
        return "number"
    if text.lower() in {"true", "false"}:
        return "boolean"
    if _looks_like_timestamp(text):
        return "timestamp"
    return "string"


def _looks_like_timestamp(text: str) -> bool:
    if len(text) < 10 or "T" not in text and " " not in text:
        return False
    try:
        datetime.fromisoformat(text)
    except ValueError:
        return False
    return True


def detect_drift(
    contract: SchemaContract, records: Sequence[Mapping[str, Any]]
) -> tuple[DriftEvent, ...]:
    """Compare a raw batch against the contract before any row is validated.

    A column is missing when no record carries it. A type mutation is declared
    only when the dominant observed type is incompatible with the contract, so
    an isolated bad cell stays a row-level rejection rather than halting the run.
    """
    if not records:
        return ()
    present: set[str] = set()
    for record in records:
        present.update(record.keys())
    events: list[DriftEvent] = []
    for column in contract.columns:
        if column.name not in present:
            events.append(DriftEvent(column.name, "missing_column", column.type, ()))
            continue
        observed = [
            infer_type(record[column.name], column.type)
            for record in records
            if column.name in record and record[column.name] is not None
        ]
        if not observed:
            continue
        counts = Counter(observed)
        dominant, _ = counts.most_common(1)[0]
        if dominant not in _COMPATIBLE[column.type]:
            events.append(
                DriftEvent(
                    column=column.name,
                    drift_type="type_mutation",
                    expected_type=column.type,
                    observed_types=tuple(sorted(counts)),
                )
            )
    return tuple(events)
