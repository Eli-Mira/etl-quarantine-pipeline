"""Schema contract loading, type inference, and drift detection."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from pipeline.contract import (
    ContractError,
    SchemaContract,
    detect_drift,
    infer_type,
)
from tests.conftest import CONTRACT_PATH


def test_loads_shipped_contract() -> None:
    contract = SchemaContract.load(CONTRACT_PATH)
    assert contract.version == 1
    assert contract.table == "orders"
    names = [column.name for column in contract.columns]
    assert names == [
        "order_id",
        "customer_id",
        "amount",
        "currency",
        "status",
        "quantity",
        "updated_at",
    ]
    assert contract.columns[2].type == "number"


def test_missing_contract_file(tmp_path: Path) -> None:
    with pytest.raises(ContractError, match="contract not found"):
        SchemaContract.load(tmp_path / "nope.json")


def test_invalid_json_contract(tmp_path: Path) -> None:
    path = tmp_path / "c.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(ContractError, match="not valid JSON"):
        SchemaContract.load(path)


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        ([], "must be a JSON object"),
        ({"version": 0, "table": "t", "required_columns": {"a": "string"}}, "positive integer"),
        ({"version": True, "table": "t", "required_columns": {"a": "string"}}, "positive integer"),
        ({"version": 1, "table": "", "required_columns": {"a": "string"}}, "non-empty string"),
        ({"version": 1, "table": "t", "required_columns": {}}, "non-empty object"),
        ({"version": 1, "table": "t", "required_columns": {"a": "blob"}}, "unknown type"),
    ],
)
def test_malformed_contracts_rejected(payload: object, match: str) -> None:
    with pytest.raises(ContractError, match=match):
        SchemaContract.from_dict(payload)


def test_contract_roundtrip_from_dict() -> None:
    raw = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    contract = SchemaContract.from_dict(raw)
    assert contract.version == 1


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "null"),
        (True, "boolean"),
        (7, "integer"),
        (1.5, "number"),
        (Decimal("1.5"), "number"),
        ("42", "integer"),
        ("-7", "integer"),
        ("1.5", "number"),
        ("19.99", "number"),
        ("true", "boolean"),
        ("FALSE", "boolean"),
        ("2026-01-10T09:00:00Z", "timestamp"),
        ("2026-01-10 09:00:00", "timestamp"),
        ("ORD-000001", "string"),
        ("", "string"),
        (["x"], "string"),
    ],
)
def test_infer_type(value: object, expected: str) -> None:
    assert infer_type(value) == expected


def test_numeric_looking_string_ids_are_not_drift() -> None:
    contract = SchemaContract.from_dict(
        {"version": 1, "table": "t", "required_columns": {"id": "string"}}
    )
    events = detect_drift(contract, [{"id": "123456"}, {"id": "789012"}])
    assert events == ()
    assert infer_type("123456", "string") == "string"
    # Without a contract hint the conservative inference is unchanged.
    assert infer_type("123456") == "integer"


def test_drift_missing_column() -> None:
    contract = SchemaContract.from_dict(
        {"version": 1, "table": "t", "required_columns": {"a": "string", "b": "integer"}}
    )
    events = detect_drift(contract, [{"a": "x"}, {"a": "y"}])
    assert [event.to_dict() for event in events] == [
        {
            "column": "b",
            "drift_type": "missing_column",
            "expected_type": "integer",
            "observed_types": [],
        }
    ]


def test_drift_type_mutation_uses_dominant_type() -> None:
    contract = SchemaContract.from_dict(
        {"version": 1, "table": "t", "required_columns": {"a": "integer"}}
    )
    events = detect_drift(contract, [{"a": "abc"}, {"a": "def"}, {"a": "ghi"}])
    assert [event.to_dict() for event in events] == [
        {
            "column": "a",
            "drift_type": "type_mutation",
            "expected_type": "integer",
            "observed_types": ["string"],
        }
    ]


def test_isolated_bad_cell_is_not_drift() -> None:
    """One corrupted cell must stay a row-level rejection, not halt the batch."""
    contract = SchemaContract.from_dict(
        {"version": 1, "table": "t", "required_columns": {"a": "integer"}}
    )
    events = detect_drift(contract, [{"a": "1"}, {"a": "2"}, {"a": "oops"}])
    assert events == ()


def test_number_accepts_integer_strings_but_integer_rejects_floats() -> None:
    contract = SchemaContract.from_dict(
        {
            "version": 1,
            "table": "t",
            "required_columns": {"n": "number", "i": "integer"},
        }
    )
    ok = detect_drift(contract, [{"n": "1", "i": "2"}, {"n": "1.5", "i": "3"}])
    assert ok == ()
    bad = detect_drift(contract, [{"n": "1.5", "i": "2.5"}, {"n": "2.5", "i": "3.5"}])
    assert [(event.column, event.drift_type) for event in bad] == [("i", "type_mutation")]


def test_empty_batch_has_no_drift() -> None:
    contract = SchemaContract.from_dict(
        {"version": 1, "table": "t", "required_columns": {"a": "string"}}
    )
    assert detect_drift(contract, []) == ()


def test_null_only_column_is_not_drift() -> None:
    contract = SchemaContract.from_dict(
        {"version": 1, "table": "t", "required_columns": {"a": "integer"}}
    )
    assert detect_drift(contract, [{"a": None}, {"a": None}]) == ()
