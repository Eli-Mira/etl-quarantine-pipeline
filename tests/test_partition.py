"""Pydantic boundary validation and valid/invalid partitioning."""

from __future__ import annotations

from decimal import Decimal

import pytest
from pydantic import ValidationError

from pipeline.models import Order, hash_record
from validate.partition import field_issues, partition_records, summarize_issues


def test_valid_record_is_coerced_to_domain_types() -> None:
    result = partition_records(
        [
            {
                "order_id": "  ORD-000123 ",
                "customer_id": "CUST-0007",
                "amount": "19.99",
                "currency": "USD",
                "status": "paid",
                "quantity": "3",
                "updated_at": "2026-01-10T09:00:00Z",
            }
        ]
    )
    assert result.invalid == ()
    order = result.valid[0]
    assert order.order_id == "ORD-000123"
    assert order.amount == Decimal("19.99")
    assert order.quantity == 3
    assert order.currency == "USD"
    assert order.updated_at.isoformat() == "2026-01-10T09:00:00+00:00"


@pytest.mark.parametrize(
    ("field", "value", "error_type"),
    [
        ("order_id", "ORD-1", "string_pattern_mismatch"),
        ("customer_id", "CUST-12", "string_pattern_mismatch"),
        ("amount", "0", "greater_than"),
        ("amount", "-5.00", "greater_than"),
        ("amount", "1000000.01", "less_than_equal"),
        ("amount", "12.345", "decimal_max_places"),
        ("amount", "not-a-number", "decimal_parsing"),
        ("currency", "JPY", "literal_error"),
        ("status", "refunded", "literal_error"),
        ("quantity", "0", "greater_than_equal"),
        ("quantity", "1001", "less_than_equal"),
        ("quantity", "1.5", "int_parsing"),
        ("quantity", "abc", "int_parsing"),
        ("updated_at", "2026-01-10T09:00:00", "timezone_aware"),
        ("updated_at", "yesterday", "datetime_from_date_parsing"),
    ],
)
def test_boundaries_and_bad_values_rejected(field: str, value: str, error_type: str) -> None:
    from tests.conftest import order_row

    row = order_row(1, **{field: value})
    result = partition_records([row])
    assert result.valid == ()
    assert len(result.invalid) == 1
    rejected = result.invalid[0]
    assert [issue.field for issue in rejected.errors] == [field]
    assert rejected.errors[0].type == error_type
    assert field in rejected.reason


def test_extra_fields_are_rejected() -> None:
    from tests.conftest import order_row

    result = partition_records([order_row(1, discount="10")])
    assert result.valid == ()
    assert result.invalid[0].errors[0].type == "extra_forbidden"
    assert result.invalid[0].errors[0].field == "discount"


def test_missing_field_is_rejected_with_field_name() -> None:
    from tests.conftest import order_row

    row = order_row(1)
    del row["currency"]
    result = partition_records([row])
    assert result.valid == ()
    assert result.invalid[0].errors[0].field == "currency"
    assert result.invalid[0].errors[0].type == "missing"


def test_boundary_values_are_accepted() -> None:
    from tests.conftest import order_row

    low = order_row(1, amount="0.01", quantity="1")
    high = order_row(2, amount="1000000.00", quantity="1000")
    result = partition_records([low, high])
    assert len(result.valid) == 2
    assert result.invalid == ()
    assert result.valid[1].amount == Decimal("1000000.00")


def test_partition_keeps_good_rows_when_others_are_bad() -> None:
    from tests.conftest import order_row

    result = partition_records(
        [order_row(1), order_row(2, amount="-1"), order_row(3), order_row(4, currency="JPY")]
    )
    assert [order.order_id for order in result.valid] == ["ORD-000001", "ORD-000003"]
    assert len(result.invalid) == 2


def test_summarize_truncates_many_issues() -> None:
    from tests.conftest import order_row

    bad = order_row(1, amount="-1", currency="JPY", status="x", quantity="0")
    with pytest.raises(ValidationError) as caught:
        Order.model_validate(bad)
    issues = field_issues(caught.value)
    assert len(issues) == 4
    summary = summarize_issues(issues)
    assert summary.endswith("+1 more")
    assert summary.count(";") == 3


def test_record_hash_is_order_independent_and_stable() -> None:
    a = {"order_id": "ORD-000001", "amount": "1.00"}
    b = {"amount": "1.00", "order_id": "ORD-000001"}
    assert hash_record(a) == hash_record(b)
    assert hash_record(a) != hash_record({"order_id": "ORD-000001", "amount": "2.00"})
    assert len(hash_record(a)) == 16
