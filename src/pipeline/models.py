"""Domain contracts and the value objects shared across the pipeline."""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints

Currency = Literal["USD", "EUR", "GBP"]
OrderStatus = Literal["placed", "paid", "shipped", "cancelled"]

MAX_AMOUNT = Decimal("1000000")
MIN_QUANTITY = 1
MAX_QUANTITY = 1000


class Order(BaseModel):
    """Validated order row. Extra fields are rejected, timestamps must carry a timezone."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    order_id: Annotated[str, StringConstraints(pattern=r"^ORD-\d{6}$")]
    customer_id: Annotated[str, StringConstraints(pattern=r"^CUST-\d{4}$")]
    amount: Annotated[Decimal, Field(gt=0, le=MAX_AMOUNT, max_digits=12, decimal_places=2)]
    currency: Currency
    status: OrderStatus
    quantity: Annotated[int, Field(ge=MIN_QUANTITY, le=MAX_QUANTITY)]
    updated_at: AwareDatetime


@dataclass(frozen=True, slots=True)
class FieldIssue:
    field: str
    reason: str
    type: str

    def to_dict(self) -> dict[str, str]:
        return {"field": self.field, "reason": self.reason, "type": self.type}


@dataclass(frozen=True, slots=True)
class RejectedRecord:
    raw: dict[str, Any]
    reason: str
    errors: tuple[FieldIssue, ...]
    record_hash: str


@dataclass(frozen=True, slots=True)
class Checkpoint:
    source_name: str
    last_watermark: datetime | None
    last_run_id: uuid.UUID | None
    updated_at: datetime


def hash_record(raw: dict[str, Any]) -> str:
    """Stable content hash for a raw payload, independent of key order and whitespace."""
    canonical = json.dumps(raw, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def utc_now() -> datetime:
    return datetime.now(UTC)
