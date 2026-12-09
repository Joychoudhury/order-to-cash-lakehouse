"""Builds payment-provider (PSP) webhook events, schema v1."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal

EVENT_TYPES = ("payment.captured", "payment.failed", "refund.succeeded")


def to_minor(amount: Decimal) -> int:
    """Money as integer paise, never floats."""
    return int((amount * 100).to_integral_value())


def psp_event(
    event_type: str,
    psp_reference: str,
    order_id: int,
    amount: Decimal,
    currency: str = "INR",
    occurred_at: datetime | None = None,
) -> dict:
    if event_type not in EVENT_TYPES:
        raise ValueError(f"unknown event_type {event_type!r}")
    occurred_at = occurred_at or datetime.now(UTC)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "psp_reference": psp_reference,
        "order_id": order_id,
        "amount_minor": to_minor(amount),
        "currency": currency,
        "occurred_at": occurred_at.isoformat(),
    }
