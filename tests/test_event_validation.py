"""Unit tests for JSON deserialization and strict event schema validation."""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from config.constants import (
    EVENT_ORDER_CANCELLED,
    EVENT_ORDER_CREATED,
    EVENT_PAYMENT_COMPLETED,
    EVENT_PAYMENT_FAILED,
)
from consumer.validator import EventValidationError, validate_event


def _base_order_created() -> dict:
    return {
        "event_id": "EVT-1001",
        "order_id": "ORD-1001",
        "customer_id": "CUST-001",
        "event_type": EVENT_ORDER_CREATED,
        "event_timestamp": "2026-12-20T10:00:00Z",
        "payload": {
            "order_status": "CREATED",
            "payment_status": "PENDING",
            "amount": 5000.00,
            "items": [
                {
                    "product_id": "PRD-1",
                    "product_name": "Headphones",
                    "quantity": 2,
                    "unit_price": 2500.00,
                }
            ],
        },
    }


def test_validate_order_created_from_bytes() -> None:
    raw = json.dumps(_base_order_created()).encode("utf-8")
    evt = validate_event(raw)
    assert evt.event_id == "EVT-1001"
    assert evt.order_id == "ORD-1001"
    assert evt.customer_id == "CUST-001"
    assert evt.amount == Decimal("5000.00")
    assert len(evt.items) == 1
    assert evt.items[0].quantity == 2


@pytest.mark.parametrize(
    "event_type",
    [EVENT_PAYMENT_COMPLETED, EVENT_PAYMENT_FAILED, EVENT_ORDER_CANCELLED],
)
def test_validate_lifecycle_update_events(event_type: str) -> None:
    evt = validate_event(
        {
            "event_id": f"EVT-{event_type}",
            "order_id": "ORD-1001",
            "event_type": event_type,
            "event_timestamp": "2026-12-20T10:05:00+00:00",
            "payload": {"reason": "test"},
        }
    )
    assert evt.event_type == event_type
    assert evt.event_timestamp.tzinfo is not None


def test_reject_malformed_json() -> None:
    with pytest.raises(EventValidationError, match="Malformed JSON"):
        validate_event(b"{not valid json")


def test_reject_non_object_json() -> None:
    with pytest.raises(EventValidationError, match="root must be an object"):
        validate_event(json.dumps([1, 2, 3]))


def test_reject_missing_required_fields() -> None:
    bad = _base_order_created()
    del bad["order_id"]
    with pytest.raises(EventValidationError, match="order_id"):
        validate_event(bad)


def test_reject_invalid_event_type() -> None:
    bad = _base_order_created()
    bad["event_type"] = "ORDER_SHIPPED_TO_MARS"
    with pytest.raises(EventValidationError, match="Unsupported event_type"):
        validate_event(bad)


def test_reject_invalid_timestamp() -> None:
    bad = _base_order_created()
    bad["event_timestamp"] = "yesterday-ish"
    with pytest.raises(EventValidationError, match="event_timestamp"):
        validate_event(bad)


def test_reject_empty_items_list() -> None:
    bad = _base_order_created()
    bad["payload"]["items"] = []
    with pytest.raises(EventValidationError, match="non-empty 'items'"):
        validate_event(bad)


def test_reject_negative_quantity() -> None:
    bad = _base_order_created()
    bad["payload"]["items"][0]["quantity"] = -2
    with pytest.raises(EventValidationError, match="positive integer"):
        validate_event(bad)


def test_reject_amount_mismatch() -> None:
    bad = _base_order_created()
    bad["payload"]["amount"] = 9999.00
    with pytest.raises(EventValidationError, match="does not match"):
        validate_event(bad)


def test_reject_boolean_amount() -> None:
    bad = _base_order_created()
    bad["payload"]["amount"] = True
    with pytest.raises(EventValidationError, match="Invalid numeric"):
        validate_event(bad)


def test_reject_missing_customer_id_on_order_created() -> None:
    bad = _base_order_created()
    del bad["customer_id"]
    with pytest.raises(EventValidationError, match="customer_id"):
        validate_event(bad)
