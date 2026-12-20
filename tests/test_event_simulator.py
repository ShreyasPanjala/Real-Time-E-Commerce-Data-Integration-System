"""Unit tests for the realistic e-commerce event simulator."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from config.constants import (
    EVENT_ORDER_CANCELLED,
    EVENT_ORDER_CREATED,
    EVENT_PAYMENT_COMPLETED,
    EVENT_PAYMENT_FAILED,
    VALID_EVENT_TYPES,
)
from consumer.validator import validate_event
from producer.simulator import EcommerceEventSimulator


def test_simulator_generates_unique_valid_events() -> None:
    sim = EcommerceEventSimulator(seed=123, duplicate_rate=0.0, out_of_order_rate=0.0, invalid_rate=0.0)
    events = list(sim.generate(60))

    assert len(events) == 60
    event_ids = [e["event_id"] for e in events]
    assert len(event_ids) == len(set(event_ids)), "Every generated event must have a unique event_id"

    event_types_seen = set()
    for event in events:
        event_types_seen.add(event["event_type"])
        assert event["event_type"] in VALID_EVENT_TYPES
        validated = validate_event(event)
        assert validated.order_id == event["order_id"]

    assert EVENT_ORDER_CREATED in event_types_seen
    assert EVENT_PAYMENT_COMPLETED in event_types_seen


def test_order_created_amount_equals_line_items_sum() -> None:
    sim = EcommerceEventSimulator(seed=7)
    created_events = [e for e in sim.generate(40) if e["event_type"] == EVENT_ORDER_CREATED]
    assert created_events, "Expected at least one ORDER_CREATED event"

    for event in created_events:
        items = event["payload"]["items"]
        assert len(items) >= 1
        items_sum = sum(
            Decimal(str(item["unit_price"])) * int(item["quantity"])
            for item in items
        ).quantize(Decimal("0.01"))
        order_amount = Decimal(str(event["payload"]["amount"])).quantize(Decimal("0.01"))
        assert order_amount == items_sum


def test_simulator_seed_reproducibility() -> None:
    anchor = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)
    sim_a = EcommerceEventSimulator(seed=99, duplicate_rate=0.05, start_time=anchor)
    sim_b = EcommerceEventSimulator(seed=99, duplicate_rate=0.05, start_time=anchor)
    assert list(sim_a.generate(15)) == list(sim_b.generate(15))


@pytest.mark.parametrize(
    ("outcome", "expected_types"),
    [
        ("PAID", [EVENT_ORDER_CREATED, EVENT_PAYMENT_COMPLETED]),
        ("FAILED", [EVENT_ORDER_CREATED, EVENT_PAYMENT_FAILED]),
        ("FAILED_THEN_PAID", [EVENT_ORDER_CREATED, EVENT_PAYMENT_FAILED, EVENT_PAYMENT_COMPLETED]),
        ("CANCELLED", [EVENT_ORDER_CREATED, EVENT_ORDER_CANCELLED]),
    ],
)
def test_order_lifecycle_sequences(outcome: str, expected_types: list[str]) -> None:
    sim = EcommerceEventSimulator(seed=42)
    seq = sim.generate_order_lifecycle(outcome=outcome)
    assert [e["event_type"] for e in seq] == expected_types
    assert len({e["order_id"] for e in seq}) == 1


def test_simulator_fault_injection_flags() -> None:
    sim_dups = EcommerceEventSimulator(seed=1, duplicate_rate=1.0)
    first = sim_dups.next_event()
    second = sim_dups.next_event()
    assert second["event_id"] == first["event_id"]

    sim_bad = EcommerceEventSimulator(seed=2, invalid_rate=1.0)
    bad = sim_bad.next_event()
    with pytest.raises(ValueError):
        validate_event(bad)


def test_simulator_rejects_invalid_rates() -> None:
    with pytest.raises(ValueError):
        EcommerceEventSimulator(duplicate_rate=1.5)
    with pytest.raises(ValueError):
        EcommerceEventSimulator(out_of_order_rate=-0.1)
    with pytest.raises(ValueError):
        EcommerceEventSimulator(invalid_rate=2.0)
