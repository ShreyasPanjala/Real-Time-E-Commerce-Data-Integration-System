"""Stateful e-commerce event simulator generating realistic order lifecycles."""

from __future__ import annotations

import copy
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Iterator

from config.constants import (
    EVENT_ORDER_CANCELLED,
    EVENT_ORDER_CREATED,
    EVENT_PAYMENT_COMPLETED,
    EVENT_PAYMENT_FAILED,
    ORDER_STATUS_CANCELLED,
    ORDER_STATUS_CREATED,
    PAYMENT_STATUS_FAILED,
    PAYMENT_STATUS_PAID,
    PAYMENT_STATUS_PENDING,
)
from producer.catalog import (
    CANCELLATION_REASONS,
    CUSTOMERS,
    FAILURE_REASONS,
    PAYMENT_METHODS,
    PRODUCTS,
)


def _quantize_money(value: float | Decimal) -> float:
    return float(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass
class _OrderState:
    order_id: str
    customer_id: str
    amount: float
    order_status: str = ORDER_STATUS_CREATED
    payment_status: str = PAYMENT_STATUS_PENDING
    last_timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    retries: int = 0


class EcommerceEventSimulator:
    """Generates coherent streams of e-commerce order and payment events.

    Supports optional fault injection (duplicates, out-of-order timestamps,
    and invalid payloads) to demonstrate idempotency, temporal ordering guards,
    and dead-letter handling.
    """

    def __init__(
        self,
        *,
        seed: int | None = None,
        duplicate_rate: float = 0.0,
        out_of_order_rate: float = 0.0,
        invalid_rate: float = 0.0,
        start_time: datetime | None = None,
    ) -> None:
        if not (0.0 <= duplicate_rate <= 1.0):
            raise ValueError("duplicate_rate must be between 0.0 and 1.0")
        if not (0.0 <= out_of_order_rate <= 1.0):
            raise ValueError("out_of_order_rate must be between 0.0 and 1.0")
        if not (0.0 <= invalid_rate <= 1.0):
            raise ValueError("invalid_rate must be between 0.0 and 1.0")

        self._rng = random.Random(seed)
        self.duplicate_rate = duplicate_rate
        self.out_of_order_rate = out_of_order_rate
        self.invalid_rate = invalid_rate
        self._current_time = (start_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
        self._order_counter = 10000
        self._active_orders: dict[str, _OrderState] = {}
        self._recent_events: list[dict[str, Any]] = []

    def _next_event_id(self) -> str:
        # Use RNG bytes so seeded simulations produce deterministic event IDs.
        return f"EVT-{uuid.UUID(int=self._rng.getrandbits(128))}"

    def _next_order_id(self) -> str:
        self._order_counter += 1
        suffix = self._rng.randint(100, 999)
        return f"ORD-{self._order_counter}-{suffix}"

    def _advance_time(self, min_seconds: int = 1, max_seconds: int = 45) -> datetime:
        self._current_time += timedelta(seconds=self._rng.randint(min_seconds, max_seconds))
        return self._current_time

    def _build_order_created(self) -> dict[str, Any]:
        customer = self._rng.choice(CUSTOMERS)
        order_id = self._next_order_id()
        num_items = self._rng.randint(1, 4)
        selected_products = self._rng.sample(PRODUCTS, k=num_items)

        items: list[dict[str, Any]] = []
        total = Decimal("0.00")
        for prod in selected_products:
            quantity = self._rng.randint(1, 3)
            unit_price = Decimal(str(prod.unit_price)).quantize(Decimal("0.01"))
            total += unit_price * quantity
            items.append(
                {
                    "product_id": prod.product_id,
                    "product_name": prod.product_name,
                    "quantity": quantity,
                    "unit_price": float(unit_price),
                }
            )

        amount = float(total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        event_ts = self._advance_time(1, 60)

        self._active_orders[order_id] = _OrderState(
            order_id=order_id,
            customer_id=customer.customer_id,
            amount=amount,
            last_timestamp=event_ts,
        )

        return {
            "event_id": self._next_event_id(),
            "order_id": order_id,
            "customer_id": customer.customer_id,
            "event_type": EVENT_ORDER_CREATED,
            "event_timestamp": _iso_utc(event_ts),
            "payload": {
                "order_status": ORDER_STATUS_CREATED,
                "payment_status": PAYMENT_STATUS_PENDING,
                "amount": amount,
                "currency": "INR",
                "city": customer.city,
                "items": items,
            },
        }

    def _build_payment_completed(self, order: _OrderState) -> dict[str, Any]:
        event_ts = max(self._advance_time(5, 120), order.last_timestamp + timedelta(seconds=1))
        order.payment_status = PAYMENT_STATUS_PAID
        order.last_timestamp = event_ts
        return {
            "event_id": self._next_event_id(),
            "order_id": order.order_id,
            "customer_id": order.customer_id,
            "event_type": EVENT_PAYMENT_COMPLETED,
            "event_timestamp": _iso_utc(event_ts),
            "payload": {
                "payment_method": self._rng.choice(PAYMENT_METHODS),
                "transaction_id": f"TXN-{self._rng.randint(10000000, 99999999)}",
                "amount": _quantize_money(order.amount),
                "currency": "INR",
            },
        }

    def _build_payment_failed(self, order: _OrderState) -> dict[str, Any]:
        event_ts = max(self._advance_time(5, 120), order.last_timestamp + timedelta(seconds=1))
        order.payment_status = PAYMENT_STATUS_FAILED
        order.last_timestamp = event_ts
        order.retries += 1
        return {
            "event_id": self._next_event_id(),
            "order_id": order.order_id,
            "customer_id": order.customer_id,
            "event_type": EVENT_PAYMENT_FAILED,
            "event_timestamp": _iso_utc(event_ts),
            "payload": {
                "payment_method": self._rng.choice(PAYMENT_METHODS),
                "failure_reason": self._rng.choice(FAILURE_REASONS),
                "amount": _quantize_money(order.amount),
                "attempt_number": order.retries,
            },
        }

    def _build_order_cancelled(self, order: _OrderState) -> dict[str, Any]:
        event_ts = max(self._advance_time(5, 180), order.last_timestamp + timedelta(seconds=1))
        order.order_status = ORDER_STATUS_CANCELLED
        order.last_timestamp = event_ts
        return {
            "event_id": self._next_event_id(),
            "order_id": order.order_id,
            "customer_id": order.customer_id,
            "event_type": EVENT_ORDER_CANCELLED,
            "event_timestamp": _iso_utc(event_ts),
            "payload": {
                "cancellation_reason": self._rng.choice(CANCELLATION_REASONS),
                "cancelled_by": self._rng.choice(("CUSTOMER", "SYSTEM")),
            },
        }

    def _build_out_of_order_event(self, order: _OrderState) -> dict[str, Any]:
        """Generate a valid event whose timestamp is older than the order's latest state."""
        stale_ts = order.last_timestamp - timedelta(minutes=self._rng.randint(2, 15))
        return {
            "event_id": self._next_event_id(),
            "order_id": order.order_id,
            "customer_id": order.customer_id,
            "event_type": EVENT_PAYMENT_FAILED,
            "event_timestamp": _iso_utc(stale_ts),
            "payload": {
                "payment_method": self._rng.choice(PAYMENT_METHODS),
                "failure_reason": "LATE_OUT_OF_ORDER_WEBHOOK",
                "amount": _quantize_money(order.amount),
            },
        }

    def _build_invalid_event(self) -> dict[str, Any]:
        """Generate a deliberately malformed event to exercise validation and DLQ."""
        kind = self._rng.choice(("missing_fields", "unknown_type", "negative_amount"))
        if kind == "missing_fields":
            return {
                "event_id": self._next_event_id(),
                "event_type": EVENT_ORDER_CREATED,
                "payload": {},
            }
        if kind == "unknown_type":
            return {
                "event_id": self._next_event_id(),
                "order_id": f"ORD-BAD-{self._rng.randint(100, 999)}",
                "event_type": "ORDER_TELEPORTED",
                "event_timestamp": _iso_utc(self._advance_time(1, 5)),
                "payload": {},
            }
        return {
            "event_id": self._next_event_id(),
            "order_id": f"ORD-NEG-{self._rng.randint(100, 999)}",
            "customer_id": self._rng.choice(CUSTOMERS).customer_id,
            "event_type": EVENT_ORDER_CREATED,
            "event_timestamp": _iso_utc(self._advance_time(1, 5)),
            "payload": {
                "amount": -250.0,
                "items": [
                    {
                        "product_id": "PRD-1001",
                        "product_name": "Wireless Noise-Cancelling Headphones",
                        "quantity": -1,
                        "unit_price": 250.0,
                    }
                ],
            },
        }

    def next_event(self) -> dict[str, Any]:
        """Produce the next realistic event dictionary."""
        # Optional fault injection: invalid event
        if self.invalid_rate > 0 and self._rng.random() < self.invalid_rate:
            return self._build_invalid_event()

        # Optional fault injection: exact duplicate of a previously emitted event
        if (
            self._recent_events
            and self.duplicate_rate > 0
            and self._rng.random() < self.duplicate_rate
        ):
            return copy.deepcopy(self._rng.choice(self._recent_events))

        # Optional fault injection: out-of-order stale event on an updated order
        updated_orders = [
            o
            for o in self._active_orders.values()
            if o.payment_status != PAYMENT_STATUS_PENDING or o.order_status == ORDER_STATUS_CANCELLED
        ]
        if (
            updated_orders
            and self.out_of_order_rate > 0
            and self._rng.random() < self.out_of_order_rate
        ):
            event = self._build_out_of_order_event(self._rng.choice(updated_orders))
            self._remember(event)
            return event

        # Select candidates for state transitions
        pending = [
            o
            for o in self._active_orders.values()
            if o.order_status == ORDER_STATUS_CREATED and o.payment_status == PAYMENT_STATUS_PENDING
        ]
        failed = [
            o
            for o in self._active_orders.values()
            if o.order_status == ORDER_STATUS_CREATED
            and o.payment_status == PAYMENT_STATUS_FAILED
            and o.retries < 2
        ]
        cancellable = [
            o for o in self._active_orders.values() if o.order_status == ORDER_STATUS_CREATED
        ]

        # Decide next lifecycle action weighted realistically
        roll = self._rng.random()
        if not self._active_orders or roll < 0.42:
            event = self._build_order_created()
        elif pending and roll < 0.72:
            order = self._rng.choice(pending)
            if self._rng.random() < 0.78:
                event = self._build_payment_completed(order)
            else:
                event = self._build_payment_failed(order)
        elif failed and roll < 0.86:
            order = self._rng.choice(failed)
            event = self._build_payment_completed(order)
        elif cancellable and roll < 0.96:
            order = self._rng.choice(cancellable)
            event = self._build_order_cancelled(order)
        else:
            event = self._build_order_created()

        # Trim finished orders to keep memory bounded during continuous runs
        if len(self._active_orders) > 500:
            oldest_key = next(iter(self._active_orders))
            self._active_orders.pop(oldest_key, None)

        self._remember(event)
        return event

    def _remember(self, event: dict[str, Any]) -> None:
        self._recent_events.append(copy.deepcopy(event))
        if len(self._recent_events) > 200:
            self._recent_events.pop(0)

    def generate(self, count: int) -> Iterator[dict[str, Any]]:
        """Yield exactly `count` simulated events."""
        if count < 0:
            raise ValueError("count must be non-negative")
        for _ in range(count):
            yield self.next_event()

    def generate_order_lifecycle(self, *, outcome: str = "PAID") -> list[dict[str, Any]]:
        """Generate a deterministic single-order lifecycle sequence (useful for tests/demos)."""
        created = self._build_order_created()
        order = self._active_orders[created["order_id"]]
        if outcome == "PAID":
            return [created, self._build_payment_completed(order)]
        if outcome == "FAILED_THEN_PAID":
            return [created, self._build_payment_failed(order), self._build_payment_completed(order)]
        if outcome == "FAILED":
            return [created, self._build_payment_failed(order)]
        if outcome == "CANCELLED":
            return [created, self._build_order_cancelled(order)]
        raise ValueError(f"Unsupported outcome: {outcome!r}")
