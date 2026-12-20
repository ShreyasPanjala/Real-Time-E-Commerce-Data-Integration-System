"""Strict JSON deserialization and schema validation for e-commerce Kafka events."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from config.constants import (
    AMOUNT_MATCH_TOLERANCE,
    EVENT_ORDER_CANCELLED,
    EVENT_ORDER_CREATED,
    EVENT_PAYMENT_COMPLETED,
    EVENT_PAYMENT_FAILED,
    ORDER_STATUS_CREATED,
    PAYMENT_STATUS_PENDING,
    VALID_EVENT_TYPES,
    VALID_ORDER_STATUSES,
    VALID_PAYMENT_STATUSES,
)


class EventValidationError(ValueError):
    """Raised when a raw Kafka message fails JSON decoding or schema validation."""

    def __init__(self, message: str, *, event_id: str | None = None, raw_payload: Any = None) -> None:
        super().__init__(message)
        self.event_id = event_id
        self.raw_payload = raw_payload


@dataclass(frozen=True)
class ValidatedOrderItem:
    product_id: str
    product_name: str
    quantity: int
    unit_price: Decimal

    def to_dict(self) -> dict[str, Any]:
        return {
            "product_id": self.product_id,
            "product_name": self.product_name,
            "quantity": self.quantity,
            "unit_price": self.unit_price,
        }


@dataclass(frozen=True)
class ValidatedEvent:
    event_id: str
    order_id: str
    customer_id: str | None
    event_type: str
    event_timestamp: datetime
    payload: dict[str, Any]
    amount: Decimal | None = None
    order_status: str = ORDER_STATUS_CREATED
    payment_status: str = PAYMENT_STATUS_PENDING
    items: tuple[ValidatedOrderItem, ...] = ()


def _require_non_empty_str(obj: dict[str, Any], field: str, *, event_id: str | None, raw: Any) -> str:
    value = obj.get(field)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(
            f"Missing or invalid required string field: {field!r}",
            event_id=event_id,
            raw_payload=raw,
        )
    return value.strip()


def _parse_money(value: Any, field: str, *, event_id: str | None, raw: Any, allow_zero: bool = False) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise EventValidationError(
            f"Invalid numeric value for {field!r}: {value!r}",
            event_id=event_id,
            raw_payload=raw,
        )
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        raise EventValidationError(
            f"Non-finite value for {field!r}: {value!r}",
            event_id=event_id,
            raw_payload=raw,
        )
    try:
        dec = Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError) as exc:
        raise EventValidationError(
            f"Unable to parse decimal for {field!r}: {value!r}",
            event_id=event_id,
            raw_payload=raw,
        ) from exc

    if allow_zero:
        if dec < Decimal("0.00"):
            raise EventValidationError(
                f"Field {field!r} must be >= 0, got {dec}",
                event_id=event_id,
                raw_payload=raw,
            )
    else:
        if dec <= Decimal("0.00"):
            raise EventValidationError(
                f"Field {field!r} must be > 0, got {dec}",
                event_id=event_id,
                raw_payload=raw,
            )
    return dec


def _parse_positive_int(value: Any, field: str, *, event_id: str | None, raw: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise EventValidationError(
            f"Field {field!r} must be a positive integer, got {value!r}",
            event_id=event_id,
            raw_payload=raw,
        )
    return value


def _parse_iso_timestamp(value: Any, *, event_id: str | None, raw: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(
            "Missing or invalid 'event_timestamp' field",
            event_id=event_id,
            raw_payload=raw,
        )
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise EventValidationError(
            f"Invalid ISO-8601 'event_timestamp': {value!r}",
            event_id=event_id,
            raw_payload=raw,
        ) from exc

    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def deserialize_json(raw_message: bytes | str | dict[str, Any]) -> dict[str, Any]:
    """Decode raw bytes/string/dict into a JSON object dictionary."""
    if isinstance(raw_message, dict):
        return raw_message

    if isinstance(raw_message, bytes):
        try:
            text = raw_message.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise EventValidationError(
                f"Invalid UTF-8 message bytes: {exc}",
                raw_payload=raw_message,
            ) from exc
    elif isinstance(raw_message, str):
        text = raw_message
    else:
        raise EventValidationError(
            f"Unsupported message type: {type(raw_message).__name__}",
            raw_payload=raw_message,
        )

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise EventValidationError(
            f"Malformed JSON payload: {exc.msg}",
            raw_payload=text,
        ) from exc

    if not isinstance(parsed, dict):
        raise EventValidationError(
            f"Event JSON root must be an object, got {type(parsed).__name__}",
            raw_payload=parsed,
        )
    return parsed


def validate_event(raw_message: bytes | str | dict[str, Any]) -> ValidatedEvent:
    """Deserialize and validate an incoming e-commerce event."""
    data = deserialize_json(raw_message)

    raw_event_id = data.get("event_id")
    candidate_event_id = raw_event_id.strip() if isinstance(raw_event_id, str) and raw_event_id.strip() else None

    event_id = _require_non_empty_str(data, "event_id", event_id=candidate_event_id, raw=data)
    order_id = _require_non_empty_str(data, "order_id", event_id=event_id, raw=data)
    event_type = _require_non_empty_str(data, "event_type", event_id=event_id, raw=data).upper()

    if event_type not in VALID_EVENT_TYPES:
        raise EventValidationError(
            f"Unsupported event_type: {event_type!r}. Expected one of {sorted(VALID_EVENT_TYPES)}",
            event_id=event_id,
            raw_payload=data,
        )

    event_timestamp = _parse_iso_timestamp(data.get("event_timestamp"), event_id=event_id, raw=data)

    payload = data.get("payload")
    if payload is None:
        raise EventValidationError(
            "Missing required 'payload' object",
            event_id=event_id,
            raw_payload=data,
        )
    if not isinstance(payload, dict):
        raise EventValidationError(
            f"Field 'payload' must be an object, got {type(payload).__name__}",
            event_id=event_id,
            raw_payload=data,
        )

    raw_customer_id = data.get("customer_id")
    customer_id = (
        raw_customer_id.strip()
        if isinstance(raw_customer_id, str) and raw_customer_id.strip()
        else None
    )

    if event_type == EVENT_ORDER_CREATED:
        customer_id = _require_non_empty_str(data, "customer_id", event_id=event_id, raw=data)
        raw_items = payload.get("items")
        if not isinstance(raw_items, list) or len(raw_items) == 0:
            raise EventValidationError(
                "ORDER_CREATED payload must include a non-empty 'items' list",
                event_id=event_id,
                raw_payload=data,
            )

        validated_items: list[ValidatedOrderItem] = []
        items_total = Decimal("0.00")
        for idx, raw_item in enumerate(raw_items):
            if not isinstance(raw_item, dict):
                raise EventValidationError(
                    f"ORDER_CREATED item at index {idx} must be an object",
                    event_id=event_id,
                    raw_payload=data,
                )
            product_id = _require_non_empty_str(raw_item, "product_id", event_id=event_id, raw=data)
            product_name = _require_non_empty_str(raw_item, "product_name", event_id=event_id, raw=data)
            quantity = _parse_positive_int(raw_item.get("quantity"), f"items[{idx}].quantity", event_id=event_id, raw=data)
            unit_price = _parse_money(
                raw_item.get("unit_price"),
                f"items[{idx}].unit_price",
                event_id=event_id,
                raw=data,
                allow_zero=True,
            )
            items_total += unit_price * quantity
            validated_items.append(
                ValidatedOrderItem(
                    product_id=product_id,
                    product_name=product_name,
                    quantity=quantity,
                    unit_price=unit_price,
                )
            )

        amount = _parse_money(payload.get("amount"), "payload.amount", event_id=event_id, raw=data)
        tolerance = Decimal(str(AMOUNT_MATCH_TOLERANCE))
        if abs(amount - items_total.quantize(Decimal("0.01"))) > tolerance:
            raise EventValidationError(
                f"ORDER_CREATED amount ({amount}) does not match sum of items ({items_total.quantize(Decimal('0.01'))})",
                event_id=event_id,
                raw_payload=data,
            )

        order_status = str(payload.get("order_status", ORDER_STATUS_CREATED)).upper()
        if order_status not in VALID_ORDER_STATUSES:
            raise EventValidationError(
                f"Invalid order_status in ORDER_CREATED: {order_status!r}",
                event_id=event_id,
                raw_payload=data,
            )

        payment_status = str(payload.get("payment_status", PAYMENT_STATUS_PENDING)).upper()
        if payment_status not in VALID_PAYMENT_STATUSES:
            raise EventValidationError(
                f"Invalid payment_status in ORDER_CREATED: {payment_status!r}",
                event_id=event_id,
                raw_payload=data,
            )

        return ValidatedEvent(
            event_id=event_id,
            order_id=order_id,
            customer_id=customer_id,
            event_type=event_type,
            event_timestamp=event_timestamp,
            payload=payload,
            amount=amount,
            order_status=order_status,
            payment_status=payment_status,
            items=tuple(validated_items),
        )

    # For PAYMENT_COMPLETED, PAYMENT_FAILED, and ORDER_CANCELLED validate optional amount if present
    amount = None
    if "amount" in payload and payload["amount"] is not None:
        amount = _parse_money(payload["amount"], "payload.amount", event_id=event_id, raw=data)

    return ValidatedEvent(
        event_id=event_id,
        order_id=order_id,
        customer_id=customer_id,
        event_type=event_type,
        event_timestamp=event_timestamp,
        payload=payload,
        amount=amount,
    )
