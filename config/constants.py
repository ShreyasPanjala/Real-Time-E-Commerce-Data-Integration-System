"""Shared domain constants for events, order states, and payment states."""

from __future__ import annotations

# Kafka event types
EVENT_ORDER_CREATED = "ORDER_CREATED"
EVENT_PAYMENT_COMPLETED = "PAYMENT_COMPLETED"
EVENT_PAYMENT_FAILED = "PAYMENT_FAILED"
EVENT_ORDER_CANCELLED = "ORDER_CANCELLED"

VALID_EVENT_TYPES: frozenset[str] = frozenset(
    {
        EVENT_ORDER_CREATED,
        EVENT_PAYMENT_COMPLETED,
        EVENT_PAYMENT_FAILED,
        EVENT_ORDER_CANCELLED,
    }
)

# Order statuses persisted in PostgreSQL
ORDER_STATUS_CREATED = "CREATED"
ORDER_STATUS_CANCELLED = "CANCELLED"
VALID_ORDER_STATUSES: frozenset[str] = frozenset(
    {
        ORDER_STATUS_CREATED,
        ORDER_STATUS_CANCELLED,
    }
)

# Payment statuses persisted in PostgreSQL
PAYMENT_STATUS_PENDING = "PENDING"
PAYMENT_STATUS_PAID = "PAID"
PAYMENT_STATUS_FAILED = "FAILED"
VALID_PAYMENT_STATUSES: frozenset[str] = frozenset(
    {
        PAYMENT_STATUS_PENDING,
        PAYMENT_STATUS_PAID,
        PAYMENT_STATUS_FAILED,
    }
)

# Processing outcome labels
OUTCOME_PROCESSED = "PROCESSED"
OUTCOME_DUPLICATE = "DUPLICATE"
OUTCOME_STALE = "STALE"
OUTCOME_SKIPPED_STATE = "SKIPPED_STATE"
OUTCOME_FAILED = "FAILED"

# Allowed rounding tolerance when validating order amount against line items sum
AMOUNT_MATCH_TOLERANCE = 0.05
