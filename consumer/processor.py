"""Transactional event processor enforcing idempotency, ordering, and failure capture."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any

import psycopg

from config.constants import (
    EVENT_ORDER_CANCELLED,
    EVENT_ORDER_CREATED,
    EVENT_PAYMENT_COMPLETED,
    EVENT_PAYMENT_FAILED,
    OUTCOME_DUPLICATE,
    OUTCOME_FAILED,
    OUTCOME_PROCESSED,
    OUTCOME_SKIPPED_STATE,
    OUTCOME_STALE,
    PAYMENT_STATUS_FAILED,
    PAYMENT_STATUS_PAID,
)
from consumer.dlq import DLQPublisherProtocol
from consumer.validator import EventValidationError, ValidatedEvent, validate_event
from database.repository import EventRepository, OrderRepository

logger = logging.getLogger(__name__)


class MissingOrderError(LookupError):
    """Raised when a payment or cancellation event references an order not yet in PostgreSQL."""


@dataclass(frozen=True)
class ProcessingResult:
    outcome: str
    event_id: str | None = None
    order_id: str | None = None
    event_type: str | None = None
    reason: str | None = None
    failure_id: int | None = None
    retry_count: int = 0


class EventProcessor:
    """Applies validated e-commerce events to PostgreSQL inside atomic transactions.

    Designed with zero Kafka consumer dependency so unit and integration tests
    can exercise every consistency guarantee directly against PostgreSQL.
    """

    def __init__(
        self,
        *,
        order_repo: OrderRepository | None = None,
        event_repo: EventRepository | None = None,
        dlq_publisher: DLQPublisherProtocol | None = None,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.5,
    ) -> None:
        self.order_repo = order_repo or OrderRepository()
        self.event_repo = event_repo or EventRepository()
        self.dlq_publisher = dlq_publisher
        self.max_retries = max(0, max_retries)
        self.retry_backoff_seconds = max(0.0, retry_backoff_seconds)

    def _apply_validated_event(self, conn: psycopg.Connection, event: ValidatedEvent) -> ProcessingResult:
        """Apply a single validated event inside ONE PostgreSQL transaction."""
        with conn.transaction():
            # Serialize concurrent mutations for the same order_id.
            self.order_repo.acquire_order_lock(conn, event.order_id)

            # 1. Database-backed idempotency check
            if self.event_repo.is_event_processed(conn, event.event_id):
                logger.info(
                    "Duplicate event skipped",
                    extra={
                        "event_id": event.event_id,
                        "order_id": event.order_id,
                        "event_type": event.event_type,
                    },
                )
                return ProcessingResult(
                    outcome=OUTCOME_DUPLICATE,
                    event_id=event.event_id,
                    order_id=event.order_id,
                    event_type=event.event_type,
                    reason="Event ID already present in processed_events",
                )

            outcome = OUTCOME_PROCESSED
            reason: str | None = None

            # 2. Event-specific state change using incremental UPSERT SQL
            if event.event_type == EVENT_ORDER_CREATED:
                updated = self.order_repo.upsert_order_created(
                    conn,
                    order_id=event.order_id,
                    customer_id=event.customer_id or "",
                    amount=event.amount,  # type: ignore[arg-type]
                    order_status=event.order_status,
                    payment_status=event.payment_status,
                    event_timestamp=event.event_timestamp,
                )
                if updated:
                    self.order_repo.upsert_order_items(
                        conn,
                        order_id=event.order_id,
                        items=[item.to_dict() for item in event.items],
                    )
                else:
                    outcome = OUTCOME_STALE
                    reason = "ORDER_CREATED is older than existing order state"

            elif event.event_type in (EVENT_PAYMENT_COMPLETED, EVENT_PAYMENT_FAILED):
                existing = self.order_repo.get_order(conn, event.order_id, for_update=True)
                if existing is None:
                    raise MissingOrderError(
                        f"Parent order {event.order_id!r} not found for {event.event_type}"
                    )

                target_payment = (
                    PAYMENT_STATUS_PAID
                    if event.event_type == EVENT_PAYMENT_COMPLETED
                    else PAYMENT_STATUS_FAILED
                )
                status_result = self.order_repo.upsert_payment_status(
                    conn,
                    existing_order=existing,
                    new_payment_status=target_payment,
                    event_timestamp=event.event_timestamp,
                )
                if status_result == "STALE":
                    outcome = OUTCOME_STALE
                    reason = f"Event timestamp {event.event_timestamp.isoformat()} older than current payment state"
                elif status_result == "SKIPPED_STATE":
                    outcome = OUTCOME_SKIPPED_STATE
                    reason = "Refused to downgrade payment status from PAID to FAILED"

            elif event.event_type == EVENT_ORDER_CANCELLED:
                existing = self.order_repo.get_order(conn, event.order_id, for_update=True)
                if existing is None:
                    raise MissingOrderError(
                        f"Parent order {event.order_id!r} not found for ORDER_CANCELLED"
                    )
                cancel_result = self.order_repo.upsert_order_cancelled(
                    conn,
                    existing_order=existing,
                    event_timestamp=event.event_timestamp,
                )
                if cancel_result == "STALE":
                    outcome = OUTCOME_STALE
                    reason = f"Event timestamp {event.event_timestamp.isoformat()} older than current order status"

            # 3. Record processed_events in the EXACT SAME transaction as order updates
            inserted = self.event_repo.record_processed_event(
                conn,
                event_id=event.event_id,
                order_id=event.order_id,
                event_type=event.event_type,
                event_timestamp=event.event_timestamp,
            )
            if not inserted:
                return ProcessingResult(
                    outcome=OUTCOME_DUPLICATE,
                    event_id=event.event_id,
                    order_id=event.order_id,
                    event_type=event.event_type,
                    reason="Concurrent duplicate event ignored",
                )

        logger.info(
            "Event committed to PostgreSQL",
            extra={
                "outcome": outcome,
                "event_id": event.event_id,
                "order_id": event.order_id,
                "event_type": event.event_type,
                "reason": reason or "",
            },
        )
        return ProcessingResult(
            outcome=outcome,
            event_id=event.event_id,
            order_id=event.order_id,
            event_type=event.event_type,
            reason=reason,
        )

    def _record_permanent_failure(
        self,
        conn: psycopg.Connection,
        *,
        event_id: str | None,
        error_message: str,
        raw_payload: Any,
        retry_count: int,
        topic: str | None,
        partition: int | None,
        offset: int | None,
    ) -> ProcessingResult:
        """Persist failure metadata to PostgreSQL and forward to Kafka DLQ."""
        with conn.transaction():
            failure_id = self.event_repo.record_event_failure(
                conn,
                event_id=event_id,
                error_message=error_message,
                event_payload=raw_payload,
                retry_count=retry_count,
                topic=topic,
                kafka_partition=partition,
                kafka_offset=offset,
            )

        if self.dlq_publisher is not None:
            self.dlq_publisher.publish(
                event_id=event_id,
                error_message=error_message,
                raw_payload=raw_payload,
                retry_count=retry_count,
                source_topic=topic,
                partition=partition,
                offset=offset,
            )

        logger.error(
            "Event recorded as failure",
            extra={
                "failure_id": failure_id,
                "event_id": event_id,
                "retry_count": retry_count,
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "error": error_message,
            },
        )
        return ProcessingResult(
            outcome=OUTCOME_FAILED,
            event_id=event_id,
            reason=error_message,
            failure_id=failure_id,
            retry_count=retry_count,
        )

    def process_raw_message(
        self,
        conn: psycopg.Connection,
        raw_message: bytes | str | dict[str, Any],
        *,
        topic: str | None = None,
        partition: int | None = None,
        offset: int | None = None,
    ) -> ProcessingResult:
        """Validate, retry on missing parent orders, persist, or dead-letter a message."""
        try:
            event = validate_event(raw_message)
        except EventValidationError as exc:
            return self._record_permanent_failure(
                conn,
                event_id=exc.event_id,
                error_message=str(exc),
                raw_payload=exc.raw_payload if exc.raw_payload is not None else raw_message,
                retry_count=0,
                topic=topic,
                partition=partition,
                offset=offset,
            )

        attempt = 0
        while True:
            try:
                return self._apply_validated_event(conn, event)
            except MissingOrderError as exc:
                if attempt >= self.max_retries:
                    return self._record_permanent_failure(
                        conn,
                        event_id=event.event_id,
                        error_message=f"Exhausted {self.max_retries} retries: {exc}",
                        raw_payload=raw_message,
                        retry_count=attempt,
                        topic=topic,
                        partition=partition,
                        offset=offset,
                    )
                attempt += 1
                delay = self.retry_backoff_seconds * (2 ** (attempt - 1))
                logger.warning(
                    "Parent order missing; retrying event",
                    extra={
                        "event_id": event.event_id,
                        "order_id": event.order_id,
                        "attempt": attempt,
                        "max_retries": self.max_retries,
                        "backoff_seconds": round(delay, 2),
                    },
                )
                if delay > 0:
                    time.sleep(delay)
            except psycopg.DataError as exc:
                return self._record_permanent_failure(
                    conn,
                    event_id=event.event_id,
                    error_message=f"PostgreSQL data error: {exc}",
                    raw_payload=raw_message,
                    retry_count=attempt,
                    topic=topic,
                    partition=partition,
                    offset=offset,
                )
            except psycopg.IntegrityError as exc:
                return self._record_permanent_failure(
                    conn,
                    event_id=event.event_id,
                    error_message=f"PostgreSQL integrity error: {exc}",
                    raw_payload=raw_message,
                    retry_count=attempt,
                    topic=topic,
                    partition=partition,
                    offset=offset,
                )
