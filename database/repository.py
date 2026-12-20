"""Transactional PostgreSQL repositories implementing incremental UPSERT and idempotency."""

from __future__ import annotations

import json
import logging
from datetime import datetime
from decimal import Decimal
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from config.constants import (
    ORDER_STATUS_CANCELLED,
    ORDER_STATUS_CREATED,
    PAYMENT_STATUS_FAILED,
    PAYMENT_STATUS_PAID,
    PAYMENT_STATUS_PENDING,
)

logger = logging.getLogger(__name__)


class OrderRepository:
    """Data-access layer for orders and order_items using incremental UPSERT SQL."""

    @staticmethod
    def acquire_order_lock(conn: psycopg.Connection, order_id: str) -> None:
        """Serialize concurrent transactions touching the same order_id."""
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (order_id,))

    @staticmethod
    def get_order(conn: psycopg.Connection, order_id: str, for_update: bool = False) -> dict[str, Any] | None:
        """Fetch an order row, optionally locking it for update within the active txn."""
        lock_clause = " FOR UPDATE" if for_update else ""
        query = f"""
            SELECT
                order_id,
                customer_id,
                amount,
                order_status,
                payment_status,
                created_at,
                updated_at,
                order_status_updated_at,
                payment_status_updated_at
            FROM orders
            WHERE order_id = %s{lock_clause}
        """
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (order_id,))
            return cur.fetchone()

    @staticmethod
    def upsert_order_created(
        conn: psycopg.Connection,
        *,
        order_id: str,
        customer_id: str,
        amount: Decimal,
        order_status: str = ORDER_STATUS_CREATED,
        payment_status: str = PAYMENT_STATUS_PENDING,
        event_timestamp: datetime,
    ) -> bool:
        """Insert a new order or conditionally update metadata if not stale.

        Uses PostgreSQL INSERT ... ON CONFLICT DO UPDATE so duplicate or late
        ORDER_CREATED events never overwrite newer payment/cancellation states.

        Returns True if the row was inserted or updated, False if skipped as stale.
        """
        query = """
            INSERT INTO orders (
                order_id,
                customer_id,
                amount,
                order_status,
                payment_status,
                created_at,
                updated_at,
                order_status_updated_at,
                payment_status_updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO UPDATE SET
                customer_id = EXCLUDED.customer_id,
                amount = EXCLUDED.amount,
                order_status = CASE
                    WHEN EXCLUDED.order_status_updated_at >= orders.order_status_updated_at
                         AND orders.order_status <> 'CANCELLED'
                    THEN EXCLUDED.order_status
                    ELSE orders.order_status
                END,
                payment_status = CASE
                    WHEN EXCLUDED.payment_status_updated_at >= orders.payment_status_updated_at
                         AND orders.payment_status = 'PENDING'
                    THEN EXCLUDED.payment_status
                    ELSE orders.payment_status
                END,
                created_at = LEAST(orders.created_at, EXCLUDED.created_at),
                updated_at = GREATEST(orders.updated_at, EXCLUDED.updated_at)
            WHERE EXCLUDED.created_at <= orders.created_at
               OR EXCLUDED.updated_at >= orders.updated_at
            RETURNING order_id
        """
        with conn.cursor() as cur:
            cur.execute(
                query,
                (
                    order_id,
                    customer_id,
                    amount,
                    order_status,
                    payment_status,
                    event_timestamp,
                    event_timestamp,
                    event_timestamp,
                    event_timestamp,
                ),
            )
            return cur.fetchone() is not None

    @staticmethod
    def upsert_order_items(
        conn: psycopg.Connection,
        *,
        order_id: str,
        items: list[dict[str, Any]],
    ) -> int:
        """Incrementally upsert order line items keyed by (order_id, product_id)."""
        query = """
            INSERT INTO order_items (
                order_id,
                product_id,
                product_name,
                quantity,
                unit_price
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (order_id, product_id) DO UPDATE SET
                product_name = EXCLUDED.product_name,
                quantity = EXCLUDED.quantity,
                unit_price = EXCLUDED.unit_price
        """
        rows = [
            (
                order_id,
                item["product_id"],
                item["product_name"],
                int(item["quantity"]),
                Decimal(str(item["unit_price"])).quantize(Decimal("0.01")),
            )
            for item in items
        ]
        with conn.cursor() as cur:
            cur.executemany(query, rows)
        return len(rows)

    @staticmethod
    def upsert_payment_status(
        conn: psycopg.Connection,
        *,
        existing_order: dict[str, Any],
        new_payment_status: str,
        event_timestamp: datetime,
    ) -> str:
        """Update an existing order's payment_status using guarded UPSERT SQL.

        Prevents older events from overwriting newer payment states and prevents
        a PAYMENT_FAILED event from downgrading an already PAID order.

        Returns one of: 'UPDATED', 'STALE', 'SKIPPED_STATE'.
        """
        current_ts: datetime = existing_order["payment_status_updated_at"]
        current_status: str = existing_order["payment_status"]

        if event_timestamp < current_ts:
            return "STALE"

        if new_payment_status == PAYMENT_STATUS_FAILED and current_status == PAYMENT_STATUS_PAID:
            return "SKIPPED_STATE"

        # Guarded UPSERT keeps created_at/order_status untouched while atomically updating state.
        query = """
            INSERT INTO orders (
                order_id,
                customer_id,
                amount,
                order_status,
                payment_status,
                created_at,
                updated_at,
                order_status_updated_at,
                payment_status_updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO UPDATE SET
                payment_status = EXCLUDED.payment_status,
                payment_status_updated_at = EXCLUDED.payment_status_updated_at,
                updated_at = GREATEST(orders.updated_at, EXCLUDED.updated_at)
            WHERE EXCLUDED.payment_status_updated_at >= orders.payment_status_updated_at
              AND NOT (
                  EXCLUDED.payment_status = %s
                  AND orders.payment_status = %s
              )
            RETURNING order_id
        """
        with conn.cursor() as cur:
            cur.execute(
                query,
                (
                    existing_order["order_id"],
                    existing_order["customer_id"],
                    existing_order["amount"],
                    existing_order["order_status"],
                    new_payment_status,
                    existing_order["created_at"],
                    event_timestamp,
                    existing_order["order_status_updated_at"],
                    event_timestamp,
                    PAYMENT_STATUS_FAILED,
                    PAYMENT_STATUS_PAID,
                ),
            )
            updated = cur.fetchone() is not None
        return "UPDATED" if updated else "STALE"

    @staticmethod
    def upsert_order_cancelled(
        conn: psycopg.Connection,
        *,
        existing_order: dict[str, Any],
        event_timestamp: datetime,
    ) -> str:
        """Mark an existing order CANCELLED using guarded UPSERT SQL.

        Returns one of: 'UPDATED', 'STALE'.
        """
        current_ts: datetime = existing_order["order_status_updated_at"]
        if event_timestamp < current_ts:
            return "STALE"

        query = """
            INSERT INTO orders (
                order_id,
                customer_id,
                amount,
                order_status,
                payment_status,
                created_at,
                updated_at,
                order_status_updated_at,
                payment_status_updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO UPDATE SET
                order_status = EXCLUDED.order_status,
                order_status_updated_at = EXCLUDED.order_status_updated_at,
                updated_at = GREATEST(orders.updated_at, EXCLUDED.updated_at)
            WHERE EXCLUDED.order_status_updated_at >= orders.order_status_updated_at
            RETURNING order_id
        """
        with conn.cursor() as cur:
            cur.execute(
                query,
                (
                    existing_order["order_id"],
                    existing_order["customer_id"],
                    existing_order["amount"],
                    ORDER_STATUS_CANCELLED,
                    existing_order["payment_status"],
                    existing_order["created_at"],
                    event_timestamp,
                    event_timestamp,
                    existing_order["payment_status_updated_at"],
                ),
            )
            updated = cur.fetchone() is not None
        return "UPDATED" if updated else "STALE"


class EventRepository:
    """Data-access layer for processed_events idempotency ledger and event_failures."""

    @staticmethod
    def is_event_processed(conn: psycopg.Connection, event_id: str) -> bool:
        """Check whether an event_id has already been committed."""
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM processed_events WHERE event_id = %s",
                (event_id,),
            )
            return cur.fetchone() is not None

    @staticmethod
    def record_processed_event(
        conn: psycopg.Connection,
        *,
        event_id: str,
        order_id: str,
        event_type: str,
        event_timestamp: datetime,
    ) -> bool:
        """Insert an event into processed_events atomically; return True if newly inserted."""
        query = """
            INSERT INTO processed_events (event_id, order_id, event_type, event_timestamp)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """
        with conn.cursor() as cur:
            cur.execute(query, (event_id, order_id, event_type, event_timestamp))
            return cur.fetchone() is not None

    @staticmethod
    def record_event_failure(
        conn: psycopg.Connection,
        *,
        event_id: str | None,
        error_message: str,
        event_payload: Any,
        retry_count: int = 0,
        topic: str | None = None,
        kafka_partition: int | None = None,
        kafka_offset: int | None = None,
    ) -> int:
        """Persist a failed or invalid event in event_failures and return failure_id."""
        # Ensure malformed raw text/bytes are wrapped cleanly as valid JSONB
        if isinstance(event_payload, (dict, list)):
            normalized_payload: Any = event_payload
        elif isinstance(event_payload, bytes):
            decoded = event_payload.decode("utf-8", errors="replace")
            try:
                normalized_payload = json.loads(decoded)
            except json.JSONDecodeError:
                normalized_payload = {"_raw": decoded}
        elif isinstance(event_payload, str):
            try:
                normalized_payload = json.loads(event_payload)
            except json.JSONDecodeError:
                normalized_payload = {"_raw": event_payload}
        else:
            normalized_payload = {"_raw": repr(event_payload)}

        query = """
            INSERT INTO event_failures (
                event_id,
                error_message,
                event_payload,
                retry_count,
                topic,
                kafka_partition,
                kafka_offset
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING failure_id
        """
        with conn.cursor() as cur:
            cur.execute(
                query,
                (
                    event_id,
                    error_message,
                    Jsonb(normalized_payload),
                    retry_count,
                    topic,
                    kafka_partition,
                    kafka_offset,
                ),
            )
            failure_id = cur.fetchone()[0]
        return int(failure_id)
