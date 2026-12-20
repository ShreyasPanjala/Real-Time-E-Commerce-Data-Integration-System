"""PostgreSQL integration tests covering idempotency, UPSERT, ordering, DLQ, and analytics."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from config.constants import (
    OUTCOME_DUPLICATE,
    OUTCOME_FAILED,
    OUTCOME_PROCESSED,
    OUTCOME_SKIPPED_STATE,
    OUTCOME_STALE,
)
from consumer.processor import EventProcessor
from dashboard import queries
from database.repository import EventRepository, OrderRepository

SAMPLE_EVENTS_PATH = Path(__file__).resolve().parent / "sample_events.json"


def _order_created_event(
    event_id: str = "EVT-1",
    order_id: str = "ORD-1",
    timestamp: str = "2026-12-20T10:00:00Z",
    amount: float = 4999.00,
    quantity: int = 1,
    unit_price: float = 4999.00,
) -> dict:
    return {
        "event_id": event_id,
        "order_id": order_id,
        "customer_id": "CUST-101",
        "event_type": "ORDER_CREATED",
        "event_timestamp": timestamp,
        "payload": {
            "order_status": "CREATED",
            "payment_status": "PENDING",
            "amount": amount,
            "items": [
                {
                    "product_id": "PRD-1001",
                    "product_name": "Wireless Headphones",
                    "quantity": quantity,
                    "unit_price": unit_price,
                }
            ],
        },
    }


def _payment_event(
    event_id: str,
    order_id: str,
    event_type: str,
    timestamp: str,
) -> dict:
    return {
        "event_id": event_id,
        "order_id": order_id,
        "customer_id": "CUST-101",
        "event_type": event_type,
        "event_timestamp": timestamp,
        "payload": {"payment_method": "UPI"},
    }


def _cancel_event(event_id: str, order_id: str, timestamp: str) -> dict:
    return {
        "event_id": event_id,
        "order_id": order_id,
        "customer_id": "CUST-101",
        "event_type": "ORDER_CANCELLED",
        "event_timestamp": timestamp,
        "payload": {"cancellation_reason": "CUSTOMER_REQUEST"},
    }


@pytest.mark.postgres
def test_order_creation_persists_order_items_and_event_ledger(db_conn) -> None:
    processor = EventProcessor()
    result = processor.process_raw_message(db_conn, _order_created_event())

    assert result.outcome == OUTCOME_PROCESSED
    order = OrderRepository.get_order(db_conn, "ORD-1")
    assert order is not None
    assert order["customer_id"] == "CUST-101"
    assert order["amount"] == Decimal("4999.00")
    assert order["order_status"] == "CREATED"
    assert order["payment_status"] == "PENDING"

    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM order_items WHERE order_id = %s", ("ORD-1",))
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM processed_events WHERE event_id = %s", ("EVT-1",))
        assert cur.fetchone()[0] == 1


@pytest.mark.postgres
def test_duplicate_event_is_ignored_idempotently(db_conn) -> None:
    processor = EventProcessor()
    event = _order_created_event()

    first = processor.process_raw_message(db_conn, event)
    second = processor.process_raw_message(db_conn, event)

    assert first.outcome == OUTCOME_PROCESSED
    assert second.outcome == OUTCOME_DUPLICATE

    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM orders")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM order_items")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM processed_events")
        assert cur.fetchone()[0] == 1


@pytest.mark.postgres
def test_payment_updates_and_cancellation_lifecycle(db_conn) -> None:
    processor = EventProcessor()
    processor.process_raw_message(db_conn, _order_created_event("EVT-C1", "ORD-L1", "2026-12-20T10:00:00Z"))

    res_fail = processor.process_raw_message(
        db_conn, _payment_event("EVT-P1", "ORD-L1", "PAYMENT_FAILED", "2026-12-20T10:01:00Z")
    )
    assert res_fail.outcome == OUTCOME_PROCESSED
    assert OrderRepository.get_order(db_conn, "ORD-L1")["payment_status"] == "FAILED"

    res_paid = processor.process_raw_message(
        db_conn, _payment_event("EVT-P2", "ORD-L1", "PAYMENT_COMPLETED", "2026-12-20T10:02:00Z")
    )
    assert res_paid.outcome == OUTCOME_PROCESSED
    assert OrderRepository.get_order(db_conn, "ORD-L1")["payment_status"] == "PAID"

    res_cancel = processor.process_raw_message(
        db_conn, _cancel_event("EVT-X1", "ORD-L1", "2026-12-20T10:03:00Z")
    )
    assert res_cancel.outcome == OUTCOME_PROCESSED
    order = OrderRepository.get_order(db_conn, "ORD-L1")
    assert order["order_status"] == "CANCELLED"
    assert order["payment_status"] == "PAID"


@pytest.mark.postgres
def test_older_events_cannot_overwrite_newer_states(db_conn) -> None:
    processor = EventProcessor()
    processor.process_raw_message(db_conn, _order_created_event("EVT-C1", "ORD-ORD", "2026-12-20T10:00:00Z"))
    processor.process_raw_message(
        db_conn, _payment_event("EVT-P2", "ORD-ORD", "PAYMENT_COMPLETED", "2026-12-20T10:05:00Z")
    )

    # Late PAYMENT_FAILED with older timestamp must NOT overwrite PAID
    stale_res = processor.process_raw_message(
        db_conn, _payment_event("EVT-P1-STALE", "ORD-ORD", "PAYMENT_FAILED", "2026-12-20T10:02:00Z")
    )
    assert stale_res.outcome == OUTCOME_STALE
    assert OrderRepository.get_order(db_conn, "ORD-ORD")["payment_status"] == "PAID"

    # Even a newer PAYMENT_FAILED should not downgrade an already PAID order
    downgrade_res = processor.process_raw_message(
        db_conn, _payment_event("EVT-P3-LATE", "ORD-ORD", "PAYMENT_FAILED", "2026-12-20T10:06:00Z")
    )
    assert downgrade_res.outcome == OUTCOME_SKIPPED_STATE
    assert OrderRepository.get_order(db_conn, "ORD-ORD")["payment_status"] == "PAID"


@pytest.mark.postgres
def test_upsert_replayed_order_created_with_new_event_id_preserves_state(db_conn) -> None:
    processor = EventProcessor()
    processor.process_raw_message(db_conn, _order_created_event("EVT-1", "ORD-UPS", "2026-12-20T10:00:00Z"))
    processor.process_raw_message(
        db_conn, _payment_event("EVT-2", "ORD-UPS", "PAYMENT_COMPLETED", "2026-12-20T10:02:00Z")
    )

    # A second ORDER_CREATED for the same order_id with a different event_id must NOT duplicate
    # orders/items or reset payment_status back to PENDING.
    replay = _order_created_event(
        "EVT-3",
        "ORD-UPS",
        "2026-12-20T10:00:00Z",
        amount=4999.00,
    )
    res = processor.process_raw_message(db_conn, replay)
    assert res.outcome == OUTCOME_PROCESSED

    order = OrderRepository.get_order(db_conn, "ORD-UPS")
    assert order["payment_status"] == "PAID"
    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM orders WHERE order_id = %s", ("ORD-UPS",))
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM order_items WHERE order_id = %s", ("ORD-UPS",))
        assert cur.fetchone()[0] == 1


@pytest.mark.postgres
def test_missing_parent_order_retries_and_routes_to_dlq(db_conn, fake_dlq) -> None:
    processor = EventProcessor(dlq_publisher=fake_dlq, max_retries=2, retry_backoff_seconds=0.0)
    orphan = _payment_event("EVT-ORPHAN", "ORD-MISSING", "PAYMENT_COMPLETED", "2026-12-20T10:00:00Z")

    result = processor.process_raw_message(
        db_conn, orphan, topic="ecommerce-events", partition=1, offset=42
    )
    assert result.outcome == OUTCOME_FAILED
    assert result.retry_count == 2
    assert result.failure_id is not None

    assert len(fake_dlq.messages) == 1
    assert fake_dlq.messages[0]["event_id"] == "EVT-ORPHAN"
    assert fake_dlq.messages[0]["offset"] == 42

    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM event_failures WHERE event_id = %s", ("EVT-ORPHAN",))
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM processed_events WHERE event_id = %s", ("EVT-ORPHAN",))
        assert cur.fetchone()[0] == 0


@pytest.mark.postgres
def test_invalid_json_is_persisted_in_event_failures_and_dlq(db_conn, fake_dlq) -> None:
    processor = EventProcessor(dlq_publisher=fake_dlq)
    result = processor.process_raw_message(
        db_conn, b"{corrupt-payload", topic="ecommerce-events", partition=0, offset=7
    )

    assert result.outcome == OUTCOME_FAILED
    assert len(fake_dlq.messages) == 1
    with db_conn.cursor() as cur:
        cur.execute("SELECT event_payload::text FROM event_failures WHERE failure_id = %s", (result.failure_id,))
        payload_text = cur.fetchone()[0]
    assert "corrupt-payload" in payload_text


@pytest.mark.postgres
def test_transaction_atomicity_on_failure(db_conn, monkeypatch) -> None:
    processor = EventProcessor()

    def _boom(*args, **kwargs):
        raise RuntimeError("Simulated mid-transaction crash")

    monkeypatch.setattr(EventRepository, "record_processed_event", _boom)

    with pytest.raises(RuntimeError, match="Simulated mid-transaction crash"):
        processor.process_raw_message(db_conn, _order_created_event("EVT-ATOMIC", "ORD-ATOMIC"))

    # Because orders + order_items + processed_events share ONE transaction,
    # nothing may remain committed after the error.
    assert OrderRepository.get_order(db_conn, "ORD-ATOMIC") is None
    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM order_items")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT COUNT(*) FROM processed_events")
        assert cur.fetchone()[0] == 0


@pytest.mark.postgres
def test_sample_events_fixture_and_dashboard_queries(db_conn, fake_dlq) -> None:
    events = json.loads(SAMPLE_EVENTS_PATH.read_text(encoding="utf-8"))
    processor = EventProcessor(dlq_publisher=fake_dlq, max_retries=0, retry_backoff_seconds=0.0)

    outcomes = [processor.process_raw_message(db_conn, evt).outcome for evt in events]
    assert outcomes.count(OUTCOME_PROCESSED) == 6
    assert outcomes.count(OUTCOME_DUPLICATE) == 1
    assert outcomes.count(OUTCOME_FAILED) == 1

    kpis = queries.fetch_kpis(db_conn)
    assert kpis["total_orders"] == 3
    assert kpis["paid_orders"] == 1
    assert kpis["total_paid_revenue"] == pytest.approx(11498.00)
    assert kpis["failed_payments"] == 1
    assert kpis["pending_payments"] == 1
    assert kpis["cancelled_orders"] == 1

    pipeline = queries.fetch_pipeline_counts(db_conn)
    assert pipeline["processed_count"] == 6
    assert pipeline["failure_count"] == 1

    assert len(queries.fetch_order_status_distribution(db_conn)) == 2
    assert len(queries.fetch_payment_status_distribution(db_conn)) == 3
    assert not queries.fetch_revenue_trend(db_conn, grain="hour").empty
    assert len(queries.fetch_recent_orders(db_conn, limit=10)) == 3
    assert len(queries.fetch_order_items(db_conn, "ORD-SAMPLE-101")) == 2
    assert len(queries.fetch_recent_events(db_conn, limit=10)) == 6
    assert len(queries.fetch_event_failures(db_conn, limit=10)) == 1
    assert not queries.fetch_top_products(db_conn, limit=5).empty
