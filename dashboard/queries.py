"""Parameterized SQL analytical queries powering the Streamlit dashboard.

Every metric, chart, and table in the UI is derived exclusively from live
PostgreSQL queries — no hardcoded metrics or mock datasets.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from typing import Any

import pandas as pd
import psycopg
from psycopg.rows import dict_row


def _build_order_where(
    *,
    start_date: date | None,
    end_date: date | None,
    order_statuses: list[str] | None,
    payment_statuses: list[str] | None,
    table_alias: str = "",
) -> tuple[str, list[Any]]:
    prefix = f"{table_alias}." if table_alias else ""
    clauses: list[str] = []
    params: list[Any] = []

    if start_date is not None:
        start_dt = datetime.combine(start_date, time.min, tzinfo=timezone.utc)
        clauses.append(f"{prefix}created_at >= %s")
        params.append(start_dt)
    if end_date is not None:
        end_dt = datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=timezone.utc)
        clauses.append(f"{prefix}created_at < %s")
        params.append(end_dt)
    if order_statuses:
        clauses.append(f"{prefix}order_status = ANY(%s)")
        params.append(order_statuses)
    if payment_statuses:
        clauses.append(f"{prefix}payment_status = ANY(%s)")
        params.append(payment_statuses)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return where_sql, params


def fetch_date_bounds(conn: psycopg.Connection) -> tuple[date, date]:
    """Return min/max order creation dates in UTC (falls back to today when empty)."""
    today = datetime.now(timezone.utc).date()
    with conn.cursor() as cur:
        cur.execute("SELECT MIN(created_at)::date, MAX(created_at)::date FROM orders")
        min_d, max_d = cur.fetchone()
    if min_d is None or max_d is None:
        return today, today
    return min_d, max_d


def fetch_kpis(
    conn: psycopg.Connection,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    order_statuses: list[str] | None = None,
    payment_statuses: list[str] | None = None,
) -> dict[str, Any]:
    """Compute core KPI metrics strictly from PostgreSQL."""
    where_sql, params = _build_order_where(
        start_date=start_date,
        end_date=end_date,
        order_statuses=order_statuses,
        payment_statuses=payment_statuses,
    )
    query = f"""
        SELECT
            COUNT(*)::bigint AS total_orders,
            COALESCE(
                SUM(CASE WHEN payment_status = 'PAID' AND order_status <> 'CANCELLED' THEN amount ELSE 0 END),
                0
            )::numeric(14, 2) AS total_paid_revenue,
            COALESCE(
                AVG(CASE WHEN payment_status = 'PAID' AND order_status <> 'CANCELLED' THEN amount END),
                0
            )::numeric(14, 2) AS avg_paid_order_value,
            COUNT(*) FILTER (WHERE payment_status = 'PENDING')::bigint AS pending_payments,
            COUNT(*) FILTER (WHERE payment_status = 'FAILED')::bigint AS failed_payments,
            COUNT(*) FILTER (WHERE payment_status = 'PAID')::bigint AS paid_orders,
            COUNT(*) FILTER (WHERE order_status = 'CANCELLED')::bigint AS cancelled_orders
        FROM orders
        {where_sql}
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, params)
        row = cur.fetchone() or {}

    return {
        "total_orders": int(row.get("total_orders", 0)),
        "total_paid_revenue": float(row.get("total_paid_revenue", 0.0)),
        "avg_paid_order_value": float(row.get("avg_paid_order_value", 0.0)),
        "pending_payments": int(row.get("pending_payments", 0)),
        "failed_payments": int(row.get("failed_payments", 0)),
        "paid_orders": int(row.get("paid_orders", 0)),
        "cancelled_orders": int(row.get("cancelled_orders", 0)),
    }


def fetch_pipeline_counts(conn: psycopg.Connection) -> dict[str, Any]:
    """Return total processed events, failure count, and latest event timestamp."""
    query = """
        SELECT
            (SELECT COUNT(*)::bigint FROM processed_events) AS processed_count,
            (SELECT COUNT(*)::bigint FROM event_failures) AS failure_count,
            (SELECT MAX(processed_at) FROM processed_events) AS last_processed_at,
            (SELECT COUNT(DISTINCT order_id)::bigint FROM orders) AS unique_orders
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query)
        row = cur.fetchone() or {}
    return {
        "processed_count": int(row.get("processed_count", 0)),
        "failure_count": int(row.get("failure_count", 0)),
        "last_processed_at": row.get("last_processed_at"),
        "unique_orders": int(row.get("unique_orders", 0)),
    }


def fetch_order_status_distribution(
    conn: psycopg.Connection,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    order_statuses: list[str] | None = None,
    payment_statuses: list[str] | None = None,
) -> pd.DataFrame:
    where_sql, params = _build_order_where(
        start_date=start_date,
        end_date=end_date,
        order_statuses=order_statuses,
        payment_statuses=payment_statuses,
    )
    query = f"""
        SELECT
            order_status,
            COUNT(*)::bigint AS order_count,
            COALESCE(SUM(amount), 0)::float8 AS total_amount
        FROM orders
        {where_sql}
        GROUP BY order_status
        ORDER BY order_count DESC
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, params)
        rows = cur.fetchall()
    return pd.DataFrame(rows) if rows else pd.DataFrame(columns=["order_status", "order_count", "total_amount"])


def fetch_payment_status_distribution(
    conn: psycopg.Connection,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    order_statuses: list[str] | None = None,
    payment_statuses: list[str] | None = None,
) -> pd.DataFrame:
    where_sql, params = _build_order_where(
        start_date=start_date,
        end_date=end_date,
        order_statuses=order_statuses,
        payment_statuses=payment_statuses,
    )
    query = f"""
        SELECT
            payment_status,
            COUNT(*)::bigint AS order_count,
            COALESCE(SUM(amount), 0)::float8 AS total_amount
        FROM orders
        {where_sql}
        GROUP BY payment_status
        ORDER BY order_count DESC
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, params)
        rows = cur.fetchall()
    return pd.DataFrame(rows) if rows else pd.DataFrame(columns=["payment_status", "order_count", "total_amount"])


def fetch_revenue_trend(
    conn: psycopg.Connection,
    *,
    grain: str = "hour",
    start_date: date | None = None,
    end_date: date | None = None,
    order_statuses: list[str] | None = None,
    payment_statuses: list[str] | None = None,
) -> pd.DataFrame:
    allowed_grains = {"minute", "hour", "day"}
    safe_grain = grain if grain in allowed_grains else "hour"

    where_sql, params = _build_order_where(
        start_date=start_date,
        end_date=end_date,
        order_statuses=order_statuses,
        payment_statuses=payment_statuses,
    )
    query = f"""
        SELECT
            DATE_TRUNC(%s, created_at) AS period,
            COALESCE(
                SUM(CASE WHEN payment_status = 'PAID' AND order_status <> 'CANCELLED' THEN amount ELSE 0 END),
                0
            )::float8 AS paid_revenue,
            COALESCE(SUM(amount), 0)::float8 AS gross_order_value,
            COUNT(*)::bigint AS order_count
        FROM orders
        {where_sql}
        GROUP BY 1
        ORDER BY 1 ASC
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, [safe_grain, *params])
        rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(columns=["period", "paid_revenue", "gross_order_value", "order_count"])
    df = pd.DataFrame(rows)
    df["period"] = pd.to_datetime(df["period"], utc=True)
    return df


def fetch_recent_orders(
    conn: psycopg.Connection,
    *,
    limit: int = 50,
    start_date: date | None = None,
    end_date: date | None = None,
    order_statuses: list[str] | None = None,
    payment_statuses: list[str] | None = None,
) -> pd.DataFrame:
    where_sql, params = _build_order_where(
        start_date=start_date,
        end_date=end_date,
        order_statuses=order_statuses,
        payment_statuses=payment_statuses,
        table_alias="o",
    )
    query = f"""
        SELECT
            o.order_id,
            o.customer_id,
            o.amount::float8 AS amount,
            o.order_status,
            o.payment_status,
            COALESCE(i.item_count, 0)::bigint AS item_count,
            o.created_at,
            o.updated_at
        FROM orders o
        LEFT JOIN (
            SELECT order_id, SUM(quantity) AS item_count
            FROM order_items
            GROUP BY order_id
        ) i ON i.order_id = o.order_id
        {where_sql}
        ORDER BY o.updated_at DESC
        LIMIT %s
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, [*params, limit])
        rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(
            columns=[
                "order_id",
                "customer_id",
                "amount",
                "order_status",
                "payment_status",
                "item_count",
                "created_at",
                "updated_at",
            ]
        )
    df = pd.DataFrame(rows)
    df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
    df["updated_at"] = pd.to_datetime(df["updated_at"], utc=True)
    return df


def fetch_order_items(conn: psycopg.Connection, order_id: str) -> pd.DataFrame:
    query = """
        SELECT
            product_id,
            product_name,
            quantity,
            unit_price::float8 AS unit_price,
            (quantity * unit_price)::float8 AS line_total
        FROM order_items
        WHERE order_id = %s
        ORDER BY item_id ASC
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, (order_id,))
        rows = cur.fetchall()
    return pd.DataFrame(rows) if rows else pd.DataFrame(
        columns=["product_id", "product_name", "quantity", "unit_price", "line_total"]
    )


def fetch_recent_events(conn: psycopg.Connection, *, limit: int = 50) -> pd.DataFrame:
    query = """
        SELECT
            event_id,
            order_id,
            event_type,
            event_timestamp,
            processed_at
        FROM processed_events
        ORDER BY processed_at DESC
        LIMIT %s
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, (limit,))
        rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(
            columns=["event_id", "order_id", "event_type", "event_timestamp", "processed_at"]
        )
    df = pd.DataFrame(rows)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True)
    df["processed_at"] = pd.to_datetime(df["processed_at"], utc=True)
    return df


def fetch_event_type_breakdown(conn: psycopg.Connection) -> pd.DataFrame:
    query = """
        SELECT
            event_type,
            COUNT(*)::bigint AS event_count
        FROM processed_events
        GROUP BY event_type
        ORDER BY event_count DESC
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query)
        rows = cur.fetchall()
    return pd.DataFrame(rows) if rows else pd.DataFrame(columns=["event_type", "event_count"])


def fetch_event_failures(conn: psycopg.Connection, *, limit: int = 50) -> pd.DataFrame:
    query = """
        SELECT
            failure_id,
            COALESCE(event_id, '(missing)') AS event_id,
            error_message,
            retry_count,
            topic,
            kafka_partition,
            kafka_offset,
            event_payload::text AS event_payload,
            failed_at
        FROM event_failures
        ORDER BY failed_at DESC
        LIMIT %s
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, (limit,))
        rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(
            columns=[
                "failure_id",
                "event_id",
                "error_message",
                "retry_count",
                "topic",
                "kafka_partition",
                "kafka_offset",
                "event_payload",
                "failed_at",
            ]
        )
    df = pd.DataFrame(rows)
    df["failed_at"] = pd.to_datetime(df["failed_at"], utc=True)
    return df


def fetch_top_products(
    conn: psycopg.Connection,
    *,
    limit: int = 10,
    start_date: date | None = None,
    end_date: date | None = None,
) -> pd.DataFrame:
    clauses: list[str] = ["o.payment_status = 'PAID'", "o.order_status <> 'CANCELLED'"]
    params: list[Any] = []
    if start_date is not None:
        clauses.append("o.created_at >= %s")
        params.append(datetime.combine(start_date, time.min, tzinfo=timezone.utc))
    if end_date is not None:
        clauses.append("o.created_at < %s")
        params.append(datetime.combine(end_date + timedelta(days=1), time.min, tzinfo=timezone.utc))

    where_sql = f"WHERE {' AND '.join(clauses)}"
    query = f"""
        SELECT
            oi.product_id,
            oi.product_name,
            SUM(oi.quantity)::bigint AS units_sold,
            SUM(oi.quantity * oi.unit_price)::float8 AS revenue,
            COUNT(DISTINCT oi.order_id)::bigint AS orders_count
        FROM order_items oi
        INNER JOIN orders o ON o.order_id = oi.order_id
        {where_sql}
        GROUP BY oi.product_id, oi.product_name
        ORDER BY revenue DESC
        LIMIT %s
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, [*params, limit])
        rows = cur.fetchall()
    return pd.DataFrame(rows) if rows else pd.DataFrame(
        columns=["product_id", "product_name", "units_sold", "revenue", "orders_count"]
    )
