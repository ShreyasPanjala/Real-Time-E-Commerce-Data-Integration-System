"""Real-Time E-Commerce Data Integration System — Streamlit Analytics Dashboard.

All KPIs, charts, and tables query PostgreSQL directly (zero hardcoded metrics).
Uses @st.fragment(run_every=...) for smooth periodic live refreshes without
losing sidebar filter state.

Run:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

# Ensure project root is importable when launched via `streamlit run dashboard/app.py`
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from psycopg_pool import ConnectionPool

from config.constants import (
    ORDER_STATUS_CANCELLED,
    ORDER_STATUS_CREATED,
    PAYMENT_STATUS_FAILED,
    PAYMENT_STATUS_PAID,
    PAYMENT_STATUS_PENDING,
)
from config.settings import get_settings
from dashboard import queries

ORDER_STATUS_COLORS = {
    ORDER_STATUS_CREATED: "#0F766E",
    ORDER_STATUS_CANCELLED: "#DC2626",
}

PAYMENT_STATUS_COLORS = {
    PAYMENT_STATUS_PAID: "#0F766E",
    PAYMENT_STATUS_PENDING: "#D97706",
    PAYMENT_STATUS_FAILED: "#DC2626",
}

EVENT_TYPE_COLORS = {
    "ORDER_CREATED": "#2563EB",
    "PAYMENT_COMPLETED": "#0F766E",
    "PAYMENT_FAILED": "#DC2626",
    "ORDER_CANCELLED": "#D97706",
}

st.set_page_config(
    page_title="Real-Time E-Commerce Data Integration",
    page_icon=":material/monitoring:",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_resource(show_spinner=False)
def get_db_pool() -> ConnectionPool:
    """Create and cache a PostgreSQL connection pool for the dashboard process."""
    cfg = get_settings().database
    return ConnectionPool(
        conninfo=cfg.build_dsn(),
        min_size=0,
        max_size=5,
        timeout=min(cfg.connect_timeout, 3),
        open=True,
    )


def _format_currency(value: float, symbol: str) -> str:
    return f"{symbol}{value:,.2f}"


def _build_donut_figure(
    df: pd.DataFrame,
    *,
    names_col: str,
    values_col: str,
    color_map: dict[str, str],
) -> go.Figure:
    fig = px.pie(
        df,
        names=names_col,
        values=values_col,
        hole=0.58,
        color=names_col,
        color_discrete_map=color_map,
    )
    fig.update_traces(
        textposition="inside",
        textinfo="percent+label",
        hovertemplate="<b>%{label}</b><br>Orders: %{value:,}<br>Share: %{percent}<extra></extra>",
    )
    fig.update_layout(
        margin=dict(t=12, b=12, l=12, r=12),
        legend=dict(orientation="h", yanchor="bottom", y=-0.18, xanchor="center", x=0.5),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=310,
    )
    return fig


def _build_revenue_trend_figure(df: pd.DataFrame, *, currency_symbol: str) -> go.Figure:
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=df["period"],
            y=df["gross_order_value"],
            name="Gross Order Value",
            mode="lines+markers",
            line=dict(color="#94A3B8", width=2, dash="dot"),
            hovertemplate=f"<b>%{{x|%Y-%m-%d %H:%M UTC}}</b><br>Gross: {currency_symbol}%{{y:,.2f}}<extra></extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=df["period"],
            y=df["paid_revenue"],
            name="Paid Revenue",
            mode="lines+markers",
            fill="tozeroy",
            fillcolor="rgba(15, 118, 110, 0.14)",
            line=dict(color="#0F766E", width=2.8),
            hovertemplate=f"<b>%{{x|%Y-%m-%d %H:%M UTC}}</b><br>Paid: {currency_symbol}%{{y:,.2f}}<extra></extra>",
        )
    )
    fig.update_layout(
        margin=dict(t=16, b=16, l=12, r=12),
        xaxis_title="Time (UTC)",
        yaxis_title=f"Amount ({currency_symbol})",
        hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=340,
        xaxis=dict(showgrid=False),
        yaxis=dict(showgrid=True, gridcolor="#E2E8F0"),
    )
    return fig


def _load_snapshot(
    *,
    start_date: date | None,
    end_date: date | None,
    order_statuses: list[str],
    payment_statuses: list[str],
    trend_grain: str,
) -> dict[str, Any]:
    pool = get_db_pool()
    with pool.connection() as conn:
        return {
            "kpis": queries.fetch_kpis(
                conn,
                start_date=start_date,
                end_date=end_date,
                order_statuses=order_statuses,
                payment_statuses=payment_statuses,
            ),
            "pipeline": queries.fetch_pipeline_counts(conn),
            "order_dist": queries.fetch_order_status_distribution(
                conn,
                start_date=start_date,
                end_date=end_date,
                order_statuses=order_statuses,
                payment_statuses=payment_statuses,
            ),
            "payment_dist": queries.fetch_payment_status_distribution(
                conn,
                start_date=start_date,
                end_date=end_date,
                order_statuses=order_statuses,
                payment_statuses=payment_statuses,
            ),
            "trend": queries.fetch_revenue_trend(
                conn,
                grain=trend_grain,
                start_date=start_date,
                end_date=end_date,
                order_statuses=order_statuses,
                payment_statuses=payment_statuses,
            ),
        }


def _render_overview_kpis(kpis: dict[str, Any], trend_df: pd.DataFrame, symbol: str) -> None:
    rev_spark = trend_df["paid_revenue"].tail(20).tolist() if not trend_df.empty else None
    ord_spark = trend_df["order_count"].tail(20).tolist() if not trend_df.empty else None

    with st.container(horizontal=True):
        st.metric(
            "Total Orders",
            f"{kpis['total_orders']:,}",
            border=True,
            chart_data=ord_spark if ord_spark and len(ord_spark) > 1 else None,
            chart_type="bar",
        )
        st.metric(
            "Total Paid Revenue",
            _format_currency(kpis["total_paid_revenue"], symbol),
            delta=f"Avg {_format_currency(kpis['avg_paid_order_value'], symbol)}",
            delta_color="off",
            help="Sum of amounts for non-cancelled orders with payment_status = 'PAID'.",
            border=True,
            chart_data=rev_spark if rev_spark and len(rev_spark) > 1 else None,
            chart_type="line",
        )
        st.metric(
            "Pending Payments",
            f"{kpis['pending_payments']:,}",
            border=True,
        )
        st.metric(
            "Failed Payments",
            f"{kpis['failed_payments']:,}",
            border=True,
        )
        st.metric(
            "Cancelled Orders",
            f"{kpis['cancelled_orders']:,}",
            border=True,
        )


def _render_dashboard_body(
    *,
    start_date: date | None,
    end_date: date | None,
    order_statuses: list[str],
    payment_statuses: list[str],
    trend_grain: str,
    symbol: str,
    rows_limit: int,
) -> None:
    try:
        snapshot = _load_snapshot(
            start_date=start_date,
            end_date=end_date,
            order_statuses=order_statuses,
            payment_statuses=payment_statuses,
            trend_grain=trend_grain,
        )
    except Exception as exc:
        st.error(
            f"Unable to query PostgreSQL. Check your `.env` settings and ensure PostgreSQL is running.\n\n"
            f"Details: `{exc}`"
        )
        return

    kpis = snapshot["kpis"]
    pipeline = snapshot["pipeline"]
    trend_df = snapshot["trend"]

    last_ts = pipeline["last_processed_at"]
    last_label = (
        last_ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        if last_ts is not None
        else "No events processed yet"
    )
    refreshed_at = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    st.caption(
        f":material/database: PostgreSQL Live  ·  "
        f"**{pipeline['processed_count']:,}** processed events  ·  "
        f"**{pipeline['failure_count']:,}** recorded failures  ·  "
        f"Last event: `{last_label}`  ·  "
        f"Refreshed: `{refreshed_at}`"
    )

    _render_overview_kpis(kpis, trend_df, symbol)

    tab_overview, tab_orders, tab_events, tab_products = st.tabs(
        [
            ":material/analytics: Overview",
            ":material/receipt_long: Recent Orders",
            ":material/stream: Event Activity & DLQ",
            ":material/inventory_2: Top Products",
        ],
        on_change="rerun",
    )

    if tab_overview.open:
        with tab_overview:
            with st.container(border=True):
                st.subheader("Revenue Trends Over Time")
                if trend_df.empty:
                    st.info("No order records match the current filters yet. Run the Kafka producer and consumer to stream live events.")
                else:
                    st.plotly_chart(
                        _build_revenue_trend_figure(trend_df, currency_symbol=symbol),
                        width="stretch",
                    )

            col_order_dist, col_payment_dist = st.columns(2)
            with col_order_dist:
                with st.container(border=True):
                    st.subheader("Order Status Distribution")
                    order_dist_df = snapshot["order_dist"]
                    if order_dist_df.empty:
                        st.info("No orders available for distribution chart.")
                    else:
                        st.plotly_chart(
                            _build_donut_figure(
                                order_dist_df,
                                names_col="order_status",
                                values_col="order_count",
                                color_map=ORDER_STATUS_COLORS,
                            ),
                            width="stretch",
                        )

            with col_payment_dist:
                with st.container(border=True):
                    st.subheader("Payment Status Distribution")
                    payment_dist_df = snapshot["payment_dist"]
                    if payment_dist_df.empty:
                        st.info("No payment records available for distribution chart.")
                    else:
                        st.plotly_chart(
                            _build_donut_figure(
                                payment_dist_df,
                                names_col="payment_status",
                                values_col="order_count",
                                color_map=PAYMENT_STATUS_COLORS,
                            ),
                            width="stretch",
                        )

    if tab_orders.open:
        with tab_orders:
            pool = get_db_pool()
            with pool.connection() as conn:
                orders_df = queries.fetch_recent_orders(
                    conn,
                    limit=rows_limit,
                    start_date=start_date,
                    end_date=end_date,
                    order_statuses=order_statuses,
                    payment_statuses=payment_statuses,
                )

            with st.container(border=True):
                st.subheader(f"Recent Orders (Latest {rows_limit})")
                if orders_df.empty:
                    st.info("No orders match the selected filters.")
                else:
                    st.dataframe(
                        orders_df,
                        hide_index=True,
                        column_config={
                            "order_id": st.column_config.TextColumn("Order ID"),
                            "customer_id": st.column_config.TextColumn("Customer ID"),
                            "amount": st.column_config.NumberColumn("Amount", format=f"{symbol}%.2f"),
                            "order_status": st.column_config.TextColumn("Order Status"),
                            "payment_status": st.column_config.TextColumn("Payment Status"),
                            "item_count": st.column_config.NumberColumn("Items", format="%d"),
                            "created_at": st.column_config.DatetimeColumn("Created (UTC)", format="YYYY-MM-DD HH:mm:ss"),
                            "updated_at": st.column_config.DatetimeColumn("Updated (UTC)", format="YYYY-MM-DD HH:mm:ss"),
                        },
                    )

                    selected_order = st.selectbox(
                        "Inspect order line items",
                        options=orders_df["order_id"].tolist(),
                        index=0,
                    )
                    if selected_order:
                        with pool.connection() as conn:
                            items_df = queries.fetch_order_items(conn, selected_order)
                        if items_df.empty:
                            st.caption("No line items stored for this order.")
                        else:
                            st.dataframe(
                                items_df,
                                hide_index=True,
                                column_config={
                                    "product_id": "Product ID",
                                    "product_name": "Product",
                                    "quantity": st.column_config.NumberColumn("Qty", format="%d"),
                                    "unit_price": st.column_config.NumberColumn("Unit Price", format=f"{symbol}%.2f"),
                                    "line_total": st.column_config.NumberColumn("Line Total", format=f"{symbol}%.2f"),
                                },
                            )

    if tab_events.open:
        with tab_events:
            pool = get_db_pool()
            with pool.connection() as conn:
                events_df = queries.fetch_recent_events(conn, limit=rows_limit)
                event_counts_df = queries.fetch_event_type_breakdown(conn)
                failures_df = queries.fetch_event_failures(conn, limit=rows_limit)

            col_left, col_right = st.columns([1, 2])
            with col_left:
                with st.container(border=True):
                    st.subheader("Events by Type")
                    if event_counts_df.empty:
                        st.info("No processed events yet.")
                    else:
                        fig_evt = px.bar(
                            event_counts_df,
                            x="event_type",
                            y="event_count",
                            color="event_type",
                            color_discrete_map=EVENT_TYPE_COLORS,
                            labels={"event_type": "Event Type", "event_count": "Count"},
                        )
                        fig_evt.update_layout(
                            showlegend=False,
                            margin=dict(t=12, b=12, l=12, r=12),
                            paper_bgcolor="rgba(0,0,0,0)",
                            plot_bgcolor="rgba(0,0,0,0)",
                            height=280,
                            yaxis=dict(showgrid=True, gridcolor="#E2E8F0"),
                        )
                        st.plotly_chart(fig_evt, width="stretch")

            with col_right:
                with st.container(border=True):
                    st.subheader(f"Recent Processed Events (Latest {rows_limit})")
                    if events_df.empty:
                        st.info("No events in `processed_events` yet.")
                    else:
                        st.dataframe(
                            events_df,
                            hide_index=True,
                            column_config={
                                "event_id": "Event ID",
                                "order_id": "Order ID",
                                "event_type": "Event Type",
                                "event_timestamp": st.column_config.DatetimeColumn("Event Time (UTC)", format="YYYY-MM-DD HH:mm:ss"),
                                "processed_at": st.column_config.DatetimeColumn("Processed (UTC)", format="YYYY-MM-DD HH:mm:ss"),
                            },
                        )

            with st.container(border=True):
                st.subheader("Event Failures & Dead-Letter Log")
                if failures_df.empty:
                    st.success("No failed events recorded in `event_failures`.")
                else:
                    st.dataframe(
                        failures_df,
                        hide_index=True,
                        column_config={
                            "failure_id": st.column_config.NumberColumn("ID", format="%d"),
                            "event_id": "Event ID",
                            "error_message": "Error",
                            "retry_count": st.column_config.NumberColumn("Retries", format="%d"),
                            "topic": "Topic",
                            "kafka_partition": st.column_config.NumberColumn("Partition", format="%d"),
                            "kafka_offset": st.column_config.NumberColumn("Offset", format="%d"),
                            "event_payload": "Payload",
                            "failed_at": st.column_config.DatetimeColumn("Failed (UTC)", format="YYYY-MM-DD HH:mm:ss"),
                        },
                    )

    if tab_products.open:
        with tab_products:
            pool = get_db_pool()
            with pool.connection() as conn:
                products_df = queries.fetch_top_products(
                    conn,
                    limit=10,
                    start_date=start_date,
                    end_date=end_date,
                )
            with st.container(border=True):
                st.subheader("Top Products by Paid Revenue")
                if products_df.empty:
                    st.info("No paid product sales match the selected date range yet.")
                else:
                    fig_prod = px.bar(
                        products_df.sort_values("revenue", ascending=True),
                        x="revenue",
                        y="product_name",
                        orientation="h",
                        color="units_sold",
                        color_continuous_scale="Teal",
                        labels={
                            "revenue": f"Paid Revenue ({symbol})",
                            "product_name": "Product",
                            "units_sold": "Units Sold",
                        },
                    )
                    fig_prod.update_layout(
                        margin=dict(t=12, b=12, l=12, r=12),
                        paper_bgcolor="rgba(0,0,0,0)",
                        plot_bgcolor="rgba(0,0,0,0)",
                        height=380,
                    )
                    st.plotly_chart(fig_prod, width="stretch")

                    st.dataframe(
                        products_df,
                        hide_index=True,
                        column_config={
                            "product_id": "Product ID",
                            "product_name": "Product Name",
                            "units_sold": st.column_config.NumberColumn("Units Sold", format="%d"),
                            "orders_count": st.column_config.NumberColumn("Orders", format="%d"),
                            "revenue": st.column_config.NumberColumn("Paid Revenue", format=f"{symbol}%.2f"),
                        },
                    )


def main() -> None:
    settings = get_settings()
    symbol = settings.dashboard.currency_symbol

    st.title("Real-Time E-Commerce Data Integration")
    st.caption(
        "Apache Kafka (KRaft) → Python Consumer (Idempotent UPSERT) → PostgreSQL → Live Analytics"
    )

    # Sidebar controls
    with st.sidebar:
        st.header(":material/filter_alt: Filters & Refresh")

        default_min, default_max = datetime.now(timezone.utc).date(), datetime.now(timezone.utc).date()
        db_online = False
        try:
            with get_db_pool().connection(timeout=2) as conn:
                default_min, default_max = queries.fetch_date_bounds(conn)
            db_online = True
        except Exception as exc:
            st.warning(f"DB connection unavailable: {exc}")

        if db_online:
            st.badge("PostgreSQL Connected", color="green", icon=":material/check_circle:")
        else:
            st.badge("PostgreSQL Offline", color="red", icon=":material/error:")

        date_selection = st.date_input(
            "Order date range (UTC)",
            value=(default_min, default_max),
            help="Filters orders, KPIs, distributions, and revenue trend by order created_at date.",
        )
        if isinstance(date_selection, tuple) and len(date_selection) == 2:
            start_date, end_date = date_selection
        elif isinstance(date_selection, tuple) and len(date_selection) == 1:
            start_date = end_date = date_selection[0]
        elif isinstance(date_selection, date):
            start_date = end_date = date_selection
        else:
            start_date, end_date = None, None

        order_statuses = st.multiselect(
            "Order status",
            options=[ORDER_STATUS_CREATED, ORDER_STATUS_CANCELLED],
            default=[ORDER_STATUS_CREATED, ORDER_STATUS_CANCELLED],
        )
        payment_statuses = st.multiselect(
            "Payment status",
            options=[PAYMENT_STATUS_PAID, PAYMENT_STATUS_PENDING, PAYMENT_STATUS_FAILED],
            default=[PAYMENT_STATUS_PAID, PAYMENT_STATUS_PENDING, PAYMENT_STATUS_FAILED],
        )
        trend_grain = st.segmented_control(
            "Revenue trend interval",
            options=["minute", "hour", "day"],
            default="hour",
            format_func=lambda v: v.capitalize(),
        ) or "hour"

        rows_limit = st.slider("Table row limit", min_value=10, max_value=200, value=50, step=10)

        st.divider()
        auto_refresh = st.toggle("Auto-refresh live data", value=True)
        refresh_seconds = st.slider(
            "Refresh interval (seconds)",
            min_value=2,
            max_value=30,
            value=settings.dashboard.refresh_seconds,
            disabled=not auto_refresh,
        )
        if st.button(":material/refresh: Refresh now", width="stretch"):
            st.rerun()

    if not db_online:
        st.error(
            "PostgreSQL is not currently reachable with the configured credentials. "
            "Copy `.env.example` to `.env`, set `DB_PASSWORD`, ensure PostgreSQL is running, "
            "and click **Refresh now** in the sidebar."
        )
        return

    if not order_statuses or not payment_statuses:
        st.info("Select at least one order status and one payment status in the sidebar to display metrics.")
        return

    if auto_refresh:
        @st.fragment(run_every=f"{refresh_seconds}s")
        def _live_panel() -> None:
            _render_dashboard_body(
                start_date=start_date,
                end_date=end_date,
                order_statuses=order_statuses,
                payment_statuses=payment_statuses,
                trend_grain=trend_grain,
                symbol=symbol,
                rows_limit=rows_limit,
            )

        _live_panel()
    else:
        _render_dashboard_body(
            start_date=start_date,
            end_date=end_date,
            order_statuses=order_statuses,
            payment_statuses=payment_statuses,
            trend_grain=trend_grain,
            symbol=symbol,
            rows_limit=rows_limit,
        )


if __name__ == "__main__":
    main()
