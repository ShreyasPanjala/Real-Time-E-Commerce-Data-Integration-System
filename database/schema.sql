-- ============================================================================
-- Real-Time E-Commerce Data Integration System
-- PostgreSQL Schema (Idempotent DDL)
-- ============================================================================

-- 1. Consolidated orders dimension/fact state table
CREATE TABLE IF NOT EXISTS orders (
    order_id                  VARCHAR(64) PRIMARY KEY,
    customer_id               VARCHAR(64) NOT NULL,
    amount                    NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    order_status              VARCHAR(20) NOT NULL DEFAULT 'CREATED'
                                  CHECK (order_status IN ('CREATED', 'CANCELLED')),
    payment_status            VARCHAR(20) NOT NULL DEFAULT 'PENDING'
                                  CHECK (payment_status IN ('PENDING', 'PAID', 'FAILED')),
    created_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    order_status_updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payment_status_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Normalized line items belonging to each order
CREATE TABLE IF NOT EXISTS order_items (
    item_id      BIGSERIAL PRIMARY KEY,
    order_id     VARCHAR(64) NOT NULL
                     REFERENCES orders (order_id) ON DELETE CASCADE,
    product_id   VARCHAR(64) NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    quantity     INTEGER NOT NULL CHECK (quantity > 0),
    unit_price   NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    CONSTRAINT uq_order_items_order_product UNIQUE (order_id, product_id)
);

-- 3. Idempotency & event audit ledger (committed in same txn as order changes)
CREATE TABLE IF NOT EXISTS processed_events (
    event_id        VARCHAR(128) PRIMARY KEY,
    order_id        VARCHAR(64) NOT NULL
                        REFERENCES orders (order_id) ON DELETE CASCADE,
    event_type      VARCHAR(40) NOT NULL
                        CHECK (event_type IN (
                            'ORDER_CREATED',
                            'PAYMENT_COMPLETED',
                            'PAYMENT_FAILED',
                            'ORDER_CANCELLED'
                        )),
    event_timestamp TIMESTAMPTZ NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Dead-letter / failure tracking table (never silently discard failed events)
CREATE TABLE IF NOT EXISTS event_failures (
    failure_id      BIGSERIAL PRIMARY KEY,
    event_id        VARCHAR(128),
    error_message   TEXT NOT NULL,
    event_payload   JSONB,
    retry_count     INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    topic           VARCHAR(128),
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================================
-- Analytical & Lookup Indexes
-- ============================================================================

CREATE INDEX IF NOT EXISTS idx_orders_created_at
    ON orders (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_updated_at
    ON orders (updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_orders_customer_id
    ON orders (customer_id);

CREATE INDEX IF NOT EXISTS idx_orders_order_status
    ON orders (order_status);

CREATE INDEX IF NOT EXISTS idx_orders_payment_status
    ON orders (payment_status);

CREATE INDEX IF NOT EXISTS idx_orders_status_composite
    ON orders (order_status, payment_status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id
    ON order_items (order_id);

CREATE INDEX IF NOT EXISTS idx_order_items_product_id
    ON order_items (product_id);

CREATE INDEX IF NOT EXISTS idx_processed_events_order_id
    ON processed_events (order_id);

CREATE INDEX IF NOT EXISTS idx_processed_events_processed_at
    ON processed_events (processed_at DESC);

CREATE INDEX IF NOT EXISTS idx_processed_events_event_type
    ON processed_events (event_type);

CREATE INDEX IF NOT EXISTS idx_event_failures_event_id
    ON event_failures (event_id);

CREATE INDEX IF NOT EXISTS idx_event_failures_failed_at
    ON event_failures (failed_at DESC);
