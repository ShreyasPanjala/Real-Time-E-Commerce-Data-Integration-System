# System Architecture

## 1. End-to-End Streaming Architecture

```mermaid
flowchart LR
    subgraph SIM["Event Generation Layer"]
        S["Python Event Simulator\n(producer/simulator.py)"]
        P["Kafka Producer\n(key = order_id, acks=all)"]
        S --> P
    end

    subgraph KAFKA["Apache Kafka (KRaft Mode — No Zookeeper)"]
        T["Topic: ecommerce-events\n(3 partitions)"]
        DLQ["DLQ Topic: ecommerce-events-dlq\n(1 partition)"]
    end

    subgraph CONS["Stream Processing Layer"]
        C["Kafka Consumer\n(enable_auto_commit=False)"]
        V["Schema & Type Validator\n(consumer/validator.py)"]
        PR["Transactional Event Processor\n(consumer/processor.py)"]
        C --> V
        V -- "Valid" --> PR
        V -- "Invalid / Malformed" --> DLQ
    end

    subgraph PG["PostgreSQL Database"]
        O[("orders\n(PK: order_id)")]
        OI[("order_items\n(UQ: order_id, product_id)")]
        PE[("processed_events\n(PK: event_id)")]
        EF[("event_failures\n(Failure Ledger)")]
    end

    subgraph UI["Analytics & Presentation Layer"]
        ST["Streamlit Dashboard\n(Auto-refresh fragment)"]
        PL["Plotly Charts\n(Revenue, Status, Products)"]
        ST --> PL
    end

    P -- "JSON UTF-8\nPartitioned by order_id" --> T
    T --> C
    PR -- "Atomic Transaction\n(UPSERT + Ledger)" --> O
    PR --> OI
    PR --> PE
    PR -- "Retries Exhausted" --> DLQ
    V -- "Persist Error" --> EF
    PR -- "Persist Error" --> EF
    O -- "Live SQL Queries" --> ST
    OI --> ST
    PE --> ST
    EF --> ST
```

## 2. Event Processing Sequence (Idempotent & Atomic)

```mermaid
sequenceDiagram
    autonumber
    participant Prod as Kafka Producer
    participant K as Kafka (ecommerce-events)
    participant Cons as Kafka Consumer
    participant Proc as EventProcessor
    participant DB as PostgreSQL
    participant DLQ as Kafka DLQ

    Prod->>K: Publish JSON event (key=order_id)
    Cons->>K: poll() batch of records
    Cons->>Proc: process_raw_message(raw_value)
    Proc->>Proc: Deserialize JSON & validate schema/types

    alt Invalid payload or unknown event_type
        Proc->>DB: INSERT INTO event_failures
        Proc->>DLQ: Publish error envelope
        Cons->>K: commit(offset + 1)
    else Valid event
        Proc->>DB: BEGIN TRANSACTION
        Proc->>DB: pg_advisory_xact_lock(hashtext(order_id))
        Proc->>DB: SELECT 1 FROM processed_events WHERE event_id = ?
        alt Already processed (Duplicate)
            DB-->>Proc: Row found
            Proc->>DB: COMMIT (no-op)
            Cons->>K: commit(offset + 1)
        else New event
            Proc->>DB: Guarded INSERT ... ON CONFLICT DO UPDATE (orders / order_items)
            Proc->>DB: INSERT INTO processed_events (same transaction!)
            Proc->>DB: COMMIT TRANSACTION
            Cons->>K: commit(offset + 1)
        end
    end
```

## 3. PostgreSQL Entity-Relationship Diagram

```mermaid
erDiagram
    ORDERS ||--|{ ORDER_ITEMS : contains
    ORDERS ||--o{ PROCESSED_EVENTS : tracks

    ORDERS {
        varchar(64) order_id PK
        varchar(64) customer_id
        numeric(12_2) amount
        varchar(20) order_status
        varchar(20) payment_status
        timestamptz created_at
        timestamptz updated_at
        timestamptz order_status_updated_at
        timestamptz payment_status_updated_at
    }

    ORDER_ITEMS {
        bigserial item_id PK
        varchar(64) order_id FK
        varchar(64) product_id
        varchar(255) product_name
        integer quantity
        numeric(12_2) unit_price
    }

    PROCESSED_EVENTS {
        varchar(128) event_id PK
        varchar(64) order_id FK
        varchar(40) event_type
        timestamptz event_timestamp
        timestamptz processed_at
    }

    EVENT_FAILURES {
        bigserial failure_id PK
        varchar(128) event_id
        text error_message
        jsonb event_payload
        integer retry_count
        varchar(128) topic
        integer kafka_partition
        bigint kafka_offset
        timestamptz failed_at
    }
```

## 4. State Transition & Ordering Rules

| Event Type | Target Table(s) | Guard Condition | Result |
| --- | --- | --- | --- |
| `ORDER_CREATED` | `orders`, `order_items`, `processed_events` | Preserves newer `payment_status` / `order_status` on conflict | Inserts order + items or safely refreshes metadata |
| `PAYMENT_COMPLETED` | `orders`, `processed_events` | Requires parent order; `event_timestamp >= payment_status_updated_at` | Updates `payment_status = 'PAID'` |
| `PAYMENT_FAILED` | `orders`, `processed_events` | Requires parent order; `event_timestamp >= payment_status_updated_at` AND current status `<> 'PAID'` | Updates `payment_status = 'FAILED'` |
| `ORDER_CANCELLED` | `orders`, `processed_events` | Requires parent order; `event_timestamp >= order_status_updated_at` | Updates `order_status = 'CANCELLED'` |
| Missing parent order | `event_failures` + DLQ | Retries up to `KAFKA_MAX_RETRIES` with exponential backoff | Recorded in `event_failures` and forwarded to DLQ |
| Invalid JSON / schema | `event_failures` + DLQ | Immediate (non-retryable) | Recorded in `event_failures` and forwarded to DLQ |
