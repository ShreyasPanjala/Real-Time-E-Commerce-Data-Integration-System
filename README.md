# Real-Time E-Commerce Data Integration System

A production-style, near-real-time e-commerce data integration pipeline that captures order and payment lifecycle events via **Apache Kafka (KRaft mode)**, validates and processes them with an idempotent **Python** consumer, synchronizes consolidated state into **PostgreSQL** using incremental loading and `INSERT ... ON CONFLICT DO UPDATE` UPSERT operations, and visualizes live business KPIs in **Streamlit** and **Plotly**.

> **Academic Context:** Developed for *Data Warehousing and Mining (25AD2203E)*, A.Y. 2026–2027, Department of Artificial Intelligence & Data Science (Team 12, Section 12).

---

## Project Objective

Build an end-to-end streaming data integration pipeline that reliably captures evolving e-commerce order and payment records, prevents duplicate processing and stale state overwrites, preserves a complete audit trail and dead-letter failure log, and serves accurate, near-real-time SQL analytics—without full database reloads.

## Problem Statement

Traditional batch ETL jobs periodically truncate and reload entire operational tables, introducing reporting latency, unnecessary database load, and fragile failure recovery. In e-commerce operations, order creation, payment completions, failed payment retries, and cancellations arrive continuously and occasionally duplicate or arrive out of order. This project addresses those challenges through event-driven ingestion, partition-ordered streaming, database-backed idempotency, transactional incremental UPSERTs, and dead-letter handling.

---

## Architecture

```mermaid
flowchart LR
    Sim["Python Event Simulator\n(producer/simulator.py)"] --> Prod["Kafka Producer\n(key=order_id, acks=all)"]
    Prod -->|"JSON Events"| Topic[("Apache Kafka KRaft\necommerce-events\n(3 partitions)")]
    Topic --> Cons["Kafka Consumer\n(manual commit)"]
    Cons --> Val["Schema Validator\n(consumer/validator.py)"]
    Val -->|"Valid"| Proc["Event Processor\n(single DB txn)"]
    Val -->|"Invalid"| DLQ[("Kafka DLQ\necommerce-events-dlq")]
    Proc -->|"UPSERT"| Orders[("PostgreSQL\norders & order_items")]
    Proc -->|"Same Txn"| Ledger[("PostgreSQL\nprocessed_events")]
    Proc -->|"Exhausted Retries"| DLQ
    Val --> Failures[("PostgreSQL\nevent_failures")]
    Proc --> Failures
    Orders --> Dash["Streamlit + Plotly\nLive Dashboard"]
    Ledger --> Dash
    Failures --> Dash
```

Additional sequence and ER diagrams are available in [docs/architecture.md](docs/architecture.md).

---

## Technology Stack

| Layer | Technology | Purpose |
| --- | --- | --- |
| Language | Python 3.12+ | Modular producer, consumer, repository, and analytics code |
| Event Streaming | Apache Kafka 3.9 (KRaft) | Partition-ordered streaming without Zookeeper |
| Containerization | Docker Compose | Reproducible local Kafka + PostgreSQL stack |
| Database | PostgreSQL (16/17/18) | ACID transactional storage, constraints, indexing, SQL analytics |
| DB Driver | Psycopg 3 (`psycopg[binary,pool]`) | Connection pooling, explicit transactions, parameterized SQL |
| Kafka Client | `kafka-python-ng` | Durable producer (`acks="all"`) and manual-commit consumer |
| Dashboard | Streamlit + Plotly + Pandas | Auto-refreshing live KPI dashboard powered solely by SQL |
| Testing | Pytest | Unit & real PostgreSQL integration test suite |
| Config & Logging | `python-dotenv`, `logging` | Environment-driven credentials and structured text/JSON logs |

---

## Project Structure

```text
Real-Time-E-Commerce-Data-Integration-System/
├── config/
│   ├── __init__.py
│   ├── constants.py          # Event types, statuses, outcome labels
│   ├── logging_config.py     # Structured text / JSON logger configuration
│   └── settings.py           # Environment-driven Settings dataclasses
├── producer/
│   ├── __init__.py
│   ├── catalog.py            # Realistic products, customers, payment methods
│   ├── simulator.py          # Stateful lifecycle simulator + fault injection
│   └── kafka_producer.py     # CLI publishing JSON keyed by order_id
├── consumer/
│   ├── __init__.py
│   ├── validator.py          # JSON decoding & strict schema/type validation
│   ├── dlq.py                # Dead-letter queue publisher
│   ├── processor.py          # Transactional processor (idempotency + retries)
│   └── kafka_consumer.py     # Continuous manual-commit Kafka consumer
├── database/
│   ├── __init__.py
│   ├── schema.sql            # Idempotent DDL: tables, FKs, checks, indexes
│   ├── connection.py         # Psycopg 3 connection pool & helpers
│   ├── init_db.py            # Database & schema initializer CLI
│   └── repository.py         # Guarded PostgreSQL UPSERT & audit repositories
├── dashboard/
│   ├── __init__.py
│   ├── queries.py            # Live parameterized SQL analytical queries
│   └── app.py                # Auto-refreshing Streamlit + Plotly dashboard
├── scripts/
│   ├── create_topics.py      # Idempotent Kafka topic creation CLI
│   ├── seed_sample_events.py # Load sample events via Kafka or directly
│   └── replay_dlq.py         # Inspect & replay records from event_failures
├── tests/
│   ├── conftest.py           # PostgreSQL test DB fixtures + FakeDLQPublisher
│   ├── sample_events.json    # Curated sample fixture covering all event types
│   ├── test_event_simulator.py
│   ├── test_event_validation.py
│   └── test_pipeline_integration.py
├── docs/
│   ├── architecture.md       # Mermaid architecture, sequence, and ER diagrams
│   └── testing_guide.md      # Reproducible local testing workflow
├── .streamlit/
│   └── config.toml           # Clean light dashboard theme
├── docker-compose.yml        # Kafka (KRaft) + kafka-init + PostgreSQL + app profile
├── Dockerfile                # Container image for optional full-stack Compose run
├── pytest.ini
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## Database Schema

Defined idempotently in [database/schema.sql](database/schema.sql):

1. **`orders`** — Consolidated current state of each order.
   - Columns: `order_id` (PK), `customer_id`, `amount` (`CHECK >= 0`), `order_status` (`CREATED` | `CANCELLED`), `payment_status` (`PENDING` | `PAID` | `FAILED`), `created_at`, `updated_at`, `order_status_updated_at`, `payment_status_updated_at`.
2. **`order_items`** — Normalized line items per order.
   - Columns: `item_id` (PK), `order_id` (FK → `orders`), `product_id`, `product_name`, `quantity` (`CHECK > 0`), `unit_price` (`CHECK >= 0`).
   - Unique constraint: `(order_id, product_id)` prevents duplicate line items on replays.
3. **`processed_events`** — Idempotency & event audit ledger.
   - Columns: `event_id` (PK), `order_id` (FK → `orders`), `event_type`, `event_timestamp`, `processed_at`.
4. **`event_failures`** — Durable failure & dead-letter tracking table.
   - Columns: `failure_id` (PK), `event_id` (indexed), `error_message`, `event_payload` (`JSONB`), `retry_count`, `topic`, `kafka_partition`, `kafka_offset`, `failed_at`.

Indexes cover `created_at`, `updated_at`, `customer_id`, `order_status`, `payment_status`, composite `(order_status, payment_status, created_at DESC)`, `order_id`, `product_id`, `processed_at`, `event_type`, and `failed_at`.

---

## Kafka Producer & Consumer Workflow

### Producer (`producer/kafka_producer.py`)
- Generates realistic multi-item order lifecycles (`ORDER_CREATED`, `PAYMENT_COMPLETED`, `PAYMENT_FAILED`, `ORDER_CANCELLED`).
- Uses **`order_id` as the Kafka message key** so all events for the same order route to the same partition and preserve ordering.
- Publishes UTF-8 JSON with `acks="all"`, retries, and configurable rate (`--rate`), total count (`--count` or `--continuous`), seed (`--seed`), and fault-injection rates (`--duplicate-rate`, `--out-of-order-rate`, `--invalid-rate`).

### Consumer (`consumer/kafka_consumer.py` & `consumer/processor.py`)
- Runs with **`enable_auto_commit=False`**.
- Deserializes JSON and validates required fields, event types, ISO-8601 UTC timestamps, positive quantities/amounts, and `amount == sum(items)`.
- Acquires a transaction-scoped advisory lock (`pg_advisory_xact_lock(hashtext(order_id))`) per order to safely serialize concurrent updates.
- Commits order mutations and `processed_events` inside **one PostgreSQL transaction**, and commits Kafka offsets **only after PostgreSQL commits**.
- On missing parent orders, retries with exponential backoff (`KAFKA_MAX_RETRIES`); once exhausted—or on invalid events—records the failure in `event_failures` **and** publishes an envelope to `ecommerce-events-dlq`.
- On transient PostgreSQL outages, keeps Kafka offsets uncommitted and reconnects with backoff.

---

## Incremental Loading, UPSERT & Idempotency

- **Incremental loading:** Only newly arrived Kafka events are processed; the analytical tables are never truncated or reloaded from scratch.
- **UPSERT implementation:** `database/repository.py` uses PostgreSQL `INSERT ... ON CONFLICT DO UPDATE` with explicit temporal guards (`order_status_updated_at`, `payment_status_updated_at`) so older or replayed events never clobber newer states, and `PAYMENT_FAILED` never downgrades an already `PAID` order.
- **Database-backed idempotency:** Every successfully processed `event_id` is inserted into `processed_events` within the exact same database transaction as the `orders`/`order_items` change. Re-delivering any event with an existing `event_id` safely returns `DUPLICATE` with zero side effects.

---

## Setup Instructions

### 1. Prerequisites
- Python 3.11+ (tested on Python 3.14 and 3.12 container)
- Docker Desktop (for running Apache Kafka KRaft and PostgreSQL via Compose) **or** a local PostgreSQL instance (plus optional native Kafka)

### 2. Clone & Configure Environment
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
```
Edit `.env` and set your PostgreSQL password (`DB_PASSWORD`). **Never commit `.env`.**

### 3. Start Kafka (KRaft) & PostgreSQL
```powershell
docker compose up -d postgres kafka kafka-init
```
Wait until `ecommerce-kafka` and `ecommerce-postgres` report `healthy`:
```powershell
docker compose ps
```

### 4. Initialize PostgreSQL Schema (if not using Docker's auto-init)
```powershell
python -m database.init_db --create-database
```

---

## How to Run the Application

Open three terminals with `.venv` activated:

**Terminal 1 — Start the Kafka Consumer:**
```powershell
python -m consumer.kafka_consumer
```

**Terminal 2 — Run the Event Simulator / Kafka Producer:**
```powershell
# Publish 60 events at 2 events/sec with injected duplicates, out-of-order, and invalid events
python -m producer.kafka_producer --count 60 --rate 2 --seed 42 --duplicate-rate 0.08 --out-of-order-rate 0.06 --invalid-rate 0.04

# Or run continuously:
python -m producer.kafka_producer --continuous --rate 1.5
```

**Terminal 3 — Launch the Streamlit Dashboard:**
```powershell
streamlit run dashboard/app.py
```
Open `http://localhost:8501`. The dashboard auto-refreshes live metrics, Plotly charts, recent orders (with line-item inspector), processed event ledger, and failure logs directly from PostgreSQL.

### Optional: Replay Dead-Letter / Failed Events
```powershell
python -m scripts.replay_dlq --list
python -m scripts.replay_dlq --failure-id 1
```

### Optional: Full-Stack Docker Compose Run
```powershell
docker compose --profile app up --build
```

---

## How to Test the Application

See [docs/testing_guide.md](docs/testing_guide.md) for full details.

```powershell
# Run all unit + PostgreSQL integration tests
pytest

# Run with coverage report
pytest --cov=config --cov=producer --cov=consumer --cov=database --cov=dashboard --cov-report=term-missing

# Quick unit-only run (no database required)
pytest -m "not postgres"
```

To populate the dashboard quickly using the curated fixture without starting Kafka:
```powershell
python -m scripts.seed_sample_events --mode direct --fixture tests/sample_events.json
```

---

## Verification Status

### Verified End-to-End (Local Windows + Docker Desktop + PostgreSQL 18)
- **Automated Test Suite (`pytest`):** `32 passed` (23 unit tests + 9 real PostgreSQL integration tests against `ecommerce_dw_test`), covering event generation, schema validation, idempotency, payment updates, cancellation, out-of-order protection, guarded UPSERTs, missing parent retries + DLQ, transaction atomicity rollback, and dashboard SQL queries.
- **Apache Kafka KRaft (`apache/kafka:3.9.0`):** Started via `docker compose up -d kafka kafka-init` (healthy on `localhost:9092`), topics `ecommerce-events` (3 partitions) and `ecommerce-events-dlq` (1 partition) created idempotently and confirmed via `python -m scripts.create_topics`.
- **Live Kafka End-to-End Lifecycle:** Verified `ORDER_CREATED` → `PAYMENT_COMPLETED` → `ORDER_CANCELLED` → duplicate `PAYMENT_COMPLETED` → invalid event published via `producer.kafka_producer` (all routed to the same Kafka partition `{1}` via `key=order_id`), consumed by `consumer.kafka_consumer` (`PROCESSED=3`, `DUPLICATE=1`, `FAILED=1`), persisted accurately to PostgreSQL (`orders`, `order_items`, `processed_events`, `event_failures`), and confirmed the invalid event envelope arrived in Kafka topic `ecommerce-events-dlq`.
- **Streamlit Dashboard (`dashboard/app.py`):** Verified via `AppTest` against live `ecommerce_dw` with 0 exceptions, 3 Plotly charts, live SQL KPIs matching `top_products` revenue sums exactly (`₹194,464.00`), and cancelled orders excluded from paid revenue.

### Remaining / Not Executed in This Environment
- **Containerized PostgreSQL (`postgres` service in `docker-compose.yml`):** Validated via `docker compose config`; not started simultaneously because local PostgreSQL 18 occupies port `5432`.
- **Optional `--profile app` Docker image build (`Dockerfile`):** Not built or started in this verification pass (producer, consumer, and dashboard were executed directly from `.venv`).
- **Live browser screenshots:** Placeholders are provided below for capturing your own UI screenshots after starting Streamlit.

---

## Screenshots

> Add screenshots from your live run inside `docs/screenshots/` and link them below:

| View | Screenshot |
| --- | --- |
| Live KPI Overview & Revenue Trends | `docs/screenshots/dashboard_overview.png` *(add after running)* |
| Recent Orders & Line-Item Inspector | `docs/screenshots/recent_orders.png` *(add after running)* |
| Event Activity & Dead-Letter Log | `docs/screenshots/event_activity_dlq.png` *(add after running)* |
| Producer & Consumer Terminal Logs | `docs/screenshots/kafka_pipeline_logs.png` *(add after running)* |

---

## Team & Academic Credits

Submitted for **Data Warehousing and Mining (25AD2203E)**, A.Y. 2026–2027, Department of Artificial Intelligence & Data Science, Hyderabad.

- **Shreyas Panjala** (`2520080001`)
- **Abhinav Sunkara** (`2520080043`)
- **Ch Karthikeya** (`2520080022`)
- **Faculty Guide:** Dr. Dyuthi Banerjee, Assistant Professor, Dept. of AI & DS
