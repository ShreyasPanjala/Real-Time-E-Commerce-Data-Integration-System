# Local Testing & Verification Guide

## 1. Test Categories

| File | Scope | Requires PostgreSQL? |
| --- | --- | --- |
| `tests/test_event_simulator.py` | Event generation, unique IDs, item sum integrity, lifecycle ordering, seed reproducibility, fault injection | No |
| `tests/test_event_validation.py` | Valid event types, malformed JSON, missing fields, invalid event types, timestamps, negative values, amount mismatch | No |
| `tests/test_pipeline_integration.py` | End-to-end persistence, idempotency, payment updates, cancellation, out-of-order guard, UPSERT behavior, missing parent retries + DLQ, transaction atomicity rollback, dashboard SQL queries | Yes (`TEST_DB_NAME`) |

## 2. Reproducible Test Workflow

1. Copy `.env.example` to `.env` and fill in your local PostgreSQL credentials.
2. Activate the virtual environment and install dependencies:
   ```powershell
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
3. Run the complete test suite (unit + PostgreSQL integration tests):
   ```powershell
   pytest
   ```
   To run with coverage:
   ```powershell
   pytest --cov=config --cov=producer --cov=consumer --cov=database --cov=dashboard --cov-report=term-missing
   ```
4. To run only unit tests (without PostgreSQL):
   ```powershell
   pytest -m "not postgres"
   ```

## 3. Sample Fixture Verification

`tests/sample_events.json` contains 8 curated events:
- 3 `ORDER_CREATED` events (`ORD-SAMPLE-101`, `ORD-SAMPLE-102`, `ORD-SAMPLE-103`)
- 1 `PAYMENT_COMPLETED` (`ORD-SAMPLE-101` → `PAID`)
- 1 `PAYMENT_FAILED` (`ORD-SAMPLE-102` → `FAILED`)
- 1 `ORDER_CANCELLED` (`ORD-SAMPLE-103` → `CANCELLED`)
- 1 duplicate `EVT-SAMPLE-0002` (ignored via `processed_events`)
- 1 invalid `UNKNOWN_EVENT` (recorded in `event_failures` and DLQ)

Load them directly into PostgreSQL to populate the dashboard quickly:
```powershell
python -m scripts.seed_sample_events --mode direct --fixture tests/sample_events.json
```
Or publish them through Kafka when Docker Compose is running:
```powershell
python -m scripts.seed_sample_events --mode kafka --fixture tests/sample_events.json
```
