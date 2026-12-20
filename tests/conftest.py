"""Shared pytest fixtures including an isolated PostgreSQL test database."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import psycopg
import pytest

from config.settings import get_settings
from database.connection import open_single_connection
from database.init_db import apply_schema, ensure_database_exists


@dataclass
class FakeDLQPublisher:
    """In-memory DLQ recorder used by integration tests."""

    messages: list[dict[str, Any]] = field(default_factory=list)

    def publish(
        self,
        *,
        event_id: str | None,
        error_message: str,
        raw_payload: Any,
        retry_count: int = 0,
        source_topic: str | None = None,
        partition: int | None = None,
        offset: int | None = None,
    ) -> bool:
        self.messages.append(
            {
                "event_id": event_id,
                "error_message": error_message,
                "raw_payload": raw_payload,
                "retry_count": retry_count,
                "source_topic": source_topic,
                "partition": partition,
                "offset": offset,
            }
        )
        return True


@pytest.fixture
def fake_dlq() -> FakeDLQPublisher:
    return FakeDLQPublisher()


@pytest.fixture(scope="session")
def test_db_name() -> str:
    cfg = get_settings().database
    target = cfg.test_db_name
    try:
        ensure_database_exists(cfg, target)
        apply_schema(cfg, db_name_override=target)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL is not reachable for integration tests: {exc}")
    return target


@pytest.fixture
def db_conn(test_db_name: str):
    """Provide a clean PostgreSQL connection with truncated tables per test."""
    cfg = get_settings().database
    with open_single_connection(cfg, db_name_override=test_db_name) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    "TRUNCATE TABLE processed_events, order_items, orders, event_failures "
                    "RESTART IDENTITY CASCADE"
                )
        yield conn
