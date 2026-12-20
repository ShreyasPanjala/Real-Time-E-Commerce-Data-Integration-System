"""Environment-driven application configuration (no hardcoded credentials)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
# Load .env from repository root if present; never override explicit env vars.
load_dotenv(PROJECT_ROOT / ".env", override=False)


def _get_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer, got {raw!r}") from exc


def _get_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be a number, got {raw!r}") from exc


@dataclass(frozen=True)
class DatabaseSettings:
    host: str
    port: int
    name: str
    user: str
    password: str
    pool_min_size: int
    pool_max_size: int
    connect_timeout: int
    database_url: str | None = None
    test_db_name: str = "ecommerce_dw_test"

    def build_dsn(self, db_name_override: str | None = None) -> str:
        """Return a libpq-compatible PostgreSQL connection URI."""
        if self.database_url and db_name_override is None:
            return self.database_url
        target_db = db_name_override or self.name
        user_enc = quote_plus(self.user)
        pass_enc = quote_plus(self.password)
        auth = f"{user_enc}:{pass_enc}@" if self.password else f"{user_enc}@"
        return f"postgresql://{auth}{self.host}:{self.port}/{target_db}"

    def build_safe_display_dsn(self, db_name_override: str | None = None) -> str:
        """Return a masked DSN suitable for logging without exposing secrets."""
        target_db = db_name_override or self.name
        return f"postgresql://{self.user}:***@{self.host}:{self.port}/{target_db}"


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: tuple[str, ...]
    topic: str
    dlq_topic: str
    consumer_group: str
    auto_offset_reset: str
    client_id: str
    topic_partitions: int
    replication_factor: int
    max_retries: int
    retry_backoff_seconds: float
    poll_timeout_ms: int


@dataclass(frozen=True)
class ProducerSettings:
    event_count: int
    events_per_second: float
    seed: int | None
    duplicate_rate: float
    out_of_order_rate: float
    invalid_rate: float


@dataclass(frozen=True)
class DashboardSettings:
    refresh_seconds: int
    currency_symbol: str


@dataclass(frozen=True)
class Settings:
    database: DatabaseSettings
    kafka: KafkaSettings
    producer: ProducerSettings
    dashboard: DashboardSettings
    log_level: str
    log_format: str


def _parse_bootstrap_servers(raw: str) -> tuple[str, ...]:
    servers = tuple(item.strip() for item in raw.split(",") if item.strip())
    if not servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS must contain at least one host:port entry.")
    return servers


def load_settings() -> Settings:
    """Build a Settings instance from current environment variables."""
    raw_seed = os.getenv("PRODUCER_SEED", "").strip()
    seed = int(raw_seed) if raw_seed else None

    database = DatabaseSettings(
        host=os.getenv("DB_HOST", "localhost").strip(),
        port=_get_int("DB_PORT", 5432),
        name=os.getenv("DB_NAME", "ecommerce_dw").strip(),
        user=os.getenv("DB_USER", "postgres").strip(),
        password=os.getenv("DB_PASSWORD", ""),
        pool_min_size=_get_int("DB_POOL_MIN_SIZE", 1),
        pool_max_size=_get_int("DB_POOL_MAX_SIZE", 10),
        connect_timeout=_get_int("DB_CONNECT_TIMEOUT", 10),
        database_url=os.getenv("DATABASE_URL") or None,
        test_db_name=os.getenv("TEST_DB_NAME", "ecommerce_dw_test").strip(),
    )

    kafka = KafkaSettings(
        bootstrap_servers=_parse_bootstrap_servers(
            os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        ),
        topic=os.getenv("KAFKA_TOPIC", "ecommerce-events").strip(),
        dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "ecommerce-events-dlq").strip(),
        consumer_group=os.getenv("KAFKA_CONSUMER_GROUP", "ecommerce-integration-consumer").strip(),
        auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest").strip(),
        client_id=os.getenv("KAFKA_CLIENT_ID", "ecommerce-data-integration").strip(),
        topic_partitions=_get_int("KAFKA_TOPIC_PARTITIONS", 3),
        replication_factor=_get_int("KAFKA_REPLICATION_FACTOR", 1),
        max_retries=_get_int("KAFKA_MAX_RETRIES", 3),
        retry_backoff_seconds=_get_float("KAFKA_RETRY_BACKOFF_SECONDS", 1.0),
        poll_timeout_ms=_get_int("KAFKA_POLL_TIMEOUT_MS", 1000),
    )

    producer = ProducerSettings(
        event_count=_get_int("PRODUCER_EVENT_COUNT", 50),
        events_per_second=_get_float("PRODUCER_EVENTS_PER_SECOND", 2.0),
        seed=seed,
        duplicate_rate=_get_float("PRODUCER_DUPLICATE_RATE", 0.05),
        out_of_order_rate=_get_float("PRODUCER_OUT_OF_ORDER_RATE", 0.05),
        invalid_rate=_get_float("PRODUCER_INVALID_RATE", 0.03),
    )

    dashboard = DashboardSettings(
        refresh_seconds=max(1, _get_int("DASHBOARD_REFRESH_SECONDS", 5)),
        currency_symbol=os.getenv("CURRENCY_SYMBOL", "₹"),
    )

    return Settings(
        database=database,
        kafka=kafka,
        producer=producer,
        dashboard=dashboard,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper().strip(),
        log_format=os.getenv("LOG_FORMAT", "text").lower().strip(),
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings."""
    return load_settings()
