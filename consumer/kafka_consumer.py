"""Continuous Apache Kafka consumer synchronizing events into PostgreSQL.

Guarantees at-least-once processing with idempotency:
- enable_auto_commit=False
- Manual offset commit ONLY AFTER the PostgreSQL transaction commits
  (or after unrecoverable failures are persisted in event_failures + DLQ).
- Reconnects with exponential backoff on transient PostgreSQL outages without
  advancing Kafka offsets.

Usage:
    python -m consumer.kafka_consumer
"""

from __future__ import annotations

import logging
import signal
import time
from typing import Any

import psycopg
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
from kafka.errors import KafkaError

from config.constants import (
    OUTCOME_DUPLICATE,
    OUTCOME_FAILED,
    OUTCOME_PROCESSED,
    OUTCOME_SKIPPED_STATE,
    OUTCOME_STALE,
)
from config.logging_config import configure_logging
from config.settings import KafkaSettings, Settings, get_settings
from consumer.dlq import KafkaDLQPublisher
from consumer.processor import EventProcessor
from database.connection import open_single_connection

logger = logging.getLogger(__name__)


def build_kafka_consumer(kafka_settings: KafkaSettings) -> KafkaConsumer:
    """Create a Kafka consumer with manual offset commit control."""
    return KafkaConsumer(
        kafka_settings.topic,
        bootstrap_servers=list(kafka_settings.bootstrap_servers),
        group_id=kafka_settings.consumer_group,
        client_id=f"{kafka_settings.client_id}-consumer",
        auto_offset_reset=kafka_settings.auto_offset_reset,
        enable_auto_commit=False,
        max_poll_records=100,
    )


def run_consumer(settings: Settings | None = None, *, max_messages: int | None = None) -> dict[str, int]:
    """Consume Kafka records continuously and synchronize them into PostgreSQL."""
    cfg = settings or get_settings()
    stats = {
        OUTCOME_PROCESSED: 0,
        OUTCOME_DUPLICATE: 0,
        OUTCOME_STALE: 0,
        OUTCOME_SKIPPED_STATE: 0,
        OUTCOME_FAILED: 0,
    }
    stop_requested = False

    def _handle_stop(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        logger.info("Shutdown signal received; stopping consumer", extra={"signal": signum})
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_stop)

    logger.info(
        "Starting Kafka consumer",
        extra={
            "bootstrap_servers": ",".join(cfg.kafka.bootstrap_servers),
            "topic": cfg.kafka.topic,
            "dlq_topic": cfg.kafka.dlq_topic,
            "group_id": cfg.kafka.consumer_group,
            "db_dsn": cfg.database.build_safe_display_dsn(),
        },
    )

    consumer = build_kafka_consumer(cfg.kafka)
    dlq_publisher = KafkaDLQPublisher(cfg.kafka)
    processor = EventProcessor(
        dlq_publisher=dlq_publisher,
        max_retries=cfg.kafka.max_retries,
        retry_backoff_seconds=cfg.kafka.retry_backoff_seconds,
    )
    conn: psycopg.Connection | None = None
    total_seen = 0

    def _ensure_conn() -> psycopg.Connection:
        nonlocal conn
        backoff = 1.0
        while not stop_requested:
            if conn is not None and not conn.closed:
                return conn
            try:
                conn = open_single_connection(cfg.database)
                logger.info("Consumer connected to PostgreSQL")
                return conn
            except psycopg.OperationalError as exc:
                logger.error(
                    "PostgreSQL connection failed; retrying",
                    extra={"error": str(exc), "backoff_seconds": backoff},
                )
                time.sleep(backoff)
                backoff = min(backoff * 2, 15.0)
        raise RuntimeError("Consumer stopped while reconnecting to PostgreSQL")

    try:
        while not stop_requested:
            records_by_tp = consumer.poll(timeout_ms=cfg.kafka.poll_timeout_ms)
            if not records_by_tp:
                continue

            for tp, records in records_by_tp.items():
                for record in records:
                    if stop_requested:
                        break

                    # Keep retrying this exact record if PostgreSQL drops transiently;
                    # NEVER commit its Kafka offset until PostgreSQL durably records it.
                    while not stop_requested:
                        try:
                            active_conn = _ensure_conn()
                            result = processor.process_raw_message(
                                active_conn,
                                record.value,
                                topic=record.topic,
                                partition=record.partition,
                                offset=record.offset,
                            )
                            break
                        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                            logger.error(
                                "Transient PostgreSQL error; keeping offset uncommitted and retrying",
                                extra={
                                    "topic": record.topic,
                                    "partition": record.partition,
                                    "offset": record.offset,
                                    "error": str(exc),
                                },
                            )
                            if conn is not None:
                                try:
                                    conn.close()
                                except Exception:
                                    pass
                                conn = None
                            time.sleep(cfg.kafka.retry_backoff_seconds)
                    else:
                        break

                    # Commit offset for this exact record ONLY after DB transaction succeeded.
                    next_offset = OffsetAndMetadata(record.offset + 1, "")
                    try:
                        consumer.commit(offsets={TopicPartition(tp.topic, tp.partition): next_offset})
                    except KafkaError as exc:
                        logger.error(
                            "Failed to commit Kafka offset (safe due to DB idempotency)",
                            extra={
                                "topic": tp.topic,
                                "partition": tp.partition,
                                "offset": record.offset + 1,
                                "error": str(exc),
                            },
                        )

                    stats[result.outcome] = stats.get(result.outcome, 0) + 1
                    total_seen += 1

                    if max_messages is not None and total_seen >= max_messages:
                        logger.info("Reached max_messages limit", extra={"processed": total_seen})
                        stop_requested = True
                        break
    finally:
        if conn is not None and not conn.closed:
            conn.close()
        dlq_publisher.close()
        consumer.close()
        logger.info("Kafka consumer stopped cleanly", extra=stats)

    return stats


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    run_consumer(settings)


if __name__ == "__main__":
    main()
