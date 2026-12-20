"""Kafka producer CLI publishing simulated e-commerce events to Kafka.

Events are serialized as UTF-8 JSON and keyed by `order_id` so all events
belonging to the same order land on the same Kafka partition and retain order.

Usage:
    python -m producer.kafka_producer --count 50 --rate 2
    python -m producer.kafka_producer --continuous --rate 1 --duplicate-rate 0.1
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError

from config.logging_config import configure_logging
from config.settings import KafkaSettings, get_settings
from producer.simulator import EcommerceEventSimulator

logger = logging.getLogger(__name__)


def build_kafka_producer(kafka_settings: KafkaSettings) -> KafkaProducer:
    """Create a durable JSON Kafka producer configured with acks='all' and retries."""
    return KafkaProducer(
        bootstrap_servers=list(kafka_settings.bootstrap_servers),
        client_id=f"{kafka_settings.client_id}-producer",
        key_serializer=lambda key: key.encode("utf-8") if key is not None else None,
        value_serializer=lambda value: json.dumps(value, default=str).encode("utf-8"),
        acks="all",
        retries=5,
        retry_backoff_ms=300,
        max_in_flight_requests_per_connection=1,
        compression_type="gzip",
    )


def publish_event(
    producer: KafkaProducer,
    *,
    topic: str,
    event: dict[str, Any],
    timeout_seconds: float = 10.0,
) -> tuple[int, int]:
    """Publish a single event keyed by order_id and wait for broker ack.

    Returns (partition, offset).
    """
    raw_order_id = event.get("order_id")
    message_key = str(raw_order_id) if raw_order_id else str(event.get("event_id", "unknown"))

    future = producer.send(topic, key=message_key, value=event)
    metadata = future.get(timeout=timeout_seconds)
    logger.info(
        "Published event",
        extra={
            "topic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset,
            "event_id": event.get("event_id"),
            "order_id": event.get("order_id"),
            "event_type": event.get("event_type"),
        },
    )
    return metadata.partition, metadata.offset


def run_producer(
    *,
    count: int,
    rate: float,
    continuous: bool,
    seed: int | None,
    duplicate_rate: float,
    out_of_order_rate: float,
    invalid_rate: float,
) -> int:
    """Run the event simulator loop and publish messages to Kafka."""
    settings = get_settings()
    if rate <= 0:
        raise ValueError("rate (events per second) must be > 0")

    simulator = EcommerceEventSimulator(
        seed=seed,
        duplicate_rate=duplicate_rate,
        out_of_order_rate=out_of_order_rate,
        invalid_rate=invalid_rate,
    )

    stop_requested = False

    def _handle_stop(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        logger.info("Shutdown signal received; stopping producer", extra={"signal": signum})
        stop_requested = True

    signal.signal(signal.SIGINT, _handle_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_stop)

    logger.info(
        "Connecting Kafka producer",
        extra={
            "bootstrap_servers": ",".join(settings.kafka.bootstrap_servers),
            "topic": settings.kafka.topic,
            "rate": rate,
            "count": "continuous" if continuous else count,
        },
    )

    producer = build_kafka_producer(settings.kafka)
    interval = 1.0 / rate
    sent = 0
    failed = 0

    try:
        while not stop_requested and (continuous or sent < count):
            loop_start = time.monotonic()
            event = simulator.next_event()
            try:
                publish_event(producer, topic=settings.kafka.topic, event=event)
                sent += 1
            except KafkaError as exc:
                failed += 1
                logger.error(
                    "Failed to publish event to Kafka",
                    extra={
                        "event_id": event.get("event_id"),
                        "order_id": event.get("order_id"),
                        "error": str(exc),
                    },
                )

            elapsed = time.monotonic() - loop_start
            sleep_for = interval - elapsed
            if sleep_for > 0 and (continuous or sent < count) and not stop_requested:
                time.sleep(sleep_for)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        logger.info(
            "Kafka producer stopped cleanly",
            extra={"published": sent, "failed": failed},
        )
    return sent


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    parser = argparse.ArgumentParser(
        description="Simulate realistic e-commerce events and publish them to Kafka."
    )
    parser.add_argument(
        "--count",
        type=int,
        default=settings.producer.event_count,
        help="Total number of events to publish (ignored when --continuous is set).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=settings.producer.events_per_second,
        help="Target publishing rate in events per second.",
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Continuously generate and publish events until interrupted (Ctrl+C).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=settings.producer.seed,
        help="Optional random seed for reproducible event generation.",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=settings.producer.duplicate_rate,
        help="Fraction (0.0-1.0) of duplicate events injected to test idempotency.",
    )
    parser.add_argument(
        "--out-of-order-rate",
        type=float,
        default=settings.producer.out_of_order_rate,
        help="Fraction (0.0-1.0) of stale out-of-order events injected.",
    )
    parser.add_argument(
        "--invalid-rate",
        type=float,
        default=settings.producer.invalid_rate,
        help="Fraction (0.0-1.0) of malformed events injected to test DLQ handling.",
    )
    args = parser.parse_args()

    run_producer(
        count=args.count,
        rate=args.rate,
        continuous=args.continuous,
        seed=args.seed,
        duplicate_rate=args.duplicate_rate,
        out_of_order_rate=args.out_of_order_rate,
        invalid_rate=args.invalid_rate,
    )


if __name__ == "__main__":
    main()
