"""Seed sample e-commerce events into PostgreSQL (directly or via Kafka).

Usage:
    # Publish sample events through Kafka:
    python -m scripts.seed_sample_events --mode kafka --count 40

    # Or load directly through EventProcessor (without requiring Kafka):
    python -m scripts.seed_sample_events --mode direct --count 40
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from config.logging_config import configure_logging
from config.settings import get_settings
from consumer.processor import EventProcessor
from database.connection import open_single_connection
from database.init_db import apply_schema
from producer.kafka_producer import build_kafka_producer, publish_event
from producer.simulator import EcommerceEventSimulator

logger = logging.getLogger(__name__)
DEFAULT_FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "sample_events.json"


def load_events(fixture_path: Path | None, count: int, seed: int) -> list[dict]:
    if fixture_path is not None and fixture_path.exists():
        data = json.loads(fixture_path.read_text(encoding="utf-8"))
        if isinstance(data, list) and data:
            return data
    simulator = EcommerceEventSimulator(
        seed=seed,
        duplicate_rate=0.1,
        out_of_order_rate=0.08,
        invalid_rate=0.05,
    )
    return list(simulator.generate(count))


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    parser = argparse.ArgumentParser(description="Load sample e-commerce events into the pipeline.")
    parser.add_argument(
        "--mode",
        choices=("kafka", "direct"),
        default="direct",
        help="'kafka' publishes to Kafka topic; 'direct' runs EventProcessor directly against PostgreSQL.",
    )
    parser.add_argument(
        "--fixture",
        type=Path,
        default=None,
        help=f"Optional JSON file containing events (e.g. {DEFAULT_FIXTURE}).",
    )
    parser.add_argument("--count", type=int, default=40, help="Number of simulated events when no fixture is passed.")
    parser.add_argument("--seed", type=int, default=42, help="Seed for reproducible simulated events.")
    args = parser.parse_args()

    events = load_events(args.fixture, args.count, args.seed)
    logger.info("Prepared sample events", extra={"count": len(events), "mode": args.mode})

    if args.mode == "kafka":
        producer = build_kafka_producer(settings.kafka)
        try:
            for event in events:
                publish_event(producer, topic=settings.kafka.topic, event=event)
        finally:
            producer.flush(timeout=10)
            producer.close(timeout=10)
        logger.info("Published sample events to Kafka", extra={"topic": settings.kafka.topic, "count": len(events)})
    else:
        apply_schema(settings.database)
        processor = EventProcessor(max_retries=1, retry_backoff_seconds=0.0)
        counts: dict[str, int] = {}
        with open_single_connection(settings.database) as conn:
            for idx, event in enumerate(events):
                result = processor.process_raw_message(
                    conn,
                    event,
                    topic="sample-seed",
                    partition=0,
                    offset=idx,
                )
                counts[result.outcome] = counts.get(result.outcome, 0) + 1
        logger.info("Processed sample events directly into PostgreSQL", extra=counts)


if __name__ == "__main__":
    main()
