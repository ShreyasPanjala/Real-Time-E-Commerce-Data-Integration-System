"""Inspect or replay failed events stored in PostgreSQL event_failures.

Usage:
    python -m scripts.replay_dlq --list
    python -m scripts.replay_dlq --failure-id 1
"""

from __future__ import annotations

import argparse
import logging

from psycopg.rows import dict_row

from config.constants import OUTCOME_FAILED
from config.logging_config import configure_logging
from config.settings import get_settings
from consumer.processor import EventProcessor
from database.connection import open_single_connection

logger = logging.getLogger(__name__)


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    parser = argparse.ArgumentParser(description="Inspect and replay events from event_failures.")
    parser.add_argument("--list", action="store_true", help="List recent failure records.")
    parser.add_argument("--failure-id", type=int, default=None, help="Specific failure_id to replay.")
    parser.add_argument("--limit", type=int, default=20, help="Max failure records to display.")
    args = parser.parse_args()

    with open_single_connection(settings.database) as conn:
        if args.failure_id is not None:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    "SELECT failure_id, event_id, event_payload, topic, kafka_partition, kafka_offset "
                    "FROM event_failures WHERE failure_id = %s",
                    (args.failure_id,),
                )
                row = cur.fetchone()
            if row is None:
                logger.error("Failure record not found", extra={"failure_id": args.failure_id})
                return

            processor = EventProcessor(max_retries=1, retry_backoff_seconds=0.1)
            result = processor.process_raw_message(
                conn,
                row["event_payload"],
                topic=row["topic"],
                partition=row["kafka_partition"],
                offset=row["kafka_offset"],
            )
            logger.info(
                "Replay finished",
                extra={"failure_id": args.failure_id, "outcome": result.outcome, "reason": result.reason or ""},
            )
            if result.outcome != OUTCOME_FAILED:
                with conn.transaction():
                    with conn.cursor() as cur:
                        cur.execute("DELETE FROM event_failures WHERE failure_id = %s", (args.failure_id,))
                logger.info("Removed resolved record from event_failures", extra={"failure_id": args.failure_id})
            return

        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT failure_id, event_id, error_message, retry_count, failed_at "
                "FROM event_failures ORDER BY failed_at DESC LIMIT %s",
                (args.limit,),
            )
            rows = cur.fetchall()

    if not rows:
        print("No failed events found in event_failures.")
        return

    for row in rows:
        print(
            f"[{row['failure_id']}] event_id={row['event_id']} "
            f"retries={row['retry_count']} failed_at={row['failed_at']} "
            f"error={row['error_message']}"
        )


if __name__ == "__main__":
    main()
