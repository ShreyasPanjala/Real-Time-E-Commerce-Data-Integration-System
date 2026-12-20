"""Idempotently create the primary and dead-letter Kafka topics.

Usage:
    python -m scripts.create_topics
"""

from __future__ import annotations

import logging

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from config.logging_config import configure_logging
from config.settings import get_settings

logger = logging.getLogger(__name__)


def create_topics() -> list[str]:
    settings = get_settings()
    kcfg = settings.kafka

    admin = KafkaAdminClient(
        bootstrap_servers=list(kcfg.bootstrap_servers),
        client_id=f"{kcfg.client_id}-admin",
    )
    try:
        desired = [
            NewTopic(
                name=kcfg.topic,
                num_partitions=kcfg.topic_partitions,
                replication_factor=kcfg.replication_factor,
            ),
            NewTopic(
                name=kcfg.dlq_topic,
                num_partitions=1,
                replication_factor=kcfg.replication_factor,
            ),
        ]
        existing = set(admin.list_topics())
        to_create = [t for t in desired if t.name not in existing]
        if not to_create:
            logger.info("All required Kafka topics already exist", extra={"topics": sorted(existing)})
            return []

        try:
            admin.create_topics(new_topics=to_create, validate_only=False)
            created_names = [t.name for t in to_create]
            logger.info("Created Kafka topics", extra={"topics": created_names})
            return created_names
        except TopicAlreadyExistsError:
            logger.info("Topics were created concurrently")
            return []
    finally:
        admin.close()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    create_topics()


if __name__ == "__main__":
    main()
