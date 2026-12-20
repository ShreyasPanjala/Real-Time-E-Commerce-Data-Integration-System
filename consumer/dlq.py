"""Dead-letter queue (DLQ) publisher for permanently failed or invalid events."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Protocol

from kafka import KafkaProducer
from kafka.errors import KafkaError

from config.settings import KafkaSettings

logger = logging.getLogger(__name__)


class DLQPublisherProtocol(Protocol):
    """Minimal protocol allowing unit tests to substitute an in-memory DLQ publisher."""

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
        ...


class KafkaDLQPublisher:
    """Publishes unrecoverable event records with error metadata to a Kafka DLQ topic."""

    def __init__(self, kafka_settings: KafkaSettings) -> None:
        self._topic = kafka_settings.dlq_topic
        self._producer = KafkaProducer(
            bootstrap_servers=list(kafka_settings.bootstrap_servers),
            client_id=f"{kafka_settings.client_id}-dlq-producer",
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            acks="all",
            retries=3,
        )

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
        """Send a failed event envelope to the DLQ topic. Returns True on broker ack."""
        if isinstance(raw_payload, bytes):
            safe_payload: Any = raw_payload.decode("utf-8", errors="replace")
        else:
            safe_payload = raw_payload

        envelope = {
            "event_id": event_id,
            "error_message": error_message,
            "retry_count": retry_count,
            "source_topic": source_topic,
            "source_partition": partition,
            "source_offset": offset,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "event_payload": safe_payload,
        }
        key = event_id or "invalid-event"
        try:
            future = self._producer.send(self._topic, key=key, value=envelope)
            meta = future.get(timeout=10)
            logger.warning(
                "Event routed to DLQ",
                extra={
                    "dlq_topic": meta.topic,
                    "dlq_partition": meta.partition,
                    "dlq_offset": meta.offset,
                    "event_id": event_id,
                    "retry_count": retry_count,
                    "error": error_message,
                },
            )
            return True
        except KafkaError as exc:
            logger.error(
                "Failed to publish event to DLQ topic (failure still persisted in PostgreSQL)",
                extra={"dlq_topic": self._topic, "event_id": event_id, "error": str(exc)},
            )
            return False

    def close(self) -> None:
        self._producer.flush(timeout=5)
        self._producer.close(timeout=5)
