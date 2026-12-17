import asyncio
import json
from typing import Any

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from app.config import settings
from app.models import APIError


async def ensure_topic() -> None:
    """Ensure the Kafka topic exists with the configured partition count."""
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
    await admin.start()
    try:
        topics = await admin.list_topics()
        if settings.kafka_topic not in topics:
            topic = NewTopic(
                name=settings.kafka_topic,
                num_partitions=settings.kafka_partitions,
                replication_factor=1,
            )
            try:
                await admin.create_topics([topic])
            except TopicAlreadyExistsError:
                pass
    finally:
        await admin.close()


class KafkaProducerClient:
    """Async Kafka producer configured with lz4 compression, linger, and batching."""

    def __init__(self) -> None:
        self.producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        """Start the AIOKafkaProducer and verify topic existence."""
        await ensure_topic()
        self.producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            acks=1,
            linger_ms=5,
            compression_type="lz4",
            max_batch_size=131072,
            max_request_size=4194304,
            value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
        )
        await self.producer.start()

    async def stop(self) -> None:
        """Flush pending records and stop the producer."""
        if self.producer is not None:
            await self.producer.stop()
            self.producer = None

    def _require_producer(self) -> AIOKafkaProducer:
        if self.producer is None:
            raise APIError(503, "UNAVAILABLE", "kafka producer is unavailable")
        return self.producer

    async def health_check(self) -> None:
        """Verify broker metadata connectivity."""
        producer = self._require_producer()
        partitions = await asyncio.wait_for(
            producer.partitions_for(settings.kafka_topic),
            timeout=3.0,
        )
        if not partitions:
            raise APIError(503, "UNAVAILABLE", "kafka topic partitions unavailable")

    async def send_event(self, event: dict[str, Any]) -> None:
        """Publish a single event keyed by match_id."""
        producer = self._require_producer()
        key = str(event["match_id"]).encode("utf-8")
        try:
            await producer.send_and_wait(settings.kafka_topic, value=event, key=key)
        except Exception as exc:
            raise APIError(503, "UNAVAILABLE", f"kafka publish failed: {exc}") from exc

    async def send_batch(self, events: list[dict[str, Any]]) -> None:
        """Publish a batch of validated events concurrently using producer batching."""
        if not events:
            return
        producer = self._require_producer()
        try:
            futures = []
            for event in events:
                key = str(event["match_id"]).encode("utf-8")
                fut = await producer.send(settings.kafka_topic, value=event, key=key)
                futures.append(fut)
            await asyncio.gather(*futures)
        except Exception as exc:
            raise APIError(503, "UNAVAILABLE", f"kafka batch publish failed: {exc}") from exc


kafka_producer = KafkaProducerClient()
