"""Async Kafka producer wrapper with acknowledgement and retry support."""

import asyncio
import json
from typing import Any, Optional

from kafka import KafkaProducer
from kafka.serializer import Serializer

from app.core.config import Settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class JsonSerializer(Serializer):
    def serialize(self, topic, headers, value):
        if value is None:
            return None
        return json.dumps(value).encode("utf-8")


class StringKeySerializer(Serializer):
    def serialize(self, topic, headers, value):
        if value is None:
            return None
        return str(value).encode("utf-8")


class AsyncKafkaProducer:
    """Reusable async wrapper around kafka-python's KafkaProducer."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        retries: int = 5,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.retries = retries
        self._producer: Optional[KafkaProducer] = None

    @classmethod
    def from_settings(cls, settings: Settings, topic: Optional[str] = None) -> "AsyncKafkaProducer":
        return cls(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=topic or settings.kafka_topic,
            retries=settings.kafka_max_retries,
        )

    def connect(self) -> None:
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                key_serializer=StringKeySerializer(),
                value_serializer=JsonSerializer(),
                acks="all",
                retries=self.retries,
            )
            logger.info("Kafka producer connected to %s (topic=%s)", self.bootstrap_servers, self.topic)

    async def __aenter__(self) -> "AsyncKafkaProducer":
        await asyncio.to_thread(self.connect)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    async def publish(
        self,
        api_response: Any,
        key: Optional[str] = None,
        topic: Optional[str] = None,
    ) -> Any:
        """Publish a message asynchronously and await broker acknowledgement."""
        if self._producer is None:
            await asyncio.to_thread(self.connect)

        target_topic = topic or self.topic
        loop = asyncio.get_running_loop()
        result_future: asyncio.Future = loop.create_future()

        def _on_success(metadata) -> None:
            if not result_future.done():
                loop.call_soon_threadsafe(result_future.set_result, metadata)

        def _on_error(exc: Exception) -> None:
            if not result_future.done():
                loop.call_soon_threadsafe(result_future.set_exception, exc)

        kafka_future = self._producer.send(target_topic, key=key, value=api_response)
        kafka_future.add_callback(_on_success)
        kafka_future.add_errback(_on_error)

        metadata = await result_future
        logger.debug(
            "Published to topic=%s partition=%d offset=%d",
            metadata.topic,
            metadata.partition,
            metadata.offset,
        )
        return metadata

    async def close(self) -> None:
        if self._producer is not None:
            producer = self._producer
            self._producer = None
            await asyncio.to_thread(producer.flush)
            await asyncio.to_thread(producer.close)
            logger.info("Kafka producer connection closed.")
