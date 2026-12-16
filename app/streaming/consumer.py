"""Async Kafka batch consumer with Bronze MinIO persistence, retries, and DLQ."""

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from kafka import KafkaConsumer

from app.core.config import Settings
from app.core.logging import get_logger
from app.repositories.duckdb_repository import DuckDBRepository
from app.repositories.minio_repository import MinIORepository, resolve_bronze_prefix
from app.streaming.producer import AsyncKafkaProducer

logger = get_logger(__name__)


def _decode_message_bytes(raw_bytes: bytes) -> Dict[str, Any]:
    """Decode raw Kafka bytes into a JSON dict; raises ValueError on invalid payloads."""
    decoded = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError(f"Expected JSON object, got {type(decoded).__name__}")
    return decoded


async def _send_to_dlq(
    dlq_producer: AsyncKafkaProducer,
    raw_value: Any,
    error: Exception,
    source_topic: str,
    partition: int,
    offset: int,
    retry_count: int,
) -> None:
    payload_str = (
        raw_value.decode("utf-8", errors="replace")
        if isinstance(raw_value, (bytes, bytearray))
        else raw_value
    )
    dlq_event = {
        "original_payload": payload_str,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source_topic": source_topic,
        "partition": partition,
        "offset": offset,
        "retry_count": retry_count,
    }
    key = f"{source_topic}-{partition}-{offset}"
    await dlq_producer.publish(dlq_event, key=key)
    logger.warning(
        "Routed message (partition=%d, offset=%d) to DLQ '%s': %s",
        partition,
        offset,
        dlq_producer.topic,
        error,
    )


async def _process_record_with_retry(
    minio_repo: MinIORepository,
    duckdb_repo: DuckDBRepository,
    dlq_producer: AsyncKafkaProducer,
    record: Any,
    run_id: str,
    max_retries: int,
    bronze_prefix: str,
) -> bool:
    """
    Persist a Kafka record with bounded retries.

    True means the record was persisted successfully. False means the record
    was malformed or storage retries were exhausted and it was routed to DLQ.
    """
    try:
        api_response = _decode_message_bytes(record.value)
    except Exception as exc:
        await _send_to_dlq(
            dlq_producer, record.value, exc, record.topic, record.partition, record.offset, 0
        )
        return False

    now_utc = datetime.now(timezone.utc)
    ingestion_date = now_utc.strftime("%Y-%m-%d")
    resolved_prefix = resolve_bronze_prefix(bronze_prefix, ingestion_date)
    if f"ingestion_date={ingestion_date}" in resolved_prefix:
        date_prefix = resolved_prefix
    else:
        date_prefix = f"{resolved_prefix}ingestion_date={ingestion_date}/"
    object_name = f"{date_prefix}{run_id}_p{record.partition}_o{record.offset}.json"

    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            raw_bytes = json.dumps(api_response, indent=2).encode("utf-8")
            await asyncio.to_thread(
                minio_repo.upload_bytes, object_name, raw_bytes, "application/json"
            )
            await asyncio.to_thread(duckdb_repo.insert_raw_envelope, api_response)
            return True
        except Exception as exc:
            last_exc = exc
            logger.warning(
                "Attempt %d/%d failed for partition=%d offset=%d: %s",
                attempt,
                max_retries,
                record.partition,
                record.offset,
                exc,
            )
            if attempt < max_retries:
                await asyncio.sleep(0.5 * attempt)

    await _send_to_dlq(
        dlq_producer,
        record.value,
        last_exc or RuntimeError("Unknown processing error"),
        record.topic,
        record.partition,
        record.offset,
        max_retries,
    )
    return False


async def _commit_processed_batch(consumer: Any, results: Any) -> tuple[int, int]:
    """Commit a batch only after all records are persisted or routed to DLQ."""
    persisted = sum(1 for ok in results if ok)
    dlq_routed = sum(1 for ok in results if not ok)
    await asyncio.to_thread(consumer.commit)
    logger.info(
        "Batch complete: persisted=%d dlq_routed=%d",
        persisted,
        dlq_routed,
    )
    return persisted, dlq_routed


async def start_consumer(
    settings: Optional[Settings] = None,
    stop_event: Optional[asyncio.Event] = None,
    drain_event: Optional[asyncio.Event] = None,
    idle_timeout_seconds: float = 5.0,
    poll_timeout_ms: int = 1000,
    max_records: int = 20,
    run_id: Optional[str] = None,
) -> int:
    """Consume recall messages from Kafka, persist Bronze JSON to MinIO, and route failures to DLQ."""
    cfg = settings or Settings.from_env()
    active_run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    minio_repo = MinIORepository.from_settings(cfg)
    await asyncio.to_thread(minio_repo.ensure_bucket)
    duckdb_repo = DuckDBRepository(cfg.duckdb_path)
    await asyncio.to_thread(duckdb_repo.ensure_raw_table)

    consumer = await asyncio.to_thread(
        lambda: KafkaConsumer(
            cfg.kafka_topic,
            bootstrap_servers=cfg.kafka_bootstrap_servers,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            group_id=cfg.kafka_group_id,
        )
    )
    logger.info("Kafka consumer subscribed to '%s' on %s", cfg.kafka_topic, cfg.kafka_bootstrap_servers)

    processed_count = 0
    drain_idle_since: Optional[float] = None

    async with AsyncKafkaProducer.from_settings(cfg, topic=cfg.kafka_dlq_topic) as dlq_producer:
        try:
            while not (stop_event and stop_event.is_set()):
                records_by_partition = await asyncio.to_thread(
                    consumer.poll, timeout_ms=poll_timeout_ms, max_records=max_records
                )
                batch = [r for recs in records_by_partition.values() for r in recs]

                if not batch:
                    if drain_event and drain_event.is_set():
                        drain_idle_since = drain_idle_since or time.monotonic()
                        if time.monotonic() - drain_idle_since >= idle_timeout_seconds:
                            logger.info("Consumer drained all available messages.")
                            break
                    continue

                drain_idle_since = None
                results = await asyncio.gather(
                    *(
                        _process_record_with_retry(
                            minio_repo,
                            duckdb_repo,
                            dlq_producer,
                            rec,
                            active_run_id,
                            cfg.kafka_max_retries,
                            cfg.bronze_prefix,
                        )
                        for rec in batch
                    )
                )
                persisted, _ = await _commit_processed_batch(consumer, results)
                processed_count += persisted
        except asyncio.CancelledError:
            logger.info("Consumer task cancelled.")
        finally:
            await asyncio.to_thread(consumer.close)
            logger.info("Kafka consumer closed. Total messages persisted: %d", processed_count)

    return processed_count
