"""Unit tests for Kafka serializers, decoding, retries, and DLQ routing."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.streaming.consumer import (
    _commit_processed_batch,
    _decode_message_bytes,
    _process_record_with_retry,
)
from app.streaming.producer import JsonSerializer, StringKeySerializer


def test_serializers():
    js = JsonSerializer()
    ks = StringKeySerializer()
    assert js.serialize("t", None, {"a": 1}) == b'{"a": 1}'
    assert js.serialize("t", None, None) is None
    assert ks.serialize("t", None, "FORD-F150-2020") == b"FORD-F150-2020"


def test_decode_message_bytes_invalid():
    with pytest.raises(Exception):
        _decode_message_bytes(b"{not-valid-json")
    with pytest.raises(ValueError):
        _decode_message_bytes(b"[1, 2, 3]")


def test_consumer_routes_malformed_json_to_dlq():
    minio_repo = MagicMock()
    duckdb_repo = MagicMock()
    dlq_producer = MagicMock()
    dlq_producer.topic = "nhtsa.recalls.dlq"
    dlq_producer.publish = AsyncMock()

    record = SimpleNamespace(
        topic="nhtsa.recalls.raw", partition=0, offset=1, value=b"invalid-json"
    )
    ok = asyncio.run(
        _process_record_with_retry(
            minio_repo, duckdb_repo, dlq_producer, record, "run1", max_retries=5, bronze_prefix="raw/"
        )
    )
    assert ok is False
    dlq_producer.publish.assert_awaited_once()
    sent_event = dlq_producer.publish.call_args.args[0]
    assert sent_event["retry_count"] == 0
    assert sent_event["source_topic"] == "nhtsa.recalls.raw"


def test_consumer_retries_5_times_then_dlq():
    minio_repo = MagicMock()
    minio_repo.upload_bytes.side_effect = RuntimeError("minio unavailable")
    duckdb_repo = MagicMock()
    dlq_producer = MagicMock()
    dlq_producer.topic = "nhtsa.recalls.dlq"
    dlq_producer.publish = AsyncMock()

    record = SimpleNamespace(
        topic="nhtsa.recalls.raw", partition=0, offset=2, value=b'{"Count": 0, "results": []}'
    )
    ok = asyncio.run(
        _process_record_with_retry(
            minio_repo, duckdb_repo, dlq_producer, record, "run1", max_retries=5, bronze_prefix="raw/"
        )
    )
    assert ok is False
    assert minio_repo.upload_bytes.call_count == 5
    dlq_producer.publish.assert_awaited_once()
    assert dlq_producer.publish.call_args.args[0]["retry_count"] == 5


def test_successful_batch_commits_after_persisted_and_dlq_results():
    consumer = MagicMock()

    persisted, dlq_routed = asyncio.run(
        _commit_processed_batch(consumer, [True, False, True])
    )

    assert persisted == 2
    assert dlq_routed == 1
    consumer.commit.assert_called_once_with()


def test_dlq_publish_failure_prevents_batch_commit():
    consumer = MagicMock()
    dlq_producer = MagicMock()
    dlq_producer.topic = "nhtsa.recalls.dlq"
    dlq_producer.publish = AsyncMock(
        side_effect=RuntimeError("DLQ unavailable")
    )
    record = SimpleNamespace(
        topic="nhtsa.recalls.raw",
        partition=0,
        offset=3,
        value=b"invalid-json",
    )

    async def process_and_commit() -> None:
        await asyncio.gather(
            _process_record_with_retry(
                MagicMock(),
                MagicMock(),
                dlq_producer,
                record,
                "run1",
                max_retries=5,
                bronze_prefix="raw/",
            )
        )
        await _commit_processed_batch(consumer, [True])

    with pytest.raises(RuntimeError, match="DLQ unavailable"):
        asyncio.run(process_and_commit())

    consumer.commit.assert_not_called()
