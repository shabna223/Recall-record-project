"""Collect real pipeline metrics from DuckDB, MinIO, and Kafka."""

from datetime import datetime, timezone
import json
from typing import Any, Dict

import duckdb
from kafka import KafkaConsumer, TopicPartition
from minio import Minio

from app.core.config import Settings
from app.repositories.minio_repository import resolve_bronze_prefix
from monitoring.metrics_repository import PipelineMetricsRepository


class MetricsCollector:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def _bronze_counts(self) -> Dict[str, int]:
        client = Minio(
            self.settings.minio_endpoint,
            access_key=self.settings.minio_access_key,
            secret_key=self.settings.minio_secret_key,
            secure=self.settings.minio_secure,
        )
        effective_prefix = resolve_bronze_prefix(self.settings.bronze_prefix)
        objects = [
            obj
            for obj in client.list_objects(
                self.settings.minio_bucket,
                prefix=effective_prefix,
                recursive=True,
            )
            if obj.object_name.endswith(".json")
        ]
        recall_count = 0
        for obj in objects:
            response = client.get_object(self.settings.minio_bucket, obj.object_name)
            try:
                payload = json.loads(response.read().decode("utf-8"))
                records = payload.get("Results", payload.get("results", []))
                if isinstance(records, list):
                    recall_count += len(records)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            finally:
                response.close()
                response.release_conn()
        return {
            "bronze_objects": len(objects),
            "bronze_records": recall_count,
        }

    def _duckdb_counts(self) -> Dict[str, int]:
        connection = duckdb.connect(self.settings.duckdb_path, read_only=True)
        try:
            existing = {
                row[0]
                for row in connection.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'main'"
                ).fetchall()
            }
            silver = (
                connection.execute(
                    "SELECT COUNT(*) FROM main.silver_recall_records"
                ).fetchone()[0]
                if "silver_recall_records" in existing
                else 0
            )
            gold = (
                connection.execute(
                    "SELECT COUNT(*) FROM main.fact_vehicle_recalls"
                ).fetchone()[0]
                if "fact_vehicle_recalls" in existing
                else 0
            )
        finally:
            connection.close()
        return {"silver": silver, "gold": gold}

    def _kafka_lag(self) -> int:
        consumer = KafkaConsumer(
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            group_id=self.settings.kafka_group_id,
            enable_auto_commit=False,
        )
        try:
            partitions = consumer.partitions_for_topic(self.settings.kafka_topic) or set()
            lag = 0
            for partition_id in partitions:
                partition = TopicPartition(self.settings.kafka_topic, partition_id)
                committed = consumer.committed(partition) or 0
                end = consumer.end_offsets([partition])[partition]
                lag += max(end - committed, 0)
            return lag
        finally:
            consumer.close()

    def snapshot(self) -> Dict[str, Any]:
        counts = self._duckdb_counts()
        repository = PipelineMetricsRepository(self.settings.duckdb_path)
        latest_run = repository.latest()
        latest_quality = repository.latest_quality()
        bronze_counts = self._bronze_counts()
        freshness = -1
        if latest_quality:
            timestamp = latest_quality["processing_timestamp"]
            try:
                processed_at = datetime.fromisoformat(timestamp)
                if processed_at.tzinfo is None:
                    processed_at = processed_at.replace(tzinfo=timezone.utc)
                freshness = max(
                    int((datetime.now(timezone.utc) - processed_at).total_seconds()),
                    0,
                )
            except (TypeError, ValueError):
                freshness = -1
        return {
            "bronze_count": bronze_counts["bronze_records"],
            "bronze_object_count": bronze_counts["bronze_objects"],
            "silver_count": counts["silver"],
            "gold_count": counts["gold"],
            "kafka_lag": self._kafka_lag(),
            "pipeline_status": (
                1 if latest_run and latest_run["status"] == "success" else 0
            ),
            "pipeline_duration_seconds": (
                float(latest_run["duration_seconds"]) if latest_run else 0.0
            ),
            "rejected_record_count": (
                int(latest_run["rejected_record_count"]) if latest_run else 0
            ),
            "duplicate_record_count": (
                int(latest_run["duplicate_record_count"]) if latest_run else 0
            ),
            "quality_pass_percentage": (
                float(latest_run["quality_pass_percentage"]) if latest_run else 0.0
            ),
            "data_freshness_seconds": freshness,
            "latest_run": latest_run,
            "collected_at": datetime.now(timezone.utc).isoformat(),
        }
