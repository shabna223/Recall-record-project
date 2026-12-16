from unittest.mock import patch

from app.core.config import Settings
from monitoring.metrics_collector import MetricsCollector


def test_metrics_collector_summarizes_real_sources():
    settings = Settings(
        db_host="localhost",
        db_port="5432",
        db_name="appdb",
        db_user="appuser",
        db_password="appdev",
        kafka_bootstrap_servers="localhost:29092",
        kafka_topic="nhtsa.recalls.raw",
        kafka_dlq_topic="nhtsa.recalls.dlq",
        kafka_group_id="nhtsa-duckdb-loader",
        kafka_max_retries=5,
        minio_endpoint="localhost:9000",
        minio_access_key="appminio",
        minio_secret_key="appminiodev",
        minio_bucket="lakehouse",
        minio_secure=False,
        bronze_prefix="raw/",
        silver_prefix="silver/",
        quarantine_prefix="quarantine/",
        metrics_prefix="quality_metrics/",
        duckdb_path="test_metrics.duckdb",
        api_concurrency=10,
    )
    collector = MetricsCollector(settings)

    with (
        patch.object(
            collector,
            "_bronze_counts",
            return_value={"bronze_objects": 116, "bronze_records": 1027},
        ),
        patch.object(
            collector,
            "_duckdb_counts",
            return_value={"silver": 90, "gold": 90},
        ),
        patch.object(collector, "_kafka_lag", return_value=0),
        patch(
            "monitoring.metrics_collector.PipelineMetricsRepository"
        ) as repository,
    ):
        repository.return_value.latest.return_value = {
            "status": "success",
            "duration_seconds": 30.0,
            "rejected_record_count": 0,
            "duplicate_record_count": 0,
            "quality_pass_percentage": 100.0,
        }
        repository.return_value.latest_quality.return_value = None
        snapshot = collector.snapshot()

    assert snapshot["bronze_count"] == 1027
    assert snapshot["bronze_object_count"] == 116
    assert snapshot["silver_count"] == 90
    assert snapshot["gold_count"] == 90
    assert snapshot["kafka_lag"] == 0
    assert snapshot["pipeline_status"] == 1
