"""Prometheus and JSON metrics endpoint."""

from fastapi import FastAPI, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Gauge,
    generate_latest,
)

from app.core.config import Settings
from monitoring.metrics_collector import MetricsCollector

app = FastAPI(title="Automotive Recall Pipeline Metrics")
registry = CollectorRegistry()
bronze = Gauge("recall_bronze_record_count", "Bronze JSON object count", registry=registry)
bronze_objects = Gauge(
    "recall_bronze_json_object_count",
    "Bronze JSON object count",
    registry=registry,
)
silver = Gauge("recall_silver_record_count", "Silver record count", registry=registry)
gold = Gauge("recall_gold_record_count", "Gold fact count", registry=registry)
kafka_lag = Gauge("recall_kafka_consumer_lag", "Kafka consumer lag", registry=registry)
pipeline_status = Gauge("recall_pipeline_success", "Latest pipeline success status", registry=registry)
pipeline_duration = Gauge(
    "recall_pipeline_duration_seconds",
    "Latest pipeline duration",
    registry=registry,
)
rejected = Gauge(
    "recall_rejected_record_count",
    "Latest rejected Silver record count",
    registry=registry,
)
duplicates = Gauge(
    "recall_duplicate_record_count",
    "Latest duplicate Silver record count",
    registry=registry,
)
quality = Gauge(
    "recall_data_quality_pass_percentage",
    "Latest Silver data quality pass percentage",
    registry=registry,
)
freshness = Gauge(
    "recall_data_freshness_seconds",
    "Seconds since latest Silver processing timestamp",
    registry=registry,
)


def _snapshot():
    settings = Settings.from_env()
    snapshot = MetricsCollector(settings).snapshot()
    bronze.set(snapshot["bronze_count"])
    bronze_objects.set(snapshot["bronze_object_count"])
    silver.set(snapshot["silver_count"])
    gold.set(snapshot["gold_count"])
    kafka_lag.set(snapshot["kafka_lag"])
    pipeline_status.set(snapshot["pipeline_status"])
    pipeline_duration.set(snapshot["pipeline_duration_seconds"])
    rejected.set(snapshot["rejected_record_count"])
    duplicates.set(snapshot["duplicate_record_count"])
    quality.set(snapshot["quality_pass_percentage"])
    freshness.set(snapshot["data_freshness_seconds"])
    return snapshot


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/status")
def status() -> dict:
    return _snapshot()


@app.get("/metrics")
def metrics() -> Response:
    _snapshot()
    return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)
