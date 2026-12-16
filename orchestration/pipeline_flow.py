"""Prefect flow for the complete Recall data pipeline."""

from datetime import datetime, timezone
from typing import Any, Dict

from prefect import flow

from app.core.config import Settings
from monitoring.metrics_repository import PipelineMetricsRepository
from orchestration.tasks import (
    bronze_validation_task,
    dbt_run_task,
    dbt_test_task,
    gold_validation_task,
    ingestion_task,
    silver_task,
)


@flow(name="recall-end-to-end-pipeline", log_prints=True)
async def recall_pipeline() -> Dict[str, Any]:
    """Run ingestion through Gold sequentially."""
    settings = Settings.from_env()
    started_at = datetime.now(timezone.utc).isoformat()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    metrics_repository = PipelineMetricsRepository(settings.duckdb_path)

    try:
        ingested = await ingestion_task(settings, run_id)
        bronze_count = bronze_validation_task(settings, run_id)
        silver_metrics = silver_task(settings, run_id)
        dbt_run_task(settings)
        dbt_test_task(settings)
        gold_counts = gold_validation_task(settings)
        finished_at = datetime.now(timezone.utc).isoformat()
        result = {
            "run_id": run_id,
            "status": "success",
            "started_at": started_at,
            "finished_at": finished_at,
            "bronze_records": bronze_count,
            "ingestion_payloads": ingested,
            "silver_metrics": silver_metrics,
            "gold_counts": gold_counts,
        }
        metrics_repository.record_success(result)
        return result
    except Exception as exc:
        metrics_repository.record_failure(started_at, str(exc))
        raise
