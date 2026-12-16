import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from orchestration.pipeline_flow import recall_pipeline


def test_prefect_flow_success_order():
    ingestion = AsyncMock(return_value=20)
    bronze = MagicMock(return_value=487)
    silver = MagicMock(
        return_value={
            "deduplicated_silver_records": 90,
            "rejected_records": 0,
            "duplicate_records_identified": 0,
            "data_quality_pass_pct": 100.0,
        }
    )
    dbt_run = MagicMock(return_value="dbt run")
    dbt_test = MagicMock(return_value="dbt test")
    gold = MagicMock(
        return_value={
            "silver_count": 90,
            "fact_count": 90,
            "unique_fact_count": 90,
        }
    )

    with (
        patch("orchestration.pipeline_flow.ingestion_task", ingestion),
        patch("orchestration.pipeline_flow.bronze_validation_task", bronze),
        patch("orchestration.pipeline_flow.silver_task", silver),
        patch("orchestration.pipeline_flow.dbt_run_task", dbt_run),
        patch("orchestration.pipeline_flow.dbt_test_task", dbt_test),
        patch("orchestration.pipeline_flow.gold_validation_task", gold),
        patch(
            "orchestration.pipeline_flow.PipelineMetricsRepository"
        ),
    ):
        result = asyncio.run(recall_pipeline.fn())

    assert result["status"] == "success"
    assert result["bronze_records"] == 487
    assert result["ingestion_payloads"] == 20
    assert result["silver_metrics"]["data_quality_pass_pct"] == 100.0
    assert result["gold_counts"]["fact_count"] == 90
    bronze.assert_called_once()
    dbt_run.assert_called_once()
    dbt_test.assert_called_once()


def test_prefect_flow_failure_stops_dependent_tasks():
    ingestion = AsyncMock(side_effect=RuntimeError("source unavailable"))
    bronze = MagicMock()
    silver = MagicMock()
    dbt_run = MagicMock()

    with (
        patch("orchestration.pipeline_flow.ingestion_task", ingestion),
        patch("orchestration.pipeline_flow.bronze_validation_task", bronze),
        patch("orchestration.pipeline_flow.silver_task", silver),
        patch("orchestration.pipeline_flow.dbt_run_task", dbt_run),
        patch(
            "orchestration.pipeline_flow.PipelineMetricsRepository"
        ),
    ):
        with pytest.raises(RuntimeError, match="source unavailable"):
            asyncio.run(recall_pipeline.fn())

    bronze.assert_not_called()
    silver.assert_not_called()
    dbt_run.assert_not_called()
