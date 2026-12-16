"""Prefect tasks that reuse the existing pipeline services."""

import subprocess
from pathlib import Path
from typing import Any, Dict

import duckdb
from prefect import task

from app.core.config import Settings
from app.repositories.minio_repository import MinIORepository
from app.services.ingestion_service import run_ingestion
from app.services.silver_service import run_silver_pipeline


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = PROJECT_ROOT / "dbt"


@task(retries=2, retry_delay_seconds=5)
async def ingestion_task(settings: Settings, run_id: str) -> int:
    """Run the existing PostgreSQL -> NHTSA -> Kafka -> Bronze flow."""
    return await run_ingestion(settings, run_id=run_id)


@task(retries=2, retry_delay_seconds=5)
def bronze_validation_task(settings: Settings, run_id: str) -> int:
    """Validate that Bronze contains parseable recall records."""
    repository = MinIORepository.from_settings(settings)
    records = repository.read_bronze_records(
        settings.bronze_prefix,
        run_id=run_id,
    )
    if not records:
        raise RuntimeError(
            f"No Bronze recall records found under '{settings.bronze_prefix}'"
        )
    return len(records)


@task(retries=2, retry_delay_seconds=5)
def silver_task(settings: Settings, run_id: str) -> Dict[str, Any]:
    """Run the existing Bronze -> Silver pipeline."""
    return run_silver_pipeline(settings, run_id=run_id)


def _run_dbt(*arguments: str) -> str:
    dbt_executable = PROJECT_ROOT / "venv" / "Scripts" / "dbt.exe"
    executable = str(dbt_executable) if dbt_executable.exists() else "dbt"
    command = [
        executable,
        *arguments,
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
    ]
    result = subprocess.run(
        command,
        cwd=str(PROJECT_ROOT),
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout


@task(retries=1, retry_delay_seconds=5)
def dbt_run_task(settings: Settings) -> str:
    """Build the dbt staging and Gold models."""
    del settings
    return _run_dbt("run")


@task(retries=1, retry_delay_seconds=5)
def dbt_test_task(settings: Settings) -> str:
    """Run dbt uniqueness, not-null, and relationship tests."""
    del settings
    return _run_dbt("test")


@task(retries=2, retry_delay_seconds=5)
def gold_validation_task(settings: Settings) -> Dict[str, int]:
    """Verify persisted Silver and Gold fact reconciliation."""
    required_tables = (
        "dim_manufacturer",
        "dim_vehicle",
        "dim_recall_component",
        "dim_date",
        "fact_vehicle_recalls",
        "gold_recall_summary",
        "gold_manufacturer_recall_summary",
        "gold_yearly_recall_trends",
        "gold_model_year_recall_summary",
    )
    connection = duckdb.connect(settings.duckdb_path, read_only=True)
    try:
        existing = {
            row[0]
            for row in connection.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            ).fetchall()
        }
        missing = sorted(set(required_tables) - existing)
        if missing:
            raise RuntimeError(f"Missing Gold tables: {missing}")

        silver_count = connection.execute(
            "SELECT COUNT(*) FROM main.silver_recall_records"
        ).fetchone()[0]
        fact_count = connection.execute(
            "SELECT COUNT(*) FROM main.fact_vehicle_recalls"
        ).fetchone()[0]
        unique_fact_count = connection.execute(
            "SELECT COUNT(DISTINCT recall_key) "
            "FROM main.fact_vehicle_recalls"
        ).fetchone()[0]
    finally:
        connection.close()

    if fact_count != silver_count or unique_fact_count != fact_count:
        raise RuntimeError(
            "Gold reconciliation failed: "
            f"silver={silver_count}, fact={fact_count}, "
            f"unique_fact={unique_fact_count}"
        )

    return {
        "silver_count": silver_count,
        "fact_count": fact_count,
        "unique_fact_count": unique_fact_count,
    }
