"""Persistent pipeline execution metrics in DuckDB."""

from datetime import datetime, timezone
from typing import Any, Dict, Optional

import duckdb
import pandas as pd


class PipelineMetricsRepository:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    def ensure_table(self) -> None:
        connection = duckdb.connect(self.db_path)
        try:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id VARCHAR,
                    started_at VARCHAR,
                    finished_at VARCHAR,
                    duration_seconds DOUBLE,
                    status VARCHAR,
                    ingestion_payloads INTEGER,
                    bronze_record_count INTEGER,
                    silver_record_count INTEGER,
                    gold_record_count INTEGER,
                    rejected_record_count INTEGER,
                    duplicate_record_count INTEGER,
                    quality_pass_percentage DOUBLE,
                    error_message VARCHAR
                )
                """
            )
        finally:
            connection.close()

    def record_success(self, result: Dict[str, Any]) -> None:
        self.ensure_table()
        silver = result["silver_metrics"]
        gold = result["gold_counts"]
        started = datetime.fromisoformat(result["started_at"])
        finished = datetime.fromisoformat(result["finished_at"])
        row = pd.DataFrame(
            [{
                "run_id": result["started_at"].replace(":", "").replace("-", ""),
                "started_at": result["started_at"],
                "finished_at": result["finished_at"],
                "duration_seconds": (finished - started).total_seconds(),
                "status": "success",
                "ingestion_payloads": int(result["ingestion_payloads"]),
                "bronze_record_count": int(result["bronze_records"]),
                "silver_record_count": int(silver["deduplicated_silver_records"]),
                "gold_record_count": int(gold["fact_count"]),
                "rejected_record_count": int(silver["rejected_records"]),
                "duplicate_record_count": int(silver["duplicate_records_identified"]),
                "quality_pass_percentage": float(silver["data_quality_pass_pct"]),
                "error_message": None,
            }]
        )
        connection = duckdb.connect(self.db_path)
        try:
            connection.register("pipeline_run_row", row)
            connection.execute(
                "INSERT INTO pipeline_runs SELECT * FROM pipeline_run_row"
            )
            connection.unregister("pipeline_run_row")
        finally:
            connection.close()

    def record_failure(self, started_at: str, error_message: str) -> None:
        self.ensure_table()
        finished = datetime.now(timezone.utc).isoformat()
        started = datetime.fromisoformat(started_at)
        finished_dt = datetime.fromisoformat(finished)
        row = pd.DataFrame(
            [{
                "run_id": started_at.replace(":", "").replace("-", ""),
                "started_at": started_at,
                "finished_at": finished,
                "duration_seconds": (finished_dt - started).total_seconds(),
                "status": "failed",
                "ingestion_payloads": 0,
                "bronze_record_count": 0,
                "silver_record_count": 0,
                "gold_record_count": 0,
                "rejected_record_count": 0,
                "duplicate_record_count": 0,
                "quality_pass_percentage": 0.0,
                "error_message": error_message,
            }]
        )
        connection = duckdb.connect(self.db_path)
        try:
            connection.register("pipeline_run_row", row)
            connection.execute(
                "INSERT INTO pipeline_runs SELECT * FROM pipeline_run_row"
            )
            connection.unregister("pipeline_run_row")
        finally:
            connection.close()

    def latest(self) -> Optional[Dict[str, Any]]:
        connection = duckdb.connect(self.db_path, read_only=True)
        try:
            exists = connection.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_name = 'pipeline_runs'"
            ).fetchone()[0]
            if not exists:
                return None
            return connection.execute(
                "SELECT * FROM pipeline_runs "
                "ORDER BY started_at DESC LIMIT 1"
            ).fetchdf().to_dict("records")[0]
        finally:
            connection.close()

    def latest_quality(self) -> Optional[Dict[str, Any]]:
        connection = duckdb.connect(self.db_path, read_only=True)
        try:
            exists = connection.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_name = 'silver_quality_metrics'"
            ).fetchone()[0]
            if not exists:
                return None
            return connection.execute(
                "SELECT run_id, processing_timestamp, duration_seconds, "
                "total_records_read, valid_records, rejected_records, "
                "duplicate_records_identified, data_quality_pass_pct "
                "FROM silver_quality_metrics "
                "ORDER BY processing_timestamp DESC LIMIT 1"
            ).fetchdf().to_dict("records")[0]
        finally:
            connection.close()
