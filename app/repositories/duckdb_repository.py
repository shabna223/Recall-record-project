"""DuckDB analytical repository for raw audit, Bronze, Silver, Quarantine, and Metrics."""

import json
from typing import Any, Dict, Tuple

import duckdb
import pandas as pd

from app.core.logging import get_logger
from app.processing.deduplication import BUSINESS_KEY_COLS

logger = get_logger(__name__)


class DuckDBRepository:
    """Manages DuckDB table creation, reads, and writes."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    def ensure_raw_table(self) -> None:
        conn = duckdb.connect(self.db_path)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS nhtsa_recalls (
                    "count" INTEGER,
                    message VARCHAR,
                    result VARCHAR
                )
                """
            )
        finally:
            conn.close()

    def insert_raw_envelope(self, api_response: Dict[str, Any]) -> None:
        count = api_response.get("Count", api_response.get("count"))
        message_text = api_response.get("Message", api_response.get("message"))
        results = api_response.get("Results", api_response.get("results", []))
        conn = duckdb.connect(self.db_path)
        try:
            conn.execute(
                """
                INSERT INTO nhtsa_recalls ("count", message, result)
                VALUES (?, ?, ?)
                """,
                (count, message_text, json.dumps(results)),
            )
        finally:
            conn.close()

    def replace_table_from_df(self, table_name: str, df: pd.DataFrame) -> None:
        conn = duckdb.connect(self.db_path)
        try:
            conn.register("tmp_df_view", df)
            conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM tmp_df_view")
            conn.unregister("tmp_df_view")
        finally:
            conn.close()

    def load_previous_fingerprints(self) -> Dict[Tuple[Any, ...], str]:
        conn = duckdb.connect(self.db_path)
        try:
            tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
            if "silver_recall_records" not in tables:
                return {}
            cols = {row[0] for row in conn.execute("DESCRIBE silver_recall_records").fetchall()}
            required = BUSINESS_KEY_COLS + ["record_fingerprint"]
            if not all(c in cols for c in required):
                return {}
            select_cols = ", ".join(f'"{c}"' for c in required)
            prev_df = conn.execute(f"SELECT {select_cols} FROM silver_recall_records").df()
            mapping: Dict[Tuple[Any, ...], str] = {}
            for _, row in prev_df.iterrows():
                key = tuple(None if pd.isna(row[c]) else str(row[c]) for c in BUSINESS_KEY_COLS)
                mapping[key] = str(row["record_fingerprint"])
            return mapping
        finally:
            conn.close()

    def append_quality_metrics(self, metrics: Dict[str, Any]) -> None:
        row_df = pd.DataFrame(
            [
                {
                    "run_id": metrics["run_id"],
                    "processing_timestamp": metrics["processing_timestamp"],
                    "duration_seconds": metrics["duration_seconds"],
                    "total_records_read": metrics["total_records_read"],
                    "valid_records": metrics["valid_records"],
                    "deduplicated_silver_records": metrics["deduplicated_silver_records"],
                    "rejected_records": metrics["rejected_records"],
                    "duplicate_records_identified": metrics["duplicate_records_identified"],
                    "new_records": metrics["new_records"],
                    "modified_records": metrics["modified_records"],
                    "unchanged_records": metrics["unchanged_records"],
                    "data_quality_pass_pct": metrics["data_quality_pass_pct"],
                    "null_counts_json": json.dumps(metrics["null_counts"]),
                }
            ]
        )
        conn = duckdb.connect(self.db_path)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS silver_quality_metrics (
                    run_id VARCHAR,
                    processing_timestamp VARCHAR,
                    duration_seconds DOUBLE,
                    total_records_read INTEGER,
                    valid_records INTEGER,
                    deduplicated_silver_records INTEGER,
                    rejected_records INTEGER,
                    duplicate_records_identified INTEGER,
                    new_records INTEGER,
                    modified_records INTEGER,
                    unchanged_records INTEGER,
                    data_quality_pass_pct DOUBLE,
                    null_counts_json VARCHAR
                )
                """
            )
            conn.register("metrics_row_view", row_df)
            conn.execute("INSERT INTO silver_quality_metrics SELECT * FROM metrics_row_view")
            conn.unregister("metrics_row_view")
        finally:
            conn.close()
