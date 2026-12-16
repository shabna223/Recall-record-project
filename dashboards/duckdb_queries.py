"""Read-only DuckDB queries used by the Streamlit dashboard."""

from typing import Any, Dict

import duckdb
import pandas as pd


ALLOWED_TABLES = {
    "gold_recall_summary",
    "gold_manufacturer_recall_summary",
    "gold_yearly_recall_trends",
    "gold_model_year_recall_summary",
    "dim_recall_component",
    "dim_vehicle",
    "dim_manufacturer",
    "dim_date",
    "fact_vehicle_recalls",
    "pipeline_runs",
    "silver_quality_metrics",
}


class DashboardQueries:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    def read_table(self, table_name: str) -> pd.DataFrame:
        if table_name not in ALLOWED_TABLES:
            raise ValueError(f"Unsupported dashboard table: {table_name}")
        connection = duckdb.connect(self.db_path, read_only=True)
        try:
            return connection.execute(
                f'SELECT * FROM main."{table_name}"'
            ).fetchdf()
        finally:
            connection.close()

    def overview(self) -> Dict[str, Any]:
        summary = self.read_table("gold_recall_summary")
        if summary.empty:
            return {
                "recall_count": 0,
                "campaign_count": 0,
                "manufacturer_count": 0,
                "vehicle_model_count": 0,
                "model_year_count": 0,
            }
        row = summary.iloc[0]
        return {
            "recall_count": int(row["recall_count"]),
            "campaign_count": int(row["campaign_count"]),
            "manufacturer_count": int(row["manufacturer_count"]),
            "vehicle_model_count": int(row["vehicle_model_count"]),
            "model_year_count": int(row["model_year_count"]),
        }

    def recall_analytics(self) -> Dict[str, pd.DataFrame]:
        return {
            "manufacturers": self.read_table(
                "gold_manufacturer_recall_summary"
            ).sort_values("recall_count", ascending=False),
            "yearly": self.read_table("gold_yearly_recall_trends").sort_values(
                ["recall_year", "recall_month"]
            ),
            "model_year": self.read_table(
                "gold_model_year_recall_summary"
            ).sort_values("model_year"),
            "components": self.read_table("dim_recall_component"),
            "vehicles": self.read_table("dim_vehicle"),
        }

    def quality_metrics(self) -> pd.DataFrame:
        return self.read_table("silver_quality_metrics").sort_values(
            "processing_timestamp"
        )

    def component_counts(self) -> pd.DataFrame:
        connection = duckdb.connect(self.db_path, read_only=True)
        try:
            return connection.execute(
                """
                SELECT
                    c.component_name,
                    COUNT(*) AS recall_count
                FROM main.fact_vehicle_recalls f
                JOIN main.dim_recall_component c
                    ON c.component_key = f.component_key
                GROUP BY c.component_name
                ORDER BY recall_count DESC, c.component_name
                """
            ).fetchdf()
        finally:
            connection.close()

    def pipeline_runs(self) -> pd.DataFrame:
        return self.read_table("pipeline_runs").sort_values(
            "started_at", ascending=False
        )
