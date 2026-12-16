"""Centralized application settings loaded from environment variables."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    db_host: str
    db_port: str
    db_name: str
    db_user: str
    db_password: str
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_dlq_topic: str
    kafka_group_id: str
    kafka_max_retries: int
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    minio_secure: bool
    bronze_prefix: str
    silver_prefix: str
    quarantine_prefix: str
    metrics_prefix: str
    duckdb_path: str
    api_concurrency: int

    @classmethod
    def from_env(cls) -> "Settings":
        default_duckdb = "/app/duckDB" if os.path.exists("/app/duckDB") else "duckDB"
        return cls(
            db_host=os.getenv("DATABASE_HOST", "localhost"),
            db_port=os.getenv("DATABASE_PORT", "5432"),
            db_name=os.getenv("DATABASE_NAME", "appdb"),
            db_user=os.getenv("DATABASE_USER", "appuser"),
            db_password=os.getenv("DATABASE_PASSWORD", "appdev"),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            kafka_topic=os.getenv("KAFKA_TOPIC", "nhtsa.recalls.raw"),
            kafka_dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "nhtsa.recalls.dlq"),
            kafka_group_id=os.getenv("KAFKA_GROUP_ID", "nhtsa-duckdb-loader"),
            kafka_max_retries=int(os.getenv("KAFKA_MAX_RETRIES", "5")),
            minio_endpoint=os.getenv("MINIO_ENDPOINT", "localhost:9000"),
            minio_access_key=os.getenv("MINIO_ACCESS_KEY", "appminio"),
            minio_secret_key=os.getenv("MINIO_SECRET_KEY", "appminiodev"),
            minio_bucket=os.getenv("MINIO_BUCKET", "lakehouse"),
            minio_secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
            bronze_prefix=os.getenv("BRONZE_PREFIX", "raw/ingestion_date"),
            silver_prefix=os.getenv("SILVER_PREFIX", "silver/"),
            quarantine_prefix=os.getenv("QUARANTINE_PREFIX", "quarantine/"),
            metrics_prefix=os.getenv("METRICS_PREFIX", "quality_metrics/"),
            duckdb_path=os.getenv("DUCKDB_PATH", default_duckdb),
            api_concurrency=int(os.getenv("API_CONCURRENCY", "10")),
        )
