"""Inspect MinIO Silver Parquet, Quarantine, Metrics, and DuckDB Silver tables."""

import json
from io import BytesIO

import duckdb
import pyarrow.parquet as pq

from app.core.config import Settings
from app.repositories.minio_repository import MinIORepository


def verify_silver() -> None:
    cfg = Settings.from_env()
    minio_repo = MinIORepository.from_settings(cfg)
    client = minio_repo.client

    print("=== 1. MinIO Silver Parquet Verification ===")
    silver_objs = [
        o.object_name
        for o in client.list_objects(cfg.minio_bucket, prefix=cfg.silver_prefix, recursive=True)
    ]
    print("Silver objects in MinIO:", silver_objs)

    recalls_obj = f"{cfg.silver_prefix}recalls/recalls.parquet"
    if recalls_obj in silver_objs:
        resp = client.get_object(cfg.minio_bucket, recalls_obj)
        try:
            table = pq.read_table(BytesIO(resp.read()))
            print("\nParquet Schema:")
            print(table.schema)
            print(f"Parquet row count: {table.num_rows}")
        finally:
            resp.close()
            resp.release_conn()
    else:
        print(f"WARNING: {recalls_obj} not found in MinIO.")

    print("\n=== 2. MinIO Quarantine & Quality Metrics Verification ===")
    metrics_objs = [
        o.object_name
        for o in client.list_objects(cfg.minio_bucket, prefix=cfg.metrics_prefix, recursive=True)
    ]
    if f"{cfg.metrics_prefix}latest.json" in metrics_objs:
        resp = client.get_object(cfg.minio_bucket, f"{cfg.metrics_prefix}latest.json")
        try:
            print(json.dumps(json.loads(resp.read().decode("utf-8")), indent=2))
        finally:
            resp.close()
            resp.release_conn()

    print("\n=== 3. DuckDB Silver Tables Verification ===")
    conn = duckdb.connect(cfg.duckdb_path, read_only=True)
    try:
        for table_name in (
            "silver_recall_records",
            "duplicate_recall_records",
            "quarantine_recall_records",
            "silver_quality_metrics",
        ):
            exists = conn.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
                [table_name],
            ).fetchone()[0]
            if not exists:
                print(f"Table {table_name}: NOT FOUND")
                continue
            count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            print(f"\nTable {table_name} (rows={count}):")
            print(conn.execute(f"DESCRIBE {table_name}").df()[["column_name", "column_type"]].to_string(index=False))
    finally:
        conn.close()


if __name__ == "__main__":
    verify_silver()
