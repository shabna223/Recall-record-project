"""MinIO object storage repository for Bronze, Silver, Quarantine, and Metrics."""

from datetime import datetime, timezone
import json
from io import BytesIO
from typing import Any, Dict, List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio

from app.core.config import Settings
from app.core.logging import get_logger

logger = get_logger(__name__)


def resolve_bronze_prefix(
    bronze_prefix: str = "raw/",
    target_date: Optional[str] = None,
) -> str:
    """Resolve Bronze prefix, suffixing '=YYYY-MM-DD/' when prefix ends with 'ingestion_date'."""
    date_str = target_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    normalized = bronze_prefix.rstrip("/")
    if normalized.endswith("ingestion_date"):
        return f"{normalized}={date_str}/"
    if normalized.endswith("ingestion_date="):
        return f"{normalized}{date_str}/"
    return bronze_prefix


class MinIORepository:
    """Encapsulates all MinIO bucket and object operations."""

    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        bucket: str,
        secure: bool = False,
    ) -> None:
        self.bucket = bucket
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=secure,
        )

    @classmethod
    def from_settings(cls, settings: Settings) -> "MinIORepository":
        return cls(
            endpoint=settings.minio_endpoint,
            access_key=settings.minio_access_key,
            secret_key=settings.minio_secret_key,
            bucket=settings.minio_bucket,
            secure=settings.minio_secure,
        )

    def ensure_bucket(self) -> None:
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)
            logger.info("Created MinIO bucket '%s'.", self.bucket)

    def upload_bytes(self, object_name: str, data: bytes, content_type: str) -> None:
        self.client.put_object(
            self.bucket,
            object_name,
            BytesIO(data),
            length=len(data),
            content_type=content_type,
        )

    def upload_json(self, object_name: str, payload: Any) -> None:
        raw = json.dumps(payload, indent=2, default=str).encode("utf-8")
        self.upload_bytes(object_name, raw, "application/json")

    def upload_parquet(self, object_name: str, df: pd.DataFrame) -> None:
        table = pa.Table.from_pandas(df, preserve_index=False)
        buf = BytesIO()
        pq.write_table(table, buf)
        self.upload_bytes(object_name, buf.getvalue(), "application/octet-stream")

    def read_bronze_records(
        self,
        bronze_prefix: str,
        run_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Read all Bronze JSON files recursively and extract recall records."""
        effective_prefix = resolve_bronze_prefix(bronze_prefix)
        objects = self.client.list_objects(self.bucket, prefix=effective_prefix, recursive=True)
        all_records: List[Dict[str, Any]] = []

        for obj in objects:
            if not obj.object_name.endswith(".json"):
                continue
            if run_id is not None:
                if f"{run_id}_" not in obj.object_name.rsplit("/", 1)[-1]:
                    continue
            response = self.client.get_object(self.bucket, obj.object_name)
            try:
                data = json.loads(response.read().decode("utf-8"))
                records = data.get("Results", data.get("results", []))
                if not isinstance(records, list):
                    logger.warning("Skipping %s: 'results' is not a list", obj.object_name)
                    continue
                for rec in records:
                    if isinstance(rec, dict):
                        rec_copy = dict(rec)
                        rec_copy["_source_object"] = obj.object_name
                        all_records.append(rec_copy)
            except Exception as exc:
                logger.warning("Failed to parse Bronze object %s: %s", obj.object_name, exc)
            finally:
                response.close()
                response.release_conn()

        logger.info("Extracted %d Bronze record(s) from '%s'.", len(all_records), effective_prefix)
        return all_records
