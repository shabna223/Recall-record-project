"""Integration test for the full Silver pipeline using temp DuckDB and mocked MinIO."""

from unittest.mock import MagicMock, patch

from app.core.config import Settings
from app.services.silver_service import run_silver_pipeline


def test_silver_pipeline_end_to_end(tmp_path, sample_nhtsa_payload):
    db_file = str(tmp_path / "test_duckdb")
    records = []
    for r in sample_nhtsa_payload["results"]:
        copy = dict(r)
        copy["_source_object"] = "raw/ingestion_date=2026-12-10/run1_p0_o0.json"
        records.append(copy)

    # Add 1 duplicate and 1 invalid record
    records.append(dict(records[0]))
    records.append({
        "NHTSACampaignNumber": "",
        "Manufacturer": "FORD",
        "Make": "FORD",
        "Model": "ESCAPE",
        "ModelYear": "bad",
        "_source_object": "raw/bad.json",
    })

    mock_minio = MagicMock()
    mock_minio.read_bronze_records.return_value = records

    settings = Settings(
        db_host="localhost", db_port="5432", db_name="appdb", db_user="appuser", db_password="x",
        kafka_bootstrap_servers="localhost:29092", kafka_topic="t", kafka_dlq_topic="dlq",
        kafka_group_id="g", kafka_max_retries=5, minio_endpoint="localhost:9000",
        minio_access_key="a", minio_secret_key="b", minio_bucket="lakehouse", minio_secure=False,
        bronze_prefix="raw/", silver_prefix="silver/", quarantine_prefix="quarantine/",
        metrics_prefix="quality_metrics/", duckdb_path=db_file, api_concurrency=5,
    )

    with patch("app.services.silver_service.MinIORepository.from_settings", return_value=mock_minio):
        metrics = run_silver_pipeline(settings)

    assert metrics["total_records_read"] == 4
    assert metrics["valid_records"] == 3
    assert metrics["deduplicated_silver_records"] == 2
    assert metrics["rejected_records"] == 1
    assert metrics["duplicate_records_identified"] == 1
    assert mock_minio.upload_parquet.called
    assert mock_minio.upload_json.called


def test_silver_pipeline_forwards_run_id_to_bronze_reader(tmp_path):
    mock_minio = MagicMock()
    mock_minio.read_bronze_records.return_value = []
    settings = Settings(
        db_host="localhost", db_port="5432", db_name="appdb",
        db_user="appuser", db_password="x",
        kafka_bootstrap_servers="localhost:29092", kafka_topic="t",
        kafka_dlq_topic="dlq", kafka_group_id="g", kafka_max_retries=5,
        minio_endpoint="localhost:9000", minio_access_key="a",
        minio_secret_key="b", minio_bucket="lakehouse",
        minio_secure=False, bronze_prefix="raw/",
        silver_prefix="silver/", quarantine_prefix="quarantine/",
        metrics_prefix="quality_metrics/",
        duckdb_path=str(tmp_path / "test_duckdb"), api_concurrency=5,
    )

    with patch(
        "app.services.silver_service.MinIORepository.from_settings",
        return_value=mock_minio,
    ):
        run_silver_pipeline(settings, run_id="runA")

    mock_minio.read_bronze_records.assert_called_once_with(
        "raw/",
        run_id="runA",
    )
