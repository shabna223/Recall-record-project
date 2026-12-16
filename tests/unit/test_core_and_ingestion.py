"""Unit tests for core configuration and ingestion modules."""

from unittest.mock import MagicMock, patch

import pytest
import requests

from app.core.config import Settings
from app.core.exceptions import IngestionError
from app.ingestion.nhtsa_client import fetch_recalls_for_vehicle
from app.ingestion.postgres_source import get_vehicle_data


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("KAFKA_MAX_RETRIES", "5")
    monkeypatch.setenv("MINIO_BUCKET", "custom-bucket")
    settings = Settings.from_env()
    assert settings.kafka_max_retries == 5
    assert settings.minio_bucket == "custom-bucket"


def test_fetch_recalls_retries_and_succeeds(sample_nhtsa_payload):
    ok_resp = MagicMock()
    ok_resp.json.return_value = sample_nhtsa_payload
    ok_resp.raise_for_status.return_value = None

    with patch("app.ingestion.nhtsa_client.requests.get") as mock_get:
        mock_get.side_effect = [requests.Timeout("timeout"), ok_resp]
        result = fetch_recalls_for_vehicle("TURTLE TOP", "ODYSSEY XL", "2009", max_retries=3, backoff_seconds=0)

    assert result["Count"] == 2
    assert mock_get.call_count == 2


def test_fetch_recalls_raises_after_max_retries():
    with patch("app.ingestion.nhtsa_client.requests.get", side_effect=requests.ConnectionError("down")):
        with pytest.raises(IngestionError):
            fetch_recalls_for_vehicle("FORD", "ESCAPE", "2020", max_retries=2, backoff_seconds=0)


def test_postgres_source_connection_error():
    settings = Settings.from_env()
    with patch("app.ingestion.postgres_source.psycopg2.connect", side_effect=RuntimeError("db down")):
        with pytest.raises(IngestionError):
            get_vehicle_data(settings)


def test_postgres_source_queries_vehicle_recall_records():
    mock_cursor = MagicMock()
    mock_cursor.fetchall.return_value = [("TURTLE TOP", "ODYSSEY XL", "2009")]
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    settings = Settings.from_env()
    with patch("app.ingestion.postgres_source.psycopg2.connect", return_value=mock_conn):
        rows = get_vehicle_data(settings)

    assert rows == [("TURTLE TOP", "ODYSSEY XL", "2009")]
    executed_sql = mock_cursor.execute.call_args.args[0]
    assert "FROM vehicle_recall_records" in executed_sql
    assert "vehicle_recall_data" not in executed_sql
    mock_conn.close.assert_called_once()


def test_resolve_bronze_prefix_suffixes_current_date():
    from datetime import datetime, timezone
    from app.repositories.minio_repository import resolve_bronze_prefix

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    assert resolve_bronze_prefix("raw/ingestion_date") == f"raw/ingestion_date={today}/"
    assert resolve_bronze_prefix("raw/ingestion_date/") == f"raw/ingestion_date={today}/"
    assert resolve_bronze_prefix("raw/") == "raw/"
