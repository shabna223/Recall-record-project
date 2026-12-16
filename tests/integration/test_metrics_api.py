from unittest.mock import patch

from fastapi.testclient import TestClient

from monitoring.metrics_api import app


client = TestClient(app)


def test_metrics_health():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_metrics_status_uses_collector_snapshot():
    snapshot = {
        "bronze_count": 1027,
        "bronze_object_count": 116,
        "silver_count": 90,
        "gold_count": 90,
        "kafka_lag": 0,
        "pipeline_status": 1,
        "latest_run": {"status": "success"},
        "collected_at": "2026-12-11T00:00:00+00:00",
    }
    with patch("monitoring.metrics_api._snapshot", return_value=snapshot):
        response = client.get("/status")

    assert response.status_code == 200
    assert response.json()["gold_count"] == 90
