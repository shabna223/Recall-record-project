from io import BytesIO
from types import SimpleNamespace
from unittest.mock import MagicMock

from app.repositories.minio_repository import MinIORepository


class _Response:
    def __init__(self, payload: bytes) -> None:
        self._payload = BytesIO(payload)

    def read(self) -> bytes:
        return self._payload.read()

    def close(self) -> None:
        return None

    def release_conn(self) -> None:
        return None


def test_minio_bronze_reader_filters_by_run_id():
    repository = MinIORepository(
        endpoint="localhost:9000",
        access_key="test",
        secret_key="test",
        bucket="lakehouse",
    )
    objects = [
        SimpleNamespace(
            object_name="raw/ingestion_date=2026-12-11/runA_p0_o1.json"
        ),
        SimpleNamespace(
            object_name="raw/ingestion_date=2026-12-11/runB_p0_o2.json"
        ),
    ]
    repository.client = MagicMock()
    repository.client.list_objects.return_value = objects
    payload = b'{"Count": 1, "Results": [{"NHTSACampaignNumber": "25V1"}]}'
    repository.client.get_object.return_value = _Response(payload)

    records = repository.read_bronze_records("raw/", run_id="runA")

    assert len(records) == 1
    assert records[0]["NHTSACampaignNumber"] == "25V1"
    assert repository.client.get_object.call_count == 1


def test_minio_bronze_reader_without_run_id_keeps_history_behavior():
    repository = MinIORepository(
        endpoint="localhost:9000",
        access_key="test",
        secret_key="test",
        bucket="lakehouse",
    )
    repository.client = MagicMock()
    repository.client.list_objects.return_value = [
        SimpleNamespace(
            object_name="raw/ingestion_date=2026-12-11/runA_p0_o1.json"
        ),
        SimpleNamespace(
            object_name="raw/ingestion_date=2026-12-11/runB_p0_o2.json"
        ),
    ]
    payload = b'{"Count": 1, "Results": [{"NHTSACampaignNumber": "25V1"}]}'
    repository.client.get_object.side_effect = [
        _Response(payload),
        _Response(payload),
    ]

    records = repository.read_bronze_records("raw/")

    assert len(records) == 2
