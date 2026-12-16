"""Create a small DuckDB fixture for service-free dbt CI validation."""

import sys

import duckdb


def create_fixture(db_path: str) -> None:
    connection = duckdb.connect(db_path)
    try:
        connection.execute(
            """
            CREATE OR REPLACE TABLE silver_recall_records (
                Manufacturer VARCHAR,
                Make VARCHAR,
                Model VARCHAR,
                Component VARCHAR,
                Summary VARCHAR,
                Consequence VARCHAR,
                Remedy VARCHAR,
                Notes VARCHAR,
                NHTSACampaignNumber VARCHAR,
                NHTSAActionNumber VARCHAR,
                ReportReceivedDate DATE,
                ModelYear BIGINT,
                parkIt BOOLEAN,
                parkOutSide BOOLEAN,
                overTheAirUpdate BOOLEAN,
                _source_object VARCHAR,
                silver_processed_at VARCHAR,
                record_fingerprint VARCHAR,
                change_status VARCHAR
            )
            """
        )
        connection.execute(
            """
            INSERT INTO silver_recall_records VALUES
            (
                'toyota', 'toyota', 'camry', 'FUEL SYSTEM',
                'Test summary', 'Test consequence', 'Test remedy',
                'Test notes', '25V0000001', 'N/A',
                DATE '2025-01-15', 2025,
                false, false, false,
                'raw/test.json', '2025-01-15T00:00:00Z',
                'fixture-fingerprint-1', 'NEW'
            ),
            (
                'ford', 'ford', 'escape', 'AIR BAG',
                'Test summary 2', 'Test consequence 2', 'Test remedy 2',
                'Test notes 2', '25V0000002', 'N/A',
                DATE '2025-02-15', 2025,
                false, false, false,
                'raw/test.json', '2025-02-15T00:00:00Z',
                'fixture-fingerprint-2', 'NEW'
            )
            """
        )
    finally:
        connection.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: create_ci_duckdb.py <database-path>")
    create_fixture(sys.argv[1])
