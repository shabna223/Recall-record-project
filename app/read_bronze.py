"""Compatibility entrypoint for Bronze inspection and DuckDB loading."""

import pandas as pd

from app.core.config import Settings
from app.core.logging import get_logger
from app.repositories.duckdb_repository import DuckDBRepository
from app.repositories.minio_repository import MinIORepository

logger = get_logger(__name__)


def main() -> None:
    settings = Settings.from_env()
    minio_repo = MinIORepository.from_settings(settings)
    records = minio_repo.read_bronze_records(settings.bronze_prefix)
    if not records:
        logger.info("No Bronze recall records found.")
        return

    df = pd.DataFrame(records)
    duckdb_repo = DuckDBRepository(settings.duckdb_path)
    duckdb_repo.replace_table_from_df("", df)
    logger.info("Loaded %d Bronze records into DuckDB.", len(df))


if __name__ == "__main__":
    main()
