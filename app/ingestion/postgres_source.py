"""PostgreSQL sample dataset extraction."""

from typing import List, Tuple

import psycopg2

from app.core.config import Settings
from app.core.exceptions import IngestionError
from app.core.logging import get_logger

logger = get_logger(__name__)


def get_vehicle_data(settings: Settings) -> List[Tuple[str, str, str]]:
    """Fetch distinct (make, model, model_year) tuples from vehicle_recall_records."""
    try:
        conn = psycopg2.connect(
            host=settings.db_host,
            database=settings.db_name,
            user=settings.db_user,
            password=settings.db_password,
            port=settings.db_port,
        )
    except Exception as exc:
        raise IngestionError(f"Failed to connect to PostgreSQL: {exc}") from exc

    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT maketxt, modeltxt, yeartxt
                FROM vehicle_recall_records
                WHERE maketxt IS NOT NULL
                  AND modeltxt IS NOT NULL
                  AND yeartxt IS NOT NULL;
                """
            )
            rows = cursor.fetchall()
        logger.info("Retrieved %d distinct vehicle(s) from PostgreSQL.", len(rows))
        return rows
    except Exception as exc:
        raise IngestionError(f"PostgreSQL query failed: {exc}") from exc
    finally:
        conn.close()
