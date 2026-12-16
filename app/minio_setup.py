"""Compatibility script to verify/create the MinIO lakehouse bucket."""

from app.core.config import Settings
from app.core.logging import get_logger
from app.repositories.minio_repository import MinIORepository

logger = get_logger(__name__)


def main() -> None:
    settings = Settings.from_env()
    repo = MinIORepository.from_settings(settings)
    repo.ensure_bucket()
    logger.info("MinIO bucket '%s' is ready.", settings.minio_bucket)


if __name__ == "__main__":
    main()
