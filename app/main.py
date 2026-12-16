"""Confirmed application entry point for the Automotive Recall platform."""

import argparse
import asyncio
import os
import sys

# Ensure project root is on sys.path when invoked as `python app/main.py`
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from app.core.config import Settings
from app.core.logging import get_logger
from app.services.ingestion_service import run_ingestion
from app.services.silver_service import run_silver_pipeline
from app.streaming.consumer import start_consumer

logger = get_logger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Automotive Recall Data Engineering Pipeline"
    )
    parser.add_argument(
        "--mode",
        choices=["all", "ingest", "silver", "consume"],
        default=os.getenv("PIPELINE_MODE", "all"),
        help="Pipeline stage to execute (default: all).",
    )
    return parser.parse_args(argv)


async def _run_mode(mode: str, settings: Settings) -> None:
    if mode == "ingest":
        await run_ingestion(settings)
    elif mode == "silver":
        await asyncio.to_thread(run_silver_pipeline, settings)
    elif mode == "consume":
        await start_consumer(settings=settings)
    elif mode == "all":
        await run_ingestion(settings)
        await asyncio.to_thread(run_silver_pipeline, settings)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    settings = Settings.from_env()
    logger.info("Starting Automotive Recall pipeline in mode='%s'", args.mode)
    asyncio.run(_run_mode(args.mode, settings))
    logger.info("Pipeline execution finished (mode='%s').", args.mode)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Pipeline stopped by user.")
