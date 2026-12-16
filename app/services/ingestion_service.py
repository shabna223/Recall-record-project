"""Coordinates PostgreSQL -> NHTSA API -> Kafka -> Bronze ingestion."""

import asyncio
from datetime import datetime, timezone
from typing import Optional

from app.core.config import Settings
from app.core.logging import get_logger
from app.ingestion.nhtsa_client import fetch_recalls_for_vehicle
from app.ingestion.postgres_source import get_vehicle_data
from app.streaming.consumer import start_consumer
from app.streaming.producer import AsyncKafkaProducer

logger = get_logger(__name__)


async def _fetch_and_publish(
    semaphore: asyncio.Semaphore,
    producer: AsyncKafkaProducer,
    make: str,
    model: str,
    model_year: str,
) -> bool:
    vehicle_key = f"{str(make).strip()}-{str(model).strip()}-{str(model_year).strip()}"
    async with semaphore:
        try:
            api_data = await asyncio.to_thread(
                fetch_recalls_for_vehicle, make, model, model_year
            )
            await producer.publish(api_data, key=vehicle_key)
            return True
        except Exception as exc:
            logger.error("Error processing %s %s %s: %s", make, model, model_year, exc)
            return False


async def run_ingestion(
    settings: Optional[Settings] = None,
    run_id: Optional[str] = None,
) -> int:
    """Run async ingestion from Postgres + NHTSA API through Kafka to MinIO Bronze."""
    cfg = settings or Settings.from_env()
    active_run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    stop_event = asyncio.Event()
    drain_event = asyncio.Event()

    consumer_task = asyncio.create_task(
        start_consumer(
            settings=cfg,
            stop_event=stop_event,
            drain_event=drain_event,
            run_id=active_run_id,
        )
    )

    try:
        vehicles = await asyncio.to_thread(get_vehicle_data, cfg)
        semaphore = asyncio.Semaphore(cfg.api_concurrency)

        async with AsyncKafkaProducer.from_settings(cfg) as producer:
            results = await asyncio.gather(
                *(
                    _fetch_and_publish(semaphore, producer, make, model, year)
                    for make, model, year in vehicles
                )
            )

        succeeded = sum(1 for ok in results if ok)
        logger.info("Published %d/%d vehicle recall payloads.", succeeded, len(vehicles))
        if succeeded != len(vehicles):
            raise RuntimeError(
                f"Ingestion incomplete: published {succeeded}/{len(vehicles)} "
                "vehicle payloads"
            )

        drain_event.set()
        processed = await consumer_task
        logger.info("Ingestion complete. Bronze persisted %d message(s).", processed)
        if processed != succeeded:
            raise RuntimeError(
                f"Bronze incomplete: persisted {processed}/{succeeded} "
                "vehicle payloads"
            )
        return processed
    except Exception:
        stop_event.set()
        await consumer_task
        raise
