"""NHTSA recallsByVehicle API client with bounded retries."""

import time
from typing import Any, Dict
from urllib.parse import quote

import requests

from app.core.exceptions import IngestionError
from app.core.logging import get_logger

logger = get_logger(__name__)

NHTSA_RECALLS_URL = "https://api.nhtsa.gov/recalls/recallsByVehicle"


def fetch_recalls_for_vehicle(
    make: str,
    model: str,
    model_year: str,
    timeout: int = 30,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
) -> Dict[str, Any]:
    """Fetch recall payload from NHTSA recallsByVehicle API with retry on transient errors."""
    url = (
        f"{NHTSA_RECALLS_URL}"
        f"?make={quote(str(make).strip())}"
        f"&model={quote(str(model).strip())}"
        f"&modelYear={quote(str(model_year).strip())}"
    )

    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(url, timeout=timeout)
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise IngestionError(f"Unexpected NHTSA payload type: {type(payload).__name__}")
            return payload
        except (requests.RequestException, ValueError, IngestionError) as exc:
            last_exc = exc
            logger.warning(
                "NHTSA API attempt %d/%d failed for %s %s %s: %s",
                attempt,
                max_retries,
                make,
                model,
                model_year,
                exc,
            )
            if attempt < max_retries:
                time.sleep(backoff_seconds * attempt)

    raise IngestionError(
        f"NHTSA API failed after {max_retries} attempts for {make} {model} {model_year}: {last_exc}"
    )
