"""String cleaning and manufacturer/model standardization rules."""

import re
from typing import Any, Optional

import pandas as pd

LOWERCASE_STANDARDIZE_COLS = ["Manufacturer", "Make", "Model"]
PRESERVE_CASE_TEXT_COLS = [
    "Component",
    "Summary",
    "Consequence",
    "Remedy",
    "Notes",
    "NHTSACampaignNumber",
    "NHTSAActionNumber",
]
MANUFACTURER_LINEAGE_COLS = ["ManufacturerSource", "ManufacturerCanonical"]


def clean_whitespace(value: Any) -> Optional[str]:
    """Strip leading/trailing whitespace and collapse internal runs while preserving word spaces."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, (list, dict)):
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text if text != "" else None


def standardize_identifier(value: Any) -> Optional[str]:
    """Clean and lowercase manufacturer, make, or model names."""
    cleaned = clean_whitespace(value)
    return cleaned.lower() if cleaned is not None else None
