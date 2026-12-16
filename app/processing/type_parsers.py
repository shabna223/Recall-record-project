"""Date, numeric, and NHTSA boolean parsers."""

from datetime import date, datetime
from typing import Any, Optional, Tuple

import pandas as pd

from app.processing.standardization import clean_whitespace

BOOLEAN_CANDIDATE_COLS = ["parkIt", "parkOutSide", "overTheAirUpdate"]
AFFECTED_COUNT_CANDIDATE_COLS = [
    "PotentialNumberOfUnitsAffected",
    "POTAFF",
    "AffectedVehicles",
]


def parse_date_value(value: Any) -> Tuple[Optional[date], bool]:
    """
    Parse a source date into a Python date.

    NHTSA recall dates use DD/MM/YYYY in the slash-separated source format.
    ISO YYYY-MM-DD, YYYY/MM/DD, and compact YYYYMMDD values are also accepted.
    Unsupported or malformed values are quarantined instead of guessed.
    """
    cleaned = clean_whitespace(value)
    if cleaned is None:
        return None, False

    formats = ("%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d", "%Y%m%d")
    for fmt in formats:
        try:
            return datetime.strptime(cleaned, fmt).date(), False
        except ValueError:
            continue

    return None, True


def parse_boolean_value(value: Any) -> Tuple[Optional[bool], bool]:
    """
    Convert NHTSA boolean representations (including empty arrays []) to True/False/None.
    Returns (bool_or_None, is_invalid). Never converts [] or unknown to False.
    """
    if value is None:
        return None, False
    if isinstance(value, list):
        if len(value) == 0:
            return None, False
        return None, True
    if isinstance(value, bool):
        return value, False
    if isinstance(value, (int, float)):
        if pd.isna(value):
            return None, False
        if value == 1:
            return True, False
        if value == 0:
            return False, False
        return None, True

    text = str(value).strip().lower()
    if text in ("", "none", "null", "na", "n/a", "unknown"):
        return None, False
    if text in ("true", "t", "yes", "y", "1"):
        return True, False
    if text in ("false", "f", "no", "n", "0"):
        return False, False
    return None, True


def parse_int_value(
    value: Any, min_val: int, max_val: int
) -> Tuple[Optional[int], bool]:
    """Parse an integer within [min_val, max_val]. Returns (int_or_None, is_invalid)."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None, False
    if isinstance(value, (list, dict)):
        return None, True
    text = str(value).strip()
    if text == "":
        return None, False
    try:
        num = int(float(text)) if "." in text and text.replace(".", "", 1).isdigit() else int(text)
    except (ValueError, TypeError):
        return None, True
    if num < min_val or num > max_val:
        return None, True
    return num, False
