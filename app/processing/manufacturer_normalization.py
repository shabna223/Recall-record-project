"""Centralized manufacturer source lineage and canonical display names."""

import re
from typing import Any, Optional


CANONICAL_MANUFACTURERS = {
    "carriage, inc": "Carriage, Inc",
    "chrysler group global electric motorcars": "Chrysler Group Global Electric Motorcars",
    "four winds international": "Four Winds International",
    "general motors corp.": "General Motors Corp.",
    "gulf states toyota, inc.": "Gulf States Toyota, Inc.",
    "h. a. dehart": "H. A. DeHart",
    "keystone rv company": "Keystone RV Company",
    "kzrv, l.p.": "KZRV, L.P.",
    "nova bus": "Nova Bus",
    "nova bus incorporated": "Nova Bus Incorporated",
    "nu wa industries, inc.": "Nu Wa Industries, Inc.",
    "southeast toyota distributors, llc": "Southeast Toyota Distributors, LLC",
    "thor motor coach": "Thor Motor Coach",
    "toyota motor engineering & manufacturing": "Toyota Motor Engineering & Manufacturing",
    "toyota motor north america, inc.": "Toyota Motor North America, Inc.",
    "turtle top": "Turtle Top",
}


def normalize_manufacturer_source(value: Any) -> Optional[str]:
    """Create a traceable lowercase source name from raw manufacturer text."""
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip().lower()
    return text if text else None


def normalize_manufacturer(value: Any) -> Optional[str]:
    """Return a canonical display name; preserve unknown names normalized."""
    source_name = normalize_manufacturer_source(value)
    if source_name is None:
        return None
    return CANONICAL_MANUFACTURERS.get(source_name, source_name.title())
