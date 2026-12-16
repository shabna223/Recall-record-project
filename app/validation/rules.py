"""Silver validation rules and quarantine record builder."""

from typing import Any, Dict, List, Optional, Tuple

from app.processing.standardization import (
    LOWERCASE_STANDARDIZE_COLS,
    PRESERVE_CASE_TEXT_COLS,
    clean_whitespace,
    standardize_identifier,
)
from app.processing.manufacturer_normalization import (
    normalize_manufacturer,
    normalize_manufacturer_source,
)
from app.processing.type_parsers import (
    parse_boolean_value,
    parse_date_value,
    parse_int_value,
)


def validate_and_clean_record(
    orig_rec: Dict[str, Any],
    run_id: str,
    run_ts_iso: str,
    max_valid_year: int,
    present_bool_cols: List[str],
    present_affected_cols: List[str],
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """
    Validate and clean a single raw NHTSA record.
    Returns (cleaned_record, None) if valid, or (None, quarantine_entry) if rejected.
    """
    rejection_reasons: List[str] = []
    validation_details: Dict[str, Any] = {}
    source_obj = orig_rec.get("_source_object", "unknown")

    cleaned: Dict[str, Any] = {}

    for col in LOWERCASE_STANDARDIZE_COLS:
        cleaned[col] = standardize_identifier(orig_rec.get(col))

    for col in PRESERVE_CASE_TEXT_COLS:
        cleaned[col] = clean_whitespace(orig_rec.get(col))

    manufacturer_source = normalize_manufacturer_source(orig_rec.get("Manufacturer"))
    cleaned["ManufacturerSource"] = manufacturer_source
    cleaned["ManufacturerCanonical"] = normalize_manufacturer(manufacturer_source)

    if cleaned.get("NHTSAActionNumber") is None:
        cleaned["NHTSAActionNumber"] = "N/A"

    if not cleaned.get("NHTSACampaignNumber"):
        rejection_reasons.append("Missing NHTSACampaignNumber")
    if not cleaned.get("Manufacturer") and not cleaned.get("Make"):
        rejection_reasons.append("Missing Manufacturer and Make")
    if not cleaned.get("Model"):
        rejection_reasons.append("Missing Model")

    parsed_date, date_malformed = parse_date_value(orig_rec.get("ReportReceivedDate"))
    if date_malformed:
        rejection_reasons.append("Malformed ReportReceivedDate")
        validation_details["ReportReceivedDate_raw"] = orig_rec.get("ReportReceivedDate")
    cleaned["ReportReceivedDate"] = parsed_date

    model_year, year_invalid = parse_int_value(
        orig_rec.get("ModelYear"), min_val=1900, max_val=max_valid_year
    )
    if year_invalid:
        rejection_reasons.append("Invalid ModelYear")
        validation_details["ModelYear_raw"] = orig_rec.get("ModelYear")
    elif model_year is None:
        rejection_reasons.append("Missing ModelYear")
    cleaned["ModelYear"] = model_year

    for col in present_affected_cols:
        count_val, count_invalid = parse_int_value(
            orig_rec.get(col), min_val=0, max_val=100_000_000
        )
        if count_invalid:
            rejection_reasons.append(f"Invalid numeric value in {col}")
            validation_details[f"{col}_raw"] = orig_rec.get(col)
        cleaned[col] = count_val

    for col in present_bool_cols:
        bool_val, bool_invalid = parse_boolean_value(orig_rec.get(col))
        if bool_invalid:
            rejection_reasons.append(f"Invalid boolean value in {col}")
            validation_details[f"{col}_raw"] = orig_rec.get(col)
        cleaned[col] = bool_val

    cleaned["_source_object"] = source_obj
    cleaned["silver_processed_at"] = run_ts_iso

    if rejection_reasons:
        quarantine_entry = {
            "run_id": run_id,
            "original_record": {
                k: v for k, v in orig_rec.items() if k != "_source_object"
            },
            "rejection_reasons": rejection_reasons,
            "processing_timestamp": run_ts_iso,
            "source_object": source_obj,
            "validation_details": validation_details,
        }
        return None, quarantine_entry

    return cleaned, None
