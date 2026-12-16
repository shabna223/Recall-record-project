"""Unit tests for Silver standardization, parsing, validation, deduplication, and metrics."""

from datetime import date

import pandas as pd

from app.processing.deduplication import classify_changes, deduplicate_dataframe
from app.processing.standardization import clean_whitespace, standardize_identifier
from app.processing.manufacturer_normalization import (
    normalize_manufacturer,
    normalize_manufacturer_source,
)
from app.processing.type_parsers import parse_boolean_value, parse_date_value, parse_int_value
from app.validation.quality_metrics import build_quality_metrics
from app.validation.rules import validate_and_clean_record


def test_standardization_preserves_internal_spaces():
    assert standardize_identifier("  TURTLE   TOP  ") == "turtle top"
    assert clean_whitespace("  Air   Bag  Module ") == "Air Bag Module"


def test_manufacturer_normalization_preserves_source_and_lineage():
    assert normalize_manufacturer_source("  NOVA   BUS  ") == "nova bus"
    assert normalize_manufacturer("Nova Bus") == "Nova Bus"
    assert normalize_manufacturer("NOVA BUS INCORPORATED") == "Nova Bus Incorporated"
    assert normalize_manufacturer("Unknown Manufacturer") == "unknown manufacturer".title()


def test_date_parsing():
    cases = [
        ("2015-06-21", date(2015, 6, 21), False),
        ("12/03/2010", date(2010, 3, 12), False),
        ("31/08/2009", date(2009, 8, 31), False),
        ("2015/06/21", date(2015, 6, 21), False),
        ("20150621", date(2015, 6, 21), False),
        ("29/02/2020", date(2020, 2, 29), False),
        ("31/12/2025", date(2025, 12, 31), False),
        ("31/02/2020", None, True),
        ("99/99/9999", None, True),
        ("not-a-date", None, True),
        ("", None, False),
        (None, None, False),
    ]
    for value, expected, malformed in cases:
        parsed, is_malformed = parse_date_value(value)
        assert parsed == expected
        assert is_malformed is malformed


def test_boolean_parsing_handles_empty_list_as_null():
    assert parse_boolean_value([]) == (None, False)
    assert parse_boolean_value(False) == (False, False)
    assert parse_boolean_value("true") == (True, False)
    assert parse_boolean_value("maybe") == (None, True)


def test_numeric_parsing():
    assert parse_int_value("2009", 1900, 2028) == (2009, False)
    assert parse_int_value("1800", 1900, 2028) == (None, True)
    assert parse_int_value("abc", 1900, 2028) == (None, True)


def test_validate_and_clean_record_valid_and_missing_action(sample_nhtsa_payload):
    rec = dict(sample_nhtsa_payload["results"][1])
    rec["_source_object"] = "raw/test.json"
    cleaned, quarantined = validate_and_clean_record(
        rec, "run1", "2026-12-10T00:00:00Z", 2028,
        ["parkIt", "parkOutSide", "overTheAirUpdate"], [],
    )
    assert quarantined is None
    assert cleaned["NHTSAActionNumber"] == "N/A"
    assert cleaned["Make"] == "turtle top"
    assert cleaned["ModelYear"] == 2009
    assert cleaned["ManufacturerSource"] == "turtle top"
    assert cleaned["ManufacturerCanonical"] == "Turtle Top"
    assert cleaned["ReportReceivedDate"] == date(2010, 3, 12)


def test_validate_and_clean_record_quarantines_multiple_reasons():
    bad_rec = {
        "NHTSACampaignNumber": "",
        "Manufacturer": "FORD",
        "Make": "FORD",
        "Model": "",
        "ModelYear": "bad-year",
        "ReportReceivedDate": "99/99/9999",
        "parkIt": "invalid-bool",
        "_source_object": "raw/bad.json",
    }
    cleaned, quarantined = validate_and_clean_record(
        bad_rec, "run1", "2026-12-10T00:00:00Z", 2028, ["parkIt"], []
    )
    assert cleaned is None
    assert len(quarantined["rejection_reasons"]) >= 4
    assert quarantined["original_record"]["ModelYear"] == "bad-year"


def test_deduplication_and_change_classification():
    df = pd.DataFrame(
        [
            {"NHTSACampaignNumber": "12V", "Make": "a", "Model": "b", "ModelYear": 2009, "Component": "c", "Summary": "s1"},
            {"NHTSACampaignNumber": "12V", "Make": "a", "Model": "b", "ModelYear": 2009, "Component": "c", "Summary": "s1"},
        ]
    )
    canon, dups = deduplicate_dataframe(df)
    assert len(canon) == 1
    assert len(dups) == 1

    first_run, c1 = classify_changes(canon, {})
    assert c1 == {"new": 1, "modified": 0, "unchanged": 0}
    assert first_run.iloc[0]["change_status"] == "NEW"

    fp = first_run.iloc[0]["record_fingerprint"]
    prev = {("12V", "a", "b", "2009", "c"): fp}
    second_run, c2 = classify_changes(canon, prev)
    assert c2 == {"new": 0, "modified": 0, "unchanged": 1}
    assert second_run.iloc[0]["change_status"] == "UNCHANGED"


def test_quality_metrics_calculation():
    metrics = build_quality_metrics(
        "run1", "2026-12-10T00:00:00Z", 1.25, 4, 3, pd.DataFrame([{"a": 1}]),
        [{"rejection_reasons": ["Invalid ModelYear"]}], 1, {"new": 2, "modified": 0, "unchanged": 0}
    )
    assert metrics["data_quality_pass_pct"] == 75.0
    assert metrics["duplicate_records_identified"] == 1
