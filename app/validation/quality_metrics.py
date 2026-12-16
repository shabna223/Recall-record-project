"""Data quality metrics calculation for Silver runs."""

import json
from typing import Any, Dict, List

import pandas as pd


def build_quality_metrics(
    run_id: str,
    run_ts_iso: str,
    duration_seconds: float,
    total_read: int,
    valid_total: int,
    silver_df: pd.DataFrame,
    quarantined_rows: List[Dict[str, Any]],
    duplicate_count: int,
    change_counts: Dict[str, int],
) -> Dict[str, Any]:
    """Assemble run-level Silver data-quality metrics."""
    rejected_total = len(quarantined_rows)
    pass_pct = round((valid_total / total_read) * 100, 2) if total_read > 0 else 0.0
    null_counts = (
        {col: int(silver_df[col].isna().sum()) for col in silver_df.columns}
        if not silver_df.empty
        else {}
    )
    reason_counts: Dict[str, int] = {}
    for entry in quarantined_rows:
        for reason in entry.get("rejection_reasons", []):
            reason_counts[reason] = reason_counts.get(reason, 0) + 1

    return {
        "run_id": run_id,
        "processing_timestamp": run_ts_iso,
        "duration_seconds": round(duration_seconds, 3),
        "total_records_read": total_read,
        "valid_records": valid_total,
        "deduplicated_silver_records": len(silver_df),
        "rejected_records": rejected_total,
        "duplicate_records_identified": duplicate_count,
        "new_records": change_counts.get("new", 0),
        "modified_records": change_counts.get("modified", 0),
        "unchanged_records": change_counts.get("unchanged", 0),
        "null_counts": null_counts,
        "rejection_reason_counts": reason_counts,
        "data_quality_pass_pct": pass_pct,
    }


def quarantine_to_summary_df(quarantined_rows: List[Dict[str, Any]]) -> pd.DataFrame:
    """Convert quarantine entries into a flat DataFrame for DuckDB inspection."""
    columns = [
        "run_id",
        "processing_timestamp",
        "source_object",
        "rejection_reasons",
        "original_record_json",
        "validation_details_json",
    ]
    if not quarantined_rows:
        return pd.DataFrame(columns=columns)

    return pd.DataFrame(
        [
            {
                "run_id": q["run_id"],
                "processing_timestamp": q["processing_timestamp"],
                "source_object": q["source_object"],
                "rejection_reasons": "; ".join(q["rejection_reasons"]),
                "original_record_json": json.dumps(q["original_record"], default=str),
                "validation_details_json": json.dumps(q["validation_details"], default=str),
            }
            for q in quarantined_rows
        ]
    )
