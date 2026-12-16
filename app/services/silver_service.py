"""Coordinates Bronze-to-Silver cleaning, validation, quarantine, and metrics."""

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pandas as pd

from app.core.config import Settings
from app.core.logging import get_logger
from app.processing.deduplication import classify_changes, deduplicate_dataframe
from app.processing.standardization import (
    LOWERCASE_STANDARDIZE_COLS,
    PRESERVE_CASE_TEXT_COLS,
    MANUFACTURER_LINEAGE_COLS,
)
from app.processing.type_parsers import AFFECTED_COUNT_CANDIDATE_COLS, BOOLEAN_CANDIDATE_COLS
from app.repositories.duckdb_repository import DuckDBRepository
from app.repositories.minio_repository import MinIORepository
from app.validation.quality_metrics import build_quality_metrics, quarantine_to_summary_df
from app.validation.rules import validate_and_clean_record

logger = get_logger(__name__)


def _apply_silver_dtypes(
    df: pd.DataFrame,
    present_bool_cols: List[str],
    present_affected_cols: List[str],
) -> pd.DataFrame:
    if df.empty:
        return df
    out = df.copy()
    str_cols = (
        LOWERCASE_STANDARDIZE_COLS
        + PRESERVE_CASE_TEXT_COLS
        + MANUFACTURER_LINEAGE_COLS
        + ["_source_object", "silver_processed_at"]
    )
    for col in str_cols:
        if col in out.columns:
            out[col] = out[col].astype("string")
    out["ModelYear"] = pd.array(out["ModelYear"], dtype="Int64")
    for col in present_affected_cols:
        out[col] = pd.array(out[col], dtype="Int64")
    for col in present_bool_cols:
        out[col] = pd.array(out[col], dtype="boolean")
    return out


def run_silver_pipeline(
    settings: Optional[Settings] = None,
    run_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute the full Bronze -> Silver cleaning, quarantine, and metrics pipeline."""
    cfg = settings or Settings.from_env()
    start_time = time.monotonic()
    run_ts = datetime.now(timezone.utc)
    active_run_id = run_id or run_ts.strftime("%Y%m%dT%H%M%SZ")
    run_ts_iso = run_ts.isoformat()

    minio_repo = MinIORepository.from_settings(cfg)
    duckdb_repo = DuckDBRepository(cfg.duckdb_path)

    if run_id is None:
        raw_records = minio_repo.read_bronze_records(cfg.bronze_prefix)
    else:
        raw_records = minio_repo.read_bronze_records(
            cfg.bronze_prefix,
            run_id=active_run_id,
        )
    total_read = len(raw_records)

    if total_read == 0:
        empty_metrics = build_quality_metrics(
            active_run_id, run_ts_iso, time.monotonic() - start_time,
            0, 0, pd.DataFrame(), [], 0, {"new": 0, "modified": 0, "unchanged": 0},
        )
        minio_repo.upload_json(
            f"{cfg.metrics_prefix}run_id={active_run_id}/metrics.json",
            empty_metrics,
        )
        minio_repo.upload_json(f"{cfg.metrics_prefix}latest.json", empty_metrics)
        logger.info("No Bronze records found under '%s'.", cfg.bronze_prefix)
        return empty_metrics

    all_cols = {k for rec in raw_records for k in rec.keys()}
    present_bool_cols = [c for c in BOOLEAN_CANDIDATE_COLS if c in all_cols]
    present_affected_cols = [c for c in AFFECTED_COUNT_CANDIDATE_COLS if c in all_cols]
    max_valid_year = run_ts.year + 2

    cleaned_rows: List[Dict[str, Any]] = []
    quarantined_rows: List[Dict[str, Any]] = []
    for rec in raw_records:
        cleaned, quarantined = validate_and_clean_record(
            rec,
            active_run_id,
            run_ts_iso,
            max_valid_year,
            present_bool_cols,
            present_affected_cols,
        )
        if quarantined is not None:
            quarantined_rows.append(quarantined)
        elif cleaned is not None:
            cleaned_rows.append(cleaned)

    silver_df = _apply_silver_dtypes(
        pd.DataFrame(cleaned_rows), present_bool_cols, present_affected_cols
    )
    silver_df, duplicate_df = deduplicate_dataframe(silver_df)

    prev_fingerprints = duckdb_repo.load_previous_fingerprints()
    silver_df, change_counts = classify_changes(silver_df, prev_fingerprints)

    if not silver_df.empty:
        minio_repo.upload_parquet(f"{cfg.silver_prefix}recalls/recalls.parquet", silver_df)
        for year_val, year_group in silver_df.groupby("ModelYear", dropna=True):
            minio_repo.upload_parquet(
                f"{cfg.silver_prefix}recalls/year={int(year_val)}/recalls.parquet",
                year_group.reset_index(drop=True),
            )
        duckdb_repo.replace_table_from_df("silver_recall_records", silver_df)

    if not duplicate_df.empty:
        minio_repo.upload_parquet(f"{cfg.silver_prefix}duplicates/duplicates.parquet", duplicate_df)
    duckdb_repo.replace_table_from_df("duplicate_recall_records", duplicate_df)

    if quarantined_rows:
        minio_repo.upload_json(
            f"{cfg.quarantine_prefix}run_id={active_run_id}/quarantined_records.json",
            quarantined_rows,
        )
    duckdb_repo.replace_table_from_df(
        "quarantine_recall_records", quarantine_to_summary_df(quarantined_rows)
    )

    metrics = build_quality_metrics(
        active_run_id, run_ts_iso, time.monotonic() - start_time,
        total_read, len(cleaned_rows), silver_df, quarantined_rows,
        len(duplicate_df), change_counts,
    )
    minio_repo.upload_json(
        f"{cfg.metrics_prefix}run_id={active_run_id}/metrics.json",
        metrics,
    )
    minio_repo.upload_json(f"{cfg.metrics_prefix}latest.json", metrics)
    duckdb_repo.append_quality_metrics(metrics)

    logger.info(
        "Silver run %s complete: read=%d valid=%d rejected=%d duplicates=%d pass=%.2f%%",
        run_id, total_read, len(cleaned_rows), len(quarantined_rows),
        len(duplicate_df), metrics["data_quality_pass_pct"],
    )
    return metrics
