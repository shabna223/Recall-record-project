"""Business-key deduplication and SHA-256 record fingerprinting."""

import hashlib
import json
from typing import Any, Dict, List, Tuple

import pandas as pd

BUSINESS_KEY_COLS = [
    "NHTSACampaignNumber",
    "Make",
    "Model",
    "ModelYear",
    "Component",
]


def deduplicate_dataframe(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Split a DataFrame into (canonical_df, duplicate_df) using BUSINESS_KEY_COLS."""
    if df.empty:
        return df.copy(), pd.DataFrame(columns=df.columns)

    complete_key = df[BUSINESS_KEY_COLS].notna().all(axis=1)
    duplicate_mask = complete_key & df.duplicated(subset=BUSINESS_KEY_COLS, keep="first")
    return df.loc[~duplicate_mask].copy(), df.loc[duplicate_mask].copy()


def compute_fingerprint(row: pd.Series, cols: List[str]) -> str:
    """Compute a deterministic SHA-256 fingerprint across stable business & content fields."""
    payload = {
        col: (None if pd.isna(row[col]) else str(row[col]))
        for col in cols
        if col in row.index
    }
    serialized = json.dumps(payload, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def classify_changes(
    df: pd.DataFrame,
    prev_fingerprints: Dict[Tuple[Any, ...], str],
) -> Tuple[pd.DataFrame, Dict[str, int]]:
    """Attach `record_fingerprint` and `change_status` (NEW, MODIFIED, UNCHANGED)."""
    counts = {"new": 0, "modified": 0, "unchanged": 0}
    if df.empty:
        return df, counts

    fingerprint_cols = [
        c for c in df.columns if c not in ("_source_object", "silver_processed_at")
    ]
    fingerprints: List[str] = []
    statuses: List[str] = []

    for _, row in df.iterrows():
        fp = compute_fingerprint(row, fingerprint_cols)
        key = tuple(None if pd.isna(row[c]) else str(row[c]) for c in BUSINESS_KEY_COLS)
        if key not in prev_fingerprints:
            status = "NEW"
            counts["new"] += 1
        elif prev_fingerprints[key] != fp:
            status = "MODIFIED"
            counts["modified"] += 1
        else:
            status = "UNCHANGED"
            counts["unchanged"] += 1
        fingerprints.append(fp)
        statuses.append(status)

    result = df.copy()
    result["record_fingerprint"] = pd.Series(fingerprints, index=result.index, dtype="string")
    result["change_status"] = pd.Series(statuses, index=result.index, dtype="string")
    return result, counts
