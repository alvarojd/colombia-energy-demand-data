"""Data quality validation for Colombia SIN hourly demand series."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List

import numpy as np
import pandas as pd

DEFAULT_MIN_KWH = 4_000_000.0
DEFAULT_MAX_KWH = 15_000_000.0
REQUIRED_COLUMNS = ("datetime", "demand_kwh")


def validate_demand_dataframe(
    df: pd.DataFrame,
    min_kwh: float = DEFAULT_MIN_KWH,
    max_kwh: float = DEFAULT_MAX_KWH,
    max_gap_blocks: int = 100,
) -> Dict[str, Any]:
    """
    Audit completeness, schema, range, and continuity without mutating ``df``.

    Returns a JSON-serializable validation report dictionary.
    """
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Missing required columns: {missing_cols}")

    if df.empty:
        return {
            "is_structurally_valid": False,
            "n_records": 0,
            "n_nulls": 0,
            "n_non_finite": 0,
            "n_duplicates": 0,
            "is_monotonic_increasing": True,
            "n_incomplete_days": 0,
            "incomplete_days_sample": {},
            "n_out_of_range": 0,
            "n_missing_hours": 0,
            "gap_blocks": [],
            "yearly_counts": {},
            "stats": {},
        }

    work = df.loc[:, ["datetime", "demand_kwh"]].copy()
    work["datetime"] = pd.to_datetime(work["datetime"])

    n_nulls = int(work["datetime"].isna().sum() + work["demand_kwh"].isna().sum())
    vals = pd.to_numeric(work["demand_kwh"], errors="coerce")
    n_non_finite = int((~np.isfinite(vals) | (vals < 0)).sum())
    n_duplicates = int(work["datetime"].duplicated().sum())
    is_monotonic = bool(work["datetime"].is_monotonic_increasing)

    valid_dt = work.dropna(subset=["datetime"])
    records_per_day = valid_dt.groupby(valid_dt["datetime"].dt.date).size()
    incomplete_days = records_per_day[records_per_day != 24]

    out_of_range = work[(vals < min_kwh) | (vals > max_kwh)]

    expected_range = pd.date_range(
        start=valid_dt["datetime"].min(),
        end=valid_dt["datetime"].max(),
        freq="h",
    )
    actual_set = set(valid_dt["datetime"])
    missing_hours = sorted(set(expected_range) - actual_set)
    gap_blocks = _group_gap_blocks(missing_hours, limit=max_gap_blocks)

    yearly_counts = {
        str(int(year)): int(cnt)
        for year, cnt in valid_dt.groupby(valid_dt["datetime"].dt.year).size().items()
    }

    clean_vals = vals.dropna()
    stats = (
        {
            "mean_kwh": round(float(clean_vals.mean()), 2),
            "std_kwh": round(float(clean_vals.std()), 2),
            "min_kwh": round(float(clean_vals.min()), 2),
            "max_kwh": round(float(clean_vals.max()), 2),
            "median_kwh": round(float(clean_vals.median()), 2),
        }
        if not clean_vals.empty
        else {}
    )

    is_structurally_valid = (
        len(work) > 0
        and n_nulls == 0
        and n_non_finite == 0
        and n_duplicates == 0
        and is_monotonic
    )

    return {
        "is_structurally_valid": is_structurally_valid,
        "n_records": int(len(work)),
        "n_days": int(valid_dt["datetime"].dt.date.nunique()),
        "n_nulls": n_nulls,
        "n_non_finite": n_non_finite,
        "n_duplicates": n_duplicates,
        "is_monotonic_increasing": is_monotonic,
        "n_incomplete_days": int(len(incomplete_days)),
        "incomplete_days_sample": {str(k): int(v) for k, v in incomplete_days.head(20).items()},
        "plausible_range_kwh": {"min": min_kwh, "max": max_kwh},
        "n_out_of_range": int(len(out_of_range)),
        "n_missing_hours": int(len(missing_hours)),
        "gap_blocks": gap_blocks,
        "yearly_counts": yearly_counts,
        "stats": stats,
    }


def _group_gap_blocks(missing_hours: List[pd.Timestamp], limit: int) -> List[Dict[str, Any]]:
    if not missing_hours:
        return []

    blocks: List[Dict[str, Any]] = []
    block_start = missing_hours[0]
    prev = missing_hours[0]

    for hour in missing_hours[1:]:
        if hour - prev > timedelta(hours=1):
            blocks.append(_format_block(block_start, prev))
            block_start = hour
        prev = hour

    blocks.append(_format_block(block_start, prev))
    return blocks[:limit]


def _format_block(start: pd.Timestamp, end: pd.Timestamp) -> Dict[str, Any]:
    hours = int((end - start).total_seconds() // 3600 + 1)
    return {"start": str(start), "end": str(end), "hours": hours}
