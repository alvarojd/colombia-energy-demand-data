"""Incremental repository maintenance pipeline for Colombia SIN demand data."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd

from xm_demand.client import XMClient, generate_date_windows
from xm_demand.validator import DEFAULT_MAX_KWH, DEFAULT_MIN_KWH, validate_demand_dataframe

logger = logging.getLogger(__name__)

BOGOTA_TZ = ZoneInfo("America/Bogota")
DEFAULT_START_DATE = "2020-01-01"
DEFAULT_REFRESH_DAYS = 30


def default_end_date() -> date:
    """Yesterday in America/Bogota (latest day expected to be closed)."""
    return (datetime.now(BOGOTA_TZ) - timedelta(days=1)).date()


def load_existing_demand(
    repo_root: Path,
    seed_parquet: Optional[Path] = None,
) -> Tuple[pd.DataFrame, str]:
    """
    Load the existing demand dataset from ``data/demand_hourly.parquet``,
    falling back to ``data/yearly/demand_*.parquet``, or ``seed_parquet``.
    """
    consolidated = repo_root / "data" / "demand_hourly.parquet"
    if consolidated.exists():
        return _normalize_frame(pd.read_parquet(consolidated)), str(consolidated)

    yearly_files = sorted((repo_root / "data" / "yearly").glob("demand_*.parquet"))
    if yearly_files:
        frames = [pd.read_parquet(p) for p in yearly_files]
        return _normalize_frame(pd.concat(frames, ignore_index=True)), "data/yearly/*.parquet"

    if seed_parquet is not None and seed_parquet.exists():
        return _normalize_frame(pd.read_parquet(seed_parquet)), str(seed_parquet)

    return pd.DataFrame(columns=["datetime", "demand_kwh"]), "none"


def _normalize_frame(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=["datetime", "demand_kwh"])
    out = df.loc[:, ["datetime", "demand_kwh"]].copy()
    out["datetime"] = pd.to_datetime(out["datetime"]).dt.tz_localize(None)
    out["demand_kwh"] = out["demand_kwh"].astype("float64")
    out = out.dropna(subset=["datetime", "demand_kwh"])
    out = out.drop_duplicates(subset="datetime", keep="last")
    return out.sort_values("datetime").reset_index(drop=True)


def plan_target_days(
    existing_df: pd.DataFrame,
    start_date: str | date = DEFAULT_START_DATE,
    end_date: Optional[str | date] = None,
    refresh_days: int = DEFAULT_REFRESH_DAYS,
    fill_gaps: bool = False,
) -> List[str]:
    """
    Compute sorted ``YYYY-MM-DD`` dates to query from XM.

    When existing data are present, queries from ``max_date - refresh_days``
    through ``end_date`` to capture both new days and XM revisions.
    """
    end_dt = _to_date(end_date) if end_date is not None else default_end_date()
    start_dt = _to_date(start_date)

    days_set = set()
    if existing_df.empty:
        days_set.update(w[0] for w in generate_date_windows(start_dt, end_dt))
    else:
        max_dt = existing_df["datetime"].max().date()
        incr_start = max(start_dt, max_dt - timedelta(days=max(0, refresh_days)))
        if incr_start <= end_dt:
            days_set.update(w[0] for w in generate_date_windows(incr_start, end_dt))

        if fill_gaps:
            min_dt = max(start_dt, existing_df["datetime"].min().date())
            expected_hours = pd.date_range(
                start=pd.Timestamp(min_dt),
                end=pd.Timestamp(max_dt) + pd.Timedelta(hours=23),
                freq="h",
            )
            missing_hours = set(expected_hours) - set(existing_df["datetime"])
            for ts in missing_hours:
                days_set.add(ts.strftime("%Y-%m-%d"))

    return sorted(days_set)


def merge_demand_frames(existing_df: pd.DataFrame, new_df: pd.DataFrame) -> pd.DataFrame:
    """
    Merge existing and newly downloaded hourly records.

    New records overwrite existing ones for matching timestamps so XM
    revisions take effect, while historical records for failed/empty days
    remain intact.
    """
    if existing_df.empty and new_df.empty:
        return pd.DataFrame(columns=["datetime", "demand_kwh"])
    if existing_df.empty:
        return _normalize_frame(new_df)
    if new_df.empty:
        return _normalize_frame(existing_df)

    combined = pd.concat([existing_df, new_df], ignore_index=True)
    return _normalize_frame(combined)


def split_trailing_unavailable(
    empty_days: List[str],
    last_available_date: Optional[str],
) -> Tuple[List[str], List[str]]:
    """Separate normal trailing unpublished days from mid-series empty days."""
    if not empty_days or not last_available_date:
        return list(empty_days), []
    mid_empty = [d for d in empty_days if d <= last_available_date]
    trailing_empty = [d for d in empty_days if d > last_available_date]
    return mid_empty, trailing_empty


def write_dataset_artifacts(
    repo_root: Path,
    df: pd.DataFrame,
    validation_report: Dict[str, Any],
    fetch_summary: Dict[str, Any],
    metric_id: str = "DemaReal",
    entity: str = "Sistema",
    api_url: str = "https://servapibi.xm.com.co/hourly",
) -> List[Path]:
    """
    Atomically persist yearly Parquets, consolidated Parquet/CSV, metadata.json,
    and checksums.sha256. Returns all written/verified artifact paths.
    """
    data_dir = repo_root / "data"
    yearly_dir = data_dir / "yearly"
    yearly_dir.mkdir(parents=True, exist_ok=True)

    written_data_files: List[Path] = []

    # 1. Yearly Parquets (only rewrite a year's file when its content changes)
    df_out = df.copy()
    df_out["datetime"] = pd.to_datetime(df_out["datetime"])
    for year, df_year in df_out.groupby(df_out["datetime"].dt.year, sort=True):
        df_year_clean = df_year.loc[:, ["datetime", "demand_kwh"]].reset_index(drop=True)
        year_path = yearly_dir / f"demand_{int(year)}.parquet"
        if _yearly_needs_write(year_path, df_year_clean):
            _atomic_write_parquet(df_year_clean, year_path)
        written_data_files.append(year_path)

    # 2. Consolidated Parquet and CSV
    consolidated_parquet = data_dir / "demand_hourly.parquet"
    consolidated_csv = data_dir / "demand_hourly.csv"
    _atomic_write_parquet(df_out.loc[:, ["datetime", "demand_kwh"]], consolidated_parquet)
    _atomic_write_csv(df_out.loc[:, ["datetime", "demand_kwh"]], consolidated_csv)
    written_data_files.extend([consolidated_parquet, consolidated_csv])

    # 3. Checksums (sorted by POSIX relative path)
    checksums_path = repo_root / "checksums.sha256"
    write_checksums(repo_root, written_data_files, checksums_path)

    # 4. Metadata
    now_utc = datetime.now(timezone.utc)
    now_bogota = now_utc.astimezone(BOGOTA_TZ)
    metadata = {
        "dataset": "Colombia SIN Hourly Electricity Demand",
        "variable": metric_id,
        "entity": entity,
        "source": "XM S.A. E.S.P. - API SINERGOX",
        "api_url": api_url,
        "resolution": "1h",
        "timezone": "America/Bogota (naive, UTC-5, no DST)",
        "unit": "kWh",
        "start_date": str(df_out["datetime"].min()),
        "end_date": str(df_out["datetime"].max()),
        "n_records": int(len(df_out)),
        "n_days": validation_report.get("n_days", 0),
        "n_nulls": validation_report.get("n_nulls", 0),
        "n_incomplete_days": validation_report.get("n_incomplete_days", 0),
        "n_out_of_range": validation_report.get("n_out_of_range", 0),
        "n_missing_hours": validation_report.get("n_missing_hours", 0),
        "detected_gaps": validation_report.get("gap_blocks", []),
        "yearly_counts": validation_report.get("yearly_counts", {}),
        "demand_stats": validation_report.get("stats", {}),
        "last_run": {
            "timestamp_utc": now_utc.isoformat(),
            "timestamp_bogota": now_bogota.isoformat(),
            **fetch_summary,
        },
        "files": {
            "consolidated_parquet": "data/demand_hourly.parquet",
            "consolidated_csv": "data/demand_hourly.csv",
            "yearly_dir": "data/yearly",
            "checksums": "checksums.sha256",
            "schema": "schema.json",
        },
    }
    metadata_path = repo_root / "metadata.json"
    _atomic_write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False) + "\n",
        metadata_path,
    )

    return [*written_data_files, checksums_path, metadata_path]


def write_checksums(repo_root: Path, files: Iterable[Path], output_path: Path) -> None:
    lines: List[str] = []
    rel_sorted = sorted((p.relative_to(repo_root).as_posix(), p) for p in files)
    for rel_str, abs_path in rel_sorted:
        digest = compute_sha256(abs_path)
        lines.append(f"{digest}  {rel_str}")
    _atomic_write_text("\n".join(lines) + "\n", output_path)


def compute_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def update_repository(
    repo_root: Path,
    start_date: str = DEFAULT_START_DATE,
    end_date: Optional[str] = None,
    refresh_days: int = DEFAULT_REFRESH_DAYS,
    fill_gaps: bool = False,
    seed_parquet: Optional[Path] = None,
    min_kwh: float = DEFAULT_MIN_KWH,
    max_kwh: float = DEFAULT_MAX_KWH,
    dry_run: bool = False,
    force_rewrite: bool = False,
    client: Optional[XMClient] = None,
    checkpoint_every: int = 180,
) -> Dict[str, Any]:
    """Run the full incremental update, validation, and artifact generation."""
    repo_root = Path(repo_root).resolve()
    existing_df, source_used = load_existing_demand(repo_root, seed_parquet=seed_parquet)
    target_days = plan_target_days(
        existing_df,
        start_date=start_date,
        end_date=end_date,
        refresh_days=refresh_days,
        fill_gaps=fill_gaps,
    )

    logger.info("Loaded %d existing records (source=%s)", len(existing_df), source_used)
    logger.info("Target days to query: %d", len(target_days))

    if dry_run:
        return {
            "dry_run": True,
            "existing_records": len(existing_df),
            "source_used": source_used,
            "target_days_count": len(target_days),
            "first_target_day": target_days[0] if target_days else None,
            "last_target_day": target_days[-1] if target_days else None,
            "changed": False,
        }

    checkpoint_path = repo_root / ".checkpoints" / "backfill.partial.parquet"

    def _save_checkpoint(partial_df: pd.DataFrame) -> None:
        checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write_parquet(merge_demand_frames(existing_df, partial_df), checkpoint_path)
        logger.info("Saved backfill checkpoint (%d new rows)", len(partial_df))

    owns_client = client is None
    active_client = client or XMClient()
    try:
        fetch_res = active_client.download_days(
            target_days,
            on_checkpoint=_save_checkpoint if len(target_days) > checkpoint_every else None,
            checkpoint_every=checkpoint_every,
        )
    finally:
        if owns_client:
            active_client.close()

    merged_df = merge_demand_frames(existing_df, fetch_res.dataframe)
    if merged_df.empty:
        raise RuntimeError("No demand records available after download; aborting without overwriting.")

    validation_report = validate_demand_dataframe(merged_df, min_kwh=min_kwh, max_kwh=max_kwh)
    if not validation_report["is_structurally_valid"]:
        raise RuntimeError(f"Structural validation failed: {validation_report}")

    data_changed = (
        force_rewrite
        or not (repo_root / "data" / "demand_hourly.parquet").exists()
        or not (repo_root / "metadata.json").exists()
        or not existing_df.equals(merged_df)
    )

    last_available = merged_df["datetime"].max().strftime("%Y-%m-%d")
    mid_empty, trailing_empty = split_trailing_unavailable(fetch_res.empty_days, last_available)

    fetch_summary = {
        "source_seed": source_used,
        "queried_days": len(target_days),
        "succeeded_days": len(fetch_res.succeeded_days),
        "mid_series_empty_days": mid_empty,
        "trailing_unpublished_days": trailing_empty,
        "failed_days": fetch_res.failed_days,
        "data_changed": data_changed,
    }

    written_paths: List[Path] = []
    if data_changed:
        written_paths = write_dataset_artifacts(
            repo_root=repo_root,
            df=merged_df,
            validation_report=validation_report,
            fetch_summary=fetch_summary,
            metric_id=active_client.metric_id,
            entity=active_client.entity,
            api_url=active_client.api_url,
        )
    else:
        logger.info("No data changes detected; keeping existing artifacts untouched.")

    if checkpoint_path.exists():
        checkpoint_path.unlink()
    if checkpoint_path.parent.exists() and not any(checkpoint_path.parent.iterdir()):
        checkpoint_path.parent.rmdir()

    return {
        "dry_run": False,
        "changed": data_changed,
        "n_records": len(merged_df),
        "start_date": str(merged_df["datetime"].min()),
        "end_date": str(merged_df["datetime"].max()),
        "validation": validation_report,
        "fetch_summary": fetch_summary,
        "written_files": [str(p.relative_to(repo_root)) for p in written_paths],
    }


def _yearly_needs_write(path: Path, df_year: pd.DataFrame) -> bool:
    if not path.exists():
        return True
    try:
        current = _normalize_frame(pd.read_parquet(path))
        return not current.equals(df_year)
    except Exception:
        return True


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_parquet(tmp, engine="pyarrow", index=False, compression="snappy")
    os.replace(tmp, path)


def _atomic_write_csv(df: pd.DataFrame, path: Path) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_csv(tmp, index=False, date_format="%Y-%m-%d %H:%M:%S")
    os.replace(tmp, path)


def _atomic_write_text(text: str, path: Path) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _to_date(value: str | date) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    return datetime.strptime(value, "%Y-%m-%d").date()
