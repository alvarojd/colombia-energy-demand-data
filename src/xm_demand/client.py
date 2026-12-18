"""HTTP client and defensive response parser for XM SINERGOX hourly demand."""

from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Callable, Iterable, List, Optional, Tuple

import pandas as pd
import requests

logger = logging.getLogger(__name__)

DEFAULT_API_URL = "https://servapibi.xm.com.co/hourly"
DEFAULT_METRIC_ID = "DemaReal"
DEFAULT_ENTITY = "Sistema"


def generate_date_windows(start_date: str | date, end_date: str | date) -> List[Tuple[str, str]]:
    """
    Generate single-day (start, end) date windows inclusive of both bounds.

    XM's ``/hourly`` endpoint returns empty or truncated payloads for multi-day
    ranges (e.g. 30 days = 720 records), so requests are issued one day at a time.
    """
    start = _coerce_date(start_date)
    end = _coerce_date(end_date)
    if end < start:
        return []

    windows: List[Tuple[str, str]] = []
    current = start
    while current <= end:
        day_str = current.strftime("%Y-%m-%d")
        windows.append((day_str, day_str))
        current += timedelta(days=1)
    return windows


def _coerce_date(value: str | date | datetime) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return datetime.strptime(value, "%Y-%m-%d").date()


def parse_hourly_items(items: Iterable[dict[str, Any]]) -> List[dict[str, Any]]:
    """
    Parse ``Items`` from an XM ``/hourly`` JSON response.

    Supports both observed formats of ``HourlyEntities``:
    - Format A: ``{"Hour": 1..24, "Value": float}``
    - Format B: ``{"Id": "Sistema", "Values": {"Hour01": float, ..., "Hour24": float}}``

    Hours 1..24 are mapped to 00:00..23:00 on ``item["Date"]``.
    """
    records: List[dict[str, Any]] = []

    for item in items or []:
        date_str = item.get("Date", "")
        if not date_str:
            continue

        base_date = pd.to_datetime(date_str).normalize()
        hourly_entities = item.get("HourlyEntities") or []

        for entity in hourly_entities:
            if "Hour" in entity and "Value" in entity:
                _append_if_valid(records, base_date, entity.get("Hour"), entity.get("Value"))
            elif "Values" in entity and isinstance(entity["Values"], dict):
                for key, value in entity["Values"].items():
                    if isinstance(key, str) and key.startswith("Hour") and value is not None:
                        hour_part = key.removeprefix("Hour")
                        _append_if_valid(records, base_date, hour_part, value)
            else:
                logger.warning("Unexpected structure in HourlyEntities: %s", list(entity.keys()))

    return records


def _append_if_valid(
    records: List[dict[str, Any]],
    base_date: pd.Timestamp,
    raw_hour: Any,
    raw_value: Any,
) -> None:
    if raw_value is None or raw_hour is None:
        return
    try:
        hour = int(raw_hour)
        demand = float(raw_value)
    except (ValueError, TypeError):
        return

    if not (1 <= hour <= 24) or not math.isfinite(demand):
        return

    dt = base_date + pd.Timedelta(hours=hour - 1)
    records.append({"datetime": dt, "demand_kwh": demand})


@dataclass
class FetchResult:
    """Consolidated result of a multi-day XM download run."""

    dataframe: pd.DataFrame
    succeeded_days: List[str]
    empty_days: List[str]
    failed_days: List[str]


class XMClient:
    """Resilient HTTP client for XM SINERGOX hourly demand."""

    def __init__(
        self,
        api_url: str = DEFAULT_API_URL,
        metric_id: str = DEFAULT_METRIC_ID,
        entity: str = DEFAULT_ENTITY,
        timeout: int = 60,
        max_retries: int = 3,
        initial_backoff: float = 2.0,
        request_delay: float = 0.3,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.api_url = api_url
        self.metric_id = metric_id
        self.entity = entity
        self.timeout = timeout
        self.max_retries = max_retries
        self.initial_backoff = initial_backoff
        self.request_delay = request_delay
        self._owns_session = session is None
        self.session = session or requests.Session()
        self.session.headers.update(
            {
                "Content-Type": "application/json",
                "User-Agent": "colombia-energy-demand-data/0.1 (XM SINERGOX ingestion)",
            }
        )

    def close(self) -> None:
        if self._owns_session:
            self.session.close()

    def __enter__(self) -> "XMClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def fetch_day(self, day_str: str) -> Tuple[Optional[pd.DataFrame], str]:
        """
        Fetch a single day from XM.

        Returns
        -------
        (df, status) where status is ``'ok'``, ``'empty'``, or ``'error'``.
        """
        payload = {
            "MetricId": self.metric_id,
            "StartDate": day_str,
            "EndDate": day_str,
            "Entity": self.entity,
            "Filter": [],
        }

        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.session.post(self.api_url, json=payload, timeout=self.timeout)
                if response.status_code in (429, 503):
                    retry_after = _parse_retry_after(response.headers.get("Retry-After"))
                    wait = retry_after if retry_after is not None else self.initial_backoff * (2 ** (attempt - 1))
                    if attempt < self.max_retries:
                        logger.warning("HTTP %s for %s; retrying in %.1fs", response.status_code, day_str, wait)
                        time.sleep(wait)
                        continue
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError(f"Expected JSON object from XM API, got {type(data).__name__}")

                records = parse_hourly_items(data.get("Items", []))
                if records:
                    return pd.DataFrame(records), "ok"
                return None, "empty"

            except (requests.exceptions.RequestException, ValueError) as exc:
                if attempt >= self.max_retries:
                    logger.error("Failed %s after %d attempts: %s", day_str, self.max_retries, exc)
                    return None, "error"
                wait = self.initial_backoff * (2 ** (attempt - 1))
                logger.warning(
                    "Attempt %d/%d failed for %s (%s); retrying in %.1fs",
                    attempt,
                    self.max_retries,
                    day_str,
                    exc,
                    wait,
                )
                time.sleep(wait)

        return None, "error"

    def download_days(
        self,
        days: Iterable[str],
        on_checkpoint: Optional[Callable[[pd.DataFrame], None]] = None,
        checkpoint_every: int = 180,
    ) -> FetchResult:
        """Download an explicit sequence of ``YYYY-MM-DD`` days."""
        day_list = list(days)
        all_dfs: List[pd.DataFrame] = []
        succeeded_days: List[str] = []
        empty_days: List[str] = []
        failed_days: List[str] = []

        for idx, day_str in enumerate(day_list, 1):
            df_day, status = self.fetch_day(day_str)
            if status == "ok" and df_day is not None:
                all_dfs.append(df_day)
                succeeded_days.append(day_str)
            elif status == "empty":
                empty_days.append(day_str)
            else:
                failed_days.append(day_str)

            if on_checkpoint and all_dfs and checkpoint_every > 0 and idx % checkpoint_every == 0:
                on_checkpoint(_consolidate_frames(all_dfs))

            if self.request_delay > 0 and idx < len(day_list):
                time.sleep(self.request_delay)

        consolidated = _consolidate_frames(all_dfs)
        return FetchResult(
            dataframe=consolidated,
            succeeded_days=succeeded_days,
            empty_days=empty_days,
            failed_days=failed_days,
        )


def _parse_retry_after(header_value: Optional[str]) -> Optional[float]:
    if not header_value:
        return None
    try:
        seconds = float(header_value)
        return max(0.0, seconds)
    except ValueError:
        return None


def _consolidate_frames(frames: List[pd.DataFrame]) -> pd.DataFrame:
    if not frames:
        return pd.DataFrame(columns=["datetime", "demand_kwh"])
    df = pd.concat(frames, ignore_index=True)
    df["datetime"] = pd.to_datetime(df["datetime"])
    df["demand_kwh"] = df["demand_kwh"].astype("float64")
    df = df.drop_duplicates(subset="datetime", keep="last")
    return df.sort_values("datetime").reset_index(drop=True)
