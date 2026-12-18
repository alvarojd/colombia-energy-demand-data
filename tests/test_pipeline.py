"""Unit and integration tests for xm_demand ingestion, validation, and incremental pipeline."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

from xm_demand.client import XMClient, generate_date_windows, parse_hourly_items
from xm_demand.pipeline import compute_sha256, plan_target_days, update_repository
from xm_demand.validator import validate_demand_dataframe


def _make_day_items_format_a(day_str: str, base_val: float = 8_000_000.0) -> list[dict]:
    return [
        {
            "Date": day_str,
            "HourlyEntities": [
                {"Hour": h, "Value": base_val + h * 1000.0} for h in range(1, 25)
            ],
        }
    ]


def _make_day_items_format_b(day_str: str, base_val: float = 8_500_000.0) -> list[dict]:
    values = {f"Hour{h:02d}": str(base_val + h * 500.0) for h in range(1, 25)}
    values["code"] = "Sistema"
    return [{"Date": day_str, "HourlyEntities": [{"Id": "Sistema", "Values": values}]}]


def test_generate_date_windows() -> None:
    assert generate_date_windows("2025-12-30", "2026-01-01") == [
        ("2025-12-30", "2025-12-30"),
        ("2025-12-31", "2025-12-31"),
        ("2026-01-01", "2026-01-01"),
    ]
    assert generate_date_windows("2026-01-05", "2026-01-01") == []


def test_parse_hourly_items_supports_both_formats_and_filters_invalid() -> None:
    items_a = _make_day_items_format_a("2025-01-01")
    items_a[0]["HourlyEntities"].append({"Hour": 25, "Value": 9_000_000.0})
    items_a[0]["HourlyEntities"].append({"Hour": 1, "Value": float("nan")})
    recs_a = parse_hourly_items(items_a)
    assert len(recs_a) == 24
    assert recs_a[0]["datetime"] == pd.Timestamp("2025-01-01 00:00:00")
    assert recs_a[-1]["datetime"] == pd.Timestamp("2025-01-01 23:00:00")

    recs_b = parse_hourly_items(_make_day_items_format_b("2025-01-02"))
    assert len(recs_b) == 24
    assert recs_b[0]["demand_kwh"] == pytest.approx(8_500_500.0)
    assert recs_b[-1]["datetime"] == pd.Timestamp("2025-01-02 23:00:00")


def test_client_retries_on_json_error_and_429() -> None:
    resp_429 = MagicMock()
    resp_429.status_code = 429
    resp_429.headers = {"Retry-After": "0"}

    resp_bad_json = MagicMock()
    resp_bad_json.status_code = 200
    resp_bad_json.headers = {}
    resp_bad_json.raise_for_status.return_value = None
    resp_bad_json.json.side_effect = ValueError("invalid json")

    resp_ok = MagicMock()
    resp_ok.status_code = 200
    resp_ok.headers = {}
    resp_ok.raise_for_status.return_value = None
    resp_ok.json.return_value = {"Items": _make_day_items_format_b("2026-01-01")}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.headers = {}
    mock_session.post.side_effect = [resp_429, resp_bad_json, resp_ok]

    with patch("xm_demand.client.time.sleep", return_value=None):
        client = XMClient(max_retries=3, initial_backoff=0.1, request_delay=0.0, session=mock_session)
        df, status = client.fetch_day("2026-01-01")

    assert status == "ok"
    assert df is not None and len(df) == 24
    assert mock_session.post.call_count == 3


def test_validate_demand_dataframe_detects_gaps_and_duplicates() -> None:
    idx = pd.date_range("2026-01-01 00:00:00", periods=48, freq="h")
    df = pd.DataFrame({"datetime": idx, "demand_kwh": 8_000_000.0})
    # Drop 3 contiguous hours to create one gap block and one incomplete day
    df_gap = df.drop(index=[10, 11, 12]).reset_index(drop=True)

    report = validate_demand_dataframe(df_gap)
    assert report["is_structurally_valid"] is True
    assert report["n_missing_hours"] == 3
    assert report["n_incomplete_days"] == 1
    assert len(report["gap_blocks"]) == 1
    assert report["gap_blocks"][0]["hours"] == 3

    df_dup = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    dup_report = validate_demand_dataframe(df_dup)
    assert dup_report["is_structurally_valid"] is False
    assert dup_report["n_duplicates"] == 1


def test_incremental_update_revises_values_preserves_past_years_and_is_idempotent(tmp_path: Path) -> None:
    # Seed 2025-12-30 and 2025-12-31
    seed_df = pd.concat(
        [
            pd.DataFrame(parse_hourly_items(_make_day_items_format_a("2025-12-30", 8_000_000.0))),
            pd.DataFrame(parse_hourly_items(_make_day_items_format_a("2025-12-31", 8_100_000.0))),
        ],
        ignore_index=True,
    )
    seed_path = tmp_path / "seed.parquet"
    seed_df.to_parquet(seed_path, index=False)

    # First run: refresh 1 day (2025-12-31 revised), add 2026-01-01, 2026-01-02 empty (trailing)
    responses_run1 = {
        "2025-12-30": {"Items": _make_day_items_format_a("2025-12-30", 8_000_000.0)},
        "2025-12-31": {"Items": _make_day_items_format_a("2025-12-31", 8_200_000.0)},  # revised!
        "2026-01-01": {"Items": _make_day_items_format_b("2026-01-01", 8_300_000.0)},
        "2026-01-02": {"Items": []},
    }

    def fake_session(mapping: dict[str, dict]) -> MagicMock:
        sess = MagicMock(spec=requests.Session)
        sess.headers = {}

        def _post(_url, json, timeout):  # noqa: A002
            day = json["StartDate"]
            r = MagicMock()
            r.status_code = 200
            r.headers = {}
            r.raise_for_status.return_value = None
            r.json.return_value = mapping.get(day, {"Items": []})
            return r

        sess.post.side_effect = _post
        return sess

    repo = tmp_path / "repo"
    repo.mkdir()
    client1 = XMClient(request_delay=0.0, session=fake_session(responses_run1))
    res1 = update_repository(
        repo_root=repo,
        end_date="2026-01-02",
        refresh_days=1,
        seed_parquet=seed_path,
        client=client1,
    )

    assert res1["changed"] is True
    assert res1["n_records"] == 72  # 3 days * 24 hours
    assert res1["fetch_summary"]["trailing_unpublished_days"] == ["2026-01-02"]

    consolidated = pd.read_parquet(repo / "data" / "demand_hourly.parquet")
    revised_val = consolidated.loc[
        consolidated["datetime"] == pd.Timestamp("2025-12-31 00:00:00"), "demand_kwh"
    ].iloc[0]
    assert revised_val == pytest.approx(8_201_000.0)

    csv_df = pd.read_csv(repo / "data" / "demand_hourly.csv")
    assert len(csv_df) == 72
    assert (repo / "data" / "yearly" / "demand_2025.parquet").exists()
    assert (repo / "data" / "yearly" / "demand_2026.parquet").exists()

    # Checksums verify cleanly
    chk = subprocess.run(["sha256sum", "-c", "checksums.sha256"], cwd=repo, capture_output=True, text=True)
    assert chk.returncode == 0, chk.stdout + chk.stderr

    # Second run with identical data: idempotent (changed=False), 2025 sha unchanged
    hash_2025 = compute_sha256(repo / "data" / "yearly" / "demand_2025.parquet")
    client2 = XMClient(request_delay=0.0, session=fake_session(responses_run1))
    res2 = update_repository(
        repo_root=repo,
        end_date="2026-01-02",
        refresh_days=2,
        client=client2,
    )
    assert res2["changed"] is False
    assert compute_sha256(repo / "data" / "yearly" / "demand_2025.parquet") == hash_2025

    # Metadata valid JSON
    meta = json.loads((repo / "metadata.json").read_text(encoding="utf-8"))
    assert meta["n_records"] == 72
    assert meta["yearly_counts"] == {"2025": 48, "2026": 24}


def test_plan_target_days_with_fill_gaps() -> None:
    idx = pd.date_range("2026-01-01 00:00:00", "2026-01-05 23:00:00", freq="h")
    df = pd.DataFrame({"datetime": idx, "demand_kwh": 8_000_000.0})
    # Remove all of 2026-01-02
    df = df[df["datetime"].dt.date != pd.Timestamp("2026-01-02").date()].reset_index(drop=True)

    days = plan_target_days(df, end_date="2026-01-06", refresh_days=1, fill_gaps=True)
    assert "2026-01-02" in days
    assert "2026-01-04" in days
    assert "2026-01-05" in days
    assert "2026-01-06" in days


def test_cli_reads_threshold_env_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util

    script_path = Path(__file__).resolve().parents[1] / "scripts" / "update_demand.py"
    spec = importlib.util.spec_from_file_location("update_demand", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    monkeypatch.setenv("XM_MIN_KWH", "3500000")
    monkeypatch.setenv("XM_MAX_KWH", "16000000")
    args = mod.build_parser().parse_args(["--dry-run"])
    assert args.min_kwh == pytest.approx(3_500_000.0)
    assert args.max_kwh == pytest.approx(16_000_000.0)

