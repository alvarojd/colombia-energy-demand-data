#!/usr/bin/env python3
"""CLI entrypoint to initialize and incrementally maintain the Colombia SIN demand repository."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

REPO_DEFAULT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_DEFAULT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from xm_demand.client import XMClient  # noqa: E402
from xm_demand.pipeline import DEFAULT_REFRESH_DAYS, DEFAULT_START_DATE, update_repository  # noqa: E402
from xm_demand.validator import DEFAULT_MAX_KWH, DEFAULT_MIN_KWH  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Create and incrementally update Colombia SIN hourly electricity demand data (XM SINERGOX)."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=REPO_DEFAULT_ROOT,
        help="Target data repository root (default: %(default)s).",
    )
    parser.add_argument(
        "--start-date",
        default=DEFAULT_START_DATE,
        help="Initial backfill start date YYYY-MM-DD when no existing data exist (default: %(default)s).",
    )
    parser.add_argument(
        "--end-date",
        default=None,
        help="Inclusive end date YYYY-MM-DD (default: yesterday in America/Bogota).",
    )
    parser.add_argument(
        "--refresh-days",
        type=int,
        default=DEFAULT_REFRESH_DAYS,
        help="Number of trailing days to re-query on incremental updates for XM revisions (default: %(default)s).",
    )
    parser.add_argument(
        "--fill-gaps",
        action="store_true",
        help="Also re-query any historical dates with missing hours inside the existing range.",
    )
    parser.add_argument(
        "--seed-parquet",
        type=Path,
        default=None,
        help="Optional existing Parquet file to seed the repository when data/ is empty.",
    )
    parser.add_argument(
        "--min-kwh",
        type=float,
        default=float(os.environ.get("XM_MIN_KWH", DEFAULT_MIN_KWH)),
        help="Lower plausible demand threshold in kWh (env: XM_MIN_KWH, default: %(default)s).",
    )
    parser.add_argument(
        "--max-kwh",
        type=float,
        default=float(os.environ.get("XM_MAX_KWH", DEFAULT_MAX_KWH)),
        help="Upper plausible demand threshold in kWh (env: XM_MAX_KWH, default: %(default)s).",
    )
    parser.add_argument(
        "--strict-range",
        action="store_true",
        help="Exit with non-zero status if any observation falls outside [min_kwh, max_kwh].",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.3,
        help="Pause in seconds between daily API requests (default: %(default)s).",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Maximum HTTP retry attempts per day (default: %(default)s).",
    )
    parser.add_argument(
        "--checkpoint-every",
        type=int,
        default=180,
        help="Write a partial checkpoint every N days during long backfills (default: %(default)s).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute target query dates without calling the API or writing files.",
    )
    parser.add_argument(
        "--force-rewrite",
        action="store_true",
        help="Rewrite Parquet/CSV/metadata artifacts even if data values did not change.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the summary report as JSON.",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable verbose INFO logging.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    client = XMClient(max_retries=args.max_retries, request_delay=args.delay)
    try:
        summary = update_repository(
            repo_root=args.repo_root,
            start_date=args.start_date,
            end_date=args.end_date,
            refresh_days=args.refresh_days,
            fill_gaps=args.fill_gaps,
            seed_parquet=args.seed_parquet,
            min_kwh=args.min_kwh,
            max_kwh=args.max_kwh,
            dry_run=args.dry_run,
            force_rewrite=args.force_rewrite,
            client=client,
            checkpoint_every=args.checkpoint_every,
        )
    finally:
        client.close()

    if args.json:
        print(json.dumps(summary, indent=2, ensure_ascii=False))
    else:
        _print_human_summary(summary)

    if args.strict_range and not args.dry_run:
        n_out = summary["validation"].get("n_out_of_range", 0)
        if n_out > 0:
            logging.error("Strict range check failed: %d records out of range.", n_out)
            return 2

    return 0


def _print_human_summary(summary: dict) -> None:
    if summary.get("dry_run"):
        print(
            f"[DRY RUN] existing={summary['existing_records']:,} (source={summary['source_used']}), "
            f"target_days={summary['target_days_count']} "
            f"({summary['first_target_day']} -> {summary['last_target_day']})"
        )
        return

    val = summary["validation"]
    fetch = summary["fetch_summary"]
    print(
        f"Records: {summary['n_records']:,} | Range: {summary['start_date']} -> {summary['end_date']} | "
        f"Changed: {summary['changed']}"
    )
    print(
        f"Queried: {fetch['queried_days']} days (ok={fetch['succeeded_days']}, "
        f"trailing_unpublished={len(fetch['trailing_unpublished_days'])}, "
        f"mid_empty={len(fetch['mid_series_empty_days'])}, failed={len(fetch['failed_days'])})"
    )
    print(
        f"Validation: nulls={val['n_nulls']}, incomplete_days={val['n_incomplete_days']}, "
        f"out_of_range={val['n_out_of_range']}, missing_hours={val['n_missing_hours']}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
