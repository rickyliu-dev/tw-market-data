"""CLI entrypoint for tw-market-data (`python -m tw_market_data daily|backfill`)."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime
from pathlib import Path

from .config import load_config
from .http_client import DomainThrottledClient
from .pipeline import run_backfill, run_daily
from .storage import DataStore


def _parse_iso_date(value: str) -> date:
    return datetime.strptime(value.strip(), "%Y-%m-%d").date()


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    parser = argparse.ArgumentParser(prog="tw_market_data")
    parser.add_argument("--config", type=Path, default=None, help="Path to config.json")
    sub = parser.add_subparsers(dest="command", required=True)

    p_daily = sub.add_parser("daily", help="Run daily market data update")
    p_daily.add_argument("--data-dir", type=Path, required=True, help="Path to checked-out data branch worktree")
    p_daily.add_argument("--date", default="", help="Optional ISO date yyyy-MM-dd (default: Taipei today)")
    p_daily.add_argument("--force", action="store_true", help="Overwrite existing files for target date")

    p_backfill = sub.add_parser("backfill", help="Backfill historical datasets")
    p_backfill.add_argument("--data-dir", type=Path, required=True, help="Path to checked-out data branch worktree")
    p_backfill.add_argument("--start", required=True, help="Start ISO date yyyy-MM-dd")
    p_backfill.add_argument("--end", required=True, help="End ISO date yyyy-MM-dd")
    p_backfill.add_argument(
        "--datasets",
        default="close,exright,futures",
        help="Comma-separated subset of close,exright,futures",
    )
    p_backfill.add_argument("--force", action="store_true", help="Overwrite existing files")

    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    client = DomainThrottledClient(
        min_domain_interval=cfg.http.min_domain_interval_sec,
        timeout=cfg.http.timeout_sec,
        max_retries=cfg.http.max_retries,
        retry_backoffs=cfg.http.retry_backoffs_sec,
    )
    store = DataStore(args.data_dir)

    if args.command == "daily":
        target = _parse_iso_date(args.date) if args.date.strip() else None
        run_daily(client, store, cfg, target_date=target, force=args.force)
        return 0

    if args.command == "backfill":
        start_dt = _parse_iso_date(args.start)
        end_dt = _parse_iso_date(args.end)
        datasets = [d.strip() for d in args.datasets.split(",") if d.strip()]
        run_backfill(client, store, cfg, start_dt=start_dt, end_dt=end_dt, datasets=datasets, force=args.force)
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
