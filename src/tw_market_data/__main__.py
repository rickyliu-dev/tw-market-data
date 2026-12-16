"""CLI entrypoint for tw-market-data (`python -m tw_market_data daily|backfill`)."""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

from .config import load_config
from .http_client import DomainThrottledClient
from .pipeline import DEFAULT_CATCHUP_DAYS, run_backfill, run_daily
from .storage import DataStore

logger = logging.getLogger(__name__)


def _parse_iso_date(value: str) -> date:
    return datetime.strptime(value.strip(), "%Y-%m-%d").date()


def _commit_and_push_month(data_dir: Path, month_start: date, month_end: date) -> None:
    """Commit and push completed calendar month inside the data branch worktree."""
    subprocess.run(["git", "add", "-A"], cwd=data_dir, check=True)
    status = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=data_dir,
        check=True,
        capture_output=True,
        text=True,
    )
    if not status.stdout.strip():
        logger.info("[git] %s..%s 無變更，略過 commit", month_start.isoformat(), month_end.isoformat())
        return
    msg = f"chore(data): backfill {month_start.isoformat()}..{month_end.isoformat()}"
    subprocess.run(["git", "commit", "-m", msg], cwd=data_dir, check=True)
    subprocess.run(["git", "push", "origin", "HEAD:data"], cwd=data_dir, check=True)
    logger.info("[git] 已 commit 並 push：%s", msg)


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
    p_daily.add_argument("--date", default="", help="Optional ISO date yyyy-MM-dd (default: latest settled Taipei day; today after 17:00)")
    p_daily.add_argument("--force", action="store_true", help="Overwrite existing files for target date")
    p_daily.add_argument(
        "--catchup-days",
        type=int,
        default=None,
        help=f"Re-check this many earlier days for missing close/futures (default: {DEFAULT_CATCHUP_DAYS} without --date, 0 with --date)",
    )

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
    p_backfill.add_argument(
        "--commit-per-month",
        action="store_true",
        help="Commit and push to data branch after each completed calendar month",
    )

    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    client = DomainThrottledClient(
        min_domain_interval=cfg.http.min_domain_interval_sec,
        batch_pause_every=cfg.http.batch_pause_every,
        batch_pause_sec=cfg.http.batch_pause_sec,
        timeout=cfg.http.timeout_sec,
        max_retries=cfg.http.max_retries,
        retry_backoffs=cfg.http.retry_backoffs_sec,
    )
    store = DataStore(args.data_dir)

    if args.command == "daily":
        target = _parse_iso_date(args.date) if args.date.strip() else None
        catchup = args.catchup_days
        if catchup is None:
            catchup = 0 if target else DEFAULT_CATCHUP_DAYS
        run_daily(client, store, cfg, target_date=target, force=args.force, catchup_days=catchup)
        return 0

    if args.command == "backfill":
        start_dt = _parse_iso_date(args.start)
        end_dt = _parse_iso_date(args.end)
        datasets = [d.strip() for d in args.datasets.split(",") if d.strip()]
        on_month = (
            (lambda m_start, m_end: _commit_and_push_month(args.data_dir, m_start, m_end))
            if args.commit_per_month
            else None
        )
        run_backfill(
            client,
            store,
            cfg,
            start_dt=start_dt,
            end_dt=end_dt,
            datasets=datasets,
            force=args.force,
            on_month_complete=on_month,
        )
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
