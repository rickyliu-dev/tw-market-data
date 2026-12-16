"""End-to-end daily and backfill pipeline orchestration."""

from __future__ import annotations

import calendar
import logging
from datetime import date, datetime, time, timedelta
from typing import Callable, Iterable, List, Optional, Tuple

from vendor.twsemcpserver.date_helper import slash_date, taipei_now, taipei_today
from vendor.twsemcpserver.endpoints import (
    MI_INDEX_URL,
    TAIFEX_ALL_CONTRACTS,
    TAIFEX_FUT_DATA_DOWN_URL,
    TAIFEX_INDEX_MARGIN_URL,
    TPEX_DAILY_QUOTES_URL,
    TPEX_EX_DAILY_Q_URL,
    TPEX_STOCKS_AND_ETFS,
    TWT48U_ALL_URL,
    TWT49U_URL,
)
from vendor.twsemcpserver.taifex_csv import TAIFEX_FORM_HEADERS, TAIFEX_HEADERS, download_form

from .config import PipelineConfig
from .http_client import CsvDegradationError, DomainThrottledClient
from .normalizers import (
    ValidationError,
    merge_exright,
    normalize_close,
    normalize_exright_tpex,
    normalize_exright_twse,
    normalize_exright_upcoming,
    normalize_futures_csv,
    normalize_margin,
)
from .storage import DataStore, read_json_if_exists, write_json_if_changed

logger = logging.getLogger(__name__)


def _iter_dates(start: date, end: date) -> Iterable[date]:
    cur = start
    while cur <= end:
        yield cur
        cur += timedelta(days=1)


# After-close data (TWSE/TPEx close, TAIFEX futures) is reliably published by this Taipei time.
DAILY_PUBLISH_CUTOFF = time(17, 0)
# How many calendar days before the target a scheduled daily run re-checks for missing data.
DEFAULT_CATCHUP_DAYS = 10


def latest_settled_day(now: Optional[datetime] = None) -> date:
    """Newest Taipei date whose after-close data should already be published.

    GitHub scheduled runs can start hours late or early. Before the cutoff, "today" has no
    close data yet and would be mistaken for a non-trading day, so use yesterday instead.
    """
    now = now or taipei_now()
    today = now.date()
    return today if now.time() >= DAILY_PUBLISH_CUTOFF else today - timedelta(days=1)


def catch_up_missing_days(
    client: DomainThrottledClient,
    store: DataStore,
    cfg: PipelineConfig,
    end_day: date,
    lookback_days: int,
) -> Tuple[bool, List[str]]:
    """Fill close + futures for days in [end_day - lookback_days, end_day) that have no files yet.

    Returns (any_changed, errors). Days that the exchanges report as non-trading are skipped.
    """
    any_changed = False
    errors: List[str] = []
    if lookback_days <= 0:
        return any_changed, errors
    start = end_day - timedelta(days=lookback_days)
    for day in _iter_dates(start, end_day - timedelta(days=1)):
        iso = day.isoformat()
        if store.close_path(iso).exists() and store.futures_path(iso).exists():
            continue
        try:
            is_trading_day, changed = fetch_and_save_close(client, store, cfg, day)
            any_changed = any_changed or changed
            if not is_trading_day:
                continue
            logger.info("[catch-up] %s 補抓缺漏的資料", iso)
            if fetch_and_save_futures_range(client, store, cfg, day, day, expect_trading_day=True):
                any_changed = True
        except Exception as exc:
            logger.exception("[catch-up] %s 失敗: %s", iso, exc)
            errors.append(f"catch-up {iso}: {exc}")
    return any_changed, errors


def iter_calendar_month_chunks(start: date, end: date) -> Iterable[Tuple[date, date]]:
    """Split [start, end] into calendar-month chunks (1st..last day, clipped to start/end)."""
    cur = start
    while cur <= end:
        last_day = calendar.monthrange(cur.year, cur.month)[1]
        chunk_end = min(date(cur.year, cur.month, last_day), end)
        yield cur, chunk_end
        cur = chunk_end + timedelta(days=1)


def validate_futures_trading_days_consistency(
    store: DataStore,
    start_dt: date,
    end_dt: date,
) -> None:
    """Verify that futures file dates in [start_dt, end_dt] exactly equal trading-days."""
    start_iso = start_dt.isoformat()
    end_iso = end_dt.isoformat()
    trading_days = {
        d for d in store.list_trading_days(start_dt.year, end_dt.year)
        if start_iso <= d <= end_iso
    }
    futures_days = {
        d for d in store.list_futures_dates()
        if start_iso <= d <= end_iso
    }
    if futures_days != trading_days:
        missing = sorted(trading_days - futures_days)
        extra = sorted(futures_days - trading_days)
        details: List[str] = []
        if missing:
            details.append(f"futures 缺少 {len(missing)} 天：{missing}")
        if extra:
            details.append(f"futures 多出 {len(extra)} 天：{extra}")
        raise ValidationError(
            f"futures 與 trading-days 交易日不一致 ({start_iso} ~ {end_iso})："
            f"trading-days={len(trading_days)} 天，futures={len(futures_days)} 天；"
            + "；".join(details)
        )


def fetch_and_save_close(
    client: DomainThrottledClient,
    store: DataStore,
    cfg: PipelineConfig,
    target_date: date,
    *,
    force: bool = False,
) -> Tuple[bool, bool]:
    """Fetch and save /v1/close/{yyyy}/{yyyy-MM-dd}.json.

    Returns (is_trading_day, file_changed).
    """
    iso = target_date.isoformat()
    close_path = store.close_path(iso)
    if close_path.exists() and not force:
        logger.info("[close] %s 已存在，跳過", iso)
        return True, False

    ymd = target_date.strftime("%Y%m%d")
    twse_resp = client.fetch_json(
        MI_INDEX_URL,
        params={"response": "json", "type": "ALLBUT0999", "date": ymd},
    )
    tpex_resp = client.fetch_json(
        TPEX_DAILY_QUOTES_URL,
        params={"date": slash_date(ymd), "type": TPEX_STOCKS_AND_ETFS, "response": "json"},
    )

    prev_close_map = store.load_previous_close_map(iso)
    normalized = normalize_close(target_date, twse_resp, tpex_resp, prev_close_map, cfg.close)
    if normalized is None:
        logger.info("[close] %s 非交易日（上市與上櫃皆無資料），不產生檔案", iso)
        return False, False

    close_doc, symbols_map, _warnings = normalized
    changed = write_json_if_changed(close_path, close_doc)
    logger.info(
        "[close] %s 完成：%d 檔（%s）",
        iso,
        len(close_doc["q"]),
        "已寫入" if changed else "內容未變",
    )

    # Update /v1/symbols.json only if this date is the newest trading day on record.
    all_dates = store.list_close_dates()
    if all_dates and iso >= all_dates[-1]:
        if write_json_if_changed(store.symbols_path(), symbols_map):
            changed = True
            logger.info("[symbols] 已更新最新代號表（%d 檔，日期 %s）", len(symbols_map), iso)

    return True, changed


def fetch_and_save_exright_year(
    client: DomainThrottledClient,
    store: DataStore,
    year: int,
    *,
    today: Optional[date] = None,
) -> bool:
    """Fetch full-year listed + OTC exright results for `year` and write /v1/exright/{year}.json."""
    now_day = today or taipei_today()
    start_dt = date(year, 1, 1)
    end_dt = min(date(year, 12, 31), now_day)
    if start_dt > end_dt:
        logger.info("[exright] %d 尚未開始，跳過", year)
        return False

    start_ymd, end_ymd = start_dt.strftime("%Y%m%d"), end_dt.strftime("%Y%m%d")
    twse_resp = client.fetch_json(
        TWT49U_URL,
        params={"startDate": start_ymd, "endDate": end_ymd, "response": "json"},
    )
    tpex_resp = client.fetch_json(
        TPEX_EX_DAILY_Q_URL,
        params={"startDate": slash_date(start_ymd), "endDate": slash_date(end_ymd), "response": "json"},
    )

    twse_items = normalize_exright_twse(twse_resp)
    tpex_items = normalize_exright_tpex(tpex_resp)
    merged = merge_exright(twse_items, tpex_items)
    changed = write_json_if_changed(store.exright_path(year), merged)
    logger.info(
        "[exright] %d 完成：上市 %d 筆 + 上櫃 %d 筆 = %d 筆（%s）",
        year,
        len(twse_items),
        len(tpex_items),
        len(merged),
        "已寫入" if changed else "內容未變",
    )
    return changed


def fetch_and_save_exright_upcoming(
    client: DomainThrottledClient,
    store: DataStore,
    *,
    today: Optional[date] = None,
) -> bool:
    """Fetch upcoming exright schedule (TWSE TWT48U_ALL + TPEx default exDailyQ) into /v1/exright/upcoming.json."""
    now_day = today or taipei_today()
    twse_resp = client.fetch_json(TWT48U_ALL_URL)
    tpex_resp = client.fetch_json(TPEX_EX_DAILY_Q_URL, params={"response": "json"})
    upcoming = normalize_exright_upcoming(twse_resp, tpex_resp, now_day)
    changed = write_json_if_changed(store.exright_upcoming_path(), upcoming)
    logger.info("[exright/upcoming] 完成：%d 筆（%s）", len(upcoming), "已寫入" if changed else "內容未變")
    return changed


def fetch_and_save_futures_range(
    client: DomainThrottledClient,
    store: DataStore,
    cfg: PipelineConfig,
    start_dt: date,
    end_dt: date,
    *,
    force: bool = False,
    expect_trading_day: bool = False,
) -> bool:
    """Fetch TAIFEX futDataDown for [start_dt, end_dt] in calendar-month chunks and write per-day JSON."""
    any_changed = False
    for chunk_start, chunk_end in iter_calendar_month_chunks(start_dt, end_dt):
        chunk_start_iso = chunk_start.isoformat()
        chunk_end_iso = chunk_end.isoformat()
        if not force:
            if chunk_start == chunk_end and store.futures_path(chunk_start_iso).exists():
                logger.info("[futures] %s 已存在，跳過", chunk_start_iso)
                continue
            expected_days = [
                d for d in store.list_trading_days(chunk_start.year, chunk_end.year)
                if chunk_start_iso <= d <= chunk_end_iso
            ]
            if expected_days and all(store.futures_path(d).exists() for d in expected_days):
                logger.info(
                    "[futures] %s ~ %s 已有完整 %d 天資料，跳過",
                    chunk_start_iso,
                    chunk_end_iso,
                    len(expected_days),
                )
                continue

        body = client.fetch_bytes(
            TAIFEX_FUT_DATA_DOWN_URL,
            method="POST",
            data=download_form(
                chunk_start,
                chunk_end,
                down_type="1",
                commodity_id=TAIFEX_ALL_CONTRACTS,
                commodity_id2="",
            ),
            headers=TAIFEX_FORM_HEADERS,
            stop_domain_on_html=False,
        )
        per_day = normalize_futures_csv(body, cfg.futures, require_contracts=True)
        if expect_trading_day and not per_day:
            raise ValidationError(
                f"期貨行情 ({chunk_start_iso}) 尚無「一般」交易時段資料（可能尚未公布或非完整交易日）"
            )

        for iso_day, doc in sorted(per_day.items()):
            path = store.futures_path(iso_day)
            if path.exists() and not force:
                continue
            if write_json_if_changed(path, doc):
                any_changed = True
                logger.info("[futures] %s 已寫入（契約：%s）", iso_day, [k for k in doc if k != "date"])
    return any_changed


def fetch_and_save_margin(
    client: DomainThrottledClient,
    store: DataStore,
    cfg: PipelineConfig,
    *,
    target_date: Optional[date] = None,
    force: bool = False,
) -> bool:
    """Fetch TAIFEX index futures margin; retry once on CSV degradation, skip preserving old latest if still CSV."""
    if (
        target_date is not None
        and not force
        and store.margin_latest_path().exists()
        and store.margin_history_path(target_date.isoformat()).exists()
    ):
        logger.info("[margin] %s 已存在，跳過", target_date.isoformat())
        return False

    try:
        resp = client.fetch_json(
            TAIFEX_INDEX_MARGIN_URL,
            headers=TAIFEX_HEADERS,
            retry_once_on_csv=True,
        )
    except CsvDegradationError as exc:
        logger.warning("[margin] TAIFEX OpenAPI 退化成 CSV（重試後仍失敗），跳過並保留舊的 latest.json：%s", exc)
        return False

    doc = normalize_margin(resp, cfg.margin)
    iso = doc["date"]
    changed = False
    if write_json_if_changed(store.margin_latest_path(), doc):
        changed = True
    if write_json_if_changed(store.margin_history_path(iso), doc):
        changed = True
    logger.info("[margin] %s 完成（%s）", iso, "已寫入" if changed else "內容未變")
    return changed


def run_daily(
    client: DomainThrottledClient,
    store: DataStore,
    cfg: PipelineConfig,
    *,
    target_date: Optional[date] = None,
    force: bool = False,
    catchup_days: int = 0,
) -> bool:
    """Run daily update for close, futures, margin, exright (+ upcoming).

    Without target_date, the target is the latest settled day (see latest_settled_day).
    With catchup_days > 0, missing close/futures for earlier days in that window are filled first.
    Already-complete datasets are skipped (unless force=True). Any dataset error fails the run
    after attempting independent datasets so GitHub Actions notifies on failure.
    """
    day = target_date or latest_settled_day()
    iso = day.isoformat()
    logger.info("=== Daily pipeline start: target=%s, force=%s, catchup_days=%d ===", iso, force, catchup_days)

    any_changed = store.ensure_nojekyll()
    errors: List[str] = []
    is_trading_day = True

    # 0. Catch up days missed by earlier runs (e.g. a run that started before close data was out)
    catchup_changed, catchup_errors = catch_up_missing_days(client, store, cfg, day, catchup_days)
    any_changed = any_changed or catchup_changed
    errors.extend(catchup_errors)

    # 1. Close (listed + OTC)
    try:
        is_trading_day, changed = fetch_and_save_close(client, store, cfg, day, force=force)
        any_changed = any_changed or changed
    except Exception as exc:
        logger.exception("[close] 失敗: %s", exc)
        errors.append(f"close: {exc}")

    # If TWSE explicitly confirmed this is a non-trading day, stop without fetching the rest.
    if not is_trading_day and not any(e.startswith("close:") for e in errors):
        if store.rebuild_trading_days() > 0:
            any_changed = True
        if store.update_meta(exright_synced_date=None, any_file_changed=any_changed):
            any_changed = True
        if errors:
            raise RuntimeError("Daily pipeline 有資料集失敗：" + "; ".join(errors))
        logger.info("=== %s 為非交易日，跳過 futures / margin / exright，正常結束 ===", iso)
        return any_changed

    # 2. Margin (before futDataDown so a missing regular-session HTML on futDataDown doesn't block margin)
    try:
        if fetch_and_save_margin(client, store, cfg, target_date=day, force=force):
            any_changed = True
    except Exception as exc:
        logger.exception("[margin] 失敗: %s", exc)
        errors.append(f"margin: {exc}")

    # 3. Futures
    try:
        if fetch_and_save_futures_range(
            client, store, cfg, day, day, force=force, expect_trading_day=is_trading_day
        ):
            any_changed = True
    except Exception as exc:
        logger.exception("[futures] 失敗: %s", exc)
        errors.append(f"futures: {exc}")

    # 4. Exright (current year + upcoming)
    exright_synced: Optional[str] = None
    existing_meta = read_json_if_exists(store.meta_path())
    prev_exright = (existing_meta.get("datasets") or {}).get("exright") if isinstance(existing_meta, dict) else None
    if (
        not force
        and isinstance(prev_exright, str)
        and prev_exright >= iso
        and store.exright_path(day.year).exists()
        and store.exright_upcoming_path().exists()
    ):
        logger.info("[exright] 已更新至 %s（>= %s），跳過", prev_exright, iso)
    else:
        try:
            c1 = fetch_and_save_exright_year(client, store, day.year, today=day)
            c2 = fetch_and_save_exright_upcoming(client, store, today=day)
            if c1 or c2:
                any_changed = True
            exright_synced = iso
        except Exception as exc:
            logger.exception("[exright] 失敗: %s", exc)
            errors.append(f"exright: {exc}")

    if store.rebuild_trading_days() > 0:
        any_changed = True

    if is_trading_day and not any(e.startswith(("close:", "futures:")) for e in errors):
        try:
            validate_futures_trading_days_consistency(store, day, day)
        except Exception as exc:
            logger.exception("[consistency] 失敗: %s", exc)
            errors.append(f"consistency: {exc}")

    if store.update_meta(exright_synced_date=exright_synced, any_file_changed=any_changed):
        any_changed = True

    if errors:
        raise RuntimeError("Daily pipeline 有資料集失敗：" + "; ".join(errors))

    logger.info("=== Daily pipeline completed (changed=%s) ===", any_changed)
    return any_changed


def run_backfill(
    client: DomainThrottledClient,
    store: DataStore,
    cfg: PipelineConfig,
    *,
    start_dt: date,
    end_dt: date,
    datasets: Iterable[str],
    force: bool = False,
    on_month_complete: Optional[Callable[[date, date], None]] = None,
) -> bool:
    """Run backfill over [start_dt, end_dt] calendar month by calendar month.

    After each calendar month finishes (close + futures + consistency check), updates
    trading-days/meta and invokes `on_month_complete(m_start, m_end)` if provided so
    each completed month can be committed & pushed independently.
    """
    if start_dt > end_dt:
        raise ValueError(f"起始日期 {start_dt} 不可晚於結束日期 {end_dt}")

    selected = {d.strip().lower() for d in datasets if d.strip()}
    logger.info("=== Backfill start: %s ~ %s, datasets=%s, force=%s ===", start_dt, end_dt, sorted(selected), force)

    any_changed = store.ensure_nojekyll()
    errors: List[str] = []
    exright_synced: Optional[str] = None

    try:
        if "close" in selected or "futures" in selected:
            for m_start, m_end in iter_calendar_month_chunks(start_dt, end_dt):
                month_changed = False
                month_failed = False
                logger.info("--- Backfill month: %s ~ %s ---", m_start.isoformat(), m_end.isoformat())

                if "close" in selected:
                    for d in _iter_dates(m_start, m_end):
                        if d.weekday() >= 5:
                            continue  # Weekends are never trading days in Taiwan
                        try:
                            _is_td, changed = fetch_and_save_close(client, store, cfg, d, force=force)
                            month_changed = month_changed or changed
                        except Exception as exc:
                            logger.exception("[backfill/close] %s 失敗: %s", d.isoformat(), exc)
                            errors.append(f"close({d.isoformat()}): {exc}")
                            month_failed = True
                            break  # Preserve strict chronological order for carry-forward close rule
                    if not month_failed and store.rebuild_trading_days() > 0:
                        month_changed = True

                if month_failed:
                    break

                if "futures" in selected:
                    try:
                        if fetch_and_save_futures_range(
                            client, store, cfg, m_start, m_end, force=force, expect_trading_day=False
                        ):
                            month_changed = True
                        validate_futures_trading_days_consistency(store, m_start, m_end)
                    except Exception as exc:
                        logger.exception(
                            "[backfill/futures] %s ~ %s 失敗: %s",
                            m_start.isoformat(),
                            m_end.isoformat(),
                            exc,
                        )
                        errors.append(f"futures({m_start.isoformat()}..{m_end.isoformat()}): {exc}")
                        month_failed = True
                        break

                if month_changed:
                    any_changed = True
                if store.update_meta(any_file_changed=month_changed):
                    any_changed = True
                if on_month_complete is not None:
                    on_month_complete(m_start, m_end)

        if not errors and "futures" in selected:
            try:
                validate_futures_trading_days_consistency(store, start_dt, end_dt)
            except Exception as exc:
                logger.exception("[backfill/consistency] %s ~ %s 失敗: %s", start_dt, end_dt, exc)
                errors.append(f"consistency({start_dt}..{end_dt}): {exc}")

        post_months_changed = False
        if not errors and "exright" in selected:
            today = taipei_today()
            for year in range(start_dt.year, end_dt.year + 1):
                try:
                    if fetch_and_save_exright_year(client, store, year, today=today):
                        post_months_changed = True
                        any_changed = True
                except Exception as exc:
                    logger.exception("[backfill/exright] %d 失敗: %s", year, exc)
                    errors.append(f"exright({year}): {exc}")
            if end_dt.year == today.year:
                try:
                    if fetch_and_save_exright_upcoming(client, store, today=today):
                        post_months_changed = True
                        any_changed = True
                except Exception as exc:
                    logger.exception("[backfill/exright/upcoming] 失敗: %s", exc)
                    errors.append(f"exright(upcoming): {exc}")
            if not any(e.startswith("exright(") for e in errors):
                close_dates = store.list_close_dates()
                capped = min(end_dt, today).isoformat()
                exright_synced = close_dates[-1] if (close_dates and close_dates[-1] <= capped) else capped

        if not errors:
            if store.rebuild_trading_days() > 0:
                post_months_changed = True
                any_changed = True
            if store.update_meta(exright_synced_date=exright_synced, any_file_changed=post_months_changed):
                any_changed = True
    finally:
        logger.info("[http] 本次各網域請求次數：%s", dict(sorted(client.request_counts.items())))

    if errors:
        raise RuntimeError("Backfill pipeline 有資料集失敗：" + "; ".join(errors))

    logger.info("=== Backfill completed (changed=%s) ===", any_changed)
    return any_changed
