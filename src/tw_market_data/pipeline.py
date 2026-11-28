"""End-to-end daily and backfill pipeline orchestration."""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Iterable, List, Optional, Tuple

from vendor.twsemcpserver.date_helper import slash_date, taipei_today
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


def _iter_date_chunks(start: date, end: date, max_span_days: int) -> Iterable[Tuple[date, date]]:
    cur = start
    while cur <= end:
        chunk_end = min(cur + timedelta(days=max_span_days - 1), end)
        yield cur, chunk_end
        cur = chunk_end + timedelta(days=1)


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
    if isinstance(twse_resp, dict) and twse_resp.get("stat") != "OK":
        logger.info("[close] %s 非交易日（TWSE stat=%r），不產生檔案", iso, twse_resp.get("stat"))
        return False, False

    tpex_resp = client.fetch_json(
        TPEX_DAILY_QUOTES_URL,
        params={"date": slash_date(ymd), "type": TPEX_STOCKS_AND_ETFS, "response": "json"},
    )

    prev_close_map = store.load_previous_close_map(iso)
    normalized = normalize_close(target_date, twse_resp, tpex_resp, prev_close_map, cfg.close)
    if normalized is None:
        logger.info("[close] %s 非交易日，跳過", iso)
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
    """Fetch TAIFEX futDataDown for [start_dt, end_dt] in <=31-day chunks and write per-day JSON."""
    any_changed = False
    for chunk_start, chunk_end in _iter_date_chunks(start_dt, end_dt, cfg.futures.max_span_days):
        if not force and chunk_start == chunk_end and store.futures_path(chunk_start.isoformat()).exists():
            logger.info("[futures] %s 已存在，跳過", chunk_start.isoformat())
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
            stop_domain_on_html=expect_trading_day,
        )
        per_day = normalize_futures_csv(body, cfg.futures, require_contracts=True)
        if expect_trading_day and not per_day:
            raise ValidationError(
                f"期貨行情 ({chunk_start.isoformat()}) 尚無「一般」交易時段資料（可能尚未公布或非完整交易日）"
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
) -> bool:
    """Run daily update for close, futures, margin, exright (+ upcoming).

    Already-complete datasets are skipped (unless force=True). Any dataset error fails the run
    after attempting independent datasets so GitHub Actions notifies on failure.
    """
    day = target_date or taipei_today()
    iso = day.isoformat()
    logger.info("=== Daily pipeline start: target=%s, force=%s ===", iso, force)

    any_changed = store.ensure_nojekyll()
    errors: List[str] = []
    is_trading_day = True

    # 1. Close (listed + OTC)
    try:
        is_trading_day, changed = fetch_and_save_close(client, store, cfg, day, force=force)
        any_changed = any_changed or changed
    except Exception as exc:
        logger.exception("[close] 失敗: %s", exc)
        errors.append(f"close: {exc}")

    # If TWSE explicitly confirmed this is a non-trading day, stop cleanly without error.
    if not is_trading_day and not errors:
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
) -> bool:
    """Run backfill over [start_dt, end_dt] for selected datasets (close / exright / futures)."""
    if start_dt > end_dt:
        raise ValueError(f"起始日期 {start_dt} 不可晚於結束日期 {end_dt}")

    selected = {d.strip().lower() for d in datasets if d.strip()}
    logger.info("=== Backfill start: %s ~ %s, datasets=%s, force=%s ===", start_dt, end_dt, sorted(selected), force)

    any_changed = store.ensure_nojekyll()
    errors: List[str] = []
    exright_synced: Optional[str] = None

    if "close" in selected:
        for d in _iter_dates(start_dt, end_dt):
            if d.weekday() >= 5:
                continue  # Weekends are never trading days in Taiwan
            try:
                _is_td, changed = fetch_and_save_close(client, store, cfg, d, force=force)
                any_changed = any_changed or changed
            except Exception as exc:
                logger.exception("[backfill/close] %s 失敗: %s", d.isoformat(), exc)
                errors.append(f"close({d.isoformat()}): {exc}")
                break  # Preserve strict chronological order for carry-forward close rule

    if "exright" in selected:
        today = taipei_today()
        for year in range(start_dt.year, end_dt.year + 1):
            try:
                if fetch_and_save_exright_year(client, store, year, today=today):
                    any_changed = True
            except Exception as exc:
                logger.exception("[backfill/exright] %d 失敗: %s", year, exc)
                errors.append(f"exright({year}): {exc}")
        if end_dt.year == today.year:
            try:
                if fetch_and_save_exright_upcoming(client, store, today=today):
                    any_changed = True
            except Exception as exc:
                logger.exception("[backfill/exright/upcoming] 失敗: %s", exc)
                errors.append(f"exright(upcoming): {exc}")
        if not any(e.startswith("exright(") for e in errors):
            close_dates = store.list_close_dates()
            capped = min(end_dt, today).isoformat()
            exright_synced = close_dates[-1] if (close_dates and close_dates[-1] <= capped) else capped

    if "futures" in selected:
        try:
            if fetch_and_save_futures_range(
                client, store, cfg, start_dt, end_dt, force=force, expect_trading_day=False
            ):
                any_changed = True
        except Exception as exc:
            logger.exception("[backfill/futures] 失敗: %s", exc)
            errors.append(f"futures: {exc}")

    if store.rebuild_trading_days() > 0:
        any_changed = True
    if store.update_meta(exright_synced_date=exright_synced, any_file_changed=any_changed):
        any_changed = True

    if errors:
        raise RuntimeError("Backfill pipeline 有資料集失敗：" + "; ".join(errors))

    logger.info("=== Backfill completed (changed=%s) ===", any_changed)
    return any_changed
