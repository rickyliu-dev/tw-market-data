"""Pure normalization and validation functions converting raw upstream payloads to schema v1."""

from __future__ import annotations

import logging
import re
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

from vendor.twsemcpserver.columns import UpstreamFormatError, column_index
from vendor.twsemcpserver.date_helper import parse_roc_date
from vendor.twsemcpserver.endpoints import (
    MI_INDEX_QUOTE_FIELDS,
    MI_INDEX_QUOTE_TABLE_MARK,
    TAIFEX_FUTURES_FIELDS,
    TAIFEX_REGULAR_SESSION,
    TPEX_DAILY_QUOTE_FIELDS,
    TPEX_EX_DAILY_Q_FIELDS,
    TWT49U_FIELDS,
    strip_tags,
)
from vendor.twsemcpserver.parse import float_or_none, int_or_none
from vendor.twsemcpserver.taifex_csv import decode_and_parse_csv

from .config import CloseConfig, FuturesConfig, MarginConfig
from .http_client import UpstreamResponseError

logger = logging.getLogger(__name__)

CLOSE_FIELDS = ["o", "h", "l", "c", "ch", "v", "s"]
_MONTH_RE = re.compile(r"^\d{6}$")
_TPEX_NULL_CHANGES = frozenset({"", "---", "--", "除權", "除息", "除權息"})
_EXRIGHT_TWSE_KIND = {"息": "cash", "權": "stock", "權息": "both"}
_EXRIGHT_TPEX_KIND = {"除息": "cash", "除權": "stock", "除權息": "both"}
_EXRIGHT_UPCOMING_KIND = {
    "息": "cash",
    "除息": "cash",
    "權": "stock",
    "除權": "stock",
    "權息": "both",
    "除權息": "both",
}


class ValidationError(ValueError):
    """Raised when normalized data fails quality checks and must not be published."""


def _parse_signed_tpex_change(raw: Any) -> Optional[float]:
    text = str(raw).strip()
    if text in _TPEX_NULL_CHANGES:
        return None
    # Older TPEx data has a space between sign and digits, e.g. "- 0.19" or "+ 5.00"
    compact = "".join(text.split())
    return float_or_none(compact)


def _apply_no_trade_rule(
    code: str,
    o: Optional[float],
    h: Optional[float],
    l: Optional[float],
    c: Optional[float],
    ch: Optional[float],
    v: Optional[int],
    prev_close_map: Dict[str, Optional[float]],
) -> List[Any]:
    """Apply schema v1 rule for traded (s=0) vs untraded (s=1, carry forward previous c)."""
    if c is None:
        return [None, None, None, prev_close_map.get(code), 0, 0, 1]
    vol = 0 if v is None else v
    return [o, h, l, c, ch, vol, 0]


def normalize_close(
    target_date: date,
    twse_resp: Any,
    tpex_resp: Any,
    prev_close_map: Dict[str, Optional[float]],
    close_cfg: CloseConfig,
) -> Optional[Tuple[Dict[str, Any], Dict[str, Dict[str, str]], List[str]]]:
    """Normalize TWSE MI_INDEX + TPEx afterTrading/otc into schema v1 close & symbols dicts.

    Returns None only when BOTH TWSE and TPEx indicate a non-trading day (no data).
    Raises ValidationError when only one market has data or on count/date anomalies.
    """
    if not isinstance(twse_resp, dict):
        raise UpstreamFormatError(f"MI_INDEX 回應不是 JSON 物件：{type(twse_resp).__name__}")
    if not isinstance(tpex_resp, dict):
        raise UpstreamFormatError(f"TPEx afterTrading/otc 回應不是 JSON 物件：{type(tpex_resp).__name__}")

    expected_ymd = target_date.strftime("%Y%m%d")

    twse_ok = twse_resp.get("stat") == "OK"
    twse_table = (
        next(
            (t for t in (twse_resp.get("tables") or []) if MI_INDEX_QUOTE_TABLE_MARK in (t.get("title") or "")),
            None,
        )
        if twse_ok
        else None
    )
    if twse_ok and (not twse_table or not twse_table.get("data")):
        raise ValidationError(f"上市 MI_INDEX ({expected_ymd}) 找不到「{MI_INDEX_QUOTE_TABLE_MARK}」資料表或資料為空")
    twse_rows = twse_table["data"] if twse_ok and twse_table else []
    twse_has_data = bool(twse_ok and twse_rows)

    tpex_stat = str(tpex_resp.get("stat") or "").strip().lower()
    tpex_tables = tpex_resp.get("tables")
    tpex_table = (
        tpex_tables[0]
        if isinstance(tpex_tables, list) and tpex_tables and isinstance(tpex_tables[0], dict)
        else None
    )
    tpex_rows = (tpex_table.get("data") or []) if tpex_table is not None else []
    tpex_has_data = bool(tpex_stat == "ok" and len(tpex_rows) > 0)

    if not twse_has_data and not tpex_has_data:
        return None
    if twse_has_data and not tpex_has_data:
        raise ValidationError(
            f"交易日不一致 ({expected_ymd})：上市有收盤資料（{len(twse_rows)} 筆），但上櫃無資料（stat={tpex_stat!r}）"
        )
    if not twse_has_data and tpex_has_data:
        raise ValidationError(
            f"交易日不一致 ({expected_ymd})：上櫃有收盤資料（{len(tpex_rows)} 筆），但上市無資料（stat={twse_resp.get('stat')!r}）"
        )

    twse_date = str(twse_resp.get("date") or "").strip()
    if twse_date != expected_ymd:
        raise ValidationError(f"上市 MI_INDEX 回傳日期 {twse_date!r} 與查詢日期 {expected_ymd!r} 不符")

    twse_col = column_index(twse_table.get("fields"), MI_INDEX_QUOTE_FIELDS, "MI_INDEX 每日收盤行情")
    if len(twse_rows) < close_cfg.min_listed_count:
        raise ValidationError(
            f"上市收盤筆數不足：{len(twse_rows)} < {close_cfg.min_listed_count}（日期 {expected_ymd}）"
        )

    tpex_date = str(tpex_resp.get("date") or "").strip()
    if tpex_date != expected_ymd:
        raise ValidationError(f"上櫃 afterTrading/otc 回傳日期 {tpex_date!r} 與查詢日期 {expected_ymd!r} 不符")

    if len(tpex_rows) < close_cfg.min_otc_count:
        raise ValidationError(
            f"上櫃收盤筆數不足：{len(tpex_rows)} < {close_cfg.min_otc_count}（日期 {expected_ymd}）"
        )

    tpex_fields = ["".join(str(f).replace("<br>", "").split()) for f in (tpex_table.get("fields") or [])]
    tpex_col = column_index(tpex_fields, TPEX_DAILY_QUOTE_FIELDS, "TPEx afterTrading/otc")

    quotes: Dict[str, List[Any]] = {}
    symbols: Dict[str, Dict[str, str]] = {}
    warnings: List[str] = []

    def _check_change_warning(code: str, name: str, row_vals: List[Any]) -> None:
        c_val, ch_val, status = row_vals[3], row_vals[4], row_vals[6]
        if status != 0 or c_val is None or ch_val is None:
            return
        prev_c = c_val - ch_val
        if prev_c <= 0:
            return
        pct = ch_val / prev_c
        if abs(pct) > close_cfg.change_warn_threshold:
            msg = f"漲跌幅異常警告 [{target_date.isoformat()}] {code} {name}: close={c_val}, ch={ch_val} ({pct * 100:+.2f}%)"
            warnings.append(msg)
            logger.warning("%s", msg)

    # Listed (TWSE)
    for r in twse_rows:
        code = str(r[twse_col["證券代號"]]).strip()
        if not code:
            continue
        name = str(r[twse_col["證券名稱"]]).strip()
        o = float_or_none(r[twse_col["開盤價"]])
        h = float_or_none(r[twse_col["最高價"]])
        l = float_or_none(r[twse_col["最低價"]])
        c = float_or_none(r[twse_col["收盤價"]])
        v = int_or_none(r[twse_col["成交股數"]])

        direction = strip_tags(r[twse_col["漲跌(+/-)"]])
        diff = float_or_none(r[twse_col["漲跌價差"]])
        if direction == "X":
            ch: Optional[float] = None
        elif diff is None:
            ch = None
        elif direction == "-":
            ch = -abs(diff)
        elif direction == "+":
            ch = abs(diff)
        else:
            ch = diff

        row_vals = _apply_no_trade_rule(code, o, h, l, c, ch, v, prev_close_map)
        quotes[code] = row_vals
        symbols[code] = {"n": name, "m": "tse"}
        _check_change_warning(code, name, row_vals)

    # OTC (TPEx)
    for r in tpex_rows:
        if len(r) != len(tpex_fields):
            raise UpstreamFormatError(f"TPEx afterTrading/otc 列寬不符：{len(r)} != {len(tpex_fields)}")
        code = str(r[tpex_col["代號"]]).strip()
        if not code:
            continue
        name = str(r[tpex_col["名稱"]]).strip()
        o = float_or_none(r[tpex_col["開盤"]])
        h = float_or_none(r[tpex_col["最高"]])
        l = float_or_none(r[tpex_col["最低"]])
        c = float_or_none(r[tpex_col["收盤"]])
        v = int_or_none(r[tpex_col["成交股數"]])
        ch = _parse_signed_tpex_change(r[tpex_col["漲跌"]])

        row_vals = _apply_no_trade_rule(code, o, h, l, c, ch, v, prev_close_map)
        quotes[code] = row_vals
        symbols[code] = {"n": name, "m": "otc"}
        _check_change_warning(code, name, row_vals)

    close_doc = {
        "date": target_date.isoformat(),
        "fields": CLOSE_FIELDS,
        "q": dict(sorted(quotes.items())),
    }
    return close_doc, dict(sorted(symbols.items())), warnings


def normalize_exright_twse(twse_resp: Any) -> List[Dict[str, Any]]:
    """Normalize TWSE TWT49U response into schema v1 exright items."""
    if not isinstance(twse_resp, dict):
        raise UpstreamFormatError(f"TWT49U 回應不是 JSON 物件：{type(twse_resp).__name__}")
    if twse_resp.get("stat") != "OK" or not twse_resp.get("data"):
        return []

    col = column_index(twse_resp.get("fields"), TWT49U_FIELDS, "TWSE TWT49U")
    items: List[Dict[str, Any]] = []
    for r in twse_resp["data"]:
        day = parse_roc_date(r[col["資料日期"]])
        if day is None:
            raise UpstreamFormatError(f"TWT49U 日期格式異常：{r[col['資料日期']]!r}")
        code = str(r[col["股票代號"]]).strip()
        kind_raw = str(r[col["權/息"]]).strip()
        ex_type = _EXRIGHT_TWSE_KIND.get(kind_raw)
        if ex_type is None:
            raise UpstreamFormatError(f"TWT49U 未知的權/息類型：{kind_raw!r}")

        if ex_type == "cash":
            cash = float_or_none(r[col["權值+息值"]])
            stock_per_1000 = None
        else:
            cash = None
            stock_per_1000 = None

        items.append({
            "date": day.isoformat(),
            "code": code,
            "m": "tse",
            "type": ex_type,
            "cash": cash,
            "stockPer1000": stock_per_1000,
            "prevClose": float_or_none(r[col["除權息前收盤價"]]),
            "refPrice": float_or_none(r[col["除權息參考價"]]),
        })
    return items


def normalize_exright_tpex(tpex_resp: Any) -> List[Dict[str, Any]]:
    """Normalize TPEx bulletin/exDailyQ response into schema v1 exright items."""
    if not isinstance(tpex_resp, dict):
        raise UpstreamFormatError(f"TPEx exDailyQ 回應不是 JSON 物件：{type(tpex_resp).__name__}")
    tables = tpex_resp.get("tables")
    stat = str(tpex_resp.get("stat") or "").strip().lower()
    if not isinstance(tables, list):
        if stat != "ok":
            return []
        raise UpstreamFormatError(f"TPEx exDailyQ 回應缺少 tables：{str(tpex_resp)[:120]}")
    table = tables[0] if tables and isinstance(tables[0], dict) else {}
    data = table.get("data") or []
    if not data:
        return []

    fields = [str(f).strip() for f in (table.get("fields") or [])]
    col = column_index(fields, TPEX_EX_DAILY_Q_FIELDS, "TPEx bulletin/exDailyQ")
    items: List[Dict[str, Any]] = []
    for r in data:
        if len(r) != len(fields):
            raise UpstreamFormatError(f"TPEx exDailyQ 列寬不符：{len(r)} != {len(fields)}")
        day = parse_roc_date(r[col["除權息日期"]])
        if day is None:
            raise UpstreamFormatError(f"TPEx exDailyQ 日期格式異常：{r[col['除權息日期']]!r}")
        code = str(r[col["代號"]]).strip()
        kind_raw = str(r[col["權/息"]]).strip()
        ex_type = _EXRIGHT_TPEX_KIND.get(kind_raw)
        if ex_type is None:
            raise UpstreamFormatError(f"TPEx exDailyQ 未知的權/息類型：{kind_raw!r}")

        cash = float_or_none(r[col["現金股利"]])
        if cash == 0:
            cash = None
        stock_per_1000 = float_or_none(r[col["每仟股無償配股"]])
        if stock_per_1000 == 0:
            stock_per_1000 = None

        items.append({
            "date": day.isoformat(),
            "code": code,
            "m": "otc",
            "type": ex_type,
            "cash": cash,
            "stockPer1000": stock_per_1000,
            "prevClose": float_or_none(r[col["除權息前收盤價"]]),
            "refPrice": float_or_none(r[col["除權息參考價"]]),
        })
    return items


def merge_exright(twse_items: Sequence[Dict[str, Any]], tpex_items: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Merge listed + OTC exright records sorted ascending by (date, code, m)."""
    combined = list(twse_items) + list(tpex_items)
    combined.sort(key=lambda x: (x["date"], x["code"], x["m"]))
    return combined


def normalize_exright_upcoming(
    twse_twt48u_resp: Any,
    tpex_default_resp: Any,
    today: date,
) -> List[Dict[str, Any]]:
    """Normalize upcoming ex-right schedule from TWSE TWT48U_ALL + TPEx default exDailyQ."""
    today_iso = today.isoformat()
    twse_items: List[Dict[str, Any]] = []

    if isinstance(twse_twt48u_resp, list):
        for row in twse_twt48u_resp:
            if not isinstance(row, dict):
                continue
            day = parse_roc_date(str(row.get("Date", "")))
            if day is None or day.isoformat() < today_iso:
                continue
            code = str(row.get("Code", "")).strip()
            if not code:
                continue
            kind_raw = str(row.get("Exdividend", "")).strip()
            ex_type = _EXRIGHT_UPCOMING_KIND.get(kind_raw)
            if ex_type is None:
                logger.warning("TWT48U_ALL 未知的 Exdividend 值：%r (code=%s)，略過", kind_raw, code)
                continue

            cash = float_or_none(row.get("CashDividend"))
            if cash == 0:
                cash = None

            # TWT48U_ALL StockDividendRatio is per-share stock dividend ratio (e.g., 0.05 = 50 shares/1000).
            ratio = float_or_none(row.get("StockDividendRatio"))
            stock_per_1000 = round(ratio * 1000, 6) if (ratio is not None and ratio > 0) else None

            twse_items.append({
                "date": day.isoformat(),
                "code": code,
                "m": "tse",
                "type": ex_type,
                "cash": cash,
                "stockPer1000": stock_per_1000,
                "prevClose": None,
                "refPrice": None,
            })
    elif twse_twt48u_resp is not None:
        raise UpstreamFormatError(f"TWT48U_ALL 回應不是 JSON 陣列：{type(twse_twt48u_resp).__name__}")

    tpex_items = [
        item for item in normalize_exright_tpex(tpex_default_resp)
        if item["date"] >= today_iso
    ] if tpex_default_resp is not None else []

    return merge_exright(twse_items, tpex_items)


def _is_futures_html_response(body: bytes) -> bool:
    head = body.lstrip(b"\xef\xbb\xbf \t\r\n")
    return head[:1] == b"<" or b"DateTime error" in body


def _futures_html_preview(body: bytes, limit: int = 200) -> str:
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("cp950", errors="replace")
    return " ".join(text.split())[:limit]


def normalize_futures_csv(
    body: bytes,
    futures_cfg: FuturesConfig,
    *,
    require_contracts: bool = True,
) -> Dict[str, Dict[str, Any]]:
    """Parse CP950 TAIFEX futDataDown CSV into {iso_date: schema_v1_doc}.

    Any HTML response is treated as an upstream error (never as a holiday):
    - HTML containing 'alert', '日期區間', or '錯誤' (checked in both UTF-8 and CP950)
      raises UpstreamResponseError.
    - Any other HTML logs the first 200 characters and raises UpstreamResponseError.
    Days that have no '一般' session rows are treated as incomplete and excluded.
    Raises ValidationError if any completed day is missing required contracts (e.g. SRF, TX).
    """
    if _is_futures_html_response(body):
        text_utf8 = body.decode("utf-8", errors="replace")
        text_cp950 = body.decode("cp950", errors="replace")
        preview = _futures_html_preview(body, 200)
        if any(
            ("alert" in t.lower() or "日期區間" in t or "錯誤" in t)
            for t in (text_utf8, text_cp950)
        ):
            logger.error("[futures] futDataDown 回傳錯誤 HTML（前 200 字）：%s", preview)
            raise UpstreamResponseError(f"TAIFEX futDataDown 回傳錯誤 HTML：{preview}")
        logger.error("[futures] futDataDown 回傳非預期 HTML（前 200 字）：%s", preview)
        raise UpstreamResponseError(f"TAIFEX futDataDown 回傳非預期 HTML：{preview}")

    parsed = decode_and_parse_csv(body)
    if parsed is None:
        return {}

    header, rows = parsed
    col = column_index(header, TAIFEX_FUTURES_FIELDS, "TAIFEX futDataDown")
    tracked = set(futures_cfg.contracts)

    days_with_regular: set[str] = set()
    by_day: Dict[str, Dict[str, Dict[str, Dict[str, Any]]]] = {}

    for r in rows:
        if len(r) <= max(col.values()):
            raise UpstreamFormatError(f"futDataDown 資料列欄位數不足：{len(r)}")
        raw_day = r[col["交易日期"]].strip()
        try:
            iso_day = datetime.strptime(raw_day, "%Y/%m/%d").date().isoformat()
        except ValueError as exc:
            raise UpstreamFormatError(f"futDataDown 交易日期格式異常：{raw_day!r}") from exc

        session = r[col["交易時段"]].strip()
        if session != TAIFEX_REGULAR_SESSION:
            continue
        days_with_regular.add(iso_day)

        contract = r[col["契約"]].strip()
        if contract not in tracked:
            continue

        month = r[col["到期月份(週別)"]].strip()
        if not _MONTH_RE.fullmatch(month):
            continue

        by_day.setdefault(iso_day, {}).setdefault(contract, {})[month] = {
            "settle": float_or_none(r[col["結算價"]]),
            "close": float_or_none(r[col["收盤價"]]),
            "oi": int_or_none(r[col["未沖銷契約數"]]),
        }

    result: Dict[str, Dict[str, Any]] = {}
    for iso_day in sorted(days_with_regular):
        contract_map = by_day.get(iso_day, {})
        if require_contracts:
            required = futures_cfg.required_for(iso_day)
            missing = [c for c in required if c not in contract_map]
            if missing:
                raise ValidationError(f"期貨行情 ({iso_day}) 缺少必要契約：{missing}")

        doc: Dict[str, Any] = {"date": iso_day}
        for c in futures_cfg.contracts:
            if c in contract_map:
                doc[c] = dict(sorted(contract_map[c].items()))
        result[iso_day] = doc

    return result


def normalize_margin(margin_resp: Any, margin_cfg: MarginConfig) -> Dict[str, Any]:
    """Normalize TAIFEX IndexFuturesAndOptionsMargining into schema v1 margin doc."""
    if not isinstance(margin_resp, list) or not margin_resp:
        raise ValidationError("TAIFEX 保證金回應為空或不是陣列")

    iso_date: Optional[str] = None
    found: Dict[str, Dict[str, int]] = {}

    for item in margin_resp:
        if not isinstance(item, dict):
            continue
        name = str(item.get("Contract", "")).strip()
        code = margin_cfg.contract_map.get(name)
        if code is None:
            continue
        raw_date = str(item.get("Date", "")).strip()
        if len(raw_date) == 8 and raw_date.isdigit():
            iso_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}"
        initial = int_or_none(item.get("InitialMargin"))
        maintenance = int_or_none(item.get("MaintenanceMargin"))
        if initial is None or maintenance is None:
            raise ValidationError(f"保證金數值無效 ({name} -> {code}): initial={initial}, maintenance={maintenance}")
        found[code] = {"initial": initial, "maintenance": maintenance}

    missing = [c for c in margin_cfg.required if c not in found]
    if missing:
        raise ValidationError(f"保證金資料缺少必要契約：{missing}")
    if not iso_date:
        raise ValidationError("保證金資料缺少有效 Date 欄位")

    doc: Dict[str, Any] = {"date": iso_date}
    for c in margin_cfg.required:
        doc[c] = found[c]
    for c, vals in found.items():
        if c not in doc:
            doc[c] = vals
    return doc
