"""Probe TWSE, TPEx, TAIFEX, and MIS endpoints from GitHub Actions runner."""

from __future__ import annotations

import csv
import io
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

import requests

TAIPEI_TZ = timezone(timedelta(hours=8))
MIN_DOMAIN_INTERVAL = 1.5
REQUEST_TIMEOUT = 30

DEFAULT_HEADERS = {
    "User-Agent": "stock-mcp/1.0",
    "Accept": "application/json",
}
TAIFEX_JSON_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept": "application/json",
}
TAIFEX_FORM_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}


class ThrottledClient:
    """Sequential HTTP client with >= 1.5s interval per base domain."""

    def __init__(self, min_interval: float = MIN_DOMAIN_INTERVAL) -> None:
        self.min_interval = min_interval
        self._last_request_at: dict[str, float] = {}
        self._session = requests.Session()

    @staticmethod
    def _domain_key(url: str) -> str:
        host = (urlsplit(url).hostname or "").lower()
        parts = host.split(".")
        return ".".join(parts[-3:]) if len(parts) >= 3 else host

    def request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[requests.Response | None, float, str | None]:
        domain = self._domain_key(url)
        last = self._last_request_at.get(domain)
        if last is not None:
            wait = self.min_interval - (time.monotonic() - last)
            if wait > 0:
                time.sleep(wait)

        t0 = time.monotonic()
        try:
            resp = self._session.request(
                method,
                url,
                params=params,
                data=data,
                headers=headers or DEFAULT_HEADERS,
                timeout=REQUEST_TIMEOUT,
            )
            elapsed = time.monotonic() - t0
            return resp, elapsed, None
        except requests.RequestException as exc:
            elapsed = time.monotonic() - t0
            return None, elapsed, f"{type(exc).__name__}: {exc}"
        finally:
            self._last_request_at[domain] = time.monotonic()
            self._session.cookies.clear()


def latest_weekday_taipei() -> date:
    """Return the most recent weekday (Mon-Fri) likely to have after-close data in Taipei time."""
    now = datetime.now(TAIPEI_TZ)
    d = now.date()
    # If weekday before 15:00 Taipei time, after-close data for today is not published yet.
    if d.weekday() < 5 and now.hour < 15:
        d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def prev_weekday(d: date) -> date:
    d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def print_runner_ip(client: ThrottledClient) -> None:
    print("=" * 80)
    print("[Runner Network Info] GET https://ipinfo.io/json")
    resp, elapsed, err = client.request("GET", "https://ipinfo.io/json")
    if err or resp is None:
        print(f"Failed to query ipinfo.io ({elapsed:.2f}s): {err}")
    else:
        print(f"HTTP {resp.status_code} ({elapsed:.2f}s)")
        try:
            info = resp.json()
            print(
                f"IP: {info.get('ip')} | Country: {info.get('country')} | "
                f"Region: {info.get('region')} | City: {info.get('city')} | Org: {info.get('org')}"
            )
            print(f"Raw: {json.dumps(info, ensure_ascii=False)}")
        except ValueError:
            print(f"Raw: {resp.text[:300]}")
    print("=" * 80)
    print()


def is_html_text(text: str) -> bool:
    stripped = text.lstrip("\ufeff \t\r\n").lower()
    return stripped.startswith("<!doctype") or stripped.startswith("<html") or stripped.startswith("<")


def classify_json_endpoint(
    idx: int, resp: requests.Response
) -> tuple[str, str, Any]:
    """Return (status_label, detail, parsed_json_or_None)."""
    if resp.status_code in (403, 429):
        return "被擋", f"HTTP {resp.status_code}", None
    if resp.status_code >= 400:
        return "被擋", f"HTTP {resp.status_code}", None

    raw_bytes = resp.content
    if not raw_bytes or not raw_bytes.strip():
        return "被擋", "空白回應", None

    text = raw_bytes.decode("utf-8", errors="replace")
    ct = (resp.headers.get("Content-Type") or "").lower()
    if "text/html" in ct or is_html_text(text):
        return "被擋", f"回傳 HTML 頁面 (Content-Type={ct or 'unknown'})", None

    try:
        payload = json.loads(text.lstrip("\ufeff"))
    except ValueError as exc:
        # Check if TAIFEX OpenAPI intermittently degraded to CSV
        first_line = text.lstrip("\ufeff").splitlines()[0] if text.strip() else ""
        if idx in (7, 8, 9) and "," in first_line:
            return "被擋", f"非 JSON（TAIFEX OpenAPI 退化成 CSV：{first_line[:60]}）", None
        return "被擋", f"JSON 解析失敗: {exc}", None

    if idx == 1:  # MI_INDEX
        if not isinstance(payload, dict):
            return "被擋", f"非 JSON 物件: {type(payload).__name__}", payload
        stat = payload.get("stat")
        tables = payload.get("tables") or []
        quote_table = next((t for t in tables if "每日收盤行情" in (t.get("title") or "")), None)
        if stat == "OK" and quote_table and quote_table.get("data"):
            return "正常", f"stat=OK, date={payload.get('date')}, rows={len(quote_table['data'])}", payload
        return "查無資料", f"stat={stat!r}", payload

    if idx == 2:  # STOCK_DAY
        if not isinstance(payload, dict):
            return "被擋", f"非 JSON 物件: {type(payload).__name__}", payload
        stat = payload.get("stat")
        data = payload.get("data") or []
        if stat == "OK" and data:
            return "正常", f"stat=OK, rows={len(data)}", payload
        return "查無資料", f"stat={stat!r}", payload

    if idx == 3:  # TWT49U
        if not isinstance(payload, dict):
            return "被擋", f"非 JSON 物件: {type(payload).__name__}", payload
        stat = payload.get("stat")
        data = payload.get("data") or []
        if stat == "OK" and data:
            return "正常", f"stat=OK, rows={len(data)}", payload
        return "查無資料", f"stat={stat!r}", payload

    if idx in (4, 5):  # TPEx afterTrading/otc & bulletin/exDailyQ
        if not isinstance(payload, dict):
            return "被擋", f"非 JSON 物件: {type(payload).__name__}", payload
        stat = payload.get("stat")
        tables = payload.get("tables") or []
        data = (tables[0].get("data") or []) if tables and isinstance(tables[0], dict) else []
        if str(stat).lower() == "ok" and data:
            return "正常", f"stat={stat}, date={payload.get('date')}, rows={len(data)}", payload
        return "查無資料", f"stat={stat!r}, rows={len(data)}", payload

    if idx in (7, 8, 9):  # TAIFEX OpenAPI list endpoints
        if isinstance(payload, list):
            if payload:
                return "正常", f"rows={len(payload)}", payload
            return "查無資料", "空陣列 []", payload
        return "被擋", f"非陣列回應: {type(payload).__name__}", payload

    if idx == 10:  # MIS all_etf.txt
        if not isinstance(payload, dict):
            return "被擋", f"非 JSON 物件: {type(payload).__name__}", payload
        groups = payload.get("a1") or []
        items = [i for g in groups if isinstance(g, dict) for i in (g.get("msgArray") or []) if i.get("a")]
        if items:
            return "正常", f"groups={len(groups)}, etfs={len(items)}", payload
        return "查無資料", f"groups={len(groups)}, etfs=0", payload

    if idx == 11:  # MIS getStockInfo.jsp
        if not isinstance(payload, dict):
            return "被擋", f"非 JSON 物件: {type(payload).__name__}", payload
        arr = payload.get("msgArray") or []
        valid = [i for i in arr if isinstance(i, dict) and i.get("c")]
        if valid:
            codes = ",".join(str(i.get("c")) for i in valid)
            return "正常", f"valid={len(valid)} ({codes})", payload
        return "查無資料", f"msgArray={len(arr)}, valid=0", payload

    return "查無資料", "未分類", payload


def classify_taifex_csv(resp: requests.Response) -> tuple[str, str, str, tuple[list[str], list[list[str]]] | None]:
    """Decode cp950 CSV from TAIFEX futDataDown and classify."""
    raw_bytes = resp.content
    text = raw_bytes.decode("cp950", errors="replace")

    if resp.status_code in (403, 429):
        return "被擋", f"HTTP {resp.status_code}", text, None
    if resp.status_code >= 400:
        return "被擋", f"HTTP {resp.status_code}", text, None
    if not raw_bytes or not raw_bytes.strip():
        return "被擋", "空白回應", text, None

    ct = (resp.headers.get("Content-Type") or "").lower()
    if "DateTime error" in text or is_html_text(text):
        return "被擋", f"回傳 HTML 頁面（TAIFEX 休市日或被擋皆回 HTML, Content-Type={ct or 'unknown'}）", text, None

    rows = list(csv.reader(io.StringIO(text)))
    if len(rows) < 2:
        return "查無資料", f"CSV 僅 {len(rows)} 列", text, None

    header = [h.strip() for h in rows[0]]
    min_cols = max(len(header) - 1, 1)
    data_rows = [r for r in rows[1:] if len(r) >= min_cols and r[0].strip()]
    if not data_rows:
        return "查無資料", "僅有表頭，無資料列", text, (header, [])

    return "正常", f"CSV rows={len(data_rows)}", text, (header, data_rows)


def probe_once(
    client: ThrottledClient,
    idx: int,
    name: str,
    method: str,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    data: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    is_cp950_csv: bool = False,
) -> dict[str, Any]:
    print("-" * 80)
    print(f"[#{idx}] {name}")
    req_preview = requests.Request(method, url, params=params).prepare().url
    print(f"Request: {method} {req_preview}")
    if data is not None:
        print(f"Form:    {data}")

    resp, elapsed, err = client.request(method, url, params=params, data=data, headers=headers)
    if err or resp is None:
        print(f"Error:   {err} ({elapsed:.2f}s)")
        print("Result:  被擋（連線失敗/逾時）")
        return {
            "idx": idx,
            "name": name,
            "http": "ERR",
            "content_type": "-",
            "size": 0,
            "elapsed": elapsed,
            "result": "被擋",
            "detail": err or "unknown error",
            "parsed": None,
        }

    ct = resp.headers.get("Content-Type", "-")
    size = len(resp.content)
    if is_cp950_csv:
        result, detail, decoded_text, parsed = classify_taifex_csv(resp)
    else:
        decoded_text = resp.content.decode("utf-8", errors="replace")
        result, detail, parsed = classify_json_endpoint(idx, resp)

    preview = decoded_text[:300].replace("\r", "\\r").replace("\n", "\\n")
    print(f"HTTP:    {resp.status_code}")
    print(f"Type:    {ct}")
    print(f"Size:    {size:,} bytes")
    print(f"Time:    {elapsed:.2f}s")
    print(f"Preview: {preview}")
    print(f"Result:  {result} ({detail})")

    return {
        "idx": idx,
        "name": name,
        "http": str(resp.status_code),
        "content_type": ct,
        "size": size,
        "elapsed": elapsed,
        "result": result,
        "detail": detail,
        "parsed": parsed,
    }


def resolve_trading_date(client: ThrottledClient, requested: str) -> tuple[date, dict[str, Any] | None]:
    """Use requested YYYYMMDD, or probe #1 MI_INDEX walking back past holidays if TWSE returns '查無資料'."""
    if requested:
        return datetime.strptime(requested, "%Y%m%d").date(), None

    candidate = latest_weekday_taipei()
    first_mi_result: dict[str, Any] | None = None
    for attempt in range(5):
        ymd = candidate.strftime("%Y%m%d")
        res = probe_once(
            client,
            1,
            f"TWSE MI_INDEX (全市場收盤, date={ymd})",
            "GET",
            "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX",
            params={"response": "json", "type": "ALLBUT0999", "date": ymd},
        )
        first_mi_result = res
        if res["result"] == "正常":
            return candidate, first_mi_result
        if res["result"] == "被擋":
            # Blocked or connection error: stop walking back and keep this weekday for the rest.
            return candidate, first_mi_result
        # Valid JSON but no data (likely a Taiwan national holiday): walk back 1 weekday.
        print(f"  -> {ymd} 查無資料（可能為國定假日），往前找前一個平日...")
        candidate = prev_weekday(candidate)
    return candidate, first_mi_result


def main() -> int:
    requested = (os.getenv("TARGET_DATE") or (sys.argv[1] if len(sys.argv) > 1 else "")).strip()
    client = ThrottledClient(MIN_DOMAIN_INTERVAL)

    print(f"Run time (Taipei): {datetime.now(TAIPEI_TZ).strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print_runner_ip(client)

    target_date, pre_mi_result = resolve_trading_date(client, requested)
    ymd = target_date.strftime("%Y%m%d")
    ym01 = target_date.strftime("%Y%m01")
    year_start_ymd = f"{target_date.year}0101"
    slash_ymd = target_date.strftime("%Y/%m/%d")
    year_start_slash = f"{target_date.year}/01/01"

    print()
    print(f">>> Selected trading date: {ymd} ({slash_ymd}) <<<")

    results: list[dict[str, Any]] = []

    # #1 MI_INDEX
    if pre_mi_result is not None:
        results.append(pre_mi_result)
    else:
        results.append(
            probe_once(
                client,
                1,
                "TWSE MI_INDEX (全市場收盤)",
                "GET",
                "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX",
                params={"response": "json", "type": "ALLBUT0999", "date": ymd},
            )
        )

    # #2 STOCK_DAY
    results.append(
        probe_once(
            client,
            2,
            "TWSE STOCK_DAY (0050 月別日收盤)",
            "GET",
            "https://www.twse.com.tw/exchangeReport/STOCK_DAY",
            params={"response": "json", "stockNo": "0050", "date": ym01},
        )
    )

    # #3 TWT49U
    results.append(
        probe_once(
            client,
            3,
            "TWSE TWT49U (上市除權息結果)",
            "GET",
            "https://www.twse.com.tw/rwd/zh/exRight/TWT49U",
            params={"startDate": year_start_ymd, "endDate": ymd, "response": "json"},
        )
    )

    # #4 TPEx afterTrading/otc
    results.append(
        probe_once(
            client,
            4,
            "TPEx afterTrading/otc (上櫃全市場收盤)",
            "GET",
            "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc",
            params={"date": slash_ymd, "type": "EW", "response": "json"},
        )
    )

    # #5 TPEx bulletin/exDailyQ
    results.append(
        probe_once(
            client,
            5,
            "TPEx bulletin/exDailyQ (上櫃除權息結果)",
            "GET",
            "https://www.tpex.org.tw/www/zh-tw/bulletin/exDailyQ",
            params={"startDate": year_start_slash, "endDate": slash_ymd, "response": "json"},
        )
    )

    # #6 TAIFEX futDataDown
    res6 = probe_once(
        client,
        6,
        "TAIFEX futDataDown (期貨每日行情 CSV)",
        "POST",
        "https://www.taifex.com.tw/cht/3/futDataDown",
        data={
            "queryStartDate": slash_ymd,
            "queryEndDate": slash_ymd,
            "down_type": "1",
            "commodity_id": "all",
            "commodity_id2": "",
        },
        headers=TAIFEX_FORM_HEADERS,
        is_cp950_csv=True,
    )
    results.append(res6)

    # #7 TAIFEX OpenAPI IndexFuturesAndOptionsMargining
    res7 = probe_once(
        client,
        7,
        "TAIFEX OpenAPI IndexFuturesAndOptionsMargining",
        "GET",
        "https://openapi.taifex.com.tw/v1/IndexFuturesAndOptionsMargining",
        headers=TAIFEX_JSON_HEADERS,
    )
    results.append(res7)

    # #8 TAIFEX OpenAPI SingleStockFuturesMargining
    res8 = probe_once(
        client,
        8,
        "TAIFEX OpenAPI SingleStockFuturesMargining",
        "GET",
        "https://openapi.taifex.com.tw/v1/SingleStockFuturesMargining",
        headers=TAIFEX_JSON_HEADERS,
    )
    results.append(res8)

    # #9 TAIFEX OpenAPI SSFLists
    res9 = probe_once(
        client,
        9,
        "TAIFEX OpenAPI SSFLists",
        "GET",
        "https://openapi.taifex.com.tw/v1/SSFLists",
        headers=TAIFEX_JSON_HEADERS,
    )
    results.append(res9)

    # #10 MIS all_etf.txt
    results.append(
        probe_once(
            client,
            10,
            "MIS all_etf.txt (ETF 預估淨值/折溢價)",
            "GET",
            "https://mis.twse.com.tw/stock/data/all_etf.txt",
        )
    )

    # #11 MIS getStockInfo.jsp
    results.append(
        probe_once(
            client,
            11,
            "MIS getStockInfo.jsp (盤中即時報價)",
            "GET",
            "https://mis.twse.com.tw/stock/api/getStockInfo.jsp",
            params={"ex_ch": "tse_0050.tw|otc_6488.tw", "json": 1, "delay": 0},
        )
    )

    # Extra requested extractions
    print()
    print("=" * 80)
    print("[Extra Extraction 1] #9 SSFLists where StockCode == '0050'")
    contracts_0050: set[str] = set()
    if isinstance(res9["parsed"], list):
        matches_9 = [
            row for row in res9["parsed"]
            if isinstance(row, dict) and str(row.get("StockCode", "")).strip() == "0050"
        ]
        print(f"Found {len(matches_9)} record(s):")
        for row in matches_9:
            c = str(row.get("Contract", "")).strip().upper()
            if c:
                contracts_0050.add(c)
            print(" ", json.dumps(row, ensure_ascii=False))
    else:
        print("Skipped (#9 did not return a JSON list).")

    print()
    print("=" * 80)
    print(f"[Extra Extraction 2] #8 SingleStockFuturesMargining for 0050 contracts ({sorted(contracts_0050)})")
    if isinstance(res8["parsed"], list):
        matches_8 = [
            row for row in res8["parsed"]
            if isinstance(row, dict) and (
                str(row.get("Contract", "")).strip().upper() in contracts_0050
                or str(row.get("UnderlyingSecurityCode", "")).strip() == "0050"
            )
        ]
        print(f"Found {len(matches_8)} record(s):")
        for row in matches_8:
            print(" ", json.dumps(row, ensure_ascii=False))
    else:
        print("Skipped (#8 did not return a JSON list).")

    print()
    print("=" * 80)
    print("[Extra Extraction 2b] #7 IndexFuturesAndOptionsMargining rows mentioning 臺股/臺指/0050/ETF")
    if isinstance(res7["parsed"], list):
        for row in res7["parsed"]:
            if isinstance(row, dict):
                c = str(row.get("Contract", ""))
                if any(k in c for k in ("臺股", "臺指", "0050", "台灣50", "臺灣50", "ETF")):
                    print(" ", json.dumps(row, ensure_ascii=False))

    print()
    print("=" * 80)
    print("[Extra Extraction 3] #6 futDataDown rows for SRF and TMF")
    if isinstance(res6["parsed"], tuple):
        header, data_rows = res6["parsed"]
        try:
            contract_col = header.index("契約")
        except ValueError:
            contract_col = 1
        targets = {"SRF", "TMF"}
        matched_rows = [
            r for r in data_rows
            if len(r) > contract_col and r[contract_col].strip().upper() in targets
        ]
        print(f"Header: {','.join(header)}")
        print(f"Found {len(matched_rows)} row(s) matching {sorted(targets)}:")
        for r in matched_rows:
            print(" ", ",".join(cell.strip() for cell in r))
    else:
        print("Skipped (#6 did not return valid CSV rows).")

    # Summary Table
    print()
    print("=" * 80)
    print(f"[Summary] Date={ymd}")
    print("| # | 端點 | HTTP | Content-Type | 大小 (bytes) | 耗時 (s) | 結果 | 備註 |")
    print("|---|------|------|--------------|--------------|----------|------|------|")
    for r in results:
        print(
            f"| {r['idx']} | {r['name']} | {r['http']} | {r['content_type']} | "
            f"{r['size']:,} | {r['elapsed']:.2f} | {r['result']} | {r['detail']} |"
        )
    print("=" * 80)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
