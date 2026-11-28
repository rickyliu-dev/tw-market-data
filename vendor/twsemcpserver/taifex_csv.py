"""TAIFEX CSV download decoding and form helpers.

Vendored from twjackysu/TWSEMCPServer (utils/taifex.py), MIT License.
"""

import csv
import io
from datetime import date
from typing import List, Optional, Tuple

TAIFEX_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept": "application/json",
}

TAIFEX_FORM_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}

ParsedCsv = Tuple[List[str], List[List[str]]]


def download_form(start_dt: date, end_dt: date, **extra: str) -> dict[str, str]:
    """Form fields accepted by TAIFEX download endpoints."""
    return {
        "queryStartDate": f"{start_dt:%Y/%m/%d}",
        "queryEndDate": f"{end_dt:%Y/%m/%d}",
        **extra,
    }


def is_taifex_html(body: bytes) -> bool:
    """True when a TAIFEX response body is HTML or a DateTime error page (never trust Content-Type)."""
    text = body.decode("cp950", errors="replace")
    return "DateTime error" in text or text.lstrip("\ufeff \t\r\n").startswith("<")


def decode_and_parse_csv(body: bytes) -> Optional[ParsedCsv]:
    """Decode a CP950 (MS950) CSV response body from www.taifex.com.tw/cht/3/*Down.

    Returns (header, data_rows), or None when the body is HTML / DateTime error / empty.
    """
    text = body.decode("cp950", errors="replace")
    if "DateTime error" in text or text.lstrip("\ufeff \t\r\n").startswith("<"):
        return None

    rows = list(csv.reader(io.StringIO(text)))
    if len(rows) < 2:
        return None

    header = [h.strip() for h in rows[0]]
    min_cols = max(len(header) - 1, 1)
    data_rows = [r for r in rows[1:] if len(r) >= min_cols and r[0].strip()]
    if not data_rows:
        return None
    return header, data_rows
