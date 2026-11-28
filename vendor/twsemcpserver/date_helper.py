"""Date utilities: ROC / AD conversion and today in Taiwan.

Vendored from twjackysu/TWSEMCPServer (utils/date_helper.py), MIT License.
"""

from datetime import date, datetime, timedelta, timezone
from typing import Optional

TAIPEI_TZ = timezone(timedelta(hours=8))


def taipei_now() -> datetime:
    """Current timezone-aware datetime in Taiwan (UTC+08:00)."""
    return datetime.now(TAIPEI_TZ)


def taipei_today() -> date:
    """Today's date in Taiwan (UTC+08:00)."""
    return taipei_now().date()


def slash_date(ymd: str) -> str:
    """'20260930' -> '2026/09/30', the form TPEx and TAIFEX website endpoints take."""
    return f"{ymd[:4]}/{ymd[4:6]}/{ymd[6:]}"


def parse_roc_date(text: str) -> Optional[date]:
    """'115/09/01', '115年09月01日', or '1150901' -> date(2026, 9, 1); None when unparseable."""
    raw = str(text).strip()
    if not raw:
        return None
    if "/" in raw or "年" in raw:
        parts = raw.replace("年", "/").replace("月", "/").replace("日", "").strip().split("/")
        try:
            return date(int(parts[0]) + 1911, int(parts[1]), int(parts[2]))
        except (ValueError, IndexError):
            return None
    if raw.isdigit() and len(raw) in (6, 7):
        try:
            roc_year = int(raw[:-4])
            month = int(raw[-4:-2])
            day = int(raw[-2:])
            return date(roc_year + 1911, month, day)
        except ValueError:
            return None
    return None
