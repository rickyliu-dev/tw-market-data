"""Numbers as the exchanges print them ("1,234", "2,440.00", "14.5%", "--") into Python values.

Vendored from twjackysu/TWSEMCPServer (utils/parse.py), MIT License.
"""

from decimal import Decimal, InvalidOperation
from typing import Optional


def _clean(value) -> str:
    return str(value).replace(",", "").strip()


def decimal_or_none(value) -> Optional[Decimal]:
    """'2,440.00' -> Decimal('2440.00') keeping the printed digits; None for '--', '', 'N/A'."""
    if value is None:
        return None
    try:
        return Decimal(_clean(value))
    except InvalidOperation:
        return None


def int_or_none(value) -> Optional[int]:
    """'31,855,287' -> 31855287; None for '--', '', 'N/A' or anything that is not a whole number."""
    if value is None:
        return None
    try:
        return int(_clean(value))
    except ValueError:
        return None


def float_or_none(value) -> Optional[float]:
    """'2,440.00' -> 2440.0, '14.5%' -> 14.5; None for '--', '-', '', 'N/A', None."""
    if value is None:
        return None
    try:
        return float(_clean(value).replace("%", ""))
    except ValueError:
        return None
