"""Find columns by published field name rather than hardcoded index.

Vendored from twjackysu/TWSEMCPServer (sources/columns.py), MIT License.
"""

from typing import Dict, Optional, Sequence


class UpstreamFormatError(ValueError):
    """Raised when an upstream response's structure or column names changed unexpectedly."""


def column_index(fields: Optional[Sequence[str]], required: Sequence[str], source: str) -> Dict[str, int]:
    """Position of each required column in fields; raises UpstreamFormatError if any is missing."""
    names = [str(f).strip() for f in fields or []]
    missing = [name for name in required if name not in names]
    if missing:
        raise UpstreamFormatError(f"{source} 欄位已變更，找不到 {missing}；目前欄位：{names}")
    return {name: names.index(name) for name in required}
