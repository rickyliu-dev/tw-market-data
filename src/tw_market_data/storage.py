"""Idempotent JSON file storage, trading-days index, symbols, and meta.json management."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from vendor.twsemcpserver.date_helper import taipei_now

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def serialize_json(data: Any) -> bytes:
    """Deterministic UTF-8 JSON bytes (compact, no ASCII escaping)."""
    return (json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def write_json_if_changed(path: Path, data: Any) -> bool:
    """Write JSON atomically only if content differs from existing file. Returns True if written."""
    payload = serialize_json(data)
    if path.exists() and path.read_bytes() == payload:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return True


def read_json_if_exists(path: Path) -> Optional[Any]:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


class DataStore:
    """Manages /v1/ layout inside the data worktree directory."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.v1 = self.root / "v1"

    def ensure_nojekyll(self) -> bool:
        path = self.root / ".nojekyll"
        if path.exists() and path.read_bytes() == b"":
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")
        return True

    def close_path(self, iso_date: str) -> Path:
        return self.v1 / "close" / iso_date[:4] / f"{iso_date}.json"

    def futures_path(self, iso_date: str) -> Path:
        return self.v1 / "futures" / iso_date[:4] / f"{iso_date}.json"

    def exright_path(self, year: int) -> Path:
        return self.v1 / "exright" / f"{year}.json"

    def exright_upcoming_path(self) -> Path:
        return self.v1 / "exright" / "upcoming.json"

    def margin_latest_path(self) -> Path:
        return self.v1 / "margin" / "latest.json"

    def margin_history_path(self, iso_date: str) -> Path:
        return self.v1 / "margin" / "history" / f"{iso_date}.json"

    def trading_days_path(self, year: int) -> Path:
        return self.v1 / "trading-days" / f"{year}.json"

    def symbols_path(self) -> Path:
        return self.v1 / "symbols.json"

    def meta_path(self) -> Path:
        return self.v1 / "meta.json"

    def list_close_dates(self) -> List[str]:
        base = self.v1 / "close"
        if not base.exists():
            return []
        dates = [
            p.stem for p in base.glob("*/*.json")
            if _ISO_DATE_RE.fullmatch(p.stem)
        ]
        return sorted(set(dates))

    def list_futures_dates(self) -> List[str]:
        base = self.v1 / "futures"
        if not base.exists():
            return []
        dates = [
            p.stem for p in base.glob("*/*.json")
            if _ISO_DATE_RE.fullmatch(p.stem)
        ]
        return sorted(set(dates))

    def list_trading_days(
        self,
        start_year: Optional[int] = None,
        end_year: Optional[int] = None,
    ) -> List[str]:
        """Return sorted unique trading-day ISO dates from /v1/trading-days/{yyyy}.json."""
        base = self.v1 / "trading-days"
        if not base.exists():
            return []
        if start_year is not None and end_year is not None:
            paths = [self.trading_days_path(y) for y in range(start_year, end_year + 1)]
        else:
            paths = sorted(base.glob("*.json"))
        dates: set[str] = set()
        for path in paths:
            data = read_json_if_exists(path)
            if isinstance(data, list):
                for d in data:
                    if isinstance(d, str) and _ISO_DATE_RE.fullmatch(d):
                        dates.add(d)
        return sorted(dates)

    def load_previous_close_map(self, target_iso_date: str) -> Dict[str, Optional[float]]:
        """Return {code: close} from the most recent close file strictly before target_iso_date."""
        prev_dates = [d for d in self.list_close_dates() if d < target_iso_date]
        if not prev_dates:
            return {}
        prev_doc = read_json_if_exists(self.close_path(prev_dates[-1]))
        if not isinstance(prev_doc, dict):
            return {}
        fields = prev_doc.get("fields") or []
        c_idx = fields.index("c") if "c" in fields else 3
        q = prev_doc.get("q") or {}
        out: Dict[str, Optional[float]] = {}
        for code, vals in q.items():
            if isinstance(vals, list) and len(vals) > c_idx:
                out[code] = vals[c_idx]
        return out

    def rebuild_trading_days(self) -> int:
        """Rebuild /v1/trading-days/{yyyy}.json from /v1/close/{yyyy}/*.json. Returns files changed."""
        by_year: Dict[int, List[str]] = {}
        for iso_date in self.list_close_dates():
            by_year.setdefault(int(iso_date[:4]), []).append(iso_date)

        changed = 0
        for year, dates in sorted(by_year.items()):
            if write_json_if_changed(self.trading_days_path(year), sorted(dates)):
                changed += 1
        return changed

    def update_meta(
        self,
        *,
        exright_synced_date: Optional[str] = None,
        any_file_changed: bool = False,
    ) -> bool:
        """Update /v1/meta.json idempotently (do not bump generatedAt if nothing changed)."""
        existing = read_json_if_exists(self.meta_path())
        existing_datasets = (existing.get("datasets") or {}) if isinstance(existing, dict) else {}

        close_dates = self.list_close_dates()
        futures_dates = self.list_futures_dates()
        margin_latest = read_json_if_exists(self.margin_latest_path())

        latest_close = close_dates[-1] if close_dates else existing_datasets.get("close")
        latest_futures = futures_dates[-1] if futures_dates else existing_datasets.get("futures")
        latest_margin = (
            margin_latest.get("date")
            if isinstance(margin_latest, dict) and margin_latest.get("date")
            else existing_datasets.get("margin")
        )

        prev_exright = existing_datasets.get("exright")
        candidates = [d for d in (prev_exright, exright_synced_date) if isinstance(d, str) and d]
        latest_exright = max(candidates) if candidates else None

        datasets = {
            "close": latest_close,
            "futures": latest_futures,
            "margin": latest_margin,
            "exright": latest_exright,
        }
        last_trading_day = latest_close or latest_futures or latest_margin

        # Idempotency: if core metadata matches existing and no dataset file changed, do not touch meta.json.
        if (
            isinstance(existing, dict)
            and not any_file_changed
            and existing.get("schema") == 1
            and existing.get("lastTradingDay") == last_trading_day
            and existing.get("datasets") == datasets
        ):
            return False

        new_meta = {
            "schema": 1,
            "generatedAt": taipei_now().replace(microsecond=0).isoformat(),
            "lastTradingDay": last_trading_day,
            "datasets": datasets,
        }
        return write_json_if_changed(self.meta_path(), new_meta)
