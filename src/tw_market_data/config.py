"""Configuration loader for tw-market-data."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config.json"


@dataclass(frozen=True)
class FuturesConfig:
    contracts: List[str]
    required_since: Dict[str, str]

    def required_for(self, iso_date: str) -> List[str]:
        """Contracts required on `iso_date` (only those with iso_date >= requiredSince)."""
        return [contract for contract, since in self.required_since.items() if iso_date >= since]


@dataclass(frozen=True)
class MarginConfig:
    contract_map: Dict[str, str]
    required: List[str]


@dataclass(frozen=True)
class CloseConfig:
    min_listed_count: int
    min_otc_count: int
    change_warn_threshold: float


@dataclass(frozen=True)
class HttpConfig:
    min_domain_interval_sec: float
    timeout_sec: float
    max_retries: int
    retry_backoffs_sec: List[float]
    batch_pause_every: int = 100
    batch_pause_sec: float = 60.0


@dataclass(frozen=True)
class PipelineConfig:
    futures: FuturesConfig
    margin: MarginConfig
    close: CloseConfig
    http: HttpConfig


def load_config(path: Path | None = None) -> PipelineConfig:
    cfg_path = path or DEFAULT_CONFIG_PATH
    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    return PipelineConfig(
        futures=FuturesConfig(
            contracts=list(raw["futures"]["contracts"]),
            required_since=dict(raw["futures"]["requiredSince"]),
        ),
        margin=MarginConfig(
            contract_map=dict(raw["margin"]["contract_map"]),
            required=list(raw["margin"]["required"]),
        ),
        close=CloseConfig(
            min_listed_count=int(raw["close"]["min_listed_count"]),
            min_otc_count=int(raw["close"]["min_otc_count"]),
            change_warn_threshold=float(raw["close"]["change_warn_threshold"]),
        ),
        http=HttpConfig(
            min_domain_interval_sec=float(raw["http"]["min_domain_interval_sec"]),
            timeout_sec=float(raw["http"]["timeout_sec"]),
            max_retries=int(raw["http"]["max_retries"]),
            retry_backoffs_sec=[float(x) for x in raw["http"]["retry_backoffs_sec"]],
            batch_pause_every=int(raw["http"].get("batch_pause_every", 100)),
            batch_pause_sec=float(raw["http"].get("batch_pause_sec", 60.0)),
        ),
    )
