"""Tests for per-domain throttling, retries, block-stop, and CSV degradation handling."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, List
from unittest.mock import MagicMock

import pytest
import requests

from tw_market_data.config import CloseConfig, FuturesConfig, HttpConfig, MarginConfig, PipelineConfig
from tw_market_data.http_client import (
    CsvDegradationError,
    DomainBlockedError,
    DomainThrottledClient,
    domain_key,
)
from tw_market_data.pipeline import fetch_and_save_margin
from tw_market_data.storage import DataStore, write_json_if_changed


@dataclass
class FakeResponse:
    status_code: int
    content: bytes


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: List[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _make_client(side_effects: List[Any]):
    clk = FakeClock()
    sess = MagicMock(spec=requests.Session)
    sess.cookies = MagicMock()
    sess.request.side_effect = side_effects
    client = DomainThrottledClient(
        min_domain_interval=1.5,
        max_retries=2,
        retry_backoffs=(2.0, 4.0),
        session=sess,
        clock=clk.clock,
        sleeper=clk.sleep,
    )
    return client, sess, clk


def test_domain_key_groups_exchange_subdomains():
    assert domain_key("https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX") == "twse.com.tw"
    assert domain_key("https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL") == "twse.com.tw"
    assert domain_key("https://www.taifex.com.tw/cht/3/futDataDown") == "taifex.com.tw"
    assert domain_key("https://openapi.taifex.com.tw/v1/IndexFuturesAndOptionsMargining") == "taifex.com.tw"


def test_retries_502_503_522_with_2s_and_4s_backoff_then_succeeds():
    client, sess, clk = _make_client([
        FakeResponse(502, b"Bad Gateway"),
        FakeResponse(522, b"Connection Timed Out"),
        FakeResponse(200, b'{"stat":"OK"}'),
    ])
    res = client.fetch_json("https://www.twse.com.tw/test")
    assert res == {"stat": "OK"}
    assert sess.request.call_count == 3
    assert clk.sleeps == [2.0, 4.0]


def test_retries_cloudflare_525_then_succeeds():
    # TPEx intermittently answers 525 (Cloudflare SSL handshake failed); it should be retried.
    client, sess, clk = _make_client([
        FakeResponse(525, b"SSL handshake failed"),
        FakeResponse(200, b'{"stat":"ok"}'),
    ])
    res = client.fetch_json("https://www.tpex.org.tw/www/zh-tw/bulletin/exDailyQ")
    assert res == {"stat": "ok"}
    assert sess.request.call_count == 2
    assert clk.sleeps == [2.0]


def test_403_429_or_html_stops_domain_immediately():
    client, sess, _ = _make_client([FakeResponse(429, b"Too Many Requests")])
    with pytest.raises(DomainBlockedError):
        client.fetch_json("https://www.twse.com.tw/a")
    assert "twse.com.tw" in client.blocked_domains
    # Second request to same base domain fails fast without calling session.request
    with pytest.raises(DomainBlockedError):
        client.fetch_json("https://openapi.twse.com.tw/b")
    assert sess.request.call_count == 1

    # HTML instead of JSON stops domain too
    client2, sess2, _ = _make_client([FakeResponse(200, b"<html>Blocked</html>")])
    with pytest.raises(DomainBlockedError):
        client2.fetch_json("https://www.tpex.org.tw/a")
    assert "tpex.org.tw" in client2.blocked_domains
    assert sess2.request.call_count == 1


def test_failed_request_updates_throttle_timestamp():
    client, _, clk = _make_client([
        requests.exceptions.ConnectionError("reset"),
        FakeResponse(200, b'{"ok":true}'),
        FakeResponse(200, b'{"ok":true}'),
    ])
    client.fetch_json("https://www.twse.com.tw/a")
    client.fetch_json("https://www.twse.com.tw/b")
    # 2.0s retry backoff + 1.5s min interval before second call
    assert clk.sleeps == [2.0, 1.5]


def test_taifex_csv_degradation_retries_once_then_preserves_old_margin(tmp_path):
    csv_body = "日期,契約,結算保證金,維持保證金,原始保證金\n20261127,臺股期貨,519000,538000,701000\n".encode("utf-8")
    client, sess, _ = _make_client([
        FakeResponse(200, csv_body),
        FakeResponse(200, csv_body),
    ])

    store = DataStore(tmp_path)
    old_latest = {"date": "2026-11-26", "TX": {"initial": 700000, "maintenance": 537000}}
    write_json_if_changed(store.margin_latest_path(), old_latest)

    cfg = PipelineConfig(
        futures=FuturesConfig(contracts=["SRF", "TX"], required_since={"TX": "1998-07-21", "SRF": "2024-07-29"}),
        margin=MarginConfig(contract_map={"臺股期貨": "TX"}, required=["TX"]),
        close=CloseConfig(min_listed_count=1, min_otc_count=1, change_warn_threshold=0.105),
        http=HttpConfig(min_domain_interval_sec=1.5, timeout_sec=30, max_retries=2, retry_backoffs_sec=[2.0, 4.0]),
    )
    changed = fetch_and_save_margin(client, store, cfg)
    assert changed is False
    assert sess.request.call_count == 2  # initial + 1 retry
    # Old latest.json is preserved untouched
    assert store.margin_latest_path().read_text(encoding="utf-8").strip().startswith('{"date":"2026-11-26"')

    # Direct fetch_json with retry_once_on_csv raises CsvDegradationError (does NOT block domain)
    client2, _, _ = _make_client([FakeResponse(200, csv_body), FakeResponse(200, csv_body)])
    with pytest.raises(CsvDegradationError):
        client2.fetch_json("https://openapi.taifex.com.tw/v1/IndexFuturesAndOptionsMargining", retry_once_on_csv=True)
    assert "taifex.com.tw" not in client2.blocked_domains


def test_batch_pause_after_every_n_requests_per_domain():
    clk = FakeClock()
    sess = MagicMock(spec=requests.Session)
    sess.cookies = MagicMock()
    sess.request.side_effect = [FakeResponse(200, b'{"ok":true}') for _ in range(5)]

    client = DomainThrottledClient(
        min_domain_interval=3.0,
        batch_pause_every=3,
        batch_pause_sec=60.0,
        session=sess,
        clock=clk.clock,
        sleeper=clk.sleep,
    )
    for i in range(4):
        client.fetch_json(f"https://www.twse.com.tw/req/{i}")
    # Separate domain does not share count or pause with twse.com.tw
    client.fetch_json("https://www.tpex.org.tw/req/0")

    # Sleeps for twse: req1(0), req2(3.0), req3(3.0), req4(60.0 after 3rd request); tpex req1(0)
    assert clk.sleeps == [3.0, 3.0, 60.0]
    assert client.request_counts == {"twse.com.tw": 4, "tpex.org.tw": 1}
