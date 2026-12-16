"""Tests for calendar-month chunking, trading-day consistency checks, and per-month backfill."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, List, Tuple
from unittest.mock import MagicMock

import pytest
import requests

from tw_market_data.config import (
    CloseConfig,
    FuturesConfig,
    HttpConfig,
    MarginConfig,
    PipelineConfig,
    load_config,
)
from tw_market_data.http_client import DomainThrottledClient
from tw_market_data.normalizers import ValidationError
from tw_market_data.pipeline import (
    catch_up_missing_days,
    fetch_and_save_close,
    iter_calendar_month_chunks,
    latest_settled_day,
    run_backfill,
    run_daily,
    validate_futures_trading_days_consistency,
)
from vendor.twsemcpserver.date_helper import TAIPEI_TZ
from tw_market_data.storage import DataStore, write_json_if_changed

FIXTURES = Path(__file__).parent / "fixtures"


@dataclass
class FakeResponse:
    status_code: int
    content: bytes


def _make_cfg() -> PipelineConfig:
    return PipelineConfig(
        futures=FuturesConfig(
            contracts=["SRF", "NYF", "TMF", "MTX", "TX"],
            required_since={
                "TX": "1998-07-21",
                "MTX": "2001-04-09",
                "TMF": "2024-07-29",
                "SRF": "2024-07-29",
            },
        ),
        margin=MarginConfig(contract_map={"臺股期貨": "TX"}, required=["TX"]),
        close=CloseConfig(min_listed_count=1, min_otc_count=1, change_warn_threshold=0.105),
        http=HttpConfig(
            min_domain_interval_sec=0.0,
            timeout_sec=30,
            max_retries=0,
            retry_backoffs_sec=[],
            batch_pause_every=100,
            batch_pause_sec=60.0,
        ),
    )


def _make_client(responses: List[FakeResponse]) -> Tuple[DomainThrottledClient, MagicMock]:
    sess = MagicMock(spec=requests.Session)
    sess.cookies = MagicMock()
    sess.request.side_effect = responses
    client = DomainThrottledClient(
        min_domain_interval=0.0,
        batch_pause_every=100,
        batch_pause_sec=60.0,
        max_retries=0,
        retry_backoffs=(),
        session=sess,
        clock=lambda: 0.0,
        sleeper=lambda _: None,
    )
    return client, sess


def _futures_csv(days: List[str]) -> bytes:
    header = (
        "交易日期,契約,到期月份(週別),開盤價,最高價,最低價,收盤價,漲跌價,漲跌%,成交量,結算價,未沖銷契約數,"
        "最後最佳買價,最後最佳賣價,歷史最高價,歷史最低價,是否因訊息面暫停交易,交易時段,價差對單式委託成交量\r\n"
    )
    rows = []
    for day in days:
        for contract in ("TX", "MTX"):
            rows.append(
                f"{day},{contract},202103  ,15000,15100,14900,15050,10,0.05%,1000,15050,50000,"
                "15040,15060,16000,14000,,一般,,\r\n"
            )
    return (header + "".join(rows)).encode("cp950")


def test_load_real_config_json():
    cfg = load_config()
    assert not hasattr(cfg.futures, "max_span_days")
    assert cfg.futures.suspended == {"SRF": [("2025-06-11", "2025-06-17")]}
    assert "SRF" not in cfg.futures.required_for("2025-06-11")
    assert "SRF" in cfg.futures.required_for("2025-06-18")
    assert cfg.http.min_domain_interval_sec == 3.0
    assert cfg.http.batch_pause_every == 100
    assert cfg.http.batch_pause_sec == 60.0


class TestCalendarMonthChunks:
    def test_non_leap_february(self):
        chunks = list(iter_calendar_month_chunks(date(2021, 1, 1), date(2021, 3, 31)))
        assert chunks == [
            (date(2021, 1, 1), date(2021, 1, 31)),
            (date(2021, 2, 1), date(2021, 2, 28)),
            (date(2021, 3, 1), date(2021, 3, 31)),
        ]

    def test_leap_year_february_and_clipped_end(self):
        chunks = list(iter_calendar_month_chunks(date(2020, 2, 1), date(2020, 3, 2)))
        assert chunks == [
            (date(2020, 2, 1), date(2020, 2, 29)),
            (date(2020, 3, 1), date(2020, 3, 2)),
        ]

    def test_mid_month_start_and_end_spanning_leap_february(self):
        chunks = list(iter_calendar_month_chunks(date(2024, 1, 15), date(2024, 4, 10)))
        assert chunks == [
            (date(2024, 1, 15), date(2024, 1, 31)),
            (date(2024, 2, 1), date(2024, 2, 29)),
            (date(2024, 3, 1), date(2024, 3, 31)),
            (date(2024, 4, 1), date(2024, 4, 10)),
        ]

    def test_single_month_mid_range_and_single_day(self):
        assert list(iter_calendar_month_chunks(date(2023, 5, 10), date(2023, 5, 20))) == [
            (date(2023, 5, 10), date(2023, 5, 20))
        ]
        assert list(iter_calendar_month_chunks(date(2026, 11, 27), date(2026, 11, 27))) == [
            (date(2026, 11, 27), date(2026, 11, 27))
        ]


class TestTradingDayConsistency:
    def test_validate_futures_matches_trading_days(self, tmp_path):
        store = DataStore(tmp_path)
        write_json_if_changed(store.trading_days_path(2020), ["2020-02-03", "2020-02-04", "2020-03-02"])
        for d in ("2020-02-03", "2020-02-04", "2020-03-02"):
            write_json_if_changed(store.futures_path(d), {"date": d})

        validate_futures_trading_days_consistency(store, date(2020, 2, 1), date(2020, 3, 2))

    def test_validate_futures_missing_date_fails_and_lists_diff(self, tmp_path):
        store = DataStore(tmp_path)
        write_json_if_changed(store.trading_days_path(2020), ["2020-02-03", "2020-02-04"])
        write_json_if_changed(store.futures_path("2020-02-03"), {"date": "2020-02-03"})

        with pytest.raises(ValidationError, match="2020-02-04"):
            validate_futures_trading_days_consistency(store, date(2020, 2, 1), date(2020, 2, 29))

    def test_validate_futures_extra_date_fails_and_lists_diff(self, tmp_path):
        store = DataStore(tmp_path)
        write_json_if_changed(store.trading_days_path(2020), ["2020-02-03"])
        write_json_if_changed(store.futures_path("2020-02-03"), {"date": "2020-02-03"})
        write_json_if_changed(store.futures_path("2020-02-04"), {"date": "2020-02-04"})

        with pytest.raises(ValidationError, match="2020-02-04"):
            validate_futures_trading_days_consistency(store, date(2020, 2, 1), date(2020, 2, 29))

    def test_fetch_and_save_close_checks_tpex_when_twse_empty(self, tmp_path):
        store = DataStore(tmp_path)
        tpex_bytes = (FIXTURES / "tpex_otc_20261127.json").read_bytes()
        twse_empty = json.dumps({"stat": "很抱歉，沒有符合條件的資料!"}).encode("utf-8")
        client, sess = _make_client([
            FakeResponse(200, twse_empty),
            FakeResponse(200, tpex_bytes),
        ])

        with pytest.raises(ValidationError, match="交易日不一致"):
            fetch_and_save_close(client, store, _make_cfg(), date(2026, 11, 27))
        assert sess.request.call_count == 2

    def test_run_daily_fails_when_listed_and_otc_disagree(self, tmp_path):
        store = DataStore(tmp_path)
        tpex_bytes = (FIXTURES / "tpex_otc_20261127.json").read_bytes()
        twse_empty = json.dumps({"stat": "很抱歉，沒有符合條件的資料!"}).encode("utf-8")
        client, _ = _make_client([
            FakeResponse(200, twse_empty),
            FakeResponse(200, tpex_bytes),
            FakeResponse(200, (FIXTURES / "taifex_margin_20261127.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "taifex_fut_20261127.cp950.csv").read_bytes()),
            FakeResponse(200, (FIXTURES / "twse_twt49u_2026.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "tpex_exdailyq_2026.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "twse_twt48u_all.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "tpex_exdailyq_2026.json").read_bytes()),
        ])

        with pytest.raises(RuntimeError, match="交易日不一致"):
            run_daily(client, store, _make_cfg(), target_date=date(2026, 11, 27))

    def test_run_backfill_commits_per_month_and_resumes_skipping_completed_month(self, tmp_path):
        store = DataStore(tmp_path)
        write_json_if_changed(store.trading_days_path(2020), ["2020-02-03", "2020-03-02"])

        # First run: Feb succeeds and triggers callback; Mar returns error HTML and fails
        client1, sess1 = _make_client([
            FakeResponse(200, _futures_csv(["2020/02/03"])),
            FakeResponse(200, '<html><script>alert("日期區間選擇錯誤")</script></html>'.encode("utf-8")),
        ])
        committed1: List[Tuple[date, date]] = []
        with pytest.raises(RuntimeError, match="日期區間"):
            run_backfill(
                client1,
                store,
                _make_cfg(),
                start_dt=date(2020, 2, 1),
                end_dt=date(2020, 3, 2),
                datasets=["futures"],
                on_month_complete=lambda s, e: committed1.append((s, e)),
            )
        assert committed1 == [(date(2020, 2, 1), date(2020, 2, 29))]
        assert store.futures_path("2020-02-03").exists()
        assert not store.futures_path("2020-03-02").exists()
        assert sess1.request.call_count == 2

        # Resume run: Feb is skipped (0 requests), only Mar is fetched
        client2, sess2 = _make_client([
            FakeResponse(200, _futures_csv(["2020/03/02"])),
        ])
        committed2: List[Tuple[date, date]] = []
        run_backfill(
            client2,
            store,
            _make_cfg(),
            start_dt=date(2020, 2, 1),
            end_dt=date(2020, 3, 2),
            datasets=["futures"],
            on_month_complete=lambda s, e: committed2.append((s, e)),
        )
        assert sess2.request.call_count == 1
        assert committed2 == [
            (date(2020, 2, 1), date(2020, 2, 29)),
            (date(2020, 3, 1), date(2020, 3, 2)),
        ]
        assert store.futures_path("2020-03-02").exists()

    def test_run_backfill_fails_when_futures_missing_a_trading_day(self, tmp_path):
        store = DataStore(tmp_path)
        write_json_if_changed(store.trading_days_path(2020), ["2020-02-03", "2020-02-04"])
        client, _ = _make_client([
            FakeResponse(200, _futures_csv(["2020/02/03"])),  # 2020-02-04 missing!
        ])
        committed: List[Tuple[date, date]] = []
        with pytest.raises(RuntimeError, match="2020-02-04"):
            run_backfill(
                client,
                store,
                _make_cfg(),
                start_dt=date(2020, 2, 1),
                end_dt=date(2020, 2, 29),
                datasets=["futures"],
                on_month_complete=lambda s, e: committed.append((s, e)),
            )
        assert committed == []


TWSE_EMPTY = json.dumps({"stat": "很抱歉，沒有符合條件的資料!"}).encode("utf-8")
TPEX_EMPTY = json.dumps({"stat": "ok", "tables": [{"data": []}]}).encode("utf-8")


class TestLatestSettledDay:
    def test_before_cutoff_uses_previous_day(self):
        now = datetime(2026, 12, 10, 9, 38, tzinfo=TAIPEI_TZ)
        assert latest_settled_day(now) == date(2026, 12, 9)

    def test_after_cutoff_uses_today(self):
        now = datetime(2026, 12, 15, 19, 30, tzinfo=TAIPEI_TZ)
        assert latest_settled_day(now) == date(2026, 12, 15)


class TestCatchUp:
    def test_fills_missing_trading_day_and_skips_non_trading_day(self, tmp_path):
        store = DataStore(tmp_path)
        client, sess = _make_client([
            # 2026-11-26 already complete -> no requests
            # 2026-11-27 (Fri) missing -> close (TWSE + TPEx) + futures
            FakeResponse(200, (FIXTURES / "twse_mi_index_20261127.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "tpex_otc_20261127.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "taifex_fut_20261127.cp950.csv").read_bytes()),
            # 2026-11-28 (Sat) -> both markets empty, no futures request
            FakeResponse(200, TWSE_EMPTY),
            FakeResponse(200, TPEX_EMPTY),
        ])
        write_json_if_changed(store.close_path("2026-11-26"), {"date": "2026-11-26", "q": {}})
        write_json_if_changed(store.futures_path("2026-11-26"), {"date": "2026-11-26"})

        changed, errors = catch_up_missing_days(client, store, _make_cfg(), date(2026, 11, 29), 3)

        assert errors == []
        assert changed is True
        assert store.close_path("2026-11-27").exists()
        assert store.futures_path("2026-11-27").exists()
        assert not store.close_path("2026-11-28").exists()
        assert sess.request.call_count == 5

    def test_error_on_one_day_is_reported_and_later_days_continue(self, tmp_path):
        store = DataStore(tmp_path)
        client, _ = _make_client([
            FakeResponse(525, b"SSL handshake failed"),  # 2026-11-28 TWSE fails (no retries in test client)
            FakeResponse(200, TWSE_EMPTY),  # 2026-11-29 TWSE
            FakeResponse(200, TPEX_EMPTY),  # 2026-11-29 TPEx
        ])

        changed, errors = catch_up_missing_days(client, store, _make_cfg(), date(2026, 11, 30), 2)

        assert len(errors) == 1 and errors[0].startswith("catch-up 2026-11-28")

    def test_run_daily_catches_up_before_non_trading_target(self, tmp_path):
        store = DataStore(tmp_path)
        client, _ = _make_client([
            FakeResponse(200, (FIXTURES / "twse_mi_index_20261127.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "tpex_otc_20261127.json").read_bytes()),
            FakeResponse(200, (FIXTURES / "taifex_fut_20261127.cp950.csv").read_bytes()),
            FakeResponse(200, TWSE_EMPTY),  # target 2026-11-28 (Sat)
            FakeResponse(200, TPEX_EMPTY),
        ])

        run_daily(client, store, _make_cfg(), target_date=date(2026, 11, 28), catchup_days=1)

        assert store.close_path("2026-11-27").exists()
        assert "2026-11-27" in store.list_trading_days(2026, 2026)
