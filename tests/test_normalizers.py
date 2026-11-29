"""Normalization and validation tests using real exchange response fixtures."""

from __future__ import annotations

import copy
import json
from datetime import date
from pathlib import Path

import pytest

from tw_market_data.config import CloseConfig, FuturesConfig, MarginConfig
from tw_market_data.http_client import UpstreamResponseError
from tw_market_data.normalizers import (
    ValidationError,
    merge_exright,
    normalize_close,
    normalize_exright_tpex,
    normalize_exright_twse,
    normalize_exright_upcoming,
    normalize_futures_csv,
    normalize_margin,
)
from vendor.twsemcpserver.columns import UpstreamFormatError

FIXTURES = Path(__file__).parent / "fixtures"


def _load_json(name: str):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _relaxed_close_cfg() -> CloseConfig:
    return CloseConfig(min_listed_count=1, min_otc_count=1, change_warn_threshold=0.105)


class TestCloseNormalization:
    def test_real_fixtures_html_signs_x_untraded_and_alphanumeric(self):
        twse = _load_json("twse_mi_index_20261127.json")
        tpex = _load_json("tpex_otc_20261127.json")
        prev_close = {"00707R": 32.5, "00870B": 27.2}

        result = normalize_close(date(2026, 11, 27), twse, tpex, prev_close, _relaxed_close_cfg())
        assert result is not None
        close_doc, symbols, warnings = result

        assert close_doc["date"] == "2026-11-27"
        assert close_doc["fields"] == ["o", "h", "l", "c", "ch", "v", "s"]
        q = close_doc["q"]

        # HTML negative sign on 0050, volume in shares
        assert q["0050"] == [92.8, 93.0, 91.6, 92.4, -0.45, 111385656, 0]
        # HTML positive sign on 2330 with thousands separator in price
        assert q["2330"] == [2145.0, 2180.0, 2135.0, 2180.0, 35.0, 42505491, 0]
        # Flat <p> </p>
        assert q["0052"] == [53.45, 53.8, 52.85, 53.45, 0.0, 28234995, 0]
        # HTML <p>X</p> (ex-right no comparison) -> ch is None
        assert q["00625K"] == [7.7, 7.7, 7.7, 7.7, None, 10000, 0]
        # Untraded TWSE "--" -> o/h/l None, c carried from prev_close, ch=0, v=0, s=1
        assert q["00707R"] == [None, None, None, 32.5, 0, 0, 1]
        # Alphanumeric listed & OTC codes preserved as strings
        assert q["00400A"] == [11.22, 11.22, 10.96, 11.03, -0.14, 23581354, 0]
        assert q["00411A"] == [8.15, 8.31, 8.12, 8.31, 0.11, 1965000, 0]
        assert q["6488"] == [517.0, 526.0, 505.0, 511.0, -7.0, 5030000, 0]
        # Untraded TPEx "----" / "---" -> carry forward previous c, s=1
        assert q["00870B"] == [None, None, None, 27.2, 0, 0, 1]

        # Symbols map with trimmed names and market codes
        assert symbols["0050"] == {"n": "元大台灣50", "m": "tse"}
        assert symbols["6488"] == {"n": "環球晶", "m": "otc"}
        assert symbols["00411A"] == {"n": "主動統一前沿科技", "m": "otc"}
        assert warnings == []

    def test_untraded_without_prev_day_sets_c_to_none(self):
        twse = _load_json("twse_mi_index_20261127.json")
        tpex = _load_json("tpex_otc_20261127.json")
        close_doc, _, _ = normalize_close(date(2026, 11, 27), twse, tpex, {}, _relaxed_close_cfg())
        assert close_doc["q"]["00707R"] == [None, None, None, None, 0, 0, 1]
        assert close_doc["q"]["00870B"] == [None, None, None, None, 0, 0, 1]

    def test_tpex_exright_change_and_spaced_sign_and_large_change_warning(self):
        twse = _load_json("twse_mi_index_20261127.json")
        tpex = copy.deepcopy(_load_json("tpex_otc_20261127.json"))
        # Inject TPEx "除息", spaced sign "- 0.19", and >10.5% jump
        tpex["tables"][0]["data"].extend([
            ["1111", "  測試除息  ", "50.00", "除息", "49.50", "50.50", "49.00", "10,000", "0", "1", "0", "0", "0", "0", "0", "0", "0"],
            ["2222", "測試早期負號", "8.00", "- 0.19", "8.03", "8.10", "8.00", "31,000", "0", "1", "0", "0", "0", "0", "0", "0", "0"],
            ["3333", "測試漲超幅", "112.00", "+12.00", "100.00", "112.00", "100.00", "5,000", "0", "1", "0", "0", "0", "0", "0", "0", "0"],
        ])
        close_doc, symbols, warnings = normalize_close(date(2026, 11, 27), twse, tpex, {}, _relaxed_close_cfg())
        assert close_doc["q"]["1111"][4] is None
        assert symbols["1111"]["n"] == "測試除息"
        assert close_doc["q"]["2222"][4] == pytest.approx(-0.19)
        assert len(warnings) == 1 and "3333" in warnings[0]

    def test_non_trading_day_returns_none(self):
        res = normalize_close(
            date(2026, 11, 28),
            {"stat": "很抱歉，沒有符合條件的資料!"},
            {"stat": "ok", "tables": [{"data": []}]},
            {},
            _relaxed_close_cfg(),
        )
        assert res is None

    def test_listed_otc_mismatch_raises_validation_error(self):
        twse = _load_json("twse_mi_index_20261127.json")
        tpex = _load_json("tpex_otc_20261127.json")

        # Listed has data, OTC has no data (empty data list) -> error, not holiday
        with pytest.raises(ValidationError, match="交易日不一致"):
            normalize_close(
                date(2026, 11, 27),
                twse,
                {"stat": "ok", "date": "20261127", "tables": [{"data": []}]},
                {},
                _relaxed_close_cfg(),
            )

        # OTC has data, Listed has no data -> error, not holiday
        with pytest.raises(ValidationError, match="交易日不一致"):
            normalize_close(
                date(2026, 11, 27),
                {"stat": "很抱歉，沒有符合條件的資料!"},
                tpex,
                {},
                _relaxed_close_cfg(),
            )

    def test_validation_rejects_low_counts_and_date_mismatch(self):
        twse = _load_json("twse_mi_index_20261127.json")
        tpex = _load_json("tpex_otc_20261127.json")

        # Count threshold check
        strict_cfg = CloseConfig(min_listed_count=900, min_otc_count=600, change_warn_threshold=0.105)
        with pytest.raises(ValidationError, match="上市收盤筆數不足"):
            normalize_close(date(2026, 11, 27), twse, tpex, {}, strict_cfg)

        # Date mismatch check
        with pytest.raises(ValidationError, match="回傳日期"):
            normalize_close(date(2026, 11, 26), twse, tpex, {}, _relaxed_close_cfg())

        # TPEx date mismatch
        bad_tpex = copy.deepcopy(tpex)
        bad_tpex["date"] = "20261126"
        with pytest.raises(ValidationError, match="上櫃 afterTrading/otc 回傳日期"):
            normalize_close(date(2026, 11, 27), twse, bad_tpex, {}, _relaxed_close_cfg())


class TestExRightNormalization:
    def test_twse_twt49u_and_tpex_exdailyq_merge(self):
        twse_items = normalize_exright_twse(_load_json("twse_twt49u_2026.json"))
        tpex_items = normalize_exright_tpex(_load_json("tpex_exdailyq_2026.json"))
        merged = merge_exright(twse_items, tpex_items)

        # Sorted ascending by date
        dates = [x["date"] for x in merged]
        assert dates == sorted(dates)

        by_key = {(x["code"], x["m"]): x for x in merged}
        # TWSE cash
        tsmc = by_key[("2330", "tse")]
        assert tsmc == {
            "date": "2026-03-17",
            "code": "2330",
            "m": "tse",
            "type": "cash",
            "cash": pytest.approx(6.000035),
            "stockPer1000": None,
            "prevClose": 1845.0,
            "refPrice": 1838.99,
        }
        # TWSE stock ("權") -> cash and stockPer1000 both None
        assert by_key[("2442", "tse")]["type"] == "stock"
        assert by_key[("2442", "tse")]["cash"] is None
        assert by_key[("2442", "tse")]["stockPer1000"] is None
        # TWSE both ("權息") -> cash and stockPer1000 both None
        assert by_key[("6592", "tse")]["type"] == "both"
        assert by_key[("6592", "tse")]["cash"] is None
        assert by_key[("6592", "tse")]["stockPer1000"] is None
        # TPEx cash / stock / both, 0 -> None
        assert by_key[("00950B", "otc")]["type"] == "cash"
        assert by_key[("00950B", "otc")]["cash"] == pytest.approx(0.054)
        assert by_key[("00950B", "otc")]["stockPer1000"] is None
        assert by_key[("5704", "otc")]["type"] == "stock"
        assert by_key[("5704", "otc")]["cash"] is None
        assert by_key[("8074", "otc")]["type"] == "both"
        assert by_key[("8074", "otc")]["cash"] == pytest.approx(1.1)

    def test_tpex_pre_2016_extra_column_found_by_name(self):
        tpex = copy.deepcopy(_load_json("tpex_exdailyq_2026.json"))
        fields = tpex["tables"][0]["fields"]
        # Insert 員工紅利轉增資 before 現金增資股數 (as TPEx does for ranges starting before 2016)
        idx = fields.index("現金增資股數")
        tpex["tables"][0]["fields"] = fields[:idx] + ["員工紅利轉增資"] + fields[idx:]
        row = tpex["tables"][0]["data"][0]
        row_with_extra = row[:idx] + ["2369.00"] + row[idx:]
        row_with_extra[fields.index("每仟股無償配股")] = "126.40329728"
        tpex["tables"][0]["data"] = [row_with_extra]

        items = normalize_exright_tpex(tpex)
        assert len(items) == 1
        assert items[0]["stockPer1000"] == pytest.approx(126.40329728)

    def test_upcoming_combines_twt48u_and_tpex_and_filters_past_dates(self):
        twt48u = _load_json("twse_twt48u_all.json")
        # 009817 is 1151126 (2026-11-26) -> filtered out when today is 2026-11-28
        tpex_default = copy.deepcopy(_load_json("tpex_exdailyq_2026.json"))
        tpex_default["tables"][0]["data"] = [tpex_default["tables"][0]["data"][0]]
        tpex_default["tables"][0]["data"][0][0] = "115/11/30"

        upcoming = normalize_exright_upcoming(twt48u, tpex_default, date(2026, 11, 28))
        codes = [x["code"] for x in upcoming]
        assert "009817" not in codes
        assert "00939" in codes and "00400A" in codes and "00950B" in codes
        item_939 = next(x for x in upcoming if x["code"] == "00939")
        assert item_939 == {
            "date": "2026-12-01",
            "code": "00939",
            "m": "tse",
            "type": "cash",
            "cash": pytest.approx(0.15),
            "stockPer1000": None,
            "prevClose": None,
            "refPrice": None,
        }
        item_400a = next(x for x in upcoming if x["code"] == "00400A")
        assert item_400a["cash"] is None


class TestFuturesNormalization:
    @staticmethod
    def _cfg() -> FuturesConfig:
        return FuturesConfig(
            contracts=["SRF", "NYF", "TMF", "MTX", "TX"],
            required_since={
                "TX": "1998-07-21",
                "MTX": "2001-04-09",
                "TMF": "2024-07-29",
                "SRF": "2024-07-29",
            },
            suspended={
                "SRF": [("2025-06-11", "2025-06-17")],
            },
        )

    def test_cp950_csv_excludes_after_hours_spreads_and_weeklies(self):
        body = (FIXTURES / "taifex_fut_20261127.cp950.csv").read_bytes()
        per_day = normalize_futures_csv(body, self._cfg())

        assert list(per_day.keys()) == ["2026-11-27"]
        doc = per_day["2026-11-27"]
        assert doc["date"] == "2026-11-27"
        assert set(doc.keys()) >= {"date", "SRF", "TMF", "MTX", "TX"}

        # Every month key must match ^\d{6}$ (no spreads with "/" and no weekly "W")
        for c in ("SRF", "NYF", "TMF", "MTX", "TX"):
            if c in doc:
                for month, vals in doc[c].items():
                    assert len(month) == 6 and month.isdigit()
                    assert set(vals.keys()) == {"settle", "close", "oi"}

        # Real 202612 values from 2026-11-27 regular session (not 盤後!)
        assert doc["SRF"]["202612"] == {"settle": 92.75, "close": 92.75, "oi": 20834}
        assert doc["TMF"]["202612"] == {"settle": 39350.0, "close": 39356.0, "oi": 57060}

    def test_only_after_hours_session_produces_no_day(self):
        csv_text = (
            "交易日期,契約,到期月份(週別),開盤價,最高價,最低價,收盤價,漲跌價,漲跌%,成交量,結算價,未沖銷契約數,"
            "最後最佳買價,最後最佳賣價,歷史最高價,歷史最低價,是否因訊息面暫停交易,交易時段,價差對單式委託成交量\r\n"
            "2026/11/27,TX,202612  ,39000,39100,38900,39050,-10,-0.03%,1000,-,-,39040,39060,40000,30000,,盤後,,\r\n"
        ).encode("cp950")
        assert normalize_futures_csv(csv_text, self._cfg()) == {}

    def test_html_error_and_unexpected_html_raise_upstream_error(self, caplog):
        cfg = self._cfg()

        # UTF-8 alert("日期區間選擇錯誤") HTML -> raises UpstreamResponseError
        utf8_err = '<!DOCTYPE HTML><html><script>alert("日期區間選擇錯誤");</script></html>'.encode("utf-8")
        with pytest.raises(UpstreamResponseError, match="日期區間"):
            normalize_futures_csv(utf8_err, cfg)

        # CP950 日期區間 / 錯誤 HTML -> raises UpstreamResponseError
        cp950_err = "<html><body>查詢條件錯誤：日期區間超過上限</body></html>".encode("cp950")
        with pytest.raises(UpstreamResponseError, match="錯誤"):
            normalize_futures_csv(cp950_err, cfg)

        # Other HTML (no alert/日期區間/錯誤) -> logs first 200 chars AND raises UpstreamResponseError (not holiday)
        other_html = ("<!DOCTYPE HTML><html><body>" + "X" * 300 + "</body></html>").encode("utf-8")
        with caplog.at_level("ERROR"):
            with pytest.raises(UpstreamResponseError, match="非預期 HTML"):
                normalize_futures_csv(other_html, cfg)
        assert "非預期 HTML" in caplog.text

    def test_required_since_date_rules(self):
        cfg = self._cfg()

        header = (
            "交易日期,契約,到期月份(週別),開盤價,最高價,最低價,收盤價,漲跌價,漲跌%,成交量,結算價,未沖銷契約數,"
            "最後最佳買價,最後最佳賣價,歷史最高價,歷史最低價,是否因訊息面暫停交易,交易時段,價差對單式委託成交量\r\n"
        )
        def _row(day: str, contract: str) -> str:
            return f"{day},{contract},202408  ,22000,22100,21900,22050,10,0.05%,1000,22050,50000,22040,22060,23000,20000,,一般,,\r\n"

        # Before TMF/SRF launch (2024-07-26 < 2024-07-29): TX + MTX only -> passes (NYF not required)
        pre_launch = (header + _row("2024/07/26", "TX") + _row("2024/07/26", "MTX")).encode("cp950")
        res_pre = normalize_futures_csv(pre_launch, cfg)
        assert set(res_pre["2024-07-26"].keys()) == {"date", "MTX", "TX"}

        # On TMF/SRF launch day (2024-07-29): missing TMF/SRF -> raises ValidationError
        launch_missing = (header + _row("2024/07/29", "TX") + _row("2024/07/29", "MTX")).encode("cp950")
        with pytest.raises(ValidationError, match="SRF"):
            normalize_futures_csv(launch_missing, cfg)

        # On launch day with TX, MTX, TMF, SRF (no NYF) -> passes
        launch_ok = (
            header + _row("2024/07/29", "TX") + _row("2024/07/29", "MTX")
            + _row("2024/07/29", "TMF") + _row("2024/07/29", "SRF")
        ).encode("cp950")
        res_launch = normalize_futures_csv(launch_ok, cfg)
        assert set(res_launch["2024-07-29"].keys()) == {"date", "SRF", "TMF", "MTX", "TX"}

        # After launch day (2026-11-27): missing SRF -> raises ValidationError
        post_missing = (
            header + _row("2026/11/27", "TX") + _row("2026/11/27", "MTX") + _row("2026/11/27", "TMF")
        ).encode("cp950")
        with pytest.raises(ValidationError, match="SRF"):
            normalize_futures_csv(post_missing, cfg)

        # During SRF split suspension (2025-06-11..2025-06-17): missing SRF -> passes
        for susp_day in ("2025/06/11", "2025/06/17"):
            susp_csv = (
                header + _row(susp_day, "TX") + _row(susp_day, "MTX") + _row(susp_day, "TMF")
            ).encode("cp950")
            res_susp = normalize_futures_csv(susp_csv, cfg)
            assert set(res_susp[susp_day.replace("/", "-")].keys()) == {"date", "TMF", "MTX", "TX"}

        # Day before / after SRF suspension (2025-06-10, 2025-06-18): missing SRF -> raises ValidationError
        for active_day in ("2025/06/10", "2025/06/18"):
            active_missing = (
                header + _row(active_day, "TX") + _row(active_day, "MTX") + _row(active_day, "TMF")
            ).encode("cp950")
            with pytest.raises(ValidationError, match="SRF"):
                normalize_futures_csv(active_missing, cfg)


class TestMarginNormalization:
    def test_exact_match_excludes_customized_mtx(self):
        raw = _load_json("taifex_margin_20261127.json")
        cfg = MarginConfig(
            contract_map={"臺股期貨": "TX", "小型臺指": "MTX", "微型臺指期貨": "TMF"},
            required=["TX", "MTX", "TMF"],
        )
        doc = normalize_margin(raw, cfg)
        assert doc == {
            "date": "2026-11-27",
            "TX": {"initial": 701000, "maintenance": 538000},
            "MTX": {"initial": 175250, "maintenance": 134500},
            "TMF": {"initial": 35050, "maintenance": 26900},
        }

    def test_missing_required_contract_raises(self):
        raw = [x for x in _load_json("taifex_margin_20261127.json") if x["Contract"] != "微型臺指期貨"]
        cfg = MarginConfig(
            contract_map={"臺股期貨": "TX", "小型臺指": "MTX", "微型臺指期貨": "TMF"},
            required=["TX", "MTX", "TMF"],
        )
        with pytest.raises(ValidationError, match="TMF"):
            normalize_margin(raw, cfg)

    def test_renamed_column_raises_upstream_format_error(self):
        bad_twt = copy.deepcopy(_load_json("twse_twt49u_2026.json"))
        bad_twt["fields"][0] = "日期改名"
        with pytest.raises(UpstreamFormatError, match="資料日期"):
            normalize_exright_twse(bad_twt)
