"""Upstream endpoint URLs, field sets, and HTML tag stripping.

Vendored from twjackysu/TWSEMCPServer (sources/twse/mi_index.py, sources/tpex/daily_quotes.py,
sources/twse/twt49u.py, sources/tpex/ex_daily_q.py, sources/taifex/daily_report.py,
tools/trading/dividend_schedule.py, tools/taifex/margin.py), MIT License.
"""

import re

# TWSE MI_INDEX
MI_INDEX_URL = "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX"
MI_INDEX_QUOTE_TABLE_MARK = "每日收盤行情"
MI_INDEX_QUOTE_FIELDS = (
    "證券代號", "證券名稱", "成交股數", "開盤價", "最高價", "最低價", "收盤價", "漲跌(+/-)", "漲跌價差",
)

# TPEx afterTrading/otc
TPEX_DAILY_QUOTES_URL = "https://www.tpex.org.tw/www/zh-tw/afterTrading/otc"
TPEX_STOCKS_AND_ETFS = "EW"
TPEX_DAILY_QUOTE_FIELDS = (
    "代號", "名稱", "收盤", "漲跌", "開盤", "最高", "最低", "成交股數",
)

# TWSE TWT49U (ex-right/dividend history) & TWT48U_ALL (upcoming schedule)
TWT49U_URL = "https://www.twse.com.tw/rwd/zh/exRight/TWT49U"
TWT49U_FIELDS = ("資料日期", "股票代號", "除權息前收盤價", "除權息參考價", "權值+息值", "權/息")
TWT48U_ALL_URL = "https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL"

# TPEx bulletin/exDailyQ (ex-right/dividend history & default upcoming)
TPEX_EX_DAILY_Q_URL = "https://www.tpex.org.tw/www/zh-tw/bulletin/exDailyQ"
TPEX_EX_DAILY_Q_FIELDS = (
    "除權息日期", "代號", "除權息前收盤價", "除權息參考價", "權/息", "現金股利", "每仟股無償配股",
)

# TAIFEX futDataDown & IndexFuturesAndOptionsMargining
TAIFEX_FUT_DATA_DOWN_URL = "https://www.taifex.com.tw/cht/3/futDataDown"
TAIFEX_ALL_CONTRACTS = "all"
TAIFEX_REGULAR_SESSION = "一般"
TAIFEX_FUTURES_FIELDS = ("交易日期", "契約", "到期月份(週別)", "收盤價", "結算價", "未沖銷契約數", "交易時段")
TAIFEX_INDEX_MARGIN_URL = "https://openapi.taifex.com.tw/v1/IndexFuturesAndOptionsMargining"

_TAG_RE = re.compile(r"<[^>]+>")


def strip_tags(value) -> str:
    """Strip HTML tags from a cell: '<p style= color:red>+</p>' -> '+'."""
    return _TAG_RE.sub("", str(value)).strip()
