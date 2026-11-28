# Vendored Code from `twjackysu/TWSEMCPServer`

The files in this directory are copied or minimally adapted from
[twjackysu/TWSEMCPServer](https://github.com/twjackysu/TWSEMCPServer)
(MIT License; see [`LICENSE`](./LICENSE)).

Only the parsing helpers, column lookup utilities, and upstream endpoint
definitions needed by this repository's market data pipeline are included:

- `parse.py` ← `utils/parse.py`
- `date_helper.py` ← `utils/date_helper.py`
- `columns.py` ← `sources/columns.py`
- `taifex_csv.py` ← `utils/taifex.py`
- `endpoints.py` ← constants and HTML tag stripper from:
  - `sources/twse/mi_index.py`
  - `sources/tpex/daily_quotes.py`
  - `sources/twse/twt49u.py`
  - `sources/tpex/ex_daily_q.py`
  - `sources/taifex/daily_report.py`
  - `tools/trading/dividend_schedule.py`
  - `tools/taifex/margin.py`
