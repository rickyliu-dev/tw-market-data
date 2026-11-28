# tw-market-data

台灣證交所（TWSE）、櫃買中心（TPEx）、期交所（TAIFEX）與 MIS 端點探測與市場資料儲存庫。

## Workflow

- `.github/workflows/probe.yml`：手動觸發（`workflow_dispatch`）或台灣時間每天 19:30（UTC 11:30）執行 `probe.py`。
