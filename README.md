# tw-market-data

台灣上市（TWSE）、上櫃（TPEx）與期交所（TAIFEX）盤後資料自動抓取管線，正規化為統一的 **Schema v1** 靜態 JSON，透過 GitHub Pages 發佈供行動端／前端直接讀取。

## GitHub Pages 發佈網址

- Base URL：`https://rickyliu-dev.github.io/tw-market-data/`
- 資料來源分支：`data`（根目錄含 `.nojekyll`，僅存放 `/v1/` JSON 檔案）
- 程式碼分支：`main`

## 更新時間（GitHub Actions）

- **每日排程（`.github/workflows/daily.yml`）**：台灣時間週一至週五 **19:30**（UTC `11:30`）與 **21:30**（UTC `13:30`，補漏用；已完成的資料集會自動跳過不重抓）。
  - GitHub 排程常延遲或提早觸發，所以未指定日期時，目標日是「已收盤公布的最新一天」：台灣時間 17:00 前用前一天，17:00 後用當天；並會回頭檢查前 10 天，補抓缺少的收盤與期貨資料。
  - 上櫃網站偶發的 Cloudflare 521/523/525 錯誤會自動重試。
- **歷史回補（`.github/workflows/backfill.yml`）**：手動觸發（`workflow_dispatch`），支援指定 `start`、`end`（`yyyy-MM-dd`）及複選 `close` / `exright` / `futures`。依日曆月分段回補，每完成一個日曆月（含交易日一致性檢查）即 commit 並 push 至 `data` 分支；中斷重跑會自動跳過既有檔案（`force=true` 除外）。
- 兩支 workflow 共用同一個 `concurrency` group，避免同時寫入 `data` 分支；所有寫檔皆為冪等，內容相同不產生空 commit。

---

## Schema v1 檔案規格

所有日期皆為 ISO 8601（`yyyy-MM-dd`），數值皆為 JSON number（非字串），無值為 `null`，證券代號皆為字串（含英文字母如 `"00411A"`）。

### 1. `/v1/meta.json`
全站資料狀態與各資料集最新日期。

```json
{
  "schema": 1,
  "generatedAt": "2026-11-28T19:30:00+08:00",
  "lastTradingDay": "2026-11-27",
  "datasets": {
    "close": "2026-11-27",
    "futures": "2026-11-27",
    "margin": "2026-11-27",
    "exright": "2026-11-27"
  }
}
```

### 2. `/v1/trading-days/{yyyy}.json`
該年度有收盤資料的交易日陣列（升冪排序）。

```json
["2026-11-02", "2026-11-03", "..."]
```

### 3. `/v1/symbols.json`
最新一個交易日的全市場上市＋上櫃代號表（名稱已去除頭尾空白）。

```json
{
  "0050": { "n": "元大台灣50", "m": "tse" },
  "6488": { "n": "環球晶", "m": "otc" }
}
```
- `n`：證券名稱
- `m`：市場別（`"tse"` 上市 / `"otc"` 上櫃）

### 4. `/v1/close/{yyyy}/{yyyy-MM-dd}.json`
上市（TWSE `MI_INDEX` `ALLBUT0999`）＋上櫃（TPEx `afterTrading/otc` `EW`）合併每日收盤行情。非交易日不產生檔案。

```json
{
  "date": "2026-11-27",
  "fields": ["o", "h", "l", "c", "ch", "v", "s"],
  "q": {
    "0050": [103.4, 104.45, 103.05, 104.1, -0.85, 160932537, 0]
  }
}
```
- `o` / `h` / `l` / `c`：開盤／最高／最低／收盤價（元）
- `ch`：漲跌價差（元，含正負號；上市 `X` 或上櫃 `除權`/`除息`/`---` 無法比價時為 `null`）
- `v`：成交量（統一單位：**股**）
- `s`：狀態碼（`0`＝當日有成交；`1`＝當日無成交，此時 `o/h/l` 為 `null`、`c` 沿用前一交易日收盤價（若無則 `null`）、`ch=0`、`v=0`）

### 5. `/v1/exright/{yyyy}.json` 與 `/v1/exright/upcoming.json`
該年度上市（TWSE `TWT49U`）＋上櫃（TPEx `bulletin/exDailyQ`）實際除權息結果，以及今天起之除權息預告（TWSE `TWT48U_ALL` ＋ TPEx `exDailyQ` 預設回應），依日期升冪排序。

```json
[
  {
    "date": "2026-06-11",
    "code": "2330",
    "m": "tse",
    "type": "cash",
    "cash": 6.0,
    "stockPer1000": null,
    "prevClose": 2255.0,
    "refPrice": 2248.99
  }
]
```
- `date`：除權息交易日（`yyyy-MM-dd`）
- `code`：證券代號
- `m`：`"tse"` 或 `"otc"`
- `type`：`"cash"`（除息）／`"stock"`（除權）／`"both"`（除權息）
- `cash`：每股現金股利（元；無或為 0 時為 `null`；上市 `TWT49U` 僅在 `息` 時以 `權值+息值` 填入，`權`/`權息` 為 `null`）
- `stockPer1000`：每仟股無償配股股數（無或為 0 時為 `null`；上市 `TWT49U` 為 `null`，預告 `TWT48U_ALL` 由無償配股率換算）
- `prevClose`：除權息前收盤價（預告未收盤時為 `null`）
- `refPrice`：除權息參考價（預告未收盤時為 `null`）

### 6. `/v1/futures/{yyyy}/{yyyy-MM-dd}.json`
期交所 `futDataDown`（CP950 CSV）每日日盤（`一般` 時段）單式月契約行情，追蹤契約設定於 `config.json`（預設 `["SRF", "NYF", "TMF", "MTX", "TX"]`，排除盤後列、價差列與週契約）。

- **必要契約驗證（`futures.requiredSince` 與 `futures.suspended`）**：依查詢日期動態檢查，只有 `查詢日期 >= 上市日` 且不在暫停交易區間內的契約為必要（`TX`: `1998-07-21`、`MTX`: `2001-04-09`、`TMF`: `2024-07-29`、`SRF`: `2024-07-29`；`NYF` 不列為必要）。
  - 例外暫停交易區間（`futures.suspended`）：如 `SRF` 於 `2025-06-11` ～ `2025-06-17` 因標的 `0050` 辦理 1 拆 4 分割暫停交易 5 個交易日。**後續抓取個股／ETF 股價或期貨前，建議先查詢標的分割／反分割與暫停交易時程。**

```json
{
  "date": "2026-11-27",
  "SRF": {
    "202612": { "settle": 92.75, "close": 92.75, "oi": 20834 }
  },
  "NYF": {},
  "TMF": {},
  "MTX": {},
  "TX": {}
}
```
- `settle`：結算價（`-` 為 `null`）
- `close`：收盤價（`-` 為 `null`）
- `oi`：未沖銷契約數（整數，`-` 為 `null`）

### 7. `/v1/margin/latest.json` 與 `/v1/margin/history/{yyyy-MM-dd}.json`
期交所 OpenAPI `IndexFuturesAndOptionsMargining` 指數期貨保證金（元，整數），精確比對 `臺股期貨 → TX`、`小型臺指 → MTX`、`微型臺指期貨 → TMF`。

```json
{
  "date": "2026-11-27",
  "TX": { "initial": 701000, "maintenance": 538000 },
  "MTX": { "initial": 175250, "maintenance": 134500 },
  "TMF": { "initial": 35050, "maintenance": 26900 }
}
```

---

## 本機開發與測試

```bash
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest -v
```

## 授權與第三方程式碼

本專案部分解析與端點工具（`vendor/twsemcpserver/`）參考並改寫自 [`twjackysu/TWSEMCPServer`](https://github.com/twjackysu/TWSEMCPServer)（MIT License），完整授權條文見 [`vendor/twsemcpserver/LICENSE`](vendor/twsemcpserver/LICENSE)。
