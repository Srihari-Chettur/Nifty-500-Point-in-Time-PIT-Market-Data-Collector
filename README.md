# Nifty 500 Point-in-Time (PIT) Market Data Collector (Phase 1)

A standalone Python pipeline for building a survivorship-bias-free **Nifty 500 Point-in-Time (PIT)** constituent universe (`2015-01-01` to present) and collecting validated **daily (`day`)** and **5-minute (`5minute`)** OHLCV market data via the **Zerodha Kite Connect** Historical Data API.

This repository covers **Phase 1 (Data Collection & Validation)** only and is intentionally decoupled from any backtesting engine or strategy logic.

---

## Features

- **Survivorship-Bias-Free PIT Universe (`pit_builder.py`)**
  - Combines NSE Indices press releases (`niftyindices.com/media`), Wayback Machine historical `ind_nifty500list.csv` / `ind_cnx500list.csv` snapshots (`2010`–`2026`), archived `EQUITY_L.csv` ISIN mappings, and the current `ind_nifty500list.csv`.
  - Tracks companies by **ISIN** across face-value splits and ISIN migrations (`isin_migration_to_*` / `isin_migration_from_*`) rather than fragile symbol strings.
  - Records date confidence labels (`press_release_exact`, `interpolated_snapshot_adjacent`, `interpolated_long_gap`, `left_censored`, `still_active`).
- **Strict Kite Instrument Mapping (`instruments.py`)**
  - Matches PIT symbols against Kite Connect's NSE instrument master (`segment == "NSE"`, `instrument_type` in `EQ`, `REIT`, `INVIT`), handling NSE series suffixes (`-BE`, `-BZ`, `-RR`, etc.) without silently substituting unrelated companies.
  - Flags delisted or unavailable historical stocks separately (`DELISTED_OR_UNAVAILABLE_ON_KITE`).
- **Reliable, Resumable Historical Downloader (`downloader.py`, `db.py`)**
  - Throttled to **<= 3 requests/second** (`RateLimiter`) with exponential backoff on transient timeouts/rate limits.
  - Splits requests within Kite Connect limits: **`<= 1,900` days** per `day` request and **`<= 95` days** per `5minute` request.
  - Checkpoints every chunk in SQLite (`data/download_state.db`) for safe resumption and incremental updates.
  - Preserves IST (`+05:30`, `Asia/Kolkata`) timestamps and detects overlapping-timestamp OHLCV conflicts without silently overwriting existing candles (`outputs/download_conflicts.csv`).
- **Calendar-Aware Validation & Completeness Reporting (`validator.py`, `reporter.py`)**
  - Infers regular NSE trading days from downloaded daily candles (`>= 10%` universe participation) so weekends, exchange holidays, and rare low-participation sessions are not misclassified as missing data.
  - Checks duplicate timestamps, invalid OHLC relationships, non-positive prices, unexpected zero-volume daily bars, and partial intraday sessions without fabricating or interpolating missing candles.

---

## Project Structure

```text
Backtest Engine/
├── .gitignore
├── README.md
├── pyproject.toml
├── key.env                          # Local API credentials (gitignored)
├── ind_nifty500list.csv             # Current official Nifty 500 constituent list
├── build_nifty500_pit_dataset.ipynb # Reference notebook for PIT reconstruction
├── run_pit_builder.py               # CLI: build PIT membership & company manifest
├── run_kite_downloader.py           # CLI: instruments, download, and validate stages
├── nifty500_collector/
│   ├── __init__.py
│   ├── config.py                    # key.env / .env loader & Kite session generator
│   ├── pit_builder.py               # Press release + Wayback PIT universe builder
│   ├── instruments.py               # Kite NSE master loader & symbol matcher
│   ├── db.py                        # SQLite chunk state & API error tracking
│   ├── downloader.py                # Chunked, rate-limited Kite downloader
│   ├── validator.py                 # Calendar-aware completeness & OHLCV checks
│   └── reporter.py                  # Collection summary JSON/Markdown generator
├── tests/
│   └── test_pit_and_downloader.py   # Unit tests (mocked Kite client)
├── outputs/                         # Generated PIT lists, mappings, and QA reports
│   ├── pit_company_list.csv
│   ├── membership_intervals.csv
│   ├── pit_events_raw.csv
│   ├── instrument_mapping.csv
│   ├── missing_data_report.csv
│   ├── data_validation_report.csv
│   ├── collection_summary.json
│   └── collection_summary.md
└── data/                            # Downloaded OHLCV & caches (gitignored, ~10 GB)
    ├── daily/SYMBOL.csv
    ├── 5minute/SYMBOL.csv
    ├── pit_cache/
    ├── kite_nse_instruments.csv
    └── download_state.db
```

---

## Setup

### 1. Python Environment

Requires Python 3.9+ (developed and tested on Python 3.14):

```bash
python3 -m venv --system-site-packages .venv
.venv/bin/pip install pandas pypdf kiteconnect python-dotenv requests pytest
```

### 2. Kite Connect Credentials (`key.env` or `.env`)

Never store API keys or tokens in source code. Add your Kite Connect credentials to `key.env` (or `.env`), both of which are gitignored:

```env
KITE_API_KEY=your_api_key
KITE_API_SECRET=your_api_secret
```

Exchange a fresh Kite login `request_token` for a daily `KITE_ACCESS_TOKEN` (saved back to `key.env`):

```bash
.venv/bin/python run_kite_downloader.py --generate-token "<request_token>"
```

*(Alternatively, set `KITE_ACCESS_TOKEN=...` directly in `key.env`.)*

---

## Usage

### 1. Build the Point-in-Time (PIT) Company List

```bash
.venv/bin/python run_pit_builder.py
# Or rebuild offline from cached press releases / snapshots / EQUITY_L.csv:
.venv/bin/python run_pit_builder.py --use-cache-only
```

Outputs `outputs/membership_intervals.csv`, `outputs/pit_company_list.csv`, and `outputs/pit_events_raw.csv`.

### 2. Map & Validate Instruments Against Kite NSE Master

```bash
.venv/bin/python run_kite_downloader.py --stage instruments
```

Review `outputs/instrument_mapping.csv` (`MATCHED`, `DELISTED_OR_UNAVAILABLE_ON_KITE`, or ambiguous flags) before running bulk downloads.

### 3. Download Historical Candles (`day` and `5minute`)

```bash
# Download daily candles (recommended first to establish the trading calendar)
.venv/bin/python run_kite_downloader.py --stage download --intervals day --start-date 2015-01-01

# Download 5-minute candles (resumable via data/download_state.db)
.venv/bin/python run_kite_downloader.py --stage download --intervals 5minute --start-date 2015-01-01
```

Each output CSV (`data/daily/SYMBOL.csv` and `data/5minute/SYMBOL.csv`) contains:

`timestamp,open,high,low,close,volume,symbol,interval`

### 4. Validate Completeness & Data Integrity

```bash
.venv/bin/python run_kite_downloader.py --stage validate --start-date 2015-01-01
```

Generates `outputs/missing_data_report.csv`, `outputs/data_validation_report.csv`, `outputs/collection_summary.json`, and `outputs/collection_summary.md`.

---

## Verified Phase 1 Collection Results (`2015-01-01` to `2026-12-18`)

| Metric | Daily (`day`) | Intraday (`5minute`) |
| :--- | :--- | :--- |
| Historical constituents identified | `917` unique (`923` PIT rows) | `917` unique (`923` PIT rows) |
| Matched & downloaded on Kite | `806` unique symbols (`500/500` active) | `806` unique symbols (`500/500` active) |
| Unavailable / delisted on Kite | `111` | `111` |
| Complete over PIT trading window | `799` | `375` |
| Partial coverage | `7` | `431` |
| Earliest available candle | `2015-01-01` | `2015-02-02` |
| Latest available candle | `2026-12-18` | `2026-12-18` |
| Total candles collected | `1,962,469` | `145,087,498` |
| API errors / chunk conflicts | `0` / `0` | `0` / `0` |

### Known Data Characteristics (Preserved Raw & Logged)

- **Delisted symbols (`111`)**: Historical constituents no longer present in Kite Connect's NSE instrument master are tagged `UNAVAILABLE_ON_KITE`.
- **Intraday inception (`2015-02-02`)**: Kite Connect's NSE 5-minute history begins on `2015-02-02` (vs. `2015-01-01` for daily).
- **`2016-01-01` 5-minute gap**: `417` of the `431` partial `5minute` stocks miss only `2016-01-01` in Kite's 5-minute feed.
- **Zero-OHLC / partial session artifacts**: Raw candles are never altered or interpolated; `NON_POSITIVE_PRICE` (`32,909` early 5-minute bars across `324` files; `8` daily bars in `1` file), `INVALID_OHLC_RELATIONSHIP` (`116` 5-minute bars across `116` files), `UNEXPECTED_ZERO_VOLUME_DAILY` (`43` bars across `39` files), and `PARTIAL_INTRADAY_SESSION_DAYS` (`13,246` session-days) are logged in `outputs/data_validation_report.csv`.

---

## Testing

```bash
.venv/bin/pytest -v
```
