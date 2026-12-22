"""Data quality validation and calendar-aware missing-data checks."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Dict, List, Set, Tuple

import pandas as pd

from .db import DownloadStateDB
from .downloader import INTERVAL_SUBDIR


def infer_nse_trading_days(daily_dir: Path) -> Set[str]:
    """Infer regular NSE trading dates from downloaded daily candles.

    Weekends, exchange holidays, and rare low-participation special sessions
    (e.g., <10% of downloaded symbols having a daily bar) are excluded so they
    do not falsely flag the broader universe as missing data.
    """
    if not daily_dir.exists():
        return set()
    files = list(daily_dir.glob("*.csv"))
    if not files:
        return set()

    date_counts: Dict[str, int] = {}
    for fp in files:
        try:
            df = pd.read_csv(fp, usecols=["timestamp"])
            for dt in pd.to_datetime(df["timestamp"]).dt.strftime("%Y-%m-%d").unique():
                date_counts[dt] = date_counts.get(dt, 0) + 1
        except Exception:
            continue

    min_symbols = max(1, int(0.10 * len(files))) if len(files) >= 20 else 1
    return {dt for dt, cnt in date_counts.items() if cnt >= min_symbols}


def validate_symbol_candles(
    csv_path: Path,
    symbol: str,
    interval: str,
) -> Tuple[Dict[str, object], List[Dict[str, object]], Set[str]]:
    """Validate OHLCV rules, duplicates, negative/zero prices, and gaps in one pass."""
    issues: List[Dict[str, object]] = []
    empty_summary = {
        "symbol": symbol,
        "interval": interval,
        "total_candles": 0,
        "first_candle_date": "",
        "last_candle_date": "",
        "duplicate_timestamps": 0,
        "invalid_ohlc_count": 0,
        "non_positive_price_count": 0,
        "zero_volume_count": 0,
        "partial_intraday_days": 0,
    }
    if not csv_path.exists():
        return empty_summary, issues, set()

    df = pd.read_csv(csv_path)
    if df.empty:
        return empty_summary, issues, set()

    ts = pd.to_datetime(df["timestamp"])
    dup_mask = df.duplicated(subset=["timestamp"])
    dup_cnt = int(dup_mask.sum())
    if dup_cnt:
        issues.append(
            {
                "symbol": symbol,
                "interval": interval,
                "issue_type": "DUPLICATE_TIMESTAMPS",
                "count": dup_cnt,
                "sample": str(df.loc[dup_mask, "timestamp"].iloc[0]),
            }
        )

    non_pos = (
        (df["open"] <= 0)
        | (df["high"] <= 0)
        | (df["low"] <= 0)
        | (df["close"] <= 0)
    )
    non_pos_cnt = int(non_pos.sum())
    if non_pos_cnt:
        issues.append(
            {
                "symbol": symbol,
                "interval": interval,
                "issue_type": "NON_POSITIVE_PRICE",
                "count": non_pos_cnt,
                "sample": str(df.loc[non_pos, "timestamp"].iloc[0]),
            }
        )

    bad_ohlc = (
        (df["high"] < df[["open", "low", "close"]].max(axis=1))
        | (df["low"] > df[["open", "high", "close"]].min(axis=1))
        | (df["high"] < df["low"])
    )
    bad_ohlc_cnt = int(bad_ohlc.sum())
    if bad_ohlc_cnt:
        issues.append(
            {
                "symbol": symbol,
                "interval": interval,
                "issue_type": "INVALID_OHLC_RELATIONSHIP",
                "count": bad_ohlc_cnt,
                "sample": str(df.loc[bad_ohlc, "timestamp"].iloc[0]),
            }
        )

    zero_vol = df["volume"] <= 0
    zero_vol_cnt = int(zero_vol.sum())
    if zero_vol_cnt and interval == "day":
        issues.append(
            {
                "symbol": symbol,
                "interval": interval,
                "issue_type": "UNEXPECTED_ZERO_VOLUME_DAILY",
                "count": zero_vol_cnt,
                "sample": str(df.loc[zero_vol, "timestamp"].iloc[0]),
            }
        )

    dates_str = ts.dt.strftime("%Y-%m-%d")
    present_days = set(dates_str.unique())
    first_dt = min(present_days)
    last_dt = max(present_days)

    partial_days = 0
    if interval == "5minute":
        mins = ts.dt.hour * 60 + ts.dt.minute
        agg = mins.groupby(dates_str).agg(["min", "max"])
        partial_mask = (agg["min"] < 17 * 60) & (
            (agg["min"] > 9 * 60 + 45) | (agg["max"] < 15 * 60)
        )
        partial_days = int(partial_mask.sum())
        if partial_days:
            issues.append(
                {
                    "symbol": symbol,
                    "interval": interval,
                    "issue_type": "PARTIAL_INTRADAY_SESSION_DAYS",
                    "count": partial_days,
                    "sample": "Session start >09:45 or end <15:00 IST",
                }
            )

    summary = {
        "symbol": symbol,
        "interval": interval,
        "total_candles": len(df),
        "first_candle_date": first_dt,
        "last_candle_date": last_dt,
        "duplicate_timestamps": dup_cnt,
        "invalid_ohlc_count": bad_ohlc_cnt,
        "non_positive_price_count": non_pos_cnt,
        "zero_volume_count": zero_vol_cnt,
        "partial_intraday_days": partial_days,
    }
    return summary, issues, present_days


def run_validation_and_missing_analysis(
    mapping_csv: Path,
    data_dir: Path,
    out_dir: Path,
    db: DownloadStateDB,
    expected_start_date: str = "2015-01-01",
    expected_end_date: str | None = None,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Produce data_validation_report.csv and missing_data_report.csv."""
    out_dir.mkdir(parents=True, exist_ok=True)
    mapping_df = pd.read_csv(mapping_csv)
    trading_days = sorted(infer_nse_trading_days(data_dir / "daily"))
    error_counts = db.get_error_counts()

    if expected_end_date is None:
        expected_end_date = (
            trading_days[-1] if trading_days else datetime.today().strftime("%Y-%m-%d")
        )

    all_issues: List[Dict[str, object]] = []
    missing_rows: List[Dict[str, object]] = []

    seen_symbols: Set[str] = set()
    for _, row in mapping_df.iterrows():
        symbol = str(row["pit_symbol"]).strip()
        if symbol in seen_symbols:
            continue
        seen_symbols.add(symbol)
        match_status = str(row["match_status"])
        mem_start = str(row["download_start_date"])
        mem_end = str(row.get("download_end_date", "")).strip()
        if mem_end.lower() == "nan":
            mem_end = ""

        for interval in ("day", "5minute"):
            err_cnt = error_counts.get((symbol, interval), 0)
            if match_status != "MATCHED":
                missing_rows.append(
                    {
                        "symbol": symbol,
                        "interval": interval,
                        "expected_start_date": max(expected_start_date, mem_start),
                        "actual_first_candle_date": "",
                        "expected_end_date": mem_end or expected_end_date,
                        "actual_last_candle_date": "",
                        "total_candles": 0,
                        "missing_trading_dates_count": 0,
                        "missing_trading_dates_sample": "",
                        "missing_intraday_sessions_count": 0,
                        "duplicate_candles": 0,
                        "api_errors": err_cnt,
                        "appears_complete": False,
                        "reason": "UNAVAILABLE_ON_KITE"
                        if match_status == "DELISTED_OR_UNAVAILABLE_ON_KITE"
                        else match_status,
                    }
                )
                continue

            csv_path = data_dir / INTERVAL_SUBDIR[interval] / f"{symbol}.csv"
            summary, issues, present_days = validate_symbol_candles(
                csv_path, symbol, interval
            )
            all_issues.extend(issues)

            total_candles = int(summary["total_candles"])
            first_dt = str(summary["first_candle_date"])
            last_dt = str(summary["last_candle_date"])
            eff_end = mem_end or expected_end_date

            if total_candles == 0:
                reason = "API_ERROR" if err_cnt > 0 else "NO_DATA_AVAILABLE"
                missing_rows.append(
                    {
                        "symbol": symbol,
                        "interval": interval,
                        "expected_start_date": max(expected_start_date, mem_start),
                        "actual_first_candle_date": "",
                        "expected_end_date": eff_end,
                        "actual_last_candle_date": "",
                        "total_candles": 0,
                        "missing_trading_dates_count": 0,
                        "missing_trading_dates_sample": "",
                        "missing_intraday_sessions_count": 0,
                        "duplicate_candles": 0,
                        "api_errors": err_cnt,
                        "appears_complete": False,
                        "reason": reason,
                    }
                )
                continue

            pit_active_start = max(expected_start_date, mem_start, first_dt)
            expected_pit_days = [
                d for d in trading_days if pit_active_start <= d <= eff_end
            ]
            missing_days = [d for d in expected_pit_days if d not in present_days]

            pre_gap_reason = ""
            if mem_start > expected_start_date and first_dt >= mem_start:
                pre_gap_reason = "NOT_YET_IN_NIFTY500_BEFORE_" + mem_start
            elif first_dt > max(expected_start_date, mem_start):
                pre_gap_reason = (
                    f"LATE_START_DATA({first_dt}>{max(expected_start_date, mem_start)})"
                )

            missing_intraday_sessions = (
                len(missing_days) if interval == "5minute" and trading_days else 0
            )

            appears_complete = (
                len(missing_days) == 0
                and err_cnt == 0
                and int(summary["duplicate_timestamps"]) == 0
                and not pre_gap_reason.startswith("LATE_START_DATA")
            )
            if err_cnt > 0:
                reason = "API_ERROR"
            elif missing_days:
                reason = "MISSING_CANDLES_WITHIN_TRADING_PERIOD"
            elif pre_gap_reason:
                reason = pre_gap_reason
            else:
                reason = "COMPLETE"

            missing_rows.append(
                {
                    "symbol": symbol,
                    "interval": interval,
                    "expected_start_date": max(expected_start_date, mem_start),
                    "actual_first_candle_date": first_dt,
                    "expected_end_date": eff_end,
                    "actual_last_candle_date": last_dt,
                    "total_candles": total_candles,
                    "missing_trading_dates_count": len(missing_days),
                    "missing_trading_dates_sample": ";".join(missing_days[:10]),
                    "missing_intraday_sessions_count": missing_intraday_sessions,
                    "duplicate_candles": int(summary["duplicate_timestamps"]),
                    "api_errors": err_cnt,
                    "appears_complete": appears_complete,
                    "reason": reason,
                }
            )

    val_df = pd.DataFrame(
        all_issues, columns=["symbol", "interval", "issue_type", "count", "sample"]
    )
    miss_df = pd.DataFrame(missing_rows)
    val_df.to_csv(out_dir / "data_validation_report.csv", index=False)
    miss_df.to_csv(out_dir / "missing_data_report.csv", index=False)
    return val_df, miss_df
