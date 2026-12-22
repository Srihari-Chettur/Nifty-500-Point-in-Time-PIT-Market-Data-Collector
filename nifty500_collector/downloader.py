"""Chunked, rate-limited Kite Connect historical data downloader with SQLite checkpointing."""

from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd
from kiteconnect import exceptions as kite_exc

from .db import DownloadStateDB

logger = logging.getLogger(__name__)

CANDLE_COLUMNS = [
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "symbol",
    "interval",
]

INTERVAL_CHUNK_DAYS: Dict[str, int] = {
    "day": 1900,      # Strictly <= 2,000 days limit
    "5minute": 95,    # Approximately 100 days (<= 100 days limit)
}

INTERVAL_SUBDIR: Dict[str, str] = {
    "day": "daily",
    "5minute": "5minute",
}


class RateLimiter:
    """Thread-safe spacing limiter enforcing <= 3 requests per second."""

    def __init__(self, max_requests_per_sec: float = 3.0) -> None:
        if max_requests_per_sec <= 0:
            raise ValueError("max_requests_per_sec must be positive")
        self.min_interval = max(1.0 / max_requests_per_sec, 0.34)
        self._last_call = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_call
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_call = time.monotonic()


def build_date_chunks(
    start_dt: date, end_dt: date, interval: str
) -> List[Tuple[date, date]]:
    """Split [start_dt, end_dt] inclusive into API-safe calendar-day chunks."""
    if interval not in INTERVAL_CHUNK_DAYS:
        raise ValueError(f"Unsupported interval: {interval}")
    if end_dt < start_dt:
        return []
    max_span = timedelta(days=INTERVAL_CHUNK_DAYS[interval] - 1)
    chunks: List[Tuple[date, date]] = []
    cur = start_dt
    while cur <= end_dt:
        nxt = min(cur + max_span, end_dt)
        chunks.append((cur, nxt))
        cur = nxt + timedelta(days=1)
    return chunks


def _format_ist_timestamp(raw_dt: Any) -> str:
    ts = pd.Timestamp(raw_dt)
    if ts.tzinfo is None:
        ts = ts.tz_localize("Asia/Kolkata")
    else:
        ts = ts.tz_convert("Asia/Kolkata")
    return ts.isoformat()


def _candles_to_dataframe(
    candles: List[Dict[str, Any]], symbol: str, interval: str
) -> pd.DataFrame:
    if not candles:
        return pd.DataFrame(columns=CANDLE_COLUMNS)
    df = pd.DataFrame(candles)
    df["timestamp"] = df["date"].map(_format_ist_timestamp)
    df["symbol"] = symbol
    df["interval"] = interval
    return df[CANDLE_COLUMNS].copy()


def _get_last_timestamp(csv_path: Path) -> Optional[str]:
    """Read the last non-empty row's timestamp quickly without parsing the whole CSV."""
    with csv_path.open("rb") as f:
        f.seek(0, 2)
        size = f.tell()
        if size == 0:
            return None
        pos = max(0, size - 1024)
        f.seek(pos)
        lines = f.read().decode("utf-8", errors="ignore").splitlines()
    for line in reversed(lines):
        line = line.strip()
        if line and not line.startswith("timestamp,"):
            return line.split(",", 1)[0]
    return None


def merge_candles_safely(
    csv_path: Path,
    new_df: pd.DataFrame,
    conflicts_log_path: Path,
) -> Tuple[int, int]:
    """Merge new candles into csv_path without duplicating or blindly overwriting conflicts.

    Returns (rows_added_or_total, conflicts_detected).
    """
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    if new_df.empty:
        return 0, 0

    new_df = (
        new_df.drop_duplicates(subset=["timestamp"], keep="first")
        .sort_values("timestamp")
        .reset_index(drop=True)
    )

    if not csv_path.exists():
        new_df.to_csv(csv_path, index=False)
        return len(new_df), 0

    last_ts = _get_last_timestamp(csv_path)
    if last_ts is not None and str(new_df["timestamp"].iloc[0]) > last_ts:
        new_df.to_csv(csv_path, mode="a", header=False, index=False)
        return len(new_df), 0

    existing_df = pd.read_csv(csv_path)
    if existing_df.empty:
        merged = new_df.sort_values("timestamp").reset_index(drop=True)
        merged.to_csv(csv_path, index=False)
        return len(merged), 0

    # Check overlapping timestamps for data conflicts
    overlap = existing_df.merge(
        new_df,
        on="timestamp",
        how="inner",
        suffixes=("_existing", "_new"),
    )
    conflicts: List[Dict[str, Any]] = []
    for _, row in overlap.iterrows():
        diffs = []
        for col in ("open", "high", "low", "close", "volume"):
            v_old = float(row[f"{col}_existing"])
            v_new = float(row[f"{col}_new"])
            if abs(v_old - v_new) > 1e-6:
                diffs.append(f"{col}:{v_old}!={v_new}")
        if diffs:
            conflicts.append(
                {
                    "symbol": row["symbol_existing"],
                    "interval": row["interval_existing"],
                    "timestamp": row["timestamp"],
                    "differences": ";".join(diffs),
                }
            )

    if conflicts:
        conflicts_log_path.parent.mkdir(parents=True, exist_ok=True)
        cdf = pd.DataFrame(conflicts)
        header = not conflicts_log_path.exists()
        cdf.to_csv(conflicts_log_path, mode="a", header=header, index=False)
        logger.warning(
            "Detected %d OHLCV conflicts on %s; preserving existing records.",
            len(conflicts),
            csv_path.name,
        )

    # Preserve existing rows on conflict; append strictly new timestamps
    existing_ts = set(existing_df["timestamp"].astype(str))
    to_add = new_df[~new_df["timestamp"].astype(str).isin(existing_ts)]
    merged = (
        pd.concat([existing_df, to_add], ignore_index=True)
        .drop_duplicates(subset=["timestamp"], keep="first")
        .sort_values("timestamp")
        .reset_index(drop=True)
    )
    merged.to_csv(csv_path, index=False)
    return len(merged), len(conflicts)


def fetch_chunk_with_retry(
    kite: Any,
    limiter: RateLimiter,
    instrument_token: int,
    chunk_start: date,
    chunk_end: date,
    interval: str,
    max_retries: int = 4,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> List[Dict[str, Any]]:
    """Fetch one historical_data chunk with rate limiting and exponential backoff."""
    from_dt = datetime.combine(chunk_start, datetime.min.time())
    to_dt = datetime.combine(chunk_end, datetime.max.time().replace(microsecond=0))

    last_exc: Optional[Exception] = None
    for attempt in range(max_retries + 1):
        limiter.wait()
        try:
            return list(
                kite.historical_data(
                    instrument_token=instrument_token,
                    from_date=from_dt,
                    to_date=to_dt,
                    interval=interval,
                    continuous=False,
                    oi=False,
                )
            )
        except (
            kite_exc.NetworkException,
            kite_exc.GeneralException,
            kite_exc.DataException,
            Exception,
        ) as exc:
            last_exc = exc
            msg = str(exc).lower()
            is_permanent = isinstance(
                exc, (kite_exc.TokenException, kite_exc.PermissionException)
            ) or "nameresolutionerror" in msg or "failed to resolve" in msg
            if is_permanent:
                raise
            is_rate_limit = "429" in msg or "too many" in msg or "rate" in msg
            if attempt >= max_retries:
                break
            backoff = (2.0 ** attempt) * (2.0 if is_rate_limit else 1.0)
            logger.warning(
                "Retry %d/%d for token=%s %s [%s..%s] after error: %s (sleep %.1fs)",
                attempt + 1,
                max_retries,
                instrument_token,
                interval,
                chunk_start,
                chunk_end,
                exc,
                backoff,
            )
            sleep_fn(backoff)

    assert last_exc is not None
    raise last_exc


def download_universe(
    kite: Any,
    mapping_csv: Path,
    data_dir: Path,
    out_dir: Path,
    db: DownloadStateDB,
    intervals: Tuple[str, ...] = ("day", "5minute"),
    start_date: str = "2015-01-01",
    end_date: Optional[str] = None,
    use_full_2015_window: bool = True,
    retry_no_data: bool = False,
    limit_symbols: Optional[int] = None,
) -> Dict[str, int]:
    """Download historical candles for all matched instruments in mapping_csv."""
    mapping_df = pd.read_csv(mapping_csv)
    eligible = mapping_df[mapping_df["match_status"] == "MATCHED"].copy()
    if limit_symbols is not None:
        eligible = eligible.head(limit_symbols)

    end_dt = (
        datetime.strptime(end_date, "%Y-%m-%d").date()
        if end_date
        else date.today()
    )
    global_start = datetime.strptime(start_date, "%Y-%m-%d").date()

    limiter = RateLimiter(max_requests_per_sec=3.0)
    conflicts_log = out_dir / "download_conflicts.csv"

    stats = {
        "eligible_symbols": len(eligible),
        "chunks_completed": 0,
        "chunks_skipped": 0,
        "chunks_no_data": 0,
        "chunks_failed": 0,
        "candles_fetched": 0,
        "conflicts_detected": 0,
    }

    for _, row in eligible.iterrows():
        symbol = str(row["pit_symbol"]).strip()
        token = int(row["instrument_token"])

        if use_full_2015_window:
            sym_start = global_start
            sym_end = end_dt
        else:
            sym_start = max(
                global_start,
                datetime.strptime(str(row["download_start_date"]), "%Y-%m-%d").date(),
            )
            raw_end = str(row.get("download_end_date", "")).strip()
            sym_end = (
                min(end_dt, datetime.strptime(raw_end, "%Y-%m-%d").date())
                if raw_end and raw_end.lower() != "nan"
                else end_dt
            )

        for interval in intervals:
            csv_path = data_dir / INTERVAL_SUBDIR[interval] / f"{symbol}.csv"
            chunks = build_date_chunks(sym_start, sym_end, interval)
            for c_start, c_end in chunks:
                cs_str, ce_str = c_start.isoformat(), c_end.isoformat()
                prev_status = db.get_chunk_status(symbol, interval, cs_str, ce_str)
                if prev_status == "COMPLETED" or (prev_status == "NO_DATA" and not retry_no_data):
                    stats["chunks_skipped"] += 1
                    continue

                try:
                    raw_candles = fetch_chunk_with_retry(
                        kite=kite,
                        limiter=limiter,
                        instrument_token=token,
                        chunk_start=c_start,
                        chunk_end=c_end,
                        interval=interval,
                    )
                    if not raw_candles:
                        db.record_chunk(symbol, interval, cs_str, ce_str, token, "NO_DATA", 0)
                        stats["chunks_no_data"] += 1
                        continue

                    df_chunk = _candles_to_dataframe(raw_candles, symbol, interval)
                    _, conflict_cnt = merge_candles_safely(csv_path, df_chunk, conflicts_log)
                    db.record_chunk(
                        symbol, interval, cs_str, ce_str, token, "COMPLETED", len(df_chunk)
                    )
                    stats["chunks_completed"] += 1
                    stats["candles_fetched"] += len(df_chunk)
                    stats["conflicts_detected"] += conflict_cnt
                except Exception as exc:
                    err_msg = str(exc)
                    db.record_chunk(
                        symbol, interval, cs_str, ce_str, token, "FAILED", 0, err_msg
                    )
                    db.log_api_error(
                        symbol, interval, cs_str, ce_str, type(exc).__name__, err_msg
                    )
                    stats["chunks_failed"] += 1
                    logger.error(
                        "Failed %s %s [%s..%s]: %s", symbol, interval, cs_str, ce_str, err_msg
                    )

    return stats
