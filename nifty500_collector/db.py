"""SQLite state tracking and checkpointing for incremental Kite downloads."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple


class DownloadStateDB:
    """Persists chunk-level download status, errors, and conflicts in SQLite."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path))
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS download_chunks (
                symbol TEXT NOT NULL,
                interval TEXT NOT NULL,
                chunk_start TEXT NOT NULL,
                chunk_end TEXT NOT NULL,
                instrument_token INTEGER,
                status TEXT NOT NULL,
                candle_count INTEGER NOT NULL DEFAULT 0,
                error_message TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (symbol, interval, chunk_start, chunk_end)
            );

            CREATE TABLE IF NOT EXISTS api_errors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                interval TEXT NOT NULL,
                chunk_start TEXT NOT NULL,
                chunk_end TEXT NOT NULL,
                error_type TEXT NOT NULL,
                error_message TEXT NOT NULL,
                occurred_at TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def get_chunk_status(
        self, symbol: str, interval: str, chunk_start: str, chunk_end: str
    ) -> Optional[str]:
        row = self.conn.execute(
            """
            SELECT status FROM download_chunks
            WHERE symbol = ? AND interval = ? AND chunk_start = ? AND chunk_end = ?
            """,
            (symbol, interval, chunk_start, chunk_end),
        ).fetchone()
        return str(row["status"]) if row else None

    def record_chunk(
        self,
        symbol: str,
        interval: str,
        chunk_start: str,
        chunk_end: str,
        instrument_token: int,
        status: str,
        candle_count: int = 0,
        error_message: str = "",
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO download_chunks (
                symbol, interval, chunk_start, chunk_end,
                instrument_token, status, candle_count, error_message, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol, interval, chunk_start, chunk_end) DO UPDATE SET
                instrument_token = excluded.instrument_token,
                status = excluded.status,
                candle_count = excluded.candle_count,
                error_message = excluded.error_message,
                updated_at = excluded.updated_at
            """,
            (
                symbol,
                interval,
                chunk_start,
                chunk_end,
                instrument_token,
                status,
                candle_count,
                error_message,
                self._now_iso(),
            ),
        )
        self.conn.commit()

    def log_api_error(
        self,
        symbol: str,
        interval: str,
        chunk_start: str,
        chunk_end: str,
        error_type: str,
        error_message: str,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO api_errors (
                symbol, interval, chunk_start, chunk_end,
                error_type, error_message, occurred_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                symbol,
                interval,
                chunk_start,
                chunk_end,
                error_type,
                error_message,
                self._now_iso(),
            ),
        )
        self.conn.commit()

    def get_error_counts(self) -> Dict[Tuple[str, str], int]:
        rows = self.conn.execute(
            """
            SELECT symbol, interval, COUNT(*) AS cnt
            FROM api_errors
            GROUP BY symbol, interval
            """
        ).fetchall()
        return {(str(r["symbol"]), str(r["interval"])): int(r["cnt"]) for r in rows}

    def get_failed_chunks(self) -> List[Dict[str, str]]:
        rows = self.conn.execute(
            """
            SELECT symbol, interval, chunk_start, chunk_end, error_message, updated_at
            FROM download_chunks
            WHERE status = 'FAILED'
            ORDER BY symbol, interval, chunk_start
            """
        ).fetchall()
        return [dict(r) for r in rows]
