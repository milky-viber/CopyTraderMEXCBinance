from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from app.config import DATA_DIR

DB_PATH = DATA_DIR / "copier.db"


class TradeStorage:
    def __init__(self, db_path: Path = DB_PATH) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS seen_trades (
                    mexc_trade_id TEXT PRIMARY KEY,
                    seen_at INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS copied_trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at INTEGER NOT NULL,
                    mexc_trade_id TEXT NOT NULL,
                    market_type TEXT NOT NULL,
                    mexc_symbol TEXT NOT NULL,
                    mexc_side TEXT NOT NULL,
                    mexc_qty REAL NOT NULL,
                    mexc_price REAL NOT NULL,
                    binance_symbol TEXT,
                    binance_side TEXT,
                    binance_qty REAL,
                    binance_price REAL,
                    binance_order_id TEXT,
                    status TEXT NOT NULL,
                    latency_ms INTEGER DEFAULT 0,
                    note TEXT DEFAULT ''
                )
                """
            )
            conn.commit()

    def is_seen(self, mexc_trade_id: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM seen_trades WHERE mexc_trade_id = ?",
                (mexc_trade_id,),
            ).fetchone()
            return row is not None

    def mark_seen(self, mexc_trade_id: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO seen_trades (mexc_trade_id, seen_at) VALUES (?, ?)",
                (mexc_trade_id, int(time.time() * 1000)),
            )
            conn.commit()

    def record_trade(
        self,
        *,
        mexc_trade_id: str,
        market_type: str,
        mexc_symbol: str,
        mexc_side: str,
        mexc_qty: float,
        mexc_price: float,
        binance_symbol: str = "",
        binance_side: str = "",
        binance_qty: float = 0.0,
        binance_price: float = 0.0,
        binance_order_id: str = "",
        status: str = "SIMULATED",
        latency_ms: int = 0,
        note: str = "",
    ) -> Dict[str, Any]:
        now_ms = int(time.time() * 1000)
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO copied_trades (
                    created_at, mexc_trade_id, market_type,
                    mexc_symbol, mexc_side, mexc_qty, mexc_price,
                    binance_symbol, binance_side, binance_qty, binance_price,
                    binance_order_id, status, latency_ms, note
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now_ms,
                    mexc_trade_id,
                    market_type,
                    mexc_symbol,
                    mexc_side,
                    mexc_qty,
                    mexc_price,
                    binance_symbol,
                    binance_side,
                    binance_qty,
                    binance_price,
                    binance_order_id,
                    status,
                    latency_ms,
                    note,
                ),
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM copied_trades WHERE id = ?", (cur.lastrowid,)
            ).fetchone()
            return dict(row) if row else {}

    def list_trades(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM copied_trades ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def stats(self) -> Dict[str, Any]:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN status IN ('FILLED', 'SIMULATED') THEN 1 ELSE 0 END) AS copied,
                    SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS errors,
                    SUM(CASE WHEN status = 'SKIPPED' THEN 1 ELSE 0 END) AS skipped,
                    COALESCE(AVG(CASE WHEN latency_ms > 0 THEN latency_ms END), 0) AS avg_latency_ms
                FROM copied_trades
                """
            ).fetchone()
            return {
                "total": row["total"] or 0,
                "copied": row["copied"] or 0,
                "errors": row["errors"] or 0,
                "skipped": row["skipped"] or 0,
                "avg_latency_ms": int(row["avg_latency_ms"] or 0),
            }

    def clear_trades(self) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM copied_trades")
            conn.commit()
