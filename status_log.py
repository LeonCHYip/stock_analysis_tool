"""Append-only log of watchlist Status changes, for other local tools to read.

Written for ~/Code/trade_journal, which keeps its own database and must never open
stock_analysis_v2.duckdb (Streamlit holds it). Instead it reads this file.

Contract — readers depend on it; change it only together with them:
  file    exports/status_log.jsonl (git-ignored), UTF-8, one JSON object per line, append-only
  fields  ts           UTC time of the change, ISO 8601 with offset ("2026-10-15T20:03:11+00:00")
          ticker       as stored in analysis_runs
          status       the new Status text ("" when cleared)
          prev_status  the previous Status, or null if unknown
          close        latest close in price_history for the ticker, or null
  Readers must skip lines they cannot parse and ignore fields they don't know.

Safety: nothing here may affect the scanner. Every function catches all exceptions and
returns quietly; the context lookup runs on the caller's already-locked cursor and only
reads. No schema change, no new dependency.
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path

LOG_PATH = Path(__file__).resolve().parent / "exports" / "status_log.jsonl"
_write_lock = threading.Lock()


def context(con, ticker: str, new_status: str) -> tuple[str | None, float | None]:
    """(previous status, latest close) for ticker. Call BEFORE the status UPDATE."""
    prev = close = None
    try:
        row = con.execute(
            "SELECT status FROM analysis_runs WHERE ticker = ? AND COALESCE(status, '') <> ? "
            "ORDER BY run_dt DESC LIMIT 1", [ticker, new_status or ""]).fetchone()
        prev = row[0] if row else None
    except Exception:
        pass
    try:
        row = con.execute("SELECT close FROM price_history WHERE ticker = ? ORDER BY date DESC LIMIT 1",
                          [ticker]).fetchone()
        close = float(row[0]) if row and row[0] is not None else None
    except Exception:
        pass
    return prev, close


def append(ticker: str, status: str, prev_status: str | None = None, close: float | None = None) -> None:
    """Append one change. Never raises."""
    try:
        rec = {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "ticker": str(ticker),
               "status": "" if status is None else str(status), "prev_status": prev_status, "close": close}
        line = json.dumps(rec, ensure_ascii=False) + "\n"
        with _write_lock:
            LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            with open(LOG_PATH, "a", encoding="utf-8") as fh:
                fh.write(line)
    except Exception:
        pass
