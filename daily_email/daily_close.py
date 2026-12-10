#!/usr/bin/env python3
"""
daily_close.py -- Daily market close newsletter.

Builds an HTML digest after the NYSE close and (optionally) emails it via Gmail
SMTP.  Four sections:

  1. Index board      -- SOXX, DRAM, XLK, XLV, QQQ, XLU, XLI, MAGS, SPY, XLF,
                         XLE, plus gold and crypto in their own block.
  2. Sector ETFs      -- the 11 SPDR sector funds: daily move, 5d/3m/1y price
                         and volume, and where price sits against MA20/50/200.
  3. SOXL             -- RSI(14), daily move, a constituent map (RSI vs
                         distance from 52w high, see soxx_map.py) and the
                         top-5/bottom-5 movers among its constituents.
  4. Large-cap movers -- top-10 winners and losers among $10B+ stocks
                         (ex-ETFs), with sector, industry, a one-line reason
                         and news headlines from the last 48 hours.

WHY PRICES ARE FETCHED LIVE RATHER THAN READ FROM DUCKDB:
price_history contains no ETFs at all, the asset_type='etf' rows in
tech_indicators lag the stock rows by days, and GC=F / BTC-USD / ETH-USD are not
in the database in any form.  The database is therefore used *only* for the
things it is authoritative about -- market cap, sector and industry -- and is
opened READ-ONLY so this can run while the Streamlit app holds the write lock
(DuckDB allows a single writer).

Usage:
    uv run python daily_close.py                # build + archive, no email
    uv run python daily_close.py --email        # also send
    uv run python daily_close.py --force        # bypass the trading-day gate
    uv run python daily_close.py --open         # open the archived HTML
"""

from __future__ import annotations

import argparse
import json
import math
import re
import subprocess
import sys
import time
import webbrowser
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import ta
import yfinance as yf

HERE = Path(__file__).resolve().parent           # daily_email/
PROJECT_ROOT = HERE.parent                       # repo root: DB + shared modules
DB_PATH = PROJECT_ROOT / "stock_analysis_v2.duckdb"
REPORTS_DIR = HERE / "reports"
HOLDINGS_FILE = HERE / "soxx_holdings.txt"

# config.py and market_calendar.py live at the repo root and this repo is flat
# (no packages anywhere), so the root goes on sys.path before importing them.
# Appended, not inserted at 0, so this directory keeps priority for its own
# modules. Keeps `uv run python daily_email/daily_close.py` working from any cwd.
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

import config
import market_calendar as mc
import news_fetcher
import soxx_map
# The repo's shared curl_cffi session. yfinance 1.x otherwise builds a new
# session per download and destroys the previous one, whose native handle
# aborts the process on GC (see yf_session.py) -- the same SIGABRT that killed
# the 16:45 run. YF_DL_LOCK serialises price downloads, which cross-contaminate
# across threads on a shared session.
from yf_session import YF_SESSION, YF_DL_LOCK
# Small snapshot (~100 KB) of ticker -> market cap/sector/industry, refreshed
# whenever the DB is readable so a locked DB still yields a full report.
UNIVERSE_CACHE = REPORTS_DIR / "universe_cache.json"
# One line per session actually emailed, so repeated attempts in a day produce
# exactly one newsletter. Needed because the NYSE calendar can say a session has
# closed hours before Yahoo publishes its bars, which makes a naive retry
# re-send the previous session's data as if it were new.
SENT_LOG = REPORTS_DIR / "sent_sessions.txt"
# Machine-readable outcome of the most recent run, overwritten every time.
# The exit code cannot carry this: a gate skip and a successful send both return
# 0, and an unhandled exception never reaches _flush_log() at all, so the log is
# silent about the runs that failed hardest. The Streamlit sidebar reads this to
# decide whether to tell the user the newsletter died.
RUN_STATE = REPORTS_DIR / "run_state.json"
# Rolling store of the SOXL sector narrative, newest last. The narrative has to
# read coherently against previous days, and nothing else in this file survives
# a run, so the previous sessions are fed back into the prompt from here.
NARRATIVE_STORE = REPORTS_DIR / "soxl_narrative.json"
# Snapshot of the 16:30 auto-scan's own results, exported by app.py (which holds
# the only writable DuckDB connection) so the scan email never touches the DB.
SCAN_CACHE = REPORTS_DIR / "scan_cache.json"
# A top-10 drawn from a half-finished scan is not the top 10 of anything. The
# universe is ~2,530 and ~16 names fail Yahoo daily, so this floor rejects a
# partial run without tripping on normal failures.
SCAN_MIN_TICKERS = 2000
SCAN_N = 10                 # rows per list
SCAN_DVOL_CAP_MIN_PCT = 2.0  # "turnover > 2%/day" for the second list
# Snapshot of the ETF screen (tech_indicators asset_type='etf' + etf_profile),
# exported by app.py after every ETF fetch -- same reason as SCAN_CACHE.
ETF_CACHE = REPORTS_DIR / "etf_cache.json"
ETF_N = 10                  # rows per ETF list
# List 1's universe is the ETF tab's "Liquid only" floor (app.py ETF_MIN_AUM /
# ETF_MIN_AVG_VOLUME): EITHER $50M of assets OR 50k shares a day, and a fund
# whose profile has neither figure passes. etfs.txt is the raw NASDAQ
# directory (ETNs, CEFs and a long tail trading a few hundred shares a day), so
# without it the top of a trend ranking is noise.
ETF_LIQUID_MIN_AUM = 50e6
ETF_LIQUID_MIN_AVG_VOLUME = 50e3
# List 2, "sizeable": BOTH $1B of assets AND $10M a day of 20-day average
# dollar volume (~600 funds) -- established funds you can trade size in.
# AUM alone admits sleepy $1B bond ladders; dollar volume alone admits every
# hot single-stock leveraged fund a month after launch.
ETF_SIZEABLE_MIN_AUM = 1e9
ETF_SIZEABLE_MIN_DVOL = 10e6
# While the app's after-scan ETF refresh is on, the scan email waits for that
# session's ETF data until this ET time, then sends with whatever it has
# (labelled with its date). The refresh normally lands ~20 min after the stock
# scan, so in practice the email moves from the 17:30 slot to 18:30.
ETF_WAIT_UNTIL_ET = (19, 0)
APP_PREFS = PROJECT_ROOT / "user_prefs.json"
NARRATIVE_KEEP = 10          # sessions retained on disk
NARRATIVE_CONTEXT = 3        # sessions fed into the prompt

CST = ZoneInfo("America/Chicago")
ET = ZoneInfo("America/New_York")  # repo convention: displayed timestamps are CST

# ── Index board ──────────────────────────────────────────────────────────────
# Order as requested. Equities settle on the NYSE session; gold and crypto trade
# around the clock and routinely print a *later* bar date, so they are fetched
# together but rendered in a separate block with their own as-of stamp.
INDEX_EQUITIES = [
    ("SOXX", "Semiconductors"),
    ("DRAM", "Memory / DRAM"),
    ("XLK",  "Technology"),
    ("XLV",  "Health Care"),
    ("QQQ",  "Nasdaq 100"),
    ("XLU",  "Utilities"),
    ("XLI",  "Industrials"),
    ("MAGS", "Magnificent 7"),
    ("SPY",  "S&P 500"),
    ("XLF",  "Financials"),
    ("XLE",  "Energy"),
]
# The 11 Select Sector SPDRs (one per GICS sector). Some also sit on the index
# board above; this section is about their trend, not just today's move.
SECTOR_ETFS = [
    ("XLB",  "Materials"),
    ("XLC",  "Communication Services"),
    ("XLE",  "Energy"),
    ("XLF",  "Financials"),
    ("XLI",  "Industrials"),
    ("XLK",  "Technology"),
    ("XLP",  "Consumer Staples"),
    ("XLRE", "Real Estate"),
    ("XLU",  "Utilities"),
    ("XLV",  "Health Care"),
    ("XLY",  "Consumer Discretionary"),
]
# Moving averages reported for each sector ETF (simple, on daily closes).
SECTOR_MAS = (20, 50, 200)
INDEX_ALT = [
    ("GC=F",    "Gold (front future)"),
    ("SI=F",    "Silver (front future)"),
    ("BTC-USD", "Bitcoin"),
    ("ETH-USD", "Ethereum"),
]

# Mirrors DASHBOARD_SOXL_RSI_{BUY,SELL}_THRESHOLD in app.py:4101-4102.
# Deliberately re-declared rather than imported: app.py is a Streamlit script
# that renders at module scope, so importing it would execute the whole app.
SOXL_RSI_BUY_THRESHOLD = 35.0
SOXL_RSI_SELL_THRESHOLD = 70.2
# The two rows of section 3's overview table: the leveraged fund and the
# unleveraged index fund it tracks (3x the ICE semiconductor index, which SOXX
# also follows). The buy/sell bands above apply to SOXL only.
SOXL_PANEL = (("SOXL", "3x daily semiconductors"), ("SOXX", "Semiconductor index, 1x"))

LARGE_CAP_MIN = 10e9
MOVERS_N = 10
SOXX_MOVERS_N = 5
# Sub-segment for each constituent, so the sector narrative can say "memory"
# rather than listing tickers. Hand-maintained alongside soxx_holdings.txt;
# anything missing falls back to "other".
SOXX_SEGMENTS = {
    "MU": "memory", "RMBS": "memory", "SKHY": "memory",
    "TSM": "foundry", "UMC": "foundry", "ASX": "foundry/packaging",
    "GFS": "foundry", "TSEM": "foundry",
    "NVDA": "GPU/accelerator", "AMD": "GPU/accelerator", "CBRS": "GPU/accelerator",
    "ALAB": "AI interconnect",
    "CRDO": "AI interconnect", "MRVL": "AI interconnect", "AVGO": "AI interconnect",
    "INTC": "CPU", "ARM": "CPU IP", "QCOM": "mobile SoC",
    "AMAT": "equipment", "KLAC": "equipment", "LRCX": "equipment",
    "ASML": "equipment", "TER": "equipment", "NVMI": "equipment",
    "ENTG": "materials",
    "TXN": "analog/MCU", "ADI": "analog/MCU", "NXPI": "analog/MCU",
    "MCHP": "analog/MCU", "ON": "analog/power", "STM": "analog/MCU",
    "MPWR": "analog/power", "SWKS": "RF", "MTSI": "RF",
}
CHUNK = 200
RETRY_CHUNK = 50
RETRY_BACKOFF_S = 15
# A single bad Yahoo bar can otherwise top the winners table. Real $10B+ names
# essentially never move this much in a session without it being a data error or
# a corporate action, so anything beyond this is dropped and logged.
MAX_PLAUSIBLE_MOVE_PCT = 60.0

_log_lines: list[str] = []


def log(msg: str) -> None:
    # Dated deliberately: the plist schedules in ET while these stamps are CST,
    # and a time-only stamp made "did Friday's run even happen?" unanswerable
    # from daily_close.log -- which is exactly the question after a missed send.
    stamp = datetime.now(CST).strftime("%m-%d %H:%M:%S")
    line = f"[{stamp}] {msg}"
    print(line, flush=True)
    _log_lines.append(line)


def _safe(v) -> float | None:
    """Normalise NaN/Inf to None -- repo-wide convention before storing or
    rendering a computed float."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(f) or math.isinf(f)) else f


# ─────────────────────────────────────────────────────────────────────────────
# Database (read-only)
# ─────────────────────────────────────────────────────────────────────────────

def open_db() -> duckdb.DuckDBPyConnection | None:
    """Open the DB read-only, or return None.

    NOTE: read_only=True does NOT bypass DuckDB's file lock -- if the Streamlit
    app is running it holds a writable connection for its whole lifetime and
    every other connection, read-only included, is refused. storage._conn() is
    deliberately NOT used as a fallback: it retries for 60 s (storage.py:678)
    and would just stall the newsletter behind a lock that is never released.

    Instead a failure here falls through to the cached universe snapshot, so a
    running app degrades the report rather than breaking it.
    """
    for attempt in range(3):
        try:
            return duckdb.connect(str(DB_PATH), read_only=True)
        except Exception as exc:
            if attempt == 2:
                log(f"WARN: DuckDB is locked ({type(exc).__name__}) -- most likely the "
                    f"Streamlit app is running. Falling back to the cached universe.")
                return None
            time.sleep(2)
    return None


def _read_universe_cache() -> dict[str, dict]:
    """Last known good universe, used when the DB is locked."""
    try:
        blob = json.loads(UNIVERSE_CACHE.read_text(encoding="utf-8"))
        uni = blob.get("universe") or {}
        log(f"  using cached universe from {blob.get('as_of', 'unknown')} ({len(uni)} stocks)")
        return uni
    except Exception:
        log("ERROR: no cached universe available -- movers will have no sector/industry "
            "and no market-cap screen. Run once with the Streamlit app closed.")
        return {}


def _write_universe_cache(universe: dict[str, dict],
                          soxx_meta: dict[str, dict] | None = None) -> None:
    """Persist the universe, preserving the SOXX block when not re-supplied."""
    try:
        if soxx_meta is None:
            soxx_meta = _read_soxx_meta_cache()
        REPORTS_DIR.mkdir(exist_ok=True)
        UNIVERSE_CACHE.write_text(json.dumps(
            {"as_of": mc.et_today().isoformat(), "universe": universe,
             "soxx_meta": soxx_meta}), encoding="utf-8")
    except Exception as exc:
        log(f"WARN: could not write universe cache ({type(exc).__name__}: {exc}).")


def _read_soxx_meta_cache() -> dict[str, dict]:
    try:
        return json.loads(UNIVERSE_CACHE.read_text(encoding="utf-8")).get("soxx_meta") or {}
    except Exception:
        return {}


def load_soxx_meta(con, tickers: list[str]) -> dict[str, dict]:
    """name / sector / industry for the constituents, with NO market-cap screen.

    load_large_cap_universe() only covers $10B+ names, so ASX, UMC, NVMI and
    MTSI came back with an empty name -- which made the Google query fall back
    to a bare ticker, and printed "n/a / n/a" into the reason prompt. Cached
    alongside the universe so a locked DB still has it.
    """
    if not tickers:
        return {}
    if con is None:
        return _read_soxx_meta_cache()
    try:
        rows = con.execute("""
            WITH latest AS (
                SELECT ticker, max(fetch_date) AS fd FROM fundamentals
                WHERE ticker IN (SELECT unnest(?)) GROUP BY ticker
            )
            SELECT f.ticker,
                   COALESCE(TRY(json_extract_string(f.raw_info_json, '$.longName')),
                            TRY(json_extract_string(f.raw_info_json, '$.shortName'))) AS name,
                   TRY(json_extract_string(f.raw_info_json, '$.sector'))    AS sector,
                   TRY(json_extract_string(f.raw_info_json, '$.industry'))  AS industry,
                   f.market_cap
            FROM fundamentals f
            JOIN latest l ON f.ticker = l.ticker AND f.fetch_date = l.fd
        """, [tickers]).fetchall()
    except Exception as exc:
        log(f"WARN: SOXX metadata query failed ({type(exc).__name__}: {exc}).")
        return _read_soxx_meta_cache()

    # market_cap sizes the dots on the constituent map (no market-cap screen
    # here, so sub-$10B names get a real size too).
    meta = {r[0]: {"name": r[1] or "", "sector": r[2] or "", "industry": r[3] or "",
                   "market_cap": _safe(r[4])}
            for r in rows}
    missing = [t for t in tickers if t not in meta]
    if missing:
        log(f"  soxx meta: no fundamentals row for {', '.join(missing)}")
    return meta


def load_large_cap_universe(con) -> dict[str, dict]:
    """$10B+ stocks with sector/industry, ETFs excluded.

    TRY() is load-bearing: some fundamentals.raw_info_json rows are malformed
    ('unexpected content after document') and a bare json_extract_string aborts
    the entire query. quoteType is absent from the blob, so ETFs are excluded by
    joining against the two places the repo records them instead.
    """
    if con is None:
        return _read_universe_cache()
    sql = """
        WITH latest AS (
            SELECT ticker, max(fetch_date) AS fd FROM fundamentals GROUP BY ticker
        )
        SELECT f.ticker,
               f.market_cap,
               TRY(json_extract_string(f.raw_info_json, '$.sector'))    AS sector,
               TRY(json_extract_string(f.raw_info_json, '$.industry'))  AS industry,
               -- fundamental_fetcher.py:698 stores longName, never shortName,
               -- so the old '$.shortName' lookup returned NULL for all 936 rows.
               -- Every news query was therefore falling back to a bare ticker
               -- instead of the company name.
               COALESCE(TRY(json_extract_string(f.raw_info_json, '$.longName')),
                        TRY(json_extract_string(f.raw_info_json, '$.shortName'))) AS name
        FROM fundamentals f
        JOIN latest l ON f.ticker = l.ticker AND f.fetch_date = l.fd
        WHERE f.market_cap >= ?
          AND f.ticker NOT IN (SELECT DISTINCT ticker FROM tech_indicators WHERE asset_type = 'etf')
          AND f.ticker NOT IN (SELECT ticker FROM etf_profile)
    """
    try:
        rows = con.execute(sql, [LARGE_CAP_MIN]).fetchall()
    except Exception as exc:
        log(f"ERROR: large-cap query failed ({type(exc).__name__}: {exc}).")
        return _read_universe_cache()
    universe = {
        r[0]: {"ticker": r[0], "market_cap": _safe(r[1]),
               "sector": r[2] or "", "industry": r[3] or "", "name": r[4] or ""}
        for r in rows
    }
    _write_universe_cache(universe)
    return universe


_SCAN_SCORE_COLS = [
    "T1_sub_3m_price", "T1_sub_3m_vol", "T1_sub_12m_price", "T1_sub_12m_vol",
    "T2_sub_3m_price", "T2_sub_3m_vol", "T2_sub_12m_price", "T2_sub_12m_vol",
    "T3_sub_ma10_20", "T3_sub_ma20_50", "T3_sub_ma50_150", "T3_sub_ma150_200",
    "T4_sub_has_big_up", "T4_sub_no_big_down",
    "F1_sub_q_rev", "F1_sub_q_eps", "F2_sub_a_rev", "F2_sub_a_eps",
    "F3_sub_q_rev_yoy", "F3_sub_q_eps_yoy", "F4_sub_a_rev_yoy", "F4_sub_a_eps_yoy",
    "F5", "F6",
]


def scan_session_cutoff(session: str) -> str:
    """The run_dt below which a scan row belongs to an earlier session.

    15:30 CST == 16:30 ET, the same instant _auto_scan_poll uses to decide what
    still needs scanning (app.py). run_dt is a zero-padded
    "YYYY-MM-DD HH:MM:SS CST" string, so a plain string compare is chronological.
    """
    return f"{session} 15:30:00 CST"


def refresh_scan_cache(con, session: str | None = None,
                       n_universe: int = 0) -> dict:
    """Export the auto-scan's results to scan_cache.json. Returns the metadata.

    Called by app.py, not by the newsletter: scan rows live only in DuckDB and
    open_db() returns None whenever Streamlit is running -- which is exactly
    when a scan exists. app.py already holds the connection, so it exports on
    the subprocess's behalf, the same arrangement as refresh_universe_cache().

    Nothing is re-scanned or re-scored here. The score is
    scoring.compute_score() over the same PASS/FAIL strings the UI reads, so the
    email and the screen cannot disagree.
    """
    import scoring

    session = session or mc.last_completed_trading_day()
    cutoff = scan_session_cutoff(session)
    meta = {"as_of": mc.et_today().isoformat(), "session": session,
            "n_scanned_session": 0, "n_universe": n_universe, "run_dt_max": None,
            "close_date": None, "rows": {}}
    if con is None:
        return meta

    cols = ", ".join(f"r.{c}" for c in _SCAN_SCORE_COLS)
    try:
        rows = con.execute(f"""
            WITH latest AS (
                SELECT ticker, MAX(run_dt) AS run_dt FROM analysis_runs GROUP BY ticker
            ),
            runs AS (
                SELECT a.* FROM analysis_runs a
                JOIN latest l ON a.ticker = l.ticker AND a.run_dt = l.run_dt
                WHERE a.run_dt >= ?
            ),
            tech AS (
                SELECT t.ticker, t.as_of_date, t.avg_dollar_vol_20d
                FROM tech_indicators t
                JOIN (SELECT ticker, MAX(as_of_date) AS d FROM tech_indicators
                      GROUP BY ticker) m
                  ON t.ticker = m.ticker AND t.as_of_date = m.d
            ),
            fund AS (
                SELECT f.ticker,
                       COALESCE(TRY(json_extract_string(f.raw_info_json, '$.longName')),
                                TRY(json_extract_string(f.raw_info_json, '$.shortName'))) AS name,
                       TRY(json_extract_string(f.raw_info_json, '$.sector'))   AS sector,
                       TRY(json_extract_string(f.raw_info_json, '$.industry')) AS industry,
                       f.market_cap
                FROM fundamentals f
                JOIN (SELECT ticker, MAX(fetch_date) AS fd FROM fundamentals
                      GROUP BY ticker) lf
                  ON f.ticker = lf.ticker AND f.fetch_date = lf.fd
            )
            SELECT r.ticker, {cols}, r.market_cap, r.run_dt,
                   t.as_of_date, t.avg_dollar_vol_20d,
                   fd.name, fd.sector, fd.industry, fd.market_cap
            FROM runs r
            LEFT JOIN tech t  ON r.ticker = t.ticker
            LEFT JOIN fund fd ON r.ticker = fd.ticker
        """, [cutoff]).fetchall()
    except Exception as exc:
        log(f"WARN: scan export query failed ({type(exc).__name__}: {exc}).")
        return meta

    names = (["ticker"] + _SCAN_SCORE_COLS
             + ["market_cap", "run_dt", "as_of_date", "avg_dollar_vol_20d",
                "f_name", "f_sector", "f_industry", "f_market_cap"])

    out: dict[str, dict] = {}
    run_dt_max = None
    for raw in rows:
        d = dict(zip(names, raw))
        t = d["ticker"]
        cap = _safe(d["market_cap"]) or _safe(d["f_market_cap"])
        dvol = _safe(d["avg_dollar_vol_20d"])
        # Mirrors app.py's "Avg $Vol 20D / Mkt Cap%" exactly, including the
        # round(..., 4) and the falsy guard, so the two cannot disagree.
        dvol_cap = round(dvol / cap * 100, 4) if (dvol and cap) else None
        out[t] = {
            "score":    scoring.compute_score(d),
            "t_score":  scoring.compute_tech_score(d),
            "f_score":  scoring.compute_fund_score(d),
            "market_cap": cap,
            "sector":   d["f_sector"] or "",
            "industry": d["f_industry"] or "",
            "name":     d["f_name"] or "",
            "dvol_cap_pct": dvol_cap,
            "run_dt":   d["run_dt"],
            # DuckDB returns a datetime.date here; json.dumps refuses it.
            "as_of_date": str(d["as_of_date"]) if d["as_of_date"] else None,
        }
        if run_dt_max is None or (d["run_dt"] or "") > run_dt_max:
            run_dt_max = d["run_dt"]

    # The UI's default "Latest close date only": drop tickers whose newest tech
    # row is behind the cohort, so a stale row cannot top the ranking.
    closes = [r["as_of_date"] for r in out.values() if r["as_of_date"]]
    close_date = max(closes) if closes else None
    if close_date:
        stale = [t for t, r in out.items() if r["as_of_date"] != close_date]
        for t in stale:
            del out[t]
        if stale:
            log(f"  scan export: dropped {len(stale)} ticker(s) whose tech data "
                f"predates {close_date}")

    meta.update({"n_scanned_session": len(out), "run_dt_max": run_dt_max,
                 "close_date": close_date, "rows": out})
    try:
        REPORTS_DIR.mkdir(exist_ok=True)
        tmp = SCAN_CACHE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(meta), encoding="utf-8")
        tmp.replace(SCAN_CACHE)
        log(f"  scan export: {len(out)} ticker(s) for session {session} "
            f"(close {close_date}, run {run_dt_max})")
    except Exception as exc:
        log(f"WARN: could not write the scan cache ({type(exc).__name__}: {exc}).")
    return meta


def read_scan_cache() -> dict:
    """The exported scan, or an empty shell. Never raises."""
    try:
        blob = json.loads(SCAN_CACHE.read_text(encoding="utf-8"))
        if isinstance(blob.get("rows"), dict):
            return blob
    except Exception:
        pass
    return {}


# Leveraged / inverse detection for the ETF lists' label. Yahoo has no leverage
# field, but its (Morningstar) category says "Trading--Leveraged Equity",
# "Trading--Inverse Debt" etc. for ~440 of the ~3,700 liquid funds, so that is
# trusted first. A stated multiple ("2X Long UNH") overrides a mis-filed
# category ("Industrials"). Only a fund with NO category falls back to reading
# the name, because names lie both ways: "Long/Short Equity", "Ultra Buffer",
# "Ultra-Short Income" and "S&P Leveraged Loan" are not leveraged products.
_MULTIPLE_RE = re.compile(r"(?<![\w.])-?\d(?:\.\d+)?x\b", re.IGNORECASE)
_LEVERAGED_NAME_RE = re.compile(
    r"(?<![\w.])-?\d(?:\.\d+)?x\b"
    r"|\bultra(?:pro|short)\b|^proshares ultra\b"
    r"|\b(?:leveraged|inverse|bear|short)\b",
    re.IGNORECASE)
# "Short" also names cash-like bond funds ("Short-Term Bond", "Short Duration",
# "Ultrashort Fixed Income", "Short Muni") and long/short equity funds. Those
# phrases are removed before the name is read.
_NOT_LEVERAGED_RE = re.compile(
    r"\blong[/ -]short\b"
    r"|\b(?:ultra[- ]?short|short)(?:[- ](?:term|duration|maturity|horizon|dated))?"
    r"[- ](?:term|duration|maturity|horizon|dated|bonds?|treasur(?:y|ies)|muni|"
    r"municipal|fixed|income|government|credit|mortgage|high yield|corporate|"
    r"investment|tips|inflation|cash)\b",
    re.IGNORECASE)


def is_leveraged(name: str | None, category: str | None = None) -> bool:
    """Leveraged or inverse fund? Used to LABEL rows, never to filter them."""
    name = name or ""
    if category:
        if re.search(r"leveraged|inverse", category, re.IGNORECASE):
            return True
        return bool(_MULTIPLE_RE.search(name))
    if not name:
        return False
    return bool(_LEVERAGED_NAME_RE.search(_NOT_LEVERAGED_RE.sub(" ", name).strip()))


def _stock_universe() -> set[str]:
    """tickers.txt, the stock scan's universe. Seven names (ARCC, CSQ, GBDC,
    MFIC, OCSL, PHYS, PSEC) sit in both it and etfs.txt; they are BDCs and
    closed-end funds, not ETFs, so the ETF lists leave them out."""
    try:
        raw = (PROJECT_ROOT / "tickers.txt").read_text(encoding="utf-8")
        return {t.strip().upper() for t in raw.replace("\n", ",").split(",") if t.strip()}
    except Exception:
        return set()


def refresh_etf_cache(con, session: str | None = None) -> dict:
    """Export the ETF screen to etf_cache.json. Returns the metadata.

    Called by app.py after every ETF fetch (and before a manual send), for the
    same reason as refresh_scan_cache: the app holds the only DuckDB
    connection.

    The export is ONE date's cohort, never each fund's latest row: a manual
    fetch of 30 tickers would otherwise rank today's bars against yesterday's
    for the other 3,700. The cohort date is the newest as_of_date (not after
    `session`, so an intraday fetch never leaks in) holding at least half as
    many funds as the most populous date, and every fund is read AT that date.
    The trend score is recomputed with scoring.compute_trend_score(), exactly
    as the ETF tab does, so the email and the screen agree.
    """
    import scoring

    session = session or mc.last_completed_trading_day()
    meta = {"as_of": mc.et_today().isoformat(), "session": session,
            "exported_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M CST"),
            "close_date": None, "n_etfs": 0, "n_dates": {}, "rows": {}}
    if con is None:
        return meta
    try:
        counts = con.execute("""
            SELECT CAST(as_of_date AS TEXT), COUNT(*) FROM (
                SELECT ticker, MAX(as_of_date) AS as_of_date FROM tech_indicators
                WHERE asset_type = 'etf' AND as_of_date <= CAST(? AS DATE)
                GROUP BY ticker) GROUP BY 1
        """, [session]).fetchall()
        n_dates = {d: int(n) for d, n in counts if d}
        if not n_dates:
            log("  ETF export: no ETF rows in tech_indicators")
            return meta
        biggest = max(n_dates.values())
        close_date = max(d for d, n in n_dates.items() if n * 2 >= biggest)
        cur = con.execute("""
            WITH p AS (
                SELECT ticker, long_name, category, fund_family, expense_ratio,
                       aum, avg_volume, CAST(fetch_date AS TEXT) AS profile_date
                FROM etf_profile
                QUALIFY ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY fetch_date DESC) = 1
            )
            SELECT t.*, p.long_name AS p_long_name, p.category AS p_category,
                   p.fund_family AS p_family, p.expense_ratio AS p_expense_ratio,
                   p.aum AS p_aum, p.avg_volume AS p_avg_volume,
                   p.profile_date AS p_profile_date
            FROM tech_indicators t LEFT JOIN p ON t.ticker = p.ticker
            WHERE t.asset_type = 'etf' AND t.as_of_date = CAST(? AS DATE)
        """, [close_date])
        names = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    except Exception as exc:
        log(f"WARN: ETF export query failed ({type(exc).__name__}: {exc}).")
        return meta

    stocks = _stock_universe()
    out: dict[str, dict] = {}
    for raw in raw_rows:
        d = dict(zip(names, raw))
        t = d["ticker"]
        if t in stocks:
            continue
        score = scoring.compute_trend_score(d)
        if score is None:
            score = _safe(d.get("trend_score"))
        name = d.get("p_long_name") or ""
        out[t] = {
            "name": name,
            "category": d.get("p_category") or "",
            "family": d.get("p_family") or "",
            "expense_ratio": _safe(d.get("p_expense_ratio")),
            "aum": _safe(d.get("p_aum")),
            "avg_volume": _safe(d.get("p_avg_volume")),
            "profile_date": d.get("p_profile_date"),
            "dvol_20d": _safe(d.get("avg_dollar_vol_20d")),
            "trend_score": _safe(score),
            "pct_change": _safe(d.get("daily_pct_change")),
            "px_5d": _safe(d.get("ret_5d")),
            "px_3m": _safe(d.get("ret_60d")),
            "px_1y": _safe(d.get("ret_252d")),
            "from_high": _safe(d.get("pct_from_52w_high")),
            "leveraged": is_leveraged(name, d.get("p_category")),
        }

    meta.update({"close_date": close_date, "n_etfs": len(out), "n_dates": n_dates,
                 "rows": out})
    try:
        REPORTS_DIR.mkdir(exist_ok=True)
        tmp = ETF_CACHE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(meta), encoding="utf-8")
        tmp.replace(ETF_CACHE)
        missing = sum(n_dates.values()) - len(raw_rows)
        log(f"  ETF export: {len(out)} ETF(s) at close {close_date}"
            + (f" ({missing} fund(s) with no row for that date left out)"
               if missing else ""))
    except Exception as exc:
        log(f"WARN: could not write the ETF cache ({type(exc).__name__}: {exc}).")
    return meta


def read_etf_cache() -> dict:
    """The exported ETF screen, or an empty shell. Never raises."""
    try:
        blob = json.loads(ETF_CACHE.read_text(encoding="utf-8"))
        if isinstance(blob.get("rows"), dict):
            return blob
    except Exception:
        pass
    return {}


def _read_app_prefs() -> dict:
    try:
        return json.loads(APP_PREFS.read_text(encoding="utf-8"))
    except Exception:
        return {}


def etf_wait_reason(etf_blob: dict, session: str,
                    now: datetime | None = None,
                    prefs: dict | None = None) -> str | None:
    """Why the scan email should wait for the after-scan ETF refresh, or None.

    Waits only when all of these hold: the app's auto-scan AND its after-scan
    ETF refresh are both switched on (otherwise nothing is coming), the
    exported ETF data predates `session`, it is still `session`'s own evening
    in ET (a next-day catch-up never waits), and it is before
    ETF_WAIT_UNTIL_ET. Past that the email goes with the older ETF data,
    labelled -- a slow ETF refresh must never cost the stock lists.
    """
    prefs = _read_app_prefs() if prefs is None else prefs
    if not prefs.get("auto_scan_enabled", True) or not prefs.get("etf_auto_refresh", True):
        return None
    close = (etf_blob or {}).get("close_date")
    if close and close >= session:
        return None
    now = now or datetime.now(ET)
    if now.date().isoformat() != session:
        return None
    if (now.hour, now.minute) >= ETF_WAIT_UNTIL_ET:
        return None
    h, m = ETF_WAIT_UNTIL_ET
    return (f"waiting for the after-scan ETF refresh (ETF data "
            f"{close or 'not exported yet'}, session {session}) -- "
            f"sends without it from {h:02d}:{m:02d} ET")


def load_prices_from_db(con, tickers: list[str], session: str) -> dict[str, dict]:
    """Daily move for `session` straight from price_history.

    The scan writes real closes for ~2 500 stocks each evening. Yahoo's own
    daily bar for the same session can carry a NULL close for hours (and has
    been seen to regress back to null after serving a real one), so the local
    table is both faster and more reliable than re-fetching. ETFs are absent
    from price_history, so index/board tickers still come from the network.
    """
    if con is None or not tickers:
        return {}
    try:
        rows = con.execute("""
            WITH ranked AS (
                SELECT ticker, date, close, volume,
                       row_number() OVER (PARTITION BY ticker ORDER BY date DESC) AS rn
                FROM price_history
                WHERE date <= ? AND ticker IN (SELECT unnest(?))
            )
            SELECT ticker,
                   max(CASE WHEN rn = 1 THEN date   END) AS d1,
                   max(CASE WHEN rn = 1 THEN close  END) AS c1,
                   max(CASE WHEN rn = 1 THEN volume END) AS v1,
                   max(CASE WHEN rn = 2 THEN close  END) AS c2
            FROM ranked WHERE rn <= 2 GROUP BY ticker
        """, [session, tickers]).fetchall()
    except Exception as exc:
        log(f"WARN: price_history lookup failed ({type(exc).__name__}: {exc}).")
        return {}

    out: dict[str, dict] = {}
    for tkr, d1, c1, v1, c2 in rows:
        close, prev = _safe(c1), _safe(c2)
        # Only counts if it is the session asked for -- an older row would
        # silently present stale prices as today's.
        if close is None or prev in (None, 0) or str(d1) != session:
            continue
        out[tkr] = {"ticker": tkr, "close": close, "prev_close": prev,
                    "pct_change": (close / prev - 1.0) * 100.0,
                    "volume": _safe(v1), "bar_date": str(d1), "source": "db"}
    return out


def load_soxx_holdings(con) -> list[str]:
    """Parse the hand-maintained constituent file and warn on drift."""
    if not HOLDINGS_FILE.exists():
        log(f"ERROR: {HOLDINGS_FILE.name} missing -- SOXL constituents section skipped.")
        return []
    text = re.sub(r"#.*", "", HOLDINGS_FILE.read_text())
    tickers, seen = [], set()
    for tok in re.split(r"[,\s]+", text):
        t = tok.strip().upper()
        if t and t not in seen:
            seen.add(t)
            tickers.append(t)

    # Drift detector: yfinance only exposes SOXX's top 10, but if one of those is
    # missing from the file the file is certainly stale.
    if con is not None:
        try:
            row = con.execute(
                "SELECT top_holdings_json FROM etf_profile WHERE ticker='SOXX' "
                "ORDER BY fetch_date DESC LIMIT 1"
            ).fetchone()
            if row and row[0]:
                top = [h.get("symbol", "").upper() for h in json.loads(row[0])]
                missing = [s for s in top if s and s not in seen]
                if missing:
                    log(f"DRIFT: SOXX top-10 names absent from {HOLDINGS_FILE.name}: "
                        f"{', '.join(missing)} -- refresh the file.")
        except Exception:
            pass  # drift check is advisory only
    return tickers


HOLDINGS_SOURCE = ("https://www.direxion.com/product/"
                   "daily-semiconductor-bull-bear-3x-etfs?keyword=SOXL"
                   "  (see 'All Index Holdings')")

# iShares' own holdings CSV for SOXX (portfolioId 239705). Unlike the iShares
# product page (HTML) this "varnish-api" document endpoint answers a plain GET
# with text/csv. OMIT asOfDate: without it the endpoint serves the latest file;
# a date with no published file returns a body whose as-of reads "-".
ISHARES_HOLDINGS_URL = (
    "https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/"
    "api/v1/get-fund-document?appType=PRODUCT_PAGE&appSubType=ISHARES"
    "&targetSite=us-ishares&locale=en_US&portfolioId=239705&userType=individual"
    "&component=holdings")
# BlackRock symbol -> Yahoo symbol, for names where they differ. NXP
# Semiconductors is the known trap (Yahoo "NXP" is an unrelated ~$13 entity);
# BlackRock currently prints NXPI, but keep the guard.
ISHARES_TO_YAHOO = {"NXP": "NXPI"}
HOLDINGS_MIN_NAMES = 20         # a smaller list means a broken download, not a rebalance


def fetch_ishares_holdings() -> tuple[list[str], str] | None:
    """(equity tickers by weight desc, as-of ISO date) from iShares, or None."""
    import csv
    import io
    import urllib.request
    try:
        req = urllib.request.Request(ISHARES_HOLDINGS_URL, headers={
            "User-Agent": news_fetcher._UA, "Accept": "text/csv,*/*"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read(2_000_000).decode("utf-8-sig", errors="replace")
        m = re.search(r'Fund Holdings as of,"([^"]+)"', raw)
        asof = datetime.strptime(m.group(1), "%b %d, %Y").date().isoformat()
        rows = list(csv.DictReader(io.StringIO(raw[raw.index("Ticker,Name"):])))
        eq = [r for r in rows if (r.get("Asset Class") or "").strip() == "Equity"]

        def _w(r):
            try:
                return float((r.get("Weight (%)") or "0").replace(",", ""))
            except ValueError:
                return 0.0
        eq.sort(key=_w, reverse=True)
        tickers = []
        for r in eq:
            t = ISHARES_TO_YAHOO.get(r["Ticker"].strip().upper(), r["Ticker"].strip().upper())
            if t and t not in tickers:
                tickers.append(t)
    except Exception as exc:
        log(f"WARN: iShares holdings download failed ({type(exc).__name__}: {exc}) "
            f"-- keeping {HOLDINGS_FILE.name}")
        return None
    if len(tickers) < HOLDINGS_MIN_NAMES:
        log(f"WARN: iShares holdings returned only {len(tickers)} equities "
            f"-- keeping {HOLDINGS_FILE.name}")
        return None
    return tickers, asof


def refresh_holdings_file() -> bool:
    """Rewrite soxx_holdings.txt from iShares when the membership changed.

    Runs at the start of every real build (one ~6 KB request). Any failure
    leaves the existing file untouched, so the newsletter degrades to the old
    hand-maintained behaviour rather than losing the section. Returns True if
    the file was rewritten.
    """
    got = fetch_ishares_holdings()
    if got is None:
        return False
    new, asof = got
    old = []
    if HOLDINGS_FILE.exists():
        text = re.sub(r"#.*", "", HOLDINGS_FILE.read_text())
        old = [t.strip().upper() for t in re.split(r"[,\s]+", text) if t.strip()]
    added = [t for t in new if t not in old]
    removed = [t for t in old if t not in new]
    # Membership only. iShares republishes daily, so rewriting on a new as-of
    # date would churn this git-tracked file every trading day for nothing.
    if not added and not removed:
        return False

    lines = [
        "# SOXX constituents -- the SOXL section's universe. SOXL is a 3x swap-based",
        "# fund holding no equities, so the holdings of an ETF on the same index stand in.",
        "#",
        "# AUTO-WRITTEN by daily_close.refresh_holdings_file() from iShares' SOXX",
        "# holdings CSV; edits here are overwritten on the next change of membership.",
        f"# as-of: {asof}   (date of the iShares file this membership change came from)",
        f"# source: {ISHARES_HOLDINGS_URL}",
        f"# symbol fixes applied (BlackRock -> Yahoo): {ISHARES_TO_YAHOO}",
        "# order: index weight, largest first",
        "",
    ] + [", ".join(new[i:i + 10]) for i in range(0, len(new), 10)]
    tmp = HOLDINGS_FILE.with_suffix(".txt.tmp")
    tmp.write_text("\n".join(lines) + "\n")
    tmp.replace(HOLDINGS_FILE)
    log(f"HOLDINGS: refreshed from iShares (as of {asof}, {len(new)} names)"
        + (f"; added {', '.join(added)}" if added else "")
        + (f"; removed {', '.join(removed)}" if removed else ""))
    unlabeled = [t for t in new if t not in SOXX_SEGMENTS]
    if unlabeled:
        log(f"HOLDINGS: no SOXX_SEGMENTS label for {', '.join(unlabeled)} "
            f"-- they render as 'other'; add them to SOXX_SEGMENTS")
    return True
HOLDINGS_MAX_AGE_DAYS = 100     # roughly one quarterly rebalance


def check_holdings() -> int:
    """Audit soxx_holdings.txt against every signal available locally.

    The file is normally kept current by refresh_holdings_file() from iShares'
    SOXX holdings CSV (Direxion's own list sits behind an authenticated API).
    This audit is for when that download is failing, or to sanity-check it.
    """
    con = open_db()
    holdings = load_soxx_holdings(con)
    asof = holdings_asof()
    print(f"soxx_holdings.txt -- {len(holdings)} names, as-of {asof}")
    print(f"official source: {HOLDINGS_SOURCE}\n")

    stale_days = None
    try:
        stale_days = (mc.et_today() - date.fromisoformat(asof)).days
        if stale_days > HOLDINGS_MAX_AGE_DAYS:
            print(f"!! list is {stale_days} days old (> {HOLDINGS_MAX_AGE_DAYS}) "
                  f"-- re-check it against the source above\n")
    except Exception:
        print("!! could not read an as-of date from the file\n")

    # Industry sanity: a name the fundamentals table does not call a
    # semiconductor business is the most likely mistake in a hand-made list.
    suspects = []
    if con is not None:
        try:
            rows = con.execute(
                "WITH l AS (SELECT ticker, max(fetch_date) fd FROM fundamentals GROUP BY ticker) "
                "SELECT f.ticker, TRY(json_extract_string(f.raw_info_json,'$.industry')), f.market_cap "
                "FROM fundamentals f JOIN l ON f.ticker=l.ticker AND f.fetch_date=l.fd "
                "WHERE f.ticker IN (SELECT unnest(?))", [holdings]).fetchall()
            known = {r[0]: (r[1] or "?", r[2]) for r in rows}
            for t in holdings:
                ind, cap = known.get(t, ("(not in fundamentals)", None))
                if "Semiconductor" not in ind:
                    suspects.append(f"  {t:6s} {ind[:44]:46s}"
                                    f"{f'${cap/1e9:.1f}B' if cap else ''}")
        except Exception as exc:
            print(f"(industry check unavailable: {type(exc).__name__})")

    if suspects:
        print("Names NOT classified as a semiconductor industry -- verify against the source:")
        print("\n".join(suspects), "\n")

    # yfinance exposes SOXX's and SMH's top 10; anything there but missing here
    # is a certain omission.
    for proxy in ("SOXX", "SMH"):
        try:
            with YF_DL_LOCK:
                top = list(yf.Ticker(proxy, session=YF_SESSION).funds_data.top_holdings.index)
            missing = [t for t in top if t not in holdings]
            print(f"{proxy} top-10: {'all present' if not missing else 'MISSING ' + ', '.join(missing)}")
        except Exception as exc:
            print(f"{proxy} top-10 unavailable ({type(exc).__name__})")

    if con is not None:
        try:
            con.close()
        except Exception:
            pass
    return 0


def holdings_asof() -> str:
    if not HOLDINGS_FILE.exists():
        return "unknown"
    m = re.search(r"as-of:\s*(\d{4}-\d{2}-\d{2})", HOLDINGS_FILE.read_text())
    return m.group(1) if m else "unknown"


# ─────────────────────────────────────────────────────────────────────────────
# Price fetch
# ─────────────────────────────────────────────────────────────────────────────

QUOTE_URL = "https://query2.finance.yahoo.com/v7/finance/quote"
QUOTE_BATCH = 100


def fetch_quotes(tickers: list[str], label: str = "") -> dict[str, dict]:
    """Daily move from Yahoo's quote endpoint -- the authoritative source.

    WHY NOT THE DAILY BARS: yfinance's historical array publishes a session's
    bar with a NULL close for hours and has been seen to regress a real close
    back to null. dropna() then silently compares today against the session
    BEFORE yesterday -- observed live, XLK reported +0.25% (vs 09-21) when the
    true move was -0.47%. regularMarketChangePercent carries the exchange's own
    previous close and is immune to those gaps.

    Needs Yahoo's cookie/crumb handshake, so it goes through yfinance's YfData
    rather than a bare request (a plain call returns 401).
    """
    tickers = [t for t in dict.fromkeys(tickers) if t]
    if not tickers:
        return {}
    try:
        from yfinance.data import YfData
        client = YfData(session=YF_SESSION)
    except Exception as exc:
        log(f"WARN: quote client unavailable ({type(exc).__name__}: {exc}).")
        return {}

    out: dict[str, dict] = {}
    batches = [tickers[i:i + QUOTE_BATCH] for i in range(0, len(tickers), QUOTE_BATCH)]
    for i, batch in enumerate(batches, 1):
        try:
            with YF_DL_LOCK:
                js = client.get_raw_json(QUOTE_URL, params={"symbols": ",".join(batch)})
            results = (js or {}).get("quoteResponse", {}).get("result", []) or []
        except Exception as exc:
            log(f"  {label} quote batch {i}/{len(batches)} failed "
                f"({type(exc).__name__}: {exc})")
            continue

        for q in results:
            sym = q.get("symbol")
            px = _safe(q.get("regularMarketPrice"))
            pct = _safe(q.get("regularMarketChangePercent"))
            if not sym or px is None or pct is None:
                continue
            ts = q.get("regularMarketTime")
            try:
                bar_date = datetime.fromtimestamp(float(ts), ET).date().isoformat()
            except (TypeError, ValueError, OSError):
                bar_date = None
            out[sym] = {
                "ticker": sym, "close": px,
                "prev_close": _safe(q.get("regularMarketPreviousClose")),
                "pct_change": pct,
                "volume": _safe(q.get("regularMarketVolume")),
                "bar_date": bar_date,
                "market_state": q.get("marketState") or "",
                "source": "quote",
            }
        if len(batches) > 1:
            log(f"  {label} quotes {i}/{len(batches)}: {len(out)}/{len(tickers)} resolved")
    return out


def _extract(df: pd.DataFrame, ticker: str, multi: bool) -> dict | None:
    """Pull the last two valid closes for one ticker.

    yf.download returns a MultiIndex frame for multiple tickers and flat columns
    for a single one -- both shapes have to be handled (CLAUDE.md convention).

    Yahoo publishes the current session's bar with a NULL close for hours after
    the close (and has been observed to regress a real close back to null), so
    a bar that has volume but no close is reported as `pending_date`: the
    session exists, its close just has not landed. Callers fill those from the
    live quote.
    """
    try:
        sub = df[ticker] if multi else df
    except (KeyError, TypeError):
        return None
    if sub is None or getattr(sub, "empty", True) or "Close" not in sub.columns:
        return None

    # Scan backwards for the newest bar that traded (has volume). Checking only
    # the final row is wrong: a board download mixes equities with crypto, and
    # crypto's extra weekend/next-day rows pad the equity frames with all-NaN
    # rows, hiding the real pending bar behind them.
    pending = None
    for i in range(len(sub) - 1, -1, -1):
        row = sub.iloc[i]
        if not _safe(row.get("Volume")):
            continue                      # a padded row, not a session
        if pd.isna(row.get("Close")):
            pending = sub.index[i].date().isoformat()
        break

    valid = sub.dropna(subset=["Close"])
    if len(valid) < 2:
        return None
    close = _safe(valid["Close"].iloc[-1])
    prev = _safe(valid["Close"].iloc[-2])
    if close is None or prev in (None, 0):
        return None
    vol = _safe(valid["Volume"].iloc[-1]) if "Volume" in valid.columns else None
    return {
        "ticker": ticker,
        "close": close,
        "prev_close": prev,
        "pct_change": (close / prev - 1.0) * 100.0,
        "volume": vol,
        "bar_date": valid.index[-1].date().isoformat(),
        "pending_date": pending,
        "source": "bar",
    }


def fill_pending_closes(quotes: dict[str, dict], session: str) -> int:
    """Use the live quote for tickers whose `session` bar has no close yet.

    After the bell Yahoo's regularMarketPrice is the settled close, so this
    recovers the current session when its daily bar is still null -- the same
    fallback swing_analysis.get_latest_quote_price() uses for the dashboard.
    Only applied to a bar Yahoo itself reports for `session`, never to invent
    one.
    """
    filled = 0
    for tkr, rec in quotes.items():
        if rec.get("pending_date") != session or rec.get("bar_date") == session:
            continue
        try:
            with YF_DL_LOCK:
                price = yf.Ticker(tkr, session=YF_SESSION).fast_info.last_price
            price = _safe(price)
        except Exception:
            price = None
        if price is None:
            continue
        prev = rec["close"]                      # the last settled close
        rec.update(close=price, prev_close=prev,
                   pct_change=(price / prev - 1.0) * 100.0 if prev else None,
                   bar_date=session, source="quote")
        filled += 1
    return filled


def fetch_daily_moves(tickers: list[str], label: str = "") -> dict[str, dict]:
    """Latest close + 1-day % change for each ticker, chunked with one retry."""
    tickers = [t for t in dict.fromkeys(tickers) if t]
    if not tickers:
        return {}

    out: dict[str, dict] = {}
    chunks = [tickers[i:i + CHUNK] for i in range(0, len(tickers), CHUNK)]
    for i, chunk in enumerate(chunks, 1):
        try:
            with YF_DL_LOCK:
                df = yf.download(chunk, period="5d", group_by="ticker", progress=False,
                                 auto_adjust=False, threads=False, session=YF_SESSION)
        except Exception as exc:
            log(f"WARN: download failed for chunk {i}/{len(chunks)} "
                f"({type(exc).__name__}: {exc}).")
            continue
        multi = isinstance(df.columns, pd.MultiIndex)
        for t in chunk:
            rec = _extract(df, t, multi)
            if rec:
                out[t] = rec
        log(f"  {label or 'fetch'} chunk {i}/{len(chunks)}: {len(out)}/{len(tickers)} resolved")

    missing = [t for t in tickers if t not in out]
    if missing:
        # Yahoo intermittently reports live large caps as "possibly delisted";
        # a single retry recovers nearly all of them.
        log(f"  retrying {len(missing)} ticker(s) that returned no data")
        # Yahoo answers 401 "Invalid Crumb" when the retry follows the bulk pass
        # too closely, so back off first and retry in small, unthreaded batches.
        time.sleep(RETRY_BACKOFF_S)
        for i in range(0, len(missing), RETRY_CHUNK):
            chunk = missing[i:i + RETRY_CHUNK]
            if i:
                time.sleep(2)
            try:
                df = yf.download(chunk, period="5d", group_by="ticker", progress=False,
                                 auto_adjust=False, threads=False)
            except Exception:
                continue
            multi = isinstance(df.columns, pd.MultiIndex)
            for t in chunk:
                rec = _extract(df, t, multi)
                if rec:
                    out[t] = rec
        still = [t for t in tickers if t not in out]
        if still:
            log(f"  dropped {len(still)} ticker(s) with no usable data: "
                f"{', '.join(still[:12])}{' ...' if len(still) > 12 else ''}")
    return out


def fetch_rsi(ticker: str, session: str | None = None,
              latest_close: float | None = None) -> tuple[float | None, str | None]:
    """RSI(14) for one ticker, computed as technical_fetcher.py:319 does so the
    number agrees with the rest of the tool. Used for SOXL and SOXX.

    When Yahoo's history has not yet published `session`, the quote close is
    appended so the RSI describes the session the newsletter reports. Without
    this the SOXL block was stamped a day behind the rest of the email.
    """
    try:
        with YF_DL_LOCK:
            df = yf.download(ticker, period="6mo", progress=False, auto_adjust=False,
                             threads=False, session=YF_SESSION)
        if isinstance(df.columns, pd.MultiIndex):
            df = (df.xs(ticker, axis=1, level=1)
                  if ticker in df.columns.get_level_values(1) else df[ticker])
        close = df["Close"].dropna()
        if len(close) < 20:
            return None, None

        if session and latest_close is not None:
            last = close.index[-1].date().isoformat()
            if last < session:
                close = pd.concat([close, pd.Series([latest_close],
                                                    index=[pd.Timestamp(session)])])
            elif last == session:
                close.iloc[-1] = latest_close

        rsi = ta.momentum.RSIIndicator(close, window=14).rsi()
        return _safe(rsi.iloc[-1]), close.index[-1].date().isoformat()
    except Exception as exc:
        log(f"WARN: {ticker} RSI computation failed ({type(exc).__name__}: {exc}).")
        return None, None


def fetch_soxl_rsi(session: str | None = None,
                   latest_close: float | None = None) -> tuple[float | None, str | None]:
    return fetch_rsi("SOXL", session, latest_close)


SOXX_MAP_CID = "soxx_map"


def fetch_soxx_map(tickers: list[str], latest: dict[str, dict] | None = None,
                   session: str | None = None) -> dict[str, dict]:
    """RSI / distance-from-high points for the constituent map (soxx_map.py).

    period="max": the colour encodes sessions since the ALL-TIME high, which
    needs the full history. Unadjusted (auto_adjust=False) so the highs are
    the prices actually printed -- Yahoo's Close/High are split-adjusted
    either way. As in fetch_soxl_rsi(), the quote close is appended when the
    history has not published `session` yet; its High is taken as that close.
    """
    if not tickers:
        return {}
    uniq = sorted(set(tickers))
    try:
        with YF_DL_LOCK:
            df = yf.download(uniq, period="max", group_by="ticker", progress=False,
                             auto_adjust=False, threads=False, session=YF_SESSION)
    except Exception as exc:
        log(f"WARN: constituent map download failed ({type(exc).__name__}: {exc}).")
        return {}

    multi = isinstance(df.columns, pd.MultiIndex)
    closes, highs = {}, {}
    for t in uniq:
        try:
            sub = df[t] if multi else df
        except (KeyError, TypeError):
            continue
        if sub is None or getattr(sub, "empty", True) or "Close" not in sub.columns:
            continue
        sub = sub[["Close", "High"]].dropna(subset=["Close"])
        if not len(sub):
            continue
        q = (latest or {}).get(t) or {}
        qc = _safe(q.get("close"))
        if session and q.get("bar_date") == session and qc:
            last = sub.index[-1].date().isoformat()
            if last < session:
                sub = pd.concat([sub, pd.DataFrame({"Close": [qc], "High": [qc]},
                                                   index=[pd.Timestamp(session)])])
            elif last == session:
                sub = sub.copy()
                sub.iloc[-1, sub.columns.get_loc("Close")] = qc
                sub.iloc[-1, sub.columns.get_loc("High")] = max(qc, sub["High"].iloc[-1])
        # Never let the map describe a day past the one being reported.
        if session:
            sub = sub[sub.index <= pd.Timestamp(session)]
        closes[t], highs[t] = sub["Close"], sub["High"]
    if not closes:
        return {}
    points = soxx_map.compute_points(pd.DataFrame(closes), pd.DataFrame(highs))
    dropped = [t for t in uniq if t not in points]
    if dropped:
        log(f"  constituent map: no usable history for {', '.join(dropped)}")
    return points


def build_soxx_map(holdings: list[str], meta: dict[str, dict], latest: dict[str, dict],
                   session: str) -> tuple[dict[str, dict], bytes | None]:
    """Points + PNG for the constituent map. Never raises: a missing chart
    must not cost the rest of the newsletter."""
    points = fetch_soxx_map(list(holdings) + [soxx_map.INDEX_TICKER], latest, session)
    if len(points) < 5:
        log(f"WARN: constituent map skipped ({len(points)} usable names).")
        return points, None
    try:
        png = soxx_map.render_png(points, meta, session)
        log(f"  constituent map: {len(points)} points, {len(png) / 1024:.0f} KB PNG")
        return points, png
    except Exception as exc:
        log(f"WARN: constituent map render failed ({type(exc).__name__}: {exc}).")
        return points, None


# ─────────────────────────────────────────────────────────────────────────────
# Multi-horizon returns (5d / 3m / 1y, price and volume)
# ─────────────────────────────────────────────────────────────────────────────
# Bar offsets follow storage.compute_returns_for_tickers (storage.py:2589-2608):
# N+1 rows back, so "5d" spans five completed sessions.
HZ_PRICE = (("px_5d", 6), ("px_3m", 64), ("px_1y", 253))
# Volume is averaged over the window and compared with the preceding window of
# equal length. A single day's volume 3 months ago is noise, not a baseline.
HZ_VOL = (("vol_5d", 5), ("vol_3m", 63), ("vol_1y", 252))


def fetch_multi_horizon(tickers: list[str], latest: dict[str, dict] | None = None,
                        session: str | None = None) -> dict[str, dict]:
    """5d/3m/1y price and volume change for the handful of rendered movers.

    Straight from Yahoo rather than from price_history, for the same reason the
    rest of this file takes prices from the network: open_db() returns None
    whenever the Streamlit app is running, which is the common case, and the
    universe cache carries no price data -- a DB-sourced column would render
    blank most days. One batched download for ~30 tickers costs a few seconds.

    period="3y", not "2y": the 1-year volume comparison needs 504 bars (252
    current + 252 prior) and two calendar years returns only ~501 trading days,
    which silently nulled every vol_1y.

    `latest` / `session`: when Yahoo's history has not published `session`'s
    close yet (it lags the quote endpoint by hours, see fetch_quotes), the
    quote close is appended -- the same fix fetch_soxl_rsi() uses -- so the
    horizons and moving averages describe the session the email reports.
    Also returns ma20/ma50/ma200 and the anchoring close as `ma_close`.
    """
    if not tickers:
        return {}
    uniq = sorted(set(tickers))
    try:
        with YF_DL_LOCK:
            # group_by="ticker" matters: the default groups by FIELD, giving a
            # MultiIndex of (Close, AAPL) so df[ticker] raises and every
            # horizon silently comes back None.
            df = yf.download(uniq, period="3y", group_by="ticker", progress=False,
                             auto_adjust=False, threads=False, session=YF_SESSION)
    except Exception as exc:
        log(f"WARN: multi-horizon download failed ({type(exc).__name__}: {exc}) -- "
            f"5d/3m/1y omitted.")
        return {}

    multi = isinstance(df.columns, pd.MultiIndex)
    out: dict[str, dict] = {}
    for t in uniq:
        try:
            sub = df[t] if multi else df
        except (KeyError, TypeError):
            continue
        if sub is None or getattr(sub, "empty", True) or "Close" not in sub.columns:
            continue

        close = sub["Close"].dropna()
        vol = sub["Volume"].dropna() if "Volume" in sub.columns else None
        q = (latest or {}).get(t) or {}
        if (session and q.get("bar_date") == session and _safe(q.get("close"))
                and len(close)):
            last = close.index[-1].date().isoformat()
            if last < session:
                close = pd.concat([close, pd.Series([q["close"]],
                                                    index=[pd.Timestamp(session)])])
            elif last == session:
                close = close.copy()
                close.iloc[-1] = q["close"]
        rec: dict[str, float | None] = {}

        for key, back in HZ_PRICE:
            # A recent listing (ALAB, CRDO) simply has no bar that far back.
            if len(close) < back:
                rec[key] = None
                continue
            now, then = _safe(close.iloc[-1]), _safe(close.iloc[-back])
            rec[key] = _safe((now / then - 1.0) * 100.0) if (now and then) else None

        for key, win in HZ_VOL:
            if vol is None or len(vol) < win * 2:
                rec[key] = None
                continue
            cur = _safe(vol.iloc[-win:].mean())
            prior = _safe(vol.iloc[-win * 2:-win].mean())
            rec[key] = _safe((cur / prior - 1.0) * 100.0) if (cur and prior) else None

        rec["ma_close"] = _safe(close.iloc[-1]) if len(close) else None
        for n in SECTOR_MAS:
            rec[f"ma{n}"] = _safe(close.iloc[-n:].mean()) if len(close) >= n else None

        out[t] = rec

    n_full = sum(1 for r in out.values() if r.get("px_1y") is not None)
    log(f"  horizons: {len(out)}/{len(uniq)} tickers resolved ({n_full} with a full year)")
    return out


def attach_horizons(movers: list[dict], horizons: dict[str, dict]) -> None:
    """Copy the horizon figures onto each mover dict, in place."""
    for m in movers:
        m.update(horizons.get(m["ticker"], {}))


# ─────────────────────────────────────────────────────────────────────────────
# News + AI reasons
# ─────────────────────────────────────────────────────────────────────────────

NEWS_TIMEOUT_S = 420
# Extra articles fetched per ticker beyond what is rendered: post-close stories
# are newest and sort first, so without headroom they can crowd the pre-close
# ones -- the only ones allowed to explain the move -- out of the list.
NEWS_EXTRA_ARTICLES = 3
# Quality gate (see build_report). A normal day prices ~98% of the universe.
QUALITY_MIN_COVERAGE = 0.90
QUALITY_MIN_HORIZONS = 0.50
BODY_DEADLINE_S = 200
# Below this share of articles with readable text, log a WARNING. A normal run
# gets ~50% (Yahoo-hosted copies extract reliably; paywalls and Google links do not).
NEWS_MIN_BODY_SHARE = 0.10
# The fallback pass is Google-only (plain urllib, cannot abort) and fetches no
# bodies, so it is quick: ~0.3 s politeness delay per ticker.
NEWS_RETRY_TIMEOUT_S = 180


def _run_news_child(spec: dict, timeout: int, label: str
                    ) -> tuple[dict[str, list], bool, str]:
    """Run news_fetcher once. Returns (articles by ticker, finished, stderr tail).

    The child streams one JSON line per ticker, so whatever it wrote before a
    crash or timeout is still usable. `finished` is True only when the final
    line (which carries the bodies) arrived.
    """
    try:
        proc = subprocess.run(
            [sys.executable, str(HERE / "news_fetcher.py")],
            input=json.dumps(spec), capture_output=True, text=True, timeout=timeout)
        stdout, stderr, rc = proc.stdout or "", proc.stderr or "", proc.returncode
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout or b""
        stdout = out.decode("utf-8", "replace") if isinstance(out, bytes) else out
        stderr, rc = "", None
        log(f"WARN: news {label} exceeded {timeout}s")

    got: dict[str, list] = {}
    final = None
    for line in stdout.splitlines():
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue                           # a line cut off mid-write by the abort
        if "final" in obj:
            final = obj["final"]
        elif "ticker" in obj:
            got[obj["ticker"]] = obj.get("articles") or []
    if final is not None:
        got.update(final)

    tail = stderr.strip().splitlines()[-1:] or ["no stderr"]
    if rc not in (0, None):
        crashed = rc < 0 or rc > 128
        log(f"WARN: news {label} {'CRASHED' if crashed else 'failed'} "
            f"(exit {rc}: {tail[0][:120]}) -- kept {len(got)}/{len(spec['movers'])} tickers")
    return got, final is not None and rc == 0, tail[0]


def session_close_utc(session: str) -> datetime:
    """The regular-session close for `session` (handles early closes)."""
    try:
        sch = mc._NYSE.schedule(start_date=session, end_date=session)
        if not sch.empty:
            return sch["market_close"].iloc[0].to_pydatetime()
    except Exception:
        pass
    d = date.fromisoformat(session)
    return datetime(d.year, d.month, d.day, 16, 0, tzinfo=ET)


def _timing_label(delta_h: float) -> str:
    a = abs(delta_h)
    span = f"{max(int(a * 60), 1)}m" if a < 1 else (f"{int(a)}h" if a < 48 else f"{int(a // 24)}d")
    return f"{span} {'after' if delta_h > 0 else 'before'} close"


def tag_news_timing(movers: list[dict], close_utc: datetime) -> int:
    """Stamp every article with where it falls relative to the session close.

    h["after_close"] is True / False, or None when the publish time is unknown;
    h["timing"] is a label such as "3h before close". Only after_close is False
    may be given to Gemini as an explanation: a story published after 4pm ET
    cannot have moved the regular-session close -- MRVL (Oct 2026) was credited
    with rallying on its LITE bid when the bid came out after the close and the
    stock FELL on it. Returns the number of after-close articles.
    """
    n_after = 0
    seen: set[int] = set()
    for m in movers:
        for h in m.get("news") or []:
            if id(h) in seen:
                continue
            seen.add(id(h))
            try:
                pub = datetime.fromisoformat(h["published"]) if h.get("published") else None
            except (TypeError, ValueError):
                pub = None
            if pub is None:
                h["after_close"], h["timing"] = None, "time unknown"
                continue
            delta_h = (pub - close_utc).total_seconds() / 3600
            h["after_close"] = delta_h > 0
            h["timing"] = _timing_label(delta_h)
            n_after += h["after_close"]
    return n_after


def pre_close_news(m: dict) -> list[dict]:
    """The articles allowed to explain the session's move."""
    return [h for h in (m.get("news") or []) if h.get("after_close") is False]


def attach_news(movers: list[dict], hours: int = 48, limit: int = 6,
                bodies_for: set[str] | None = None) -> None:
    """Attach recent articles (headline + body where retrievable) to each mover.

    Runs news_fetcher as a SUBPROCESS. Yahoo's feed requires yfinance's
    curl_cffi transport, and libcurl-impersonate has aborted the interpreter
    outright (SIGABRT in SSL_write) when Yahoo throttles -- which it does
    hardest right after the close, exactly when this job runs. A native abort
    is uncatchable in-process, so isolation is the only way to keep a crash
    from costing the whole newsletter.

    A crash keeps every ticker the child already streamed out; the rest are
    retried Google-only, which cannot abort. Tickers that still got nothing
    are marked `news_failed` so the email says the fetch failed rather than
    claiming there was no news.
    """
    for m in movers:
        m["news"] = []
        m["news_failed"] = False

    # Bodies are best-effort: whatever has not arrived by the deadline keeps its
    # headline. Bounded so this phase cannot overrun NEWS_TIMEOUT_S and cost the
    # newsletter its reasons entirely.
    spec = {"movers": [{"ticker": m["ticker"], "name": m.get("name")} for m in movers],
            "hours": hours, "limit": limit, "body_deadline": BODY_DEADLINE_S}
    if bodies_for is not None:
        spec["bodies_for"] = sorted(bodies_for)
    data, finished, tail = _run_news_child(spec, NEWS_TIMEOUT_S, "subprocess")
    if finished and tail.startswith("bodies:"):
        log(f"  news: {tail}")

    missing = [m for m in spec["movers"] if m["ticker"] not in data]
    if missing:
        log(f"  news: retrying {len(missing)} ticker(s) Google-only (no Yahoo, no bodies)")
        retry = {"movers": missing, "hours": hours, "limit": limit,
                 "yahoo": False, "bodies_for": []}
        again, _, _ = _run_news_child(retry, NEWS_RETRY_TIMEOUT_S, "retry")
        data.update(again)

    for m in movers:
        if m["ticker"] in data:
            m["news"] = data[m["ticker"]]
        else:
            m["news_failed"] = True

    got = sum(1 for m in movers if m["news"])
    bodies = sum(1 for m in movers for h in m["news"] if h.get("body"))
    total = sum(len(m["news"]) for m in movers)
    failed = sum(1 for m in movers if m["news_failed"])
    log(f"  news: {got}/{len(movers)} movers have articles in the last {hours}h "
        f"({total} articles, {bodies} with readable text)"
        + (f"; fetch FAILED for {failed}" if failed else ""))
    # 2026-10-01 to 2026-12-08 every run logged "0 with readable text" and
    # nothing noticed: Yahoo retired the news endpoint yfinance used (HTTP 404)
    # and the reasons ran on headlines alone for ten weeks. Make it loud.
    if total >= 20 and bodies < NEWS_MIN_BODY_SHARE * total:
        log(f"  WARNING news: only {bodies}/{total} articles have readable text -- "
            f"a news source has probably broken (see news_fetcher.fetch_yahoo_news)")


_REASON_PROMPT = """You are writing a factual daily market-close briefing.

For each stock below you get its one-day price move, then the news published
about it in the 48 hours BEFORE the 4:00pm ET close -- headline, publisher, when
it came out relative to the close, and where available the article text.

The move is the regular session, previous close to today's close. Only news
published before the close can explain it, so stories published after the close
have already been removed. If an article describes an event announced "after
the bell", "after hours" or "after the close" today, do NOT use it as a reason.

For each ticker, give 1 to 3 SHORT reasons (max 20 words each) explaining why
the stock moved, ordered most to least important, using ONLY what the articles
actually say.

CRITICAL RULES:
- Use the article text, not just the headline, when text is present.
- Give FEWER reasons rather than padding: one solid reason beats three weak ones.
- If the articles do not explain the move, return an empty list for that ticker.
  Do NOT guess, and do NOT restate the price move as if it were its own cause.
- Never invent numbers, deals, analyst actions or events not in the source text.
- Generic market-wide commentary ("stocks rose broadly") is only a valid reason
  if nothing company-specific is available, and must be labelled as such.
- No hedging filler ("investors may be reacting to..."). Be concrete or return [].

Return ONLY a JSON object mapping each ticker to an array of reason strings.
Example: {{"AMD": ["Landed a multi-year AI accelerator order", "Analyst raised target to $300"], "XYZ": []}}
No markdown, no commentary.

Stocks:
{payload}"""


# Tried in order; the first that answers wins. Newer keys cannot access
# gemini-2.5-flash at all ("no longer available to new users"), and individual
# models return transient 503s, so an unattended nightly job needs a fallback.
# Flash-Lite goes last: it is served from separate capacity and often still
# answers when every Flash model is "high demand" (2026-12-06: 12 minutes of
# 503/504 on all three Flash models). A name a key cannot use returns a 4xx
# and is dropped after one try, so an extra entry costs nothing.
REASON_MODELS = ["gemini-3.8-flash", "gemini-3.6-flash", "gemini-flash-latest",
                 "gemini-flash-lite-latest"]
# Gemini 503s ("high demand") are frequent and can persist for minutes. A fixed
# 3-attempts-per-model budget burned out in 90 s during a real run and lost the
# reasons, so retries are bounded by a total deadline with growing backoff
# instead -- the job is unattended and can afford to wait.
REASON_DEADLINE_S = 600              # was 360; outages often clear within ~10 min
GEMINI_TIMEOUT_MS = 120_000          # per call; a normal reasons call takes ~15-30 s
REASON_BACKOFFS = [5, 15, 30, 60, 60]


def _gemini_json(prompt: str, *, label: str, model: str | None = None,
                 temperature: float = 0.2,
                 deadline_s: float = REASON_DEADLINE_S) -> dict:
    """One Gemini call returning parsed JSON, with model fallback and backoff.

    Shared by the per-mover reasons and the SOXL sector narrative. 503 "high
    demand" is common and short-lived, so each model is retried with backoff
    before falling through to the next one -- switching models immediately just
    spends the whole chain during one transient spike. A non-transient error
    (a 400) drops that model for good rather than burning retries on it.

    Raises on failure; callers decide whether that degrades a section or the run.
    """
    from google import genai
    from google.genai import types
    # The SDK's default is to wait forever. On 2026-09-30 the Mac slept mid-call,
    # the connection died half-open, and the run hung for 7+ hours -- which also
    # blocked every later launchd slot, since launchd will not start a second
    # copy of a job that is still running.
    client = genai.Client(api_key=config.GEMINI_API_KEY,
                          http_options=types.HttpOptions(timeout=GEMINI_TIMEOUT_MS))
    cfg = types.GenerateContentConfig(response_mime_type="application/json",
                                      temperature=temperature)

    candidates = [model] if model else list(REASON_MODELS)
    resp, last_exc, started, round_n = None, None, time.time(), 0

    while resp is None and time.time() - started < deadline_s:
        for candidate in candidates:
            try:
                resp = client.models.generate_content(
                    model=candidate, contents=prompt, config=cfg)
                log(f"  {label}: model {candidate}"
                    f"{f' (round {round_n + 1})' if round_n else ''}")
                break
            except Exception as exc:
                last_exc = exc
                # Timeouts are transient too: 2026-10-02 a ReadTimeout (the Mac
                # slept mid-call) was read as "rejected" and dropped the model.
                # 500/504/DEADLINE_EXCEEDED are capacity errors too. Before
                # 2026-12 a 504 counted as a rejection and dropped the model for
                # the rest of the run, so one bad minute emptied the whole list.
                transient = (any(c in str(exc) for c in (
                                 "503", "429", "500", "504", "UNAVAILABLE",
                                 "DEADLINE_EXCEEDED", "INTERNAL", "overloaded",
                                 "timed out"))
                             or "Timeout" in type(exc).__name__
                             or "Connect" in type(exc).__name__)
                if not transient:
                    log(f"  {label}: {candidate} rejected the request "
                        f"({type(exc).__name__}) -- not retrying this model")
                    candidates = [c for c in candidates if c != candidate]
                    break
        if resp is not None or not candidates:
            break
        wait = REASON_BACKOFFS[min(round_n, len(REASON_BACKOFFS) - 1)]
        elapsed = time.time() - started
        if elapsed + wait >= deadline_s:
            log(f"  {label}: all models busy and the {deadline_s:.0f}s budget is "
                f"spent -- giving up")
            break
        log(f"  {label}: all {len(candidates)} model(s) busy "
            f"({elapsed:.0f}s elapsed), waiting {wait}s")
        time.sleep(wait)
        round_n += 1

    if resp is None:
        raise last_exc or RuntimeError("no model available")

    data = json.loads((resp.text or "").strip())
    if not isinstance(data, dict):
        raise ValueError("response was not a JSON object")
    return data


def generate_reasons(movers: list[dict], model: str | None = None
                     ) -> dict[str, list[str]] | None:
    """One batched Gemini call for all movers -> 1-3 reasons each.

    Grounding is the fetched articles themselves (Google Search tooling is NOT
    enabled), so every sentence can be checked against the links printed beside
    it. Any failure degrades to headlines-only -- a missing API key must never
    block the newsletter.

    Returns None when Gemini was asked and FAILED, so the email can say so
    instead of implying the articles explained nothing.
    """
    if not config.GEMINI_API_KEY:
        log("  reasons: GEMINI_API_KEY not set -- rendering headlines only. "
            "Add it to .env to get 'why it moved' lines.")
        return {}

    # Pre-close articles only -- see tag_news_timing.
    with_news = [m for m in movers if pre_close_news(m)]
    if not with_news:
        log("  reasons: no pre-close articles to summarise -- skipping Gemini call.")
        return {}

    lines, with_body = [], 0
    for m in with_news:
        lines.append(f'\n### {m["ticker"]} ({m.get("name") or m["ticker"]}, '
                     f'{m.get("sector") or "n/a"} / {m.get("industry") or "n/a"}) '
                     f'moved {m["pct_change"]:+.2f}% today.')
        for h in pre_close_news(m):
            lines.append(f'- HEADLINE: {h["title"]} ({h["publisher"]}, {h["timing"]})')
            if h.get("body"):
                with_body += 1
                lines.append(f'  TEXT: {h["body"]}')

    n_articles = sum(len(pre_close_news(m)) for m in with_news)
    payload = "\n".join(lines)
    log(f"  reasons: sending {n_articles} articles ({with_body} with text, "
        f"~{len(payload)//4:,} tokens) for {len(with_news)} movers")

    try:
        data = _gemini_json(_REASON_PROMPT.format(payload=payload),
                            label="reasons", model=model)

        reasons: dict[str, list[str]] = {}
        for k, v in data.items():
            if isinstance(v, str):
                v = [v]
            if isinstance(v, list):
                cleaned = [r.strip() for r in v if isinstance(r, str) and r.strip()][:3]
                if cleaned:
                    reasons[k.upper()] = cleaned
        log(f"  reasons: Gemini explained {len(reasons)}/{len(with_news)} movers")
        return reasons
    except Exception as exc:
        log(f"WARN: Gemini reason synthesis failed ({type(exc).__name__}: {exc}). "
            f"Rendering headlines only.")
        return None


# ─────────────────────────────────────────────────────────────────────────────
# SOXL sector narrative
# ─────────────────────────────────────────────────────────────────────────────
_NARRATIVE_PROMPT = """You are writing the semiconductor section of a daily
market-close briefing for one reader who reads it every trading day.

Below: today's SOXL move and RSI, every SOXX constituent's move grouped by
sub-segment, the news published about them in the 48 hours before today's
4:00pm ET close (each tagged with how long before the close it came out), and
the narrative you wrote on the PREVIOUS sessions. Stories published after the
close were removed: they cannot explain today's moves. Never attribute today's
move to an event the article says was announced after the bell or after hours.

Write 2 to 4 short themes (max 30 words each) about what is actually driving the
sector today -- memory pricing, foundry utilisation, AI accelerator demand,
analog/MCU inventory, equipment capex, and so on.

CRITICAL RULES:
- Name the sub-segment and the driver. "Memory: contract DRAM pricing firmed for
  a third session on HBM allocation" -- not "chip stocks rose".
- Use ONLY what the articles say. Never invent numbers, deals or analyst actions.
- CONTINUITY: you are given previous sessions. Where today extends, reverses or
  breaks one of those threads, say so explicitly ("a third session of...",
  "reversing yesterday's..."). Where it does not, do NOT manufacture a link.
- Do not simply restate the price moves. The move is the fact; you supply why.
- If the articles genuinely do not explain the sector's day, return fewer themes,
  or an empty list. No hedging filler.

Return ONLY a JSON object: {{"themes": ["...", "..."]}}
No markdown, no commentary.

{payload}"""


def load_narratives() -> list[dict]:
    """Stored narratives, oldest first. Never raises."""
    try:
        blob = json.loads(NARRATIVE_STORE.read_text(encoding="utf-8"))
        return [n for n in (blob.get("narratives") or []) if n.get("session")]
    except Exception:
        return []


def save_narrative(session: str, themes: list[str]) -> None:
    """Upsert this session's narrative, keeping the last NARRATIVE_KEEP.

    Refuses to overwrite a stored narrative with an empty one, mirroring the
    archive's no-clobber rule: a later --no-news or Gemini-failed rerun of the
    same session must not wipe a good entry.
    """
    if not themes:
        return
    try:
        entries = [n for n in load_narratives() if n.get("session") != session]
        entries.append({"session": session,
                        "written_at": datetime.now(CST).isoformat(timespec="seconds"),
                        "themes": themes})
        entries.sort(key=lambda n: n["session"])
        REPORTS_DIR.mkdir(exist_ok=True)
        tmp = NARRATIVE_STORE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({"narratives": entries[-NARRATIVE_KEEP:]}, indent=2),
                       encoding="utf-8")
        tmp.replace(NARRATIVE_STORE)
    except Exception as exc:
        log(f"WARN: could not store the SOXL narrative ({type(exc).__name__}: {exc}).")


def generate_soxl_narrative(session: str, soxl: dict | None, rsi: float | None,
                            constituents: list[dict]) -> dict:
    """The sector read. Returns {"themes": [...], "prior_sessions": [...]}.

    Degrades to an empty theme list on any failure -- the narrative is the one
    part of the email that is nice-to-have, and it must never block a send.
    """
    empty = {"themes": [], "prior_sessions": []}
    if not config.GEMINI_API_KEY:
        return empty

    prior = [n for n in load_narratives() if n["session"] < session][-NARRATIVE_CONTEXT:]

    lines = []
    if soxl:
        lines.append(f'SOXL closed {soxl["close"]:,.2f}, {soxl["pct_change"]:+.2f}%'
                     + (f", RSI(14) {rsi:.1f}." if rsi is not None else "."))

    by_seg: dict[str, list[dict]] = {}
    for c in constituents:
        by_seg.setdefault(SOXX_SEGMENTS.get(c["ticker"], "other"), []).append(c)
    lines.append("\nCONSTITUENT MOVES BY SEGMENT:")
    for seg in sorted(by_seg):
        moves = ", ".join(f'{c["ticker"]} {c["pct_change"]:+.2f}%'
                          for c in sorted(by_seg[seg],
                                          key=lambda r: r["pct_change"], reverse=True))
        lines.append(f"- {seg}: {moves}")

    n_articles = 0
    lines.append("\nNEWS:")
    for c in constituents:
        arts = pre_close_news(c)          # see tag_news_timing
        if not arts:
            continue
        lines.append(f'\n### {c["ticker"]} '
                     f'({SOXX_SEGMENTS.get(c["ticker"], "other")}, '
                     f'{c["pct_change"]:+.2f}%)')
        for h in arts:
            n_articles += 1
            lines.append(f'- HEADLINE: {h["title"]} ({h["publisher"]}, {h["timing"]})')
            if h.get("body"):
                lines.append(f'  TEXT: {h["body"]}')

    if not n_articles:
        log("  narrative: no constituent articles -- skipping.")
        return empty

    if prior:
        lines.append("\nYOUR PREVIOUS SESSIONS (oldest first):")
        for n in prior:
            for t in n.get("themes") or []:
                lines.append(f'- [{n["session"]}] {t}')
    else:
        lines.append("\nNo previous narrative is available; do not claim continuity.")

    payload = "\n".join(lines)
    log(f"  narrative: sending {n_articles} articles across "
        f"{len(constituents)} constituents (~{len(payload)//4:,} tokens), "
        f"{len(prior)} prior session(s)")

    try:
        data = _gemini_json(_NARRATIVE_PROMPT.format(payload=payload),
                            label="narrative", temperature=0.3)
        themes = [t.strip() for t in (data.get("themes") or [])
                  if isinstance(t, str) and t.strip()][:4]
        log(f"  narrative: {len(themes)} theme(s)")
        return {"themes": themes, "prior_sessions": [n["session"] for n in prior]}
    except Exception as exc:
        log(f"WARN: SOXL narrative failed ({type(exc).__name__}: {exc}).")
        return empty


# ─────────────────────────────────────────────────────────────────────────────
# Rendering
# ─────────────────────────────────────────────────────────────────────────────
# Inline-styled <table> markup, no images, no flex/grid.
#
# The styles that repeat -- the font stack above all -- live in ONE <style>
# block instead of on every element. Gmail has supported an embedded <style> in
# <head> since 2016 on web and in both mobile apps; the older belief that it
# strips them (which this file used to assert) cost 69 KB of duplicated
# style="" attributes out of a 119 KB report, and Gmail clips an HTML body at
# roughly 102 KB -- so the tail of the newsletter was being cut off.
#
# The one thing kept inline is the red/green on a percentage (_pct_html): an
# unstyled table is still readable, but a table where losses are not red is
# actively misleading, so that colour must survive even a client that drops the
# block entirely.

FONT = "font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif"
GREEN, RED, GREY, INK, MUTED = "#0a7f3f", "#c0392b", "#8a8f98", "#1a1d21", "#6b7280"
BORDER = "#e5e7eb"

_CSS = (
    "body{margin:0;padding:0;background:#f6f7f9}"
    f"body,td,th,div,span,a,h2{{{FONT}}}"
    f".w{{max-width:680px;margin:0 auto;padding:18px;background:#fff;color:{INK}}}"
    ".hd{font-size:21px;font-weight:700}"
    f".sb{{font-size:13px;color:{MUTED};margin-top:2px}}"
    f"h2{{font-size:17px;color:{INK};margin:26px 0 4px;padding-bottom:6px;"
    f"border-bottom:2px solid {INK}}}"
    f".s2{{font-size:12px;color:{MUTED};margin:2px 0 10px}}"
    "table{border-collapse:collapse;width:100%}"
    ".nr{max-width:560px}"
    f".q{{padding:7px 10px;border-bottom:1px solid {BORDER}}}"
    ".r{text-align:right}"
    f".b{{font-weight:600;color:{INK}}}"
    f".d{{font-size:11px;font-weight:400;color:{MUTED}}}"
    f".mv{{padding:11px 10px;border-bottom:1px solid {BORDER}}}"
    f".mt{{font-size:14px;font-weight:700;color:{INK}}}"
    ".mp{font-size:14px}"
    f".mm{{font-size:12px;color:{MUTED}}}"
    f".mn{{font-size:11.5px;color:{MUTED};margin-top:2px}}"
    f".hz{{font-size:11.5px;color:{INK};margin-top:3px}}"
    f".rs{{font-size:12.5px;color:{INK};margin-top:4px}}"
    f".rn{{color:{MUTED}}}"
    f".em{{font-size:12px;color:{GREY};margin-top:5px;font-style:italic}}"
    ".a{font-size:11.5px;margin-top:3px}"
    ".a a{color:#1a56db;text-decoration:none}"
    f".src{{color:{MUTED}}}"
    ".lbl{font-size:13px;font-weight:600;margin:14px 0 4px}"
    f".nd{{font-size:12px;color:{GREY}}}"
    f".th{{font-size:10px;color:{MUTED};text-transform:uppercase;letter-spacing:.04em;"
    f"padding:5px 6px;border-bottom:2px solid {BORDER};font-weight:600}}"
    f".tc{{font-size:12px;padding:5px 6px;border-bottom:1px solid {BORDER}}}"
    f".tk{{font-size:12.5px;font-weight:700;color:{INK}}}"
    f".sg{{font-size:10.5px;color:{MUTED};font-weight:400}}"
    f".gh{{font-size:11px;font-weight:700;color:{MUTED};text-transform:uppercase;"
    f"letter-spacing:.04em;padding:11px 6px 3px}}"
    f".fn{{font-size:11px;color:{MUTED};margin-top:8px}}"
    f".ft{{font-size:11px;color:{MUTED};margin-top:26px;padding-top:10px;"
    f"border-top:1px solid {BORDER}}}"
)


def _esc(s) -> str:
    return (str(s or "").replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def _pct_html(v: float | None) -> str:
    # Colour stays inline on purpose -- see the note at the top of this section.
    if v is None:
        return f'<span style="color:{GREY}">n/a</span>'
    color = GREEN if v > 0 else (RED if v < 0 else GREY)
    return f'<span style="color:{color};font-weight:600">{v:+.2f}%</span>'


def _fmt_price(v: float | None) -> str:
    """Two decimals for everything, so BTC/gold line up with the equity rows."""
    if v is None:
        return "n/a"
    return f"{v:,.2f}"


def _millify(v: float | None) -> str:
    if v is None:
        return "n/a"
    for div, suf in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if abs(v) >= div:
            return f"${v/div:.2f}{suf}"
    return f"${v:,.0f}"


def _h2(text: str, sub: str = "") -> str:
    s = f'<div class="s2">{_esc(sub)}</div>' if sub else ""
    return f'<h2>{_esc(text)}</h2>{s}'


def _sort_board(pairs: list[tuple[str, str]], quotes: dict[str, dict]
                ) -> list[tuple[str, str, dict | None]]:
    """Order a board by daily % change, best first; no-data tickers sink last."""
    rows = [(t, d, quotes.get(t)) for t, d in pairs]
    return sorted(rows, key=lambda r: (r[2] is not None, r[2]["pct_change"] if r[2] else 0.0),
                  reverse=True)


def _quote_table(rows: list[tuple[str, str, dict | None]]) -> str:
    cells = []
    for tkr, desc, rec in rows:
        if rec is None:
            price, pct = f'<span style="color:{GREY}">no data</span>', ""
        else:
            price, pct = _fmt_price(rec["close"]), _pct_html(rec["pct_change"])
        cells.append(
            f'<tr><td class="q b">{_esc(tkr)}<div class="d">{_esc(desc)}</div></td>'
            f'<td class="q r" style="color:{INK}">{price}</td>'
            f'<td class="q r">{pct}</td></tr>'
        )
    return ('<table cellpadding="0" cellspacing="0" border="0" class="nr">'
            f'{"".join(cells)}</table>')


def empty_note(mover: dict) -> str:
    """Say WHY there is no reason. The old wording claimed nothing was found in
    the headlines even when the real cause was that Gemini never ran."""
    if not config.GEMINI_API_KEY:
        return "set GEMINI_API_KEY in .env to get reasons"
    if mover.get("news_failed"):
        return "news fetch failed"
    if mover.get("reasons_failed"):
        return "AI summary unavailable (Gemini failed)"
    if not mover.get("news"):
        return "no news in the last 48h"
    return "articles found, but none explained the move"


def _trio(vals: list[float | None]) -> str:
    """Render 5d/3m/1y as one slash-joined group, em-dash for missing history."""
    return " / ".join("&mdash;" if v is None else f"{v:+.0f}%" for v in vals)


def _horizon_html(m: dict) -> str:
    """The compact 5d/3m/1y line. Omitted entirely when nothing resolved, rather
    than printing a row of em-dashes."""
    px = [m.get("px_5d"), m.get("px_3m"), m.get("px_1y")]
    vol = [m.get("vol_5d"), m.get("vol_3m"), m.get("vol_1y")]
    if all(v is None for v in px + vol):
        return ""
    return (f'<div class="hz"><span class="src">Px 5d/3m/1y</span> {_trio(px)}'
            f'<span class="src"> &middot; Vol</span> {_trio(vol)}</div>')


def _horizon_text(m: dict) -> str:
    """Plain-text twin of _horizon_html."""
    px = [m.get("px_5d"), m.get("px_3m"), m.get("px_1y")]
    vol = [m.get("vol_5d"), m.get("vol_3m"), m.get("vol_1y")]
    if all(v is None for v in px + vol):
        return ""
    fmt = lambda vs: " / ".join("--" if v is None else f"{v:+.0f}%" for v in vs)
    return f"Px 5d/3m/1y {fmt(px)}  |  Vol {fmt(vol)}"


def _narrative_html(ctx: dict) -> str:
    nar = ctx.get("narrative") or {}
    themes = nar.get("themes") or []
    if not themes:
        return ""
    items = "".join(f'<div class="rs"><span class="rn">&bull;</span> {_esc(t)}</div>'
                    for t in themes)
    n_prior = len(nar.get("prior_sessions") or [])
    prior_note = (f' and the previous {n_prior} session'
                  f'{"s" if n_prior != 1 else ""} of this section') if n_prior else ""
    return (f'<div class="lbl" style="margin-top:16px">Sector read</div>{items}'
            f'<div class="fn">Synthesised by Gemini from the constituent '
            f'headlines below{prior_note}.</div>')


def _narrative_text(ctx: dict) -> list[str]:
    nar = ctx.get("narrative") or {}
    themes = nar.get("themes") or []
    if not themes:
        return []
    return ["", "  Sector read", "  " + "-" * 44] + [f"  * {t}" for t in themes]


def _metrics_table(groups: list[tuple[str, list[dict]]], *, show_cap: bool,
                   sub_key: str = "", show_score: bool = False,
                   show_dvol_cap: bool = False) -> str:
    """Overview table at the head of a section: the numbers, with no prose.

    Lets the reader scan every mover's daily move against its 5d/3m/1y price and
    volume trend before reading any of the write-ups below. The horizons are
    deliberately NOT repeated in the per-mover blocks -- that would duplicate
    ~4 KB in a message Gmail clips at ~102 KB.

    `groups` is [(label, movers)], rendered as labelled bands in one table so
    winners and losers stay directly comparable.
    """
    cols = [("Ticker", "")]
    if show_score:
        cols.append(("Score", "r"))
    cols += [("Chg", "r"), ("Px 5d/3m/1y", "r"), ("Vol 5d/3m/1y", "r")]
    if show_dvol_cap:
        cols.append(("$Vol/Cap", "r"))
    if show_cap:
        cols.append(("Cap", "r"))
    head = "".join(f'<th class="th {al}">{h}</th>' for h, al in cols)

    body = []
    for label, movers in groups:
        if not movers:
            continue
        body.append(f'<tr><td class="gh" colspan="{len(cols)}">{_esc(label)}</td></tr>')
        for m in movers:
            sub = _esc(m.get(sub_key) or "") if sub_key else ""
            if sub_key == "sector" and m.get("industry"):
                sub = f'{sub} &rsaquo; {_esc(m["industry"])}'
            _sc = m.get("score")
            _dv = m.get("dvol_cap_pct")
            body.append(
                f'<tr><td class="tc"><span class="tk">{_esc(m["ticker"])}</span>'
                + (f'<div class="sg">{sub}</div>' if sub else "") + '</td>'
                + (f'<td class="tc r b">{"&mdash;" if _sc is None else f"{_sc:.1f}"}</td>'
                   if show_score else "")
                + f'<td class="tc r">{_pct_html(m["pct_change"])}</td>'
                f'<td class="tc r">{_trio([m.get("px_5d"), m.get("px_3m"), m.get("px_1y")])}</td>'
                f'<td class="tc r">{_trio([m.get("vol_5d"), m.get("vol_3m"), m.get("vol_1y")])}</td>'
                + (f'<td class="tc r">{"&mdash;" if _dv is None else f"{_dv:.2f}%"}</td>'
                   if show_dvol_cap else "")
                + (f'<td class="tc r">{_millify(m.get("market_cap"))}</td>' if show_cap else "")
                + '</tr>')
    if not body:
        return '<div class="nd">no data</div>'
    return ('<table cellpadding="0" cellspacing="0" border="0">'
            f'<tr>{head}</tr>{"".join(body)}</table>')


def _news_when_html(h: dict) -> str:
    """Timing vs the session close; after-close stories are flagged so the
    reader sees at a glance that they did not drive the day's move."""
    when = _esc(h.get("timing") or h.get("age") or "")
    if h.get("after_close"):
        return f'<b style="color:{RED}">{when}</b>'
    return when


def _news_when_text(h: dict) -> str:
    when = h.get("timing") or h.get("age") or ""
    return f"AFTER CLOSE: {when}" if h.get("after_close") else when


def _ma_flag(px: float | None, ma: float | None) -> bool | None:
    """True above, False at/below, None when either side is missing."""
    if px is None or ma is None:
        return None
    return px > ma


def _uptrend(r: dict) -> bool | None:
    """price > MA50 > MA200 -- the trend rule used in the journal app."""
    px, m50, m200 = r.get("ma_close"), r.get("ma50"), r.get("ma200")
    if None in (px, m50, m200):
        return None
    return px > m50 > m200


def _mark_html(flag: bool | None) -> str:
    if flag is None:
        return f'<span style="color:{GREY}">&mdash;</span>'
    return (f'<span style="color:{GREEN};font-weight:700">&#10003;</span>' if flag
            else f'<span style="color:{RED};font-weight:700">&#10005;</span>')


def _ma_dist(r: dict, n: int) -> float | None:
    px, ma = r.get("ma_close"), r.get(f"ma{n}")
    return _safe((px / ma - 1.0) * 100.0) if (px and ma) else None


def _sector_rows(ctx: dict) -> list[dict]:
    """Sector ETFs with quote + horizons, best daily move first."""
    rows = []
    for t, d, q in _sort_board(SECTOR_ETFS, ctx["quotes"]):
        rows.append({"ticker": t, "desc": d, "quote": q,
                     **(ctx.get("sector_hz") or {}).get(t, {})})
    return rows


def _sector_table(ctx: dict) -> str:
    """One row per sector ETF: move, 5d/3m/1y, and price vs its MAs.

    MA50 is shown as a distance so "just above" and "well above" read
    differently; MA20/MA200 as marks; Up = price > MA50 > MA200.
    """
    cols = [("ETF", ""), ("Chg", "r"), ("Px 5d/3m/1y", "r"), ("Vol 5d/3m/1y", "r"),
            ("vs MA50", "r"), ("MA20/200", "r"), ("Up", "r")]
    head = "".join(f'<th class="th {al}">{h}</th>' for h, al in cols)
    body = []
    for r in _sector_rows(ctx):
        q = r["quote"]
        d50 = _ma_dist(r, 50)
        body.append(
            f'<tr><td class="tc"><span class="tk">{_esc(r["ticker"])}</span>'
            f'<div class="sg">{_esc(r["desc"])}</div></td>'
            f'<td class="tc r">{_pct_html(q["pct_change"]) if q else _pct_html(None)}</td>'
            f'<td class="tc r">{_trio([r.get("px_5d"), r.get("px_3m"), r.get("px_1y")])}</td>'
            f'<td class="tc r">{_trio([r.get("vol_5d"), r.get("vol_3m"), r.get("vol_1y")])}</td>'
            f'<td class="tc r">{_pct_html(d50)}</td>'
            f'<td class="tc r">{_mark_html(_ma_flag(r.get("ma_close"), r.get("ma20")))} / '
            f'{_mark_html(_ma_flag(r.get("ma_close"), r.get("ma200")))}</td>'
            f'<td class="tc r">{_mark_html(_uptrend(r))}</td></tr>')
    return ('<table cellpadding="0" cellspacing="0" border="0">'
            f'<tr>{head}</tr>{"".join(body)}</table>')


def _rsi_tone(ticker: str, rsi: float | None) -> str:
    """SOXL's RSI is coloured against its buy/sell bands; SOXX has no bands."""
    if rsi is None or ticker != "SOXL":
        return INK
    if rsi <= SOXL_RSI_BUY_THRESHOLD:
        return GREEN
    if rsi >= SOXL_RSI_SELL_THRESHOLD:
        return RED
    return INK


def _soxl_panel_table(ctx: dict) -> str:
    """Section 3's overview: SOXL and SOXX side by side -- close, daily move,
    RSI(14) and the same 5d/3m/1y price and volume trios as the other tables."""
    rows = ctx.get("soxl_panel") or []
    if not rows:
        return ""
    cols = [("ETF", ""), ("Close", "r"), ("Chg", "r"), ("RSI(14)", "r"),
            ("Px 5d/3m/1y", "r"), ("Vol 5d/3m/1y", "r")]
    head = "".join(f'<th class="th {al}">{h}</th>' for h, al in cols)
    body = []
    for r in rows:
        rsi = r.get("rsi")
        rsi_cell = ("&mdash;" if rsi is None else
                    f'<span style="color:{_rsi_tone(r["ticker"], rsi)};font-weight:700">'
                    f'{rsi:.1f}</span>')
        body.append(
            f'<tr><td class="tc"><span class="tk">{_esc(r["ticker"])}</span>'
            f'<div class="sg">{_esc(r.get("desc") or "")}</div></td>'
            f'<td class="tc r">{_fmt_price(r.get("close"))}</td>'
            f'<td class="tc r">{_pct_html(r.get("pct_change"))}</td>'
            f'<td class="tc r">{rsi_cell}</td>'
            f'<td class="tc r">{_trio([r.get("px_5d"), r.get("px_3m"), r.get("px_1y")])}</td>'
            f'<td class="tc r">{_trio([r.get("vol_5d"), r.get("vol_3m"), r.get("vol_1y")])}</td>'
            '</tr>')
    return ('<table cellpadding="0" cellspacing="0" border="0" style="margin-top:10px">'
            f'<tr>{head}</tr>{"".join(body)}</table>')


def _soxl_panel_text(ctx: dict) -> list[str]:
    """Plain-text twin of _soxl_panel_table."""
    L = []
    for r in ctx.get("soxl_panel") or []:
        chg = r.get("pct_change")
        rsi = r.get("rsi")
        L.append(f'{r["ticker"]:<6}{_fmt_price(r.get("close")):>10}'
                 f'{("n/a" if chg is None else f"{chg:+.2f}%"):>9}'
                 f'   RSI(14) {"n/a" if rsi is None else f"{rsi:.1f}"}'
                 f'   {r.get("desc") or ""}')
        hz = _horizon_text(r)
        if hz:
            L.append(f'      {hz}')
    return L


def _sector_summary(ctx: dict) -> str:
    """'7/11 above MA20 · 5/11 above MA50 · ...' -- breadth at a glance."""
    rows = _sector_rows(ctx)
    bits = []
    for n in SECTOR_MAS:
        flags = [_ma_flag(r.get("ma_close"), r.get(f"ma{n}")) for r in rows]
        known = [f for f in flags if f is not None]
        if known:
            bits.append(f"{sum(known)}/{len(known)} above MA{n}")
    ups = [u for u in (_uptrend(r) for r in rows) if u is not None]
    if ups:
        bits.append(f"{sum(ups)}/{len(ups)} in uptrend (price &gt; MA50 &gt; MA200)")
    return " &middot; ".join(bits)


def _sector_text(ctx: dict) -> list[str]:
    L = []
    for r in _sector_rows(ctx):
        q = r["quote"]
        fmt = lambda vs: "/".join("--" if v is None else f"{v:+.0f}%" for v in vs)
        yn = lambda f: "-" if f is None else ("Y" if f else "N")
        d50 = _ma_dist(r, 50)
        L.append(f'{r["ticker"]:<5}{(f"{q["pct_change"]:+.2f}%" if q else "n/a"):>8}  '
                 f'px {fmt([r.get("px_5d"), r.get("px_3m"), r.get("px_1y")])}  '
                 f'vol {fmt([r.get("vol_5d"), r.get("vol_3m"), r.get("vol_1y")])}  '
                 f'vs MA50 {"--" if d50 is None else f"{d50:+.1f}%"}  '
                 f'>MA20 {yn(_ma_flag(r.get("ma_close"), r.get("ma20")))} '
                 f'>MA200 {yn(_ma_flag(r.get("ma_close"), r.get("ma200")))} '
                 f'up {yn(_uptrend(r))}   {r["desc"]}')
    return L


def _mover_rows(movers: list[dict], reasons: dict[str, list[str]],
                max_articles: int = 6) -> str:
    out = []
    for m in movers:
        reason_list = reasons.get(m["ticker"]) or []
        if reason_list:
            reason_html = "".join(
                f'<div class="rs"><span class="rn">{i}.</span> {_esc(r)}</div>'
                for i, r in enumerate(reason_list, 1))
        else:
            reason_html = f'<div class="em">{_esc(empty_note(m))}</div>'
        news_html = "".join(
            f'<div class="a"><a href="{_esc(h["link"])}">{_esc(h["title"])}</a>'
            f'<span class="src"> &middot; {_esc(h["publisher"])} &middot; {_news_when_html(h)}</span></div>'
            for h in (m.get("news") or [])[:max_articles]
        )
        cap = m.get("market_cap")
        out.append(
            f'<tr><td class="mv">'
            f'<div><span class="mt">{_esc(m["ticker"])}</span> '
            f'<span class="mp">{_pct_html(m["pct_change"])}</span> '
            f'<span class="mm">&middot; {_fmt_price(m["close"])}'
            + (f' &middot; {_millify(cap)}' if cap else "") +
            f'</span></div>'
            f'<div class="mn">{_esc(m.get("name") or "")}'
            f'{" &middot; " if m.get("name") else ""}'
            f'{_esc(m.get("sector") or "n/a")} &rsaquo; {_esc(m.get("industry") or "n/a")}</div>'
            f'{reason_html}{news_html}</td></tr>'
        )
    return ('<table cellpadding="0" cellspacing="0" border="0">'
            f'{"".join(out)}</table>')


def _soxx_map_html(ctx: dict) -> str:
    """The constituent map. The <img> points at a cid: part attached by
    mailer.send_html (Gmail strips inline SVG and data: URIs); the archive
    swaps it for a data: URI, see inline_images_for_archive()."""
    points = ctx.get("soxx_map_points") or {}
    if not ctx.get("soxx_map_png") or not points:
        return ""
    b = soxx_map.breadth(points)
    return (f'<div class="lbl" style="margin-top:16px">Constituent map</div>'
            f'<img src="cid:{SOXX_MAP_CID}" width="640" alt="SOXX constituents: RSI(14) '
            f'against % below 52-week high" style="display:block;width:100%;'
            f'max-width:640px;height:auto;border:0">'
            f'<div class="s2" style="color:{INK};margin-top:4px">'
            f'{_esc(soxx_map.breadth_line(b))}</div>'
            f'<div class="fn">x = RSI(14); y = close vs highest daily high of the last 252 '
            f'sessions. Colour = sessions since the all-time high (full Yahoo history); '
            f'shape = segment; dot size ~ market cap. Grey trail starts at the position '
            f'{soxx_map.TRAIL_SESSIONS} sessions ago. Upper-left = near highs with RSI '
            f'cooling; lower-right = far from highs with RSI recovering.</div>')


def inline_images(ctx: dict) -> dict[str, bytes]:
    """cid -> PNG bytes for every image the close HTML references."""
    return {SOXX_MAP_CID: ctx["soxx_map_png"]} if ctx.get("soxx_map_png") else {}


def inline_images_for_archive(html_body: str, images: dict[str, bytes]) -> str:
    """Replace cid: references with data: URIs so the archived file (and the
    Streamlit sidebar preview) shows the images without the email around it."""
    import base64
    for cid, png in images.items():
        html_body = html_body.replace(
            f'src="cid:{cid}"',
            f'src="data:image/png;base64,{base64.b64encode(png).decode("ascii")}"')
    return html_body


def render_html(ctx: dict) -> str:
    eq_asof = ctx["equity_asof"]
    n_art = ctx.get("render_articles", 6)
    # A full document (not a bare fragment) so the archived file renders its
    # unicode correctly in a browser.
    p = ['<!doctype html><html><head><meta charset="utf-8">'
         '<meta name="viewport" content="width=device-width,initial-scale=1">'
         f'<title>Market Close {_esc(ctx["headline_date"])}</title>'
         f'<style>{_CSS}</style></head><body><div class="w">']
    p.append(f'<div class="hd">Market Close</div>'
             f'<div class="sb">{_esc(ctx["headline_date"])} &middot; generated '
             f'{_esc(ctx["generated_at"])}</div>')
    if ctx.get("problems"):
        p.append('<div style="margin:12px 0;padding:10px 12px;border:1px solid #d97706;'
                 'border-radius:6px;background:#fffbeb;color:#92400e;font-size:13px">'
                 '<b>&#9888; Incomplete data &mdash; sent anyway so the session is not lost:</b>'
                 + "".join(f'<div>&middot; {_esc(pr)}</div>' for pr in ctx["problems"])
                 + '</div>')

    # 1. Index board
    p.append(_h2("1. Index Board", f"US session close · {eq_asof}"))
    p.append(_quote_table(_sort_board(INDEX_EQUITIES, ctx["quotes"])))
    if ctx["alt_rows"]:
        p.append('<div class="s2" style="margin:16px 0 6px">'
                 'Commodities &amp; crypto &middot; trade outside NYSE hours '
                 f'&middot; as of {_esc(ctx["alt_asof"])}</div>')
        p.append(_quote_table(_sort_board(INDEX_ALT, ctx["quotes"])))

    # 2. Sector ETFs
    p.append(_h2("2. Sector ETFs", f"11 SPDR sectors · best day first · {eq_asof}"))
    summary = _sector_summary(ctx)
    if summary:
        p.append(f'<div class="s2" style="color:{INK}">{summary}</div>')
    p.append(_sector_table(ctx))
    p.append('<div class="fn">vs MA50 = close vs its 50-day average; '
             '&#10003; = close above that average. Up = close &gt; MA50 &gt; MA200. '
             'Simple averages of daily closes.</div>')

    # 3. SOXL
    rsi, rsi_date = ctx["soxl_rsi"], ctx["soxl_rsi_date"]
    if rsi is None:
        rsi_html = f'<span style="color:{GREY}">SOXL RSI(14) unavailable</span>'
    else:
        if rsi <= SOXL_RSI_BUY_THRESHOLD:
            tone, band = GREEN, f"at/below buy threshold ({SOXL_RSI_BUY_THRESHOLD:g})"
        elif rsi >= SOXL_RSI_SELL_THRESHOLD:
            tone, band = RED, f"at/above sell threshold ({SOXL_RSI_SELL_THRESHOLD:g})"
        else:
            tone, band = INK, f"neutral ({SOXL_RSI_BUY_THRESHOLD:g}-{SOXL_RSI_SELL_THRESHOLD:g})"
        rsi_html = (f'<span style="font-size:22px;font-weight:700;color:{tone}">{rsi:.1f}</span>'
                    f'<span class="mm"> SOXL RSI(14) &middot; {band}</span>')
    p.append(_h2("3. SOXL", f"as of {_esc(rsi_date or eq_asof)}"))
    panel = _soxl_panel_table(ctx)
    if panel:
        # The table carries SOXL's close and move next to SOXX's, so the old
        # one-line SOXL price is not repeated above it; the big RSI stays as
        # the section's signal.
        p.append(f'<div>{rsi_html}</div>{panel}')
    else:
        soxl = ctx["quotes"].get("SOXL")
        soxl_line = (f'<span style="font-size:15px;font-weight:600">{_fmt_price(soxl["close"])}</span> '
                     f'{_pct_html(soxl["pct_change"])}' if soxl else
                     f'<span style="color:{GREY}">no data</span>')
        p.append(f'<div style="margin-bottom:6px">{soxl_line}</div><div>{rsi_html}</div>')
    p.append(_soxx_map_html(ctx))
    # Numbers first, then the read, then the evidence.
    p.append(f'<div class="lbl" style="margin-top:16px">Constituent movers</div>')
    p.append(_metrics_table(
        [(f"Top {SOXX_MOVERS_N} gainers", ctx["soxx_up"]),
         (f"Bottom {SOXX_MOVERS_N}", ctx["soxx_down"])],
        show_cap=False, sub_key="segment"))
    p.append(_narrative_html(ctx))

    for title, rows in ((f"Top {SOXX_MOVERS_N} constituent gainers", ctx["soxx_up"]),
                        (f"Top {SOXX_MOVERS_N} constituent losers", ctx["soxx_down"])):
        p.append(f'<div class="lbl">{_esc(title)}</div>')
        p.append(_mover_rows(rows, ctx["reasons"], n_art) if rows
                 else '<div class="nd">no data</div>')
    p.append(f'<div class="fn">Constituents from soxx_holdings.txt '
             f'({ctx["holdings_n"]} names, as-of {_esc(ctx["holdings_asof"])}). '
             f'SOXL is swap-based and holds no equities; SOXX is used as the '
             f'constituent proxy.</div>')

    # 4. Movers -- overview table first, then the written-up blocks.
    p.append(_h2(f"4. Large-Cap Movers — $10B+ cap",
                 f'{ctx["universe_n"]} stocks screened · ETFs excluded · {eq_asof}'))
    p.append(_metrics_table([(f"Top {MOVERS_N} winners", ctx["winners"]),
                             (f"Top {MOVERS_N} losers", ctx["losers"])],
                            show_cap=True, sub_key="sector"))
    p.append(_h2(f"Top {MOVERS_N} Winners — detail", f"{eq_asof}"))
    p.append(_mover_rows(ctx["winners"], ctx["reasons"], n_art))
    p.append(_h2(f"Top {MOVERS_N} Losers — detail", f"{eq_asof}"))
    p.append(_mover_rows(ctx["losers"], ctx["reasons"], n_art))

    p.append(f'<div class="ft">'
             f'Prices from Yahoo Finance. Sector, industry and market cap from the local '
             f'stock_analysis_v2 database'
             + (f' ({ctx["unavailable_n"]} screened tickers had no Yahoo data today '
                f'&mdash; delistings or renames &mdash; and were excluded)'
                if ctx.get("unavailable_n") else "")
             + f'. News from Yahoo Finance, Finviz and Google News (last 48h)'
             + (f'; article text retrieved for {ctx["news_bodies"]}/{ctx["news_total"]} '
                f'winner/loser articles' if ctx.get("news_total") else "")
             + f'{"; one-line reasons synthesised by Gemini from those articles only" if ctx["reasons"] else ""}. '
             f'5d/3m/1y price is a spot change; volume compares the window average '
             f'against the preceding window. '
             f'Informational only &mdash; not investment advice.</div></div>'
             f'</body></html>')
    return "".join(p)


# Gmail clips at roughly 102 KB, showing "[Message clipped]" and hiding
# everything past the cut -- which is what was happening to the old 119 KB
# report. Article links are ~75% of the bytes and their count swings with the
# news day, so rather than hope a fixed cap fits, drop articles-per-mover until
# the message does.
#
# The budget counts the HTML *and* the plain-text alternative, because the
# threshold is generally described as applying to the whole message rather than
# to the HTML part alone -- and this is not something the code can measure from
# here. If a real send at the full six articles turns out NOT to be clipped,
# raising MSG_BUDGET_BYTES is the one knob to turn.
MSG_BUDGET_BYTES = 95_000
TEXT_ARTICLES = 2


def render_within_budget(ctx: dict, html_fn=None, text_fn=None,
                         label: str = "render") -> tuple[str, str]:
    """Render both parts, trimming articles per mover until they fit.

    The render functions are parameters so the close and scan reports share one
    trimming loop; each report has its own budget to spend, since they are sent
    as separate messages.
    """
    html_fn = html_fn or render_html
    text_fn = text_fn or render_text
    html = text = ""
    for cap in (6, 5, 4, 3, 2, 1):
        ctx["render_articles"] = cap
        html, text = html_fn(ctx), text_fn(ctx)
        size = len(html.encode()) + len(text.encode())
        if size <= MSG_BUDGET_BYTES:
            log(f"  {label}: {size:,} bytes at {cap} article(s) per mover "
                f"(budget {MSG_BUDGET_BYTES:,})")
            return html, text
    log(f"WARN: {label} is {len(html.encode()) + len(text.encode()):,} bytes even "
        f"at one article per mover -- Gmail will probably clip it.")
    return html, text


# ─────────────────────────────────────────────────────────────────────────────
# Scan report (second email)
# ─────────────────────────────────────────────────────────────────────────────
def select_scan_lists(blob: dict) -> tuple[list[dict], list[dict]]:
    """(top N by score, top N by score with turnover > 2%/day).

    Ties break ticker-alphabetically, which is what the UI does: its score sort
    ranks with method="min" over rows already ordered run_dt DESC, ticker ASC.
    Mirroring it means the email and the screen list the same names in the same
    order.
    """
    rows = []
    for t, r in (blob.get("rows") or {}).items():
        d = dict(r)
        d["ticker"] = t
        rows.append(d)

    # -score first so higher scores lead, then ticker ascending for ties.
    rows.sort(key=lambda r: (-(r.get("score") or 0.0), r["ticker"]))
    top = rows[:SCAN_N]

    liquid = [r for r in rows
              if (r.get("dvol_cap_pct") or 0.0) > SCAN_DVOL_CAP_MIN_PCT]
    return top, liquid[:SCAN_N]


def scan_tie_note(rows: list[dict], shown: list[dict]) -> str:
    """Say so when the cut-off score is shared by more names than fit.

    The score is a coarse lattice (2.5/5-point steps over 2,500 tickers), so a
    top-10 routinely slices through a tie and the last places are decided
    alphabetically. Silently showing 10 of 40 equal scorers would imply a
    ranking that does not exist.
    """
    if not shown or len(shown) < SCAN_N:
        return ""
    cut = shown[-1].get("score")
    if cut is None:
        return ""
    tied = sum(1 for r in rows if r.get("score") == cut)
    rank_of_cut = sum(1 for r in shown if r.get("score") == cut)
    if tied <= rank_of_cut:
        return ""
    return (f"{tied} tickers scored {cut:.1f}; the {rank_of_cut} shown at that "
            f"score are the alphabetically first, as in the app")


def scan_gate(blob: dict, session: str, force: bool = False) -> str | None:
    """None when the scan report may be sent, else the reason it may not.

    A top-10 drawn from a half-finished scan is not the top 10 of anything, and
    a COMPLETE scan of the wrong day is worse still -- it passes a count check
    while being entirely stale. Both are refused.
    """
    if not blob or not blob.get("rows"):
        return ("no scan results exported -- open the Streamlit app so the "
                "16:30 auto-scan can run")
    if blob.get("session") != session:
        return (f"scan data is for session {blob.get('session')}, not {session}")
    n = int(blob.get("n_scanned_session") or 0)
    if n < SCAN_MIN_TICKERS and not force:
        return (f"scan is incomplete: {n} ticker(s) have results for {session}, "
                f"below the {SCAN_MIN_TICKERS} minimum")
    return None


def _etf_is_liquid(r: dict) -> bool:
    """app.py's _etf_liquid_universe rule: either floor suffices, and a fund
    with neither figure known passes (unknown is not a reason to drop)."""
    aum, vol = r.get("aum"), r.get("avg_volume")
    if aum is None and vol is None:
        return True
    return ((aum or 0.0) >= ETF_LIQUID_MIN_AUM
            or (vol or 0.0) >= ETF_LIQUID_MIN_AVG_VOLUME)


def _etf_is_sizeable(r: dict) -> bool:
    """Both floors, and unknown fails: "sizeable" is a positive claim."""
    return ((r.get("aum") or 0.0) >= ETF_SIZEABLE_MIN_AUM
            and (r.get("dvol_20d") or 0.0) >= ETF_SIZEABLE_MIN_DVOL)


def select_etf_lists(blob: dict) -> tuple[list[dict], list[dict], int, int]:
    """(top N liquid ETFs by trend score, top N sizeable ETFs, n liquid,
    n sizeable). Ties break ticker-alphabetically, as in select_scan_lists."""
    rows = []
    for t, r in (blob.get("rows") or {}).items():
        if r.get("trend_score") is None:
            continue
        rows.append({"ticker": t, **r})
    rows.sort(key=lambda r: (-(r["trend_score"]), r["ticker"]))
    liquid = [r for r in rows if _etf_is_liquid(r)]
    sizeable = [r for r in rows if _etf_is_sizeable(r)]
    return liquid[:ETF_N], sizeable[:ETF_N], len(liquid), len(sizeable)


def _sessions_between(older: str, newer: str) -> int:
    """Trading sessions after `older` up to and including `newer`."""
    try:
        return max(0, len(mc.get_trading_days(older, newer)) - 1)
    except Exception:
        return 0


def build_etf_ctx(etf_blob: dict | None, session: str) -> dict:
    """The ETF half of the scan email: both lists plus how current they are."""
    etf_blob = etf_blob or {}
    top, sizeable, n_liquid, n_sizeable = select_etf_lists(etf_blob)
    close = etf_blob.get("close_date")
    behind = _sessions_between(close, session) if close and close < session else 0
    return {"etf_top": top, "etf_sizeable": sizeable,
            "etf_n_liquid": n_liquid, "etf_n_sizeable": n_sizeable,
            "etf_close_date": close, "etf_behind": behind,
            "etf_exported_at": etf_blob.get("exported_at")}


def build_scan_ctx(blob: dict, session: str, top: list[dict],
                   liquid: list[dict], reasons: dict[str, list[str]],
                   etf_blob: dict | None = None) -> dict:
    """Assemble the scan report. Pure shaping -- no selection, no fetching.

    `top`/`liquid` come back from build_report already carrying quotes, 5d/3m/1y
    horizons and news, because they rode the close report's calls.
    """
    try:
        headline_date = datetime.strptime(session, "%Y-%m-%d").strftime("%a %d %b %Y")
    except ValueError:
        headline_date = session

    n = int(blob.get("n_scanned_session") or 0)
    n_uni = int(blob.get("n_universe") or 0)
    all_rows = [{"ticker": t, **r} for t, r in (blob.get("rows") or {}).items()]
    return {
        "session": session,
        "tie_note_top": scan_tie_note(all_rows, top),
        "tie_note_liquid": scan_tie_note(
            [r for r in all_rows
             if (r.get("dvol_cap_pct") or 0.0) > SCAN_DVOL_CAP_MIN_PCT], liquid),
        "headline_date": headline_date,
        "generated_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M CST"),
        "top": top, "liquid": liquid,
        "n_scanned": n, "n_universe": n_uni,
        "run_dt_max": blob.get("run_dt_max"),
        "close_date": blob.get("close_date"),
        "reasons": reasons,
        "subject": f"Daily Scan — {headline_date}",
        **build_etf_ctx(etf_blob, session),
    }


def _scan_sections(ctx: dict) -> list[tuple[str, str, list[dict], str]]:
    """(heading, subtitle, rows, tie note) per list, so HTML and text stay in step."""
    return [
        (f"1. Top {SCAN_N} by Score",
         f'{ctx["n_scanned"]:,} tickers scanned · close {ctx["close_date"]}',
         ctx["top"], ctx.get("tie_note_top", "")),
        (f"2. Top {SCAN_N} by Score — turnover > {SCAN_DVOL_CAP_MIN_PCT:g}%/day",
         f'20-day average dollar volume above {SCAN_DVOL_CAP_MIN_PCT:g}% of market cap',
         ctx["liquid"], ctx.get("tie_note_liquid", "")),
    ]


def _etf_sections(ctx: dict) -> list[tuple[str, str, list[dict]]]:
    """(heading, subtitle, rows) per ETF list, so HTML and text stay in step."""
    close = ctx.get("etf_close_date") or "n/a"
    return [
        (f"3. Top {ETF_N} ETFs by Trend Score",
         f'{ctx.get("etf_n_liquid", 0):,} ETFs with ≥ ${ETF_LIQUID_MIN_AUM/1e6:.0f}M '
         f'assets or ≥ {ETF_LIQUID_MIN_AVG_VOLUME/1e3:.0f}k shares/day · close {close}',
         ctx.get("etf_top") or []),
        (f"4. Top {ETF_N} sizeable ETFs by Trend Score",
         f'{ctx.get("etf_n_sizeable", 0):,} ETFs with ≥ ${ETF_SIZEABLE_MIN_AUM/1e9:.0f}B '
         f'assets and ≥ ${ETF_SIZEABLE_MIN_DVOL/1e6:.0f}M/day traded '
         f'(20-day average) · close {close}',
         ctx.get("etf_sizeable") or []),
    ]


def _etf_stale_note(ctx: dict) -> str:
    """Plain-text staleness warning, or "" when the ETF data is current."""
    close = ctx.get("etf_close_date")
    if not close:
        return ("No ETF data has been exported yet -- run a fetch from the app's "
                "ETF Screen tab.")
    if ctx.get("etf_behind"):
        n = ctx["etf_behind"]
        return (f"ETF data is from {close}, {n} session{'s' if n != 1 else ''} "
                f"before this report: the after-scan ETF refresh had not finished "
                f"for {ctx['session']} when this was sent.")
    return ""


def _etf_table(rows: list[dict]) -> str:
    cols = [("ETF", ""), ("Trend", "r"), ("Chg", "r"), ("Px 5d/3m/1y", "r"),
            ("vs 52w hi", "r"), ("AUM", "r"), ("$Vol/day", "r")]
    head = "".join(f'<th class="th {al}">{h}</th>' for h, al in cols)
    body = []
    for r in rows:
        sub = _esc(r.get("name") or "")
        if r.get("category"):
            sub = f'{sub} &middot; {_esc(r["category"])}' if sub else _esc(r["category"])
        if r.get("leveraged"):
            sub += ' &middot; <b style="color:#b45309">leveraged/inverse</b>'
        _fh = r.get("from_high")
        body.append(
            f'<tr><td class="tc"><span class="tk">{_esc(r["ticker"])}</span>'
            + (f'<div class="sg">{sub}</div>' if sub else "") + '</td>'
            f'<td class="tc r b">{r["trend_score"]:.1f}</td>'
            f'<td class="tc r">{_pct_html(r.get("pct_change"))}</td>'
            f'<td class="tc r">{_trio([r.get("px_5d"), r.get("px_3m"), r.get("px_1y")])}</td>'
            f'<td class="tc r">{"&mdash;" if _fh is None else f"{_fh:+.0f}%"}</td>'
            f'<td class="tc r">{_millify(r.get("aum"))}</td>'
            f'<td class="tc r">{_millify(r.get("dvol_20d"))}</td></tr>')
    return ('<table cellpadding="0" cellspacing="0" border="0">'
            f'<tr>{head}</tr>{"".join(body)}</table>')


def render_scan_html(ctx: dict) -> str:
    n_art = ctx.get("render_articles", 6)
    p = ['<!doctype html><html><head><meta charset="utf-8">'
         '<meta name="viewport" content="width=device-width,initial-scale=1">'
         f'<title>Daily Scan {_esc(ctx["headline_date"])}</title>'
         f'<style>{_CSS}</style></head><body><div class="w">']
    p.append(f'<div class="hd">Daily Scan</div>'
             f'<div class="sb">{_esc(ctx["headline_date"])} &middot; '
             f'{ctx["n_scanned"]:,} of {ctx["n_universe"]:,} tickers &middot; '
             f'generated {_esc(ctx["generated_at"])}</div>')

    for title, sub, rows, note in _scan_sections(ctx):
        p.append(_h2(title, sub))
        if not rows:
            p.append('<div class="nd">no tickers met this screen</div>')
            continue
        p.append(_metrics_table([("", rows)], show_cap=True, sub_key="sector",
                                show_score=True, show_dvol_cap=True))
        if note:
            p.append(f'<div class="fn">{_esc(note)}</div>')
        p.append(_mover_rows(rows, ctx["reasons"], n_art))

    _stale = _etf_stale_note(ctx)
    for i, (title, sub, rows) in enumerate(_etf_sections(ctx)):
        p.append(_h2(title, sub))
        if i == 0 and _stale:
            p.append('<div style="margin:6px 0 10px;padding:8px 10px;border:1px solid '
                     '#d97706;border-radius:6px;background:#fffbeb;color:#92400e;'
                     f'font-size:12.5px">&#9888; {_esc(_stale)}</div>')
        if not rows:
            p.append('<div class="nd">no ETFs met this screen</div>')
            continue
        p.append(_etf_table(rows))

    p.append(f'<div class="ft">'
             f'Scores are the tool\'s own 10-indicator composite (0&ndash;100), read '
             f'from the {_esc(str(ctx["run_dt_max"]))} scan &mdash; nothing is re-scanned '
             f'for this email. $Vol/Cap is the 20-day average dollar volume as a '
             f'percentage of market cap. 5d/3m/1y price is a spot change; volume '
             f'compares the window average against the preceding window. '
             f'ETF Trend Score is the ETF Screen\'s 0&ndash;100 composite (MA '
             f'alignment, momentum, relative strength vs SPY, RSI, distance below '
             f'the 52-week high, volume trend); the ETF Chg is from the stored daily bars. '
             f'"Leveraged/inverse" comes from the fund\'s category, or its name '
             f'when it has none. '
             f'Headlines from Google News (last 48h). '
             f'Informational only &mdash; not investment advice.</div></div>'
             f'</body></html>')
    return "".join(p)


def render_scan_text(ctx: dict) -> str:
    L = [f'DAILY SCAN -- {ctx["headline_date"]}',
         f'{ctx["n_scanned"]:,} of {ctx["n_universe"]:,} tickers · '
         f'close {ctx["close_date"]} · run {ctx["run_dt_max"]}',
         f'generated {ctx["generated_at"]}']
    for title, sub, rows, note in _scan_sections(ctx):
        L += ["", title.upper(), sub, "-" * 46]
        if note:
            L.append(f"({note})")
        if not rows:
            L.append("no tickers met this screen")
            continue
        for r in rows:
            _sc = r.get("score")
            L.append(f'{r["ticker"]:<7}{"" if _sc is None else f"{_sc:5.1f}"}  '
                     f'{"" if r.get("pct_change") is None else f"{r['pct_change']:+7.2f}%"}  '
                     f'{r.get("sector") or "n/a"} / {r.get("industry") or "n/a"}')
            hz = _horizon_text(r)
            if hz:
                L.append(f'         {hz}')
            _dv = r.get("dvol_cap_pct")
            if _dv is not None:
                L.append(f'         $Vol/Cap {_dv:.2f}%')
            for i, reason in enumerate(ctx["reasons"].get(r["ticker"]) or [], 1):
                L.append(f'         {i}. {reason}')
            for h in (r.get("news") or [])[:TEXT_ARTICLES]:
                L.append(f'         - {h["title"]} ({h["publisher"]}, {_news_when_text(h)}) {h["link"]}')
    _stale = _etf_stale_note(ctx)
    for i, (title, sub, rows) in enumerate(_etf_sections(ctx)):
        L += ["", title.upper(), sub, "-" * 46]
        if i == 0 and _stale:
            L.append(f"!! {_stale}")
        if not rows:
            L.append("no ETFs met this screen")
            continue
        for r in rows:
            _ch = r.get("pct_change")
            L.append(f'{r["ticker"]:<7}{r["trend_score"]:5.1f}  '
                     f'{"" if _ch is None else f"{_ch:+7.2f}%"}  '
                     f'{r.get("name") or ""}'
                     + (" [leveraged/inverse]" if r.get("leveraged") else ""))
            _px = [r.get("px_5d"), r.get("px_3m"), r.get("px_1y")]
            L.append("         Px 5d/3m/1y "
                     + " / ".join("--" if v is None else f"{v:+.0f}%" for v in _px)
                     + f' · AUM {_millify(r.get("aum"))}'
                     + f' · $Vol/day {_millify(r.get("dvol_20d"))}')
    L += ["", "Scores read from the tool's own scan; nothing re-scanned for this email.",
          "ETF Trend Score: the ETF Screen's 0-100 composite.",
          "Informational only -- not investment advice."]
    return "\n".join(L)


def render_text(ctx: dict) -> str:
    L = [f'MARKET CLOSE -- {ctx["headline_date"]}',
         f'generated {ctx["generated_at"]}', ""]
    if ctx.get("problems"):
        L += ["WARNING -- incomplete data, sent anyway so the session is not lost:"]
        L += [f"  - {pr}" for pr in ctx["problems"]] + [""]
    L += ["1. INDEX BOARD", "-" * 46]
    for t, d, r in _sort_board(INDEX_EQUITIES, ctx["quotes"]):
        L.append(f'{t:<9}{_fmt_price(r["close"]) if r else "no data":>12}'
                 f'{(f"{r["pct_change"]:+.2f}%" if r else ""):>10}   {d}')
    if ctx["alt_rows"]:
        L += ["", f'Commodities & crypto (as of {ctx["alt_asof"]})', "-" * 46]
        for t, d, r in _sort_board(INDEX_ALT, ctx["quotes"]):
            L.append(f'{t:<9}{_fmt_price(r["close"]) if r else "no data":>12}'
                     f'{(f"{r["pct_change"]:+.2f}%" if r else ""):>10}   {d}')

    L += ["", "2. SECTOR ETFS", "-" * 46]
    L += _sector_text(ctx)
    summary = _sector_summary(ctx).replace("&middot;", "|").replace("&gt;", ">")
    if summary:
        L.append(summary)

    soxl = ctx["quotes"].get("SOXL")
    L += ["", "3. SOXL", "-" * 46]
    panel_text = _soxl_panel_text(ctx)
    if panel_text:
        L += panel_text
    else:
        L.append(f'close {_fmt_price(soxl["close"])}  {soxl["pct_change"]:+.2f}%' if soxl else "no data")
        L.append(f'RSI(14) {ctx["soxl_rsi"]:.1f}' if ctx["soxl_rsi"] is not None else "RSI(14) unavailable")
    _pts = ctx.get("soxx_map_points") or {}
    if _pts:
        L += ["", "  Constituent map (RSI(14) / % from 52w high), lowest RSI first:",
              "  " + soxx_map.breadth_line(soxx_map.breadth(_pts))]
        rows = [f"{t} {r:.0f}/{d:+.0f}%" for t, r, d in soxx_map.table_rows(_pts)]
        for i in range(0, len(rows), 6):
            L.append("  " + "  ".join(rows[i:i + 6]))
    for line in _narrative_text(ctx):
        L.append(line)

    def _mover_block(movers: list[dict]) -> None:
        for m in movers:
            L.append(f'{m["ticker"]:<7}{m["pct_change"]:+7.2f}%  {_fmt_price(m["close"]):>10}  '
                     f'{m.get("sector") or "n/a"} / {m.get("industry") or "n/a"}')
            hz = _horizon_text(m)
            if hz:
                L.append(f'         {hz}')
            for i, r in enumerate(ctx["reasons"].get(m["ticker"]) or [], 1):
                L.append(f'         {i}. {r}')
            # Deliberately thinner than the HTML part: this alternative is a
            # fallback almost nobody reads, but it still counts against the
            # message size Gmail clips on.
            for h in (m.get("news") or [])[:TEXT_ARTICLES]:
                L.append(f'         - {h["title"]} ({h["publisher"]}, {_news_when_text(h)})'
                         f' {h["link"]}')

    for title, rows in ((f"Top {SOXX_MOVERS_N} constituent gainers", ctx["soxx_up"]),
                        (f"Top {SOXX_MOVERS_N} constituent losers", ctx["soxx_down"])):
        L += ["", f"  {title}", "  " + "-" * 44]
        if rows:
            _mover_block(rows)
        else:
            L.append("  no data")

    for title, movers in ((f"4. TOP {MOVERS_N} WINNERS ($10B+)", ctx["winners"]),
                          (f"TOP {MOVERS_N} LOSERS ($10B+)", ctx["losers"])):
        L += ["", title, "-" * 46]
        _mover_block(movers)

    if ctx.get("unavailable_n"):
        L += ["", f'Note: {ctx["unavailable_n"]} of {ctx["universe_n"]} screened tickers had no '
                  f'Yahoo data today (delistings/renames) and were excluded.']
    L += ["", "Informational only -- not investment advice."]
    return "\n".join(L)


# ─────────────────────────────────────────────────────────────────────────────
# Orchestration
# ─────────────────────────────────────────────────────────────────────────────

def probe_session(target: str | None) -> tuple[dict, str, str]:
    """Establish which session we can report, from the quote endpoint.

    Cheap (one or two HTTP calls), so the staleness and duplicate guards can
    bail out before the large-cap sweep.
    """
    board = list(dict.fromkeys([t for t, _ in INDEX_EQUITIES] + [t for t, _ in SECTOR_ETFS]
                               + [t for t, _ in INDEX_ALT] + ["SOXL"]))
    log(f"probing {len(board)} index/board tickers")
    quotes = fetch_quotes(board, "board")

    missing = [t for t in board if t not in quotes]
    if missing:
        log(f"  {len(missing)} ticker(s) had no quote, falling back to daily bars: "
            f"{', '.join(missing[:8])}")
        bars = fetch_daily_moves(missing, "board-bars")
        if target:
            fill_pending_closes(bars, target)
        quotes.update(bars)

    open_now = [t for t, r in quotes.items()
                if r.get("market_state") == "REGULAR" and t in dict(INDEX_EQUITIES)]
    if open_now:
        log(f"  NOTE: {len(open_now)} equity ticker(s) still in a REGULAR session -- "
            f"prices are intraday, not settled closes")

    eq_dates = [quotes[t]["bar_date"] for t, _ in INDEX_EQUITIES
                if t in quotes and quotes[t].get("bar_date")]
    equity_asof = max(set(eq_dates), key=eq_dates.count) if eq_dates else "unknown"
    alt_dates = [quotes[t]["bar_date"] for t, _ in INDEX_ALT
                 if t in quotes and quotes[t].get("bar_date")]
    alt_asof = max(alt_dates) if alt_dates else "unknown"
    return quotes, equity_asof, alt_asof


def get_moves(con, tickers: list[str], session: str, label: str) -> dict[str, dict]:
    """Daily moves for `session`: quote endpoint first, then the local DB.

    The quote endpoint carries the exchange's own previous close, so it is
    immune to the null/regressed bars that made the historical array compare
    against the wrong session. price_history covers whatever the quotes miss.
    """
    quotes = fetch_quotes(tickers, label)
    fresh = {t: r for t, r in quotes.items() if r.get("bar_date") == session}
    stale = len(quotes) - len(fresh)

    missing = [t for t in tickers if t not in fresh]
    from_db = load_prices_from_db(con, missing, session) if missing else {}
    log(f"  {label}: {len(fresh)} from quotes"
        f"{f' ({stale} quoted for another session)' if stale else ''}"
        f"{f', {len(from_db)} from price_history' if from_db else ''}"
        f" of {len(tickers)}")

    merged = {**from_db, **fresh}
    still = [t for t in tickers if t not in merged]
    if still:
        bars = fetch_daily_moves(still, f"{label}-bars")
        fill_pending_closes(bars, session)
        merged.update({t: r for t, r in bars.items() if r["bar_date"] == session})
    return merged


def build_report(quotes: dict, equity_asof: str, alt_asof: str,
                 news_hours: int = 48, skip_news: bool = False,
                 max_articles: int = 6, scan_blob: dict | None = None) -> dict:
    """Build the close report, and -- when scan_blob is supplied -- enrich the
    scan report's rows from the SAME news and horizon calls.

    The scan email is a second message, but deliberately not a second run:
    news_fetcher shares one body-fetch pool across every ticker under a single
    wall-clock deadline, which is the only reason it finishes in time.
    """
    scan_top, scan_liquid = select_scan_lists(scan_blob) if scan_blob else ([], [])
    scan_rows = list({r["ticker"]: r for r in scan_top + scan_liquid}.values())

    con = open_db()
    try:
        universe = load_large_cap_universe(con)
        holdings = load_soxx_holdings(con)
        soxx_meta = load_soxx_meta(con, holdings)
        if con is not None and soxx_meta:
            _write_universe_cache(universe, soxx_meta)
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
    log(f"universe: {len(universe)} stocks >= $10B (ETFs excluded); "
        f"{len(holdings)} SOXX constituents")

    con2 = open_db()
    try:
        # Scan tickers ride the SOXX quote call: top scorers are drawn from all
        # 2,530 scanned names, so many sit below the $10B sweep's floor and
        # would otherwise have no daily move at all.
        _board = sorted(set(holdings) | {r["ticker"] for r in scan_rows})
        soxx_quotes = get_moves(con2, _board, equity_asof,
                                "soxx+scan" if scan_rows else "soxx")
        cap_quotes = get_moves(con2, sorted(universe), equity_asof, "large-cap")
    finally:
        if con2 is not None:
            try:
                con2.close()
            except Exception:
                pass

    # SOXX constituents. Metadata comes from soxx_meta first (no market-cap
    # screen) and the $10B+ universe second, so sub-$10B names like NVMI still
    # get a real company name for the news query and the reason prompt.
    soxx_rows = []
    for t, rec in soxx_quotes.items():
        if t not in holdings:
            continue                      # a scan ticker sharing the quote call
        rec = dict(rec)
        meta = soxx_meta.get(t) or universe.get(t) or {}
        for k in ("name", "sector", "industry"):
            rec[k] = meta.get(k) or ""
        # Sub-segment rather than "Technology > Semiconductors", which is the
        # same string for nearly every constituent and so says nothing.
        rec["segment"] = SOXX_SEGMENTS.get(t, "")
        soxx_rows.append(rec)
    soxx_rows.sort(key=lambda r: r["pct_change"], reverse=True)
    soxx_up = soxx_rows[:SOXX_MOVERS_N]
    soxx_down = sorted(soxx_rows[-SOXX_MOVERS_N:], key=lambda r: r["pct_change"]) if soxx_rows else []

    # Large-cap movers
    candidates, rejected = [], []
    for t, rec in cap_quotes.items():
        meta = universe.get(t, {})
        if rec.get("volume") in (None, 0):
            continue
        if abs(rec["pct_change"]) > MAX_PLAUSIBLE_MOVE_PCT:
            rejected.append(f'{t} {rec["pct_change"]:+.1f}%')
            continue
        candidates.append({**rec, **{k: meta.get(k) for k in ("sector", "industry", "name", "market_cap")}})
    if rejected:
        log(f"  filtered {len(rejected)} implausible move(s) (>{MAX_PLAUSIBLE_MOVE_PCT:g}%): "
            f"{', '.join(rejected[:8])}")
    # Tickers in fundamentals that Yahoo no longer serves -- delistings, buyouts
    # and renames the local DB has not caught up with. Surfaced in the footer so
    # an incomplete screen is visible rather than silent.
    unavailable = len(universe) - len(cap_quotes)
    candidates.sort(key=lambda r: r["pct_change"], reverse=True)
    winners, losers = candidates[:MOVERS_N], list(reversed(candidates[-MOVERS_N:]))
    log(f"  movers: {len(candidates)} ranked -> top {len(winners)} / bottom {len(losers)}")

    # SOXL's own RSI is needed before the narrative, so it is fetched here
    # rather than in main() after this function returns, as it used to be.
    soxl = quotes.get("SOXL") or {}
    soxl_rsi, soxl_rsi_date = fetch_soxl_rsi(equity_asof, soxl.get("close"))
    soxx_rsi, soxx_rsi_date = fetch_rsi("SOXX", equity_asof,
                                        (quotes.get("SOXX") or {}).get("close"))

    # Constituent map: RSI vs distance from the 52w high, one dot per name.
    map_meta = {t: {"segment": SOXX_SEGMENTS.get(t, ""),
                    "market_cap": (soxx_meta.get(t) or {}).get("market_cap")
                                  or (universe.get(t) or {}).get("market_cap")}
                for t in holdings}
    map_points, map_png = build_soxx_map(holdings, map_meta,
                                         {**soxx_quotes, **quotes}, equity_asof)

    # The scan cache carries no prices, so the daily move comes from the quote
    # sweep above -- which is why the scan tickers were added to it.
    for row in scan_rows:
        q = soxx_quotes.get(row["ticker"]) or cap_quotes.get(row["ticker"]) or {}
        row["close"] = q.get("close")
        row["pct_change"] = q.get("pct_change")

    # 5d/3m/1y for everything that gets rendered, in one download.
    rendered = winners + losers + soxx_up + soxx_down + scan_rows
    horizon_tickers = ({m["ticker"] for m in rendered} | {t for t, _ in SECTOR_ETFS}
                       | {t for t, _ in SOXL_PANEL})
    horizons = fetch_multi_horizon(sorted(horizon_tickers),
                                   latest={**cap_quotes, **soxx_quotes, **quotes},
                                   session=equity_asof)
    attach_horizons(rendered, horizons)
    sector_hz = {t: horizons.get(t, {}) for t, _ in SECTOR_ETFS}
    _rsi = {"SOXL": (soxl_rsi, soxl_rsi_date), "SOXX": (soxx_rsi, soxx_rsi_date)}
    soxl_panel = []
    for t, desc in SOXL_PANEL:
        q = quotes.get(t) or {}
        hz = horizons.get(t) or {}
        soxl_panel.append({
            "ticker": t, "desc": desc,
            "close": q.get("close"), "pct_change": q.get("pct_change"),
            "rsi": _rsi[t][0], "rsi_date": _rsi[t][1],
            **{k: hz.get(k) for k, _ in HZ_PRICE + HZ_VOL},
        })

    # ── News + AI ────────────────────────────────────────────────────────────
    # ONE subprocess for the union of the large-cap movers and every SOXX
    # constituent. news_fetcher shares a single body-fetch pool across all
    # tickers under one deadline, which is the whole reason it finishes in
    # time; a second subprocess would forfeit that and pay another yfinance
    # import besides. Bodies are limited to the names that get written up --
    # the rest supply headlines for the sector read only.
    reasons: dict[str, list[str]] = {}
    reasons_failed = False
    narrative = {"themes": [], "prior_sessions": []}
    summarised = winners + losers + soxx_up + soxx_down + scan_rows
    if skip_news:
        log("news: skipped (--no-news)")
        for m in summarised + soxx_rows:
            m.setdefault("news", [])
    else:
        log("fetching news headlines")
        by_ticker: dict[str, dict] = {}
        for m in summarised + soxx_rows:          # summarised first: it wins ties
            by_ticker.setdefault(m["ticker"], m)
        news_targets = list(by_ticker.values())
        # The window is "news_hours before the CLOSE", not before now: a
        # next-morning catch-up run would otherwise lose the evening before
        # the session and fill up with the following day's stories instead.
        close_utc = session_close_utc(equity_asof)
        since_close_h = max(0.0, (datetime.now(ET) - close_utc).total_seconds() / 3600)
        fetch_hours = news_hours + math.ceil(since_close_h)
        attach_news(news_targets, hours=fetch_hours,
                    limit=max_articles + NEWS_EXTRA_ARTICLES,
                    bodies_for={m["ticker"] for m in summarised})
        n_after = tag_news_timing(news_targets, close_utc)
        # Drop anything older than news_hours before the close.
        lo = close_utc.timestamp() - news_hours * 3600
        for m in news_targets:
            m["news"] = [h for h in m.get("news") or []
                         if not h.get("published")
                         or datetime.fromisoformat(h["published"]).timestamp() >= lo]
        log(f"  news: {n_after} article(s) published after the "
            f"{close_utc.astimezone(ET):%H:%M} ET close -- shown, never used as a reason")
        # attach_news mutates the deduped representative; fan the result back
        # out to the other dicts holding the same ticker.
        for m in summarised + soxx_rows:
            if m is not by_ticker[m["ticker"]]:
                m["news"] = by_ticker[m["ticker"]].get("news", [])
                m["news_failed"] = by_ticker[m["ticker"]].get("news_failed", False)

        got = generate_reasons(summarised)
        reasons_failed = got is None
        reasons = got or {}
        if reasons_failed:
            for m in summarised:
                m["reasons_failed"] = True
        narrative = generate_soxl_narrative(equity_asof, quotes.get("SOXL"),
                                            soxl_rsi, soxx_rows)
        save_narrative(equity_asof, narrative.get("themes") or [])

    # ── Data quality ─────────────────────────────────────────────────────────
    # 2026-09-29 went out during a network outage (DNS failing for Yahoo):
    # 407/931 stocks ranked, every 5d/3m/1y blank, Gemini 503ing. Each check
    # below names a failure that would make the email misleading, not merely
    # thinner. main() defers the send while any is present.
    problems: list[str] = []
    if universe and len(cap_quotes) < QUALITY_MIN_COVERAGE * len(universe):
        problems.append(f"only {len(cap_quotes)}/{len(universe)} large caps had a "
                        f"price -- the top/bottom 10 may be wrong")
    if horizon_tickers and len(horizons) < QUALITY_MIN_HORIZONS * len(horizon_tickers):
        problems.append(f"5d/3m/1y history missing for "
                        f"{len(horizon_tickers) - len(horizons)}/{len(horizon_tickers)} movers")
    if reasons_failed:
        problems.append("Gemini failed -- no AI summaries")
    if not skip_news:
        failed = sum(1 for m in summarised if m.get("news_failed"))
        if failed > len(summarised) / 2:
            problems.append(f"news fetch failed for {failed}/{len(summarised)} movers")
    for pr in problems:
        log(f"  QUALITY: {pr}")

    # Shown in the footer every day, so a broken body source is visible in the
    # email itself rather than only in a log line (see attach_news).
    news_total = sum(len(m.get("news") or []) for m in winners + losers)
    news_bodies = sum(1 for m in winners + losers
                      for a in (m.get("news") or []) if a.get("body"))

    spy, qqq = quotes.get("SPY"), quotes.get("QQQ")
    bits = [f'{n} {q["pct_change"]:+.2f}%' for n, q in (("SPY", spy), ("QQQ", qqq)) if q]
    try:
        headline_date = datetime.strptime(equity_asof, "%Y-%m-%d").strftime("%a %d %b %Y")
    except ValueError:
        headline_date = equity_asof

    return {
        "quotes": quotes,
        "alt_rows": [(t, d, quotes.get(t)) for t, d in INDEX_ALT],
        "equity_asof": equity_asof,
        "alt_asof": alt_asof,
        "headline_date": headline_date,
        "generated_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M CST"),
        "soxl_rsi": soxl_rsi, "soxl_rsi_date": soxl_rsi_date,
        "soxl_panel": soxl_panel,
        "sector_hz": sector_hz,
        "soxx_up": soxx_up, "soxx_down": soxx_down, "narrative": narrative,
        "soxx_map_points": map_points, "soxx_map_png": map_png,
        "holdings_n": len(holdings), "holdings_asof": holdings_asof(),
        "winners": winners, "losers": losers, "reasons": reasons,
        "scan_top": scan_top, "scan_liquid": scan_liquid,
        "universe_n": len(universe),
        "unavailable_n": unavailable,
        "news_total": news_total, "news_bodies": news_bodies,
        "problems": problems,
        "filtered_n": len(rejected),
        "subject": "Market Close — " + headline_date + (" — " + " · ".join(bits) if bits else ""),
    }


# The two reports this module can send. Each is tracked independently in
# sent_sessions.txt: without that, the close email's mark would make the next
# four slots skip everything, and a scan email that was not ready at 16:45
# could never go out at all.
REPORTS = ("close", "scan")


def _sent_pairs() -> set[tuple[str, str]]:
    """Parse sent_sessions.txt into {(session, report)}.

    Lines are "<session> <report>"; a bare "<session>" is a pre-October-2026
    line from when only the close report existed, and must keep counting as
    close or the next run re-sends every past session.
    """
    out: set[tuple[str, str]] = set()
    try:
        for line in SENT_LOG.read_text(encoding="utf-8").splitlines():
            parts = line.split()
            if not parts:
                continue
            out.add((parts[0], parts[1] if len(parts) > 1 else "close"))
    except Exception:
        pass
    return out


def already_sent(session: str, report: str = "close") -> bool:
    return (session, report) in _sent_pairs()


def mark_sent(session: str, report: str = "close") -> None:
    try:
        REPORTS_DIR.mkdir(exist_ok=True)
        with SENT_LOG.open("a", encoding="utf-8") as fh:
            fh.write(f"{session} {report}\n")
    except Exception as exc:
        log(f"WARN: could not record sent session ({type(exc).__name__}: {exc}).")


def _flush_log() -> None:
    """Append this run's lines to the log file. Called on EVERY exit path so a
    skipped run is still recorded -- otherwise the log shows the previous run
    and a gate exit looks like the job never fired."""
    try:
        REPORTS_DIR.mkdir(exist_ok=True)
        with (REPORTS_DIR / "daily_close.log").open("a", encoding="utf-8") as fh:
            fh.write("\n".join(_log_lines) + "\n")
    except Exception:
        pass


def _write_run_state(outcome: str, session: str | None,
                     detail: str = "", exit_code: int = 0,
                     reports: dict | None = None) -> None:
    """Record how this run ended, for the Streamlit sidebar to read.

    outcome is "sent", "skipped" or "error". Written on every exit path, and
    from the __main__ guard when main() raises, so a crashed run leaves a trace
    even though it never reached _flush_log().

    The top-level fields still describe the RUN as a whole, so the existing
    sidebar keeps working unchanged. `reports` adds the per-report breakdown
    ({"close": {...}, "scan": {...}}) now that one run can send two emails.
    """
    try:
        REPORTS_DIR.mkdir(exist_ok=True)
        tmp = RUN_STATE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({
            "finished_at": datetime.now(CST).isoformat(timespec="seconds"),
            "outcome": outcome,
            "session": session,
            "detail": detail,
            "exit_code": exit_code,
            "argv": sys.argv[1:],
            "reports": reports or {},
        }, indent=2), encoding="utf-8")
        tmp.replace(RUN_STATE)
    except Exception:
        pass


def _finish(outcome: str, session: str | None, detail: str = "",
            exit_code: int = 0, reports: dict | None = None) -> int:
    """Flush the log and record the run state together. Every return in main()
    goes through here so the two can never disagree."""
    _flush_log()
    _write_run_state(outcome, session, detail, exit_code, reports)
    return exit_code


def refresh_universe_cache(con) -> int:
    """Rewrite universe_cache.json from a live DuckDB connection; returns the
    row count.

    Exists for app.py: Streamlit holds the only writable DuckDB connection for
    its whole lifetime, so a run launched from the sidebar cannot open the DB and
    would fall back to whatever snapshot was last written. The app has the
    connection already, so it refreshes the cache on the subprocess's behalf.
    """
    # load_large_cap_universe() writes the cache itself on a successful query,
    # so this is just the public, app-facing name for "do that now".
    return len(load_large_cap_universe(con))


def main() -> int:
    ap = argparse.ArgumentParser(description="Daily market close newsletter.")
    ap.add_argument("--email", action="store_true", help="send the newsletter via Gmail SMTP")
    ap.add_argument("--force", action="store_true",
                    help="resend a session already in sent_sessions.txt, and bypass the "
                         "staleness and no-clobber checks")
    ap.add_argument("--open", action="store_true", dest="open_html", help="open the archived HTML")
    ap.add_argument("--no-news", action="store_true", help="skip news + AI reasons (fast)")
    ap.add_argument("--news-hours", type=int, default=48, help="article lookback window")
    ap.add_argument("--check-holdings", action="store_true",
                    help="audit soxx_holdings.txt and exit")
    ap.add_argument("--refresh-holdings", action="store_true",
                    help="update soxx_holdings.txt from iShares and exit")
    ap.add_argument("--articles", type=int, default=6,
                    help="max articles fetched per mover (default 6)")
    ap.add_argument("--no-scan", action="store_true",
                    help="skip the Daily Scan email (close report only)")
    ap.add_argument("--scan-only", action="store_true",
                    help="skip the close report (Daily Scan email only)")
    ap.add_argument("--no-etf-wait", action="store_true",
                    help="send the Daily Scan email without waiting for the "
                         "after-scan ETF refresh (manual sends from the app)")
    args = ap.parse_args()

    if args.check_holdings:
        return check_holdings()
    if args.refresh_holdings:
        refresh_holdings_file()
        _flush_log()
        return 0

    # Fail on missing credentials BEFORE spending a minute fetching.
    if args.email:
        ok, reason = mail_preflight()
        if not ok:
            log(f"ERROR: --email requested but {reason}")
            return _finish("error", None, f"--email requested but {reason}", 2)

    # ── Which session are we here for? ───────────────────────────────────────
    # CATCH-UP SEMANTICS. This used to require the last completed session to be
    # *today* (ET) and bail otherwise, which lost a session permanently whenever
    # the Mac slept through all of its evening slots: the run that fires on wake
    # sees yesterday's session and refused it. It also meant the 08:00 catch-up
    # slot in the plist never worked even once, since at 08:00 ET the last
    # completed session is always the previous day.
    #
    # The gate is gone. Any completed session that is not yet in sent_sessions.txt
    # gets sent, whatever day it is now. Running before today's close is still a
    # no-op, because last_completed_trading_day() returns yesterday until 16:00 ET
    # and yesterday is already in the sent log -- so the duplicate check below
    # covers the case the old gate was really protecting against.
    last_done = mc.last_completed_trading_day()
    today = mc.et_today().isoformat()
    if last_done is None:
        log("No completed trading session in the calendar lookback. Nothing sent.")
        return _finish("skipped", None, "no completed session in lookback")

    # ── What is still pending for this session? ──────────────────────────────
    # Two independent emails now, so "already sent" is two questions. Checked
    # before any HTTP: a no-op attempt costs nothing, and four of the five daily
    # slots normally land here.
    scan_blob = read_scan_cache()
    scan_reason = ("disabled (--no-scan)" if args.no_scan
                   else scan_gate(scan_blob, last_done, args.force))

    def _pending(report: str, wanted: bool) -> bool:
        if not wanted:
            return False
        if not args.email:
            return True            # build-only mode archives both reports
        return args.force or not already_sent(last_done, report)

    close_pending = _pending("close", not args.scan_only)
    scan_pending = _pending("scan", scan_reason is None)

    # The scan email carries the ETF lists too. While the app's after-scan ETF
    # refresh is on, hold it (not the close report) until that session's ETF
    # data is exported or ETF_WAIT_UNTIL_ET passes. Still before any HTTP.
    etf_blob = read_etf_cache()
    if scan_pending and args.email and not args.force and not args.no_etf_wait:
        _w = etf_wait_reason(etf_blob, last_done)
        if _w:
            scan_pending = False
            scan_reason = _w

    if scan_reason and not args.no_scan:
        log(f"scan report: {scan_reason}")

    if not close_pending and not scan_pending:
        log(f"Session {last_done}: nothing left to send "
            f"(close={'sent' if already_sent(last_done, 'close') else 'n/a'}, "
            f"scan={'sent' if already_sent(last_done, 'scan') else scan_reason or 'n/a'}). "
            f"Use --force to send again.")
        return _finish("skipped", last_done, "nothing pending")

    if last_done != today:
        log(f"Catching up: last completed session {last_done} has not been sent "
            f"(ET today {today}).")

    t0 = time.time()
    quotes, equity_asof, alt_asof = probe_session(last_done)
    session = equity_asof

    # "unknown" means every equity quote failed. It is not a date, and because
    # "unknown" > any ISO date as a string it slips straight past the staleness
    # check below and would archive an unknown_close.html.
    if session == "unknown":
        log("No equity quote resolved a bar date -- Yahoo returned nothing usable. "
            "Nothing sent, will retry on the next scheduled run.")
        return _finish("skipped", None, "no equity quotes resolved")

    if last_done and session < last_done and not args.force:
        log(f"Data is stale: latest bar is {session} but the last completed session is "
            f"{last_done}. Yahoo has not published it yet -- nothing sent, will retry "
            f"on the next scheduled run. Use --force to send anyway.")
        return _finish("skipped", session, f"stale: newest bar {session} < {last_done}")

    # session (the bar date Yahoo actually served) can differ from last_done, so
    # this is not redundant with the check above.
    if args.email and not args.force:
        if close_pending and already_sent(session, "close"):
            close_pending = False
        if scan_pending and already_sent(session, "scan"):
            scan_pending = False
        if not close_pending and not scan_pending:
            log(f"Session {session} was already emailed -- nothing sent. "
                f"Use --force to send it again.")
            return _finish("skipped", session, "already emailed")
    # The scan cache is keyed on a session too; re-gate now that we know which
    # one Yahoo served, so a cache for the wrong day cannot slip through.
    if scan_pending and not args.no_scan:
        _r = scan_gate(scan_blob, session, args.force)
        if _r:
            log(f"scan report: {_r}")
            scan_pending = False

    # Constituents first, so this build uses the current membership. Here
    # (after every gate) rather than at startup, so the no-op slots stay free.
    refresh_holdings_file()

    ctx = build_report(quotes, equity_asof, alt_asof,
                       news_hours=args.news_hours, skip_news=args.no_news,
                       max_articles=args.articles,
                       scan_blob=scan_blob if scan_pending else None)
    # Defer a degraded build while there are still evening slots left today (ET);
    # the next-morning catch-up run sends whatever it gets, with a banner, so a
    # bad night can delay a session but never lose it.
    if ctx["problems"] and not args.force and mc.et_today().isoformat() == session:
        log(f"Data incomplete ({len(ctx['problems'])} problem(s)) -- nothing sent, will "
            f"retry on the next scheduled run. Use --force to send anyway.")
        return _finish("skipped", session, "incomplete: " + "; ".join(ctx["problems"]))

    def _archive(report: str, html_body: str, images: dict | None = None) -> Path:
        """Write the archive, never replacing a richer report with a thinner one
        (a retry that lost its news destroyed a good report once already). The
        filename carries the report, so the two cannot clobber each other."""
        REPORTS_DIR.mkdir(exist_ok=True)
        out = REPORTS_DIR / f"{session}_{report}.html"
        # Sizes are compared WITH the chart inlined, since that is what the
        # existing file on disk holds too.
        to_write = inline_images_for_archive(html_body, images) if images else html_body
        if out.exists() and out.stat().st_size > len(to_write.encode()) and not args.force:
            log(f"keeping existing {out.name} ({out.stat().st_size:,} bytes) -- "
                f"this run produced less ({len(to_write):,}).")
        else:
            out.write_text(to_write, encoding="utf-8")
            log(f"saved {out}  ({len(to_write):,} bytes, {time.time() - t0:.0f}s)")
        return out

    def _send(report: str, subject: str, html_body: str, text_body: str,
              sender_name: str, images: dict | None = None) -> dict:
        """Send one report and mark only that report. A failure here must leave
        the OTHER report's state untouched, which is the whole reason
        sent_sessions.txt is keyed per report."""
        if not args.email:
            return {"outcome": "built", "detail": "", "exit_code": 0}
        try:
            import mailer
            to = mailer.send_html(subject, html_body, text_body,
                                  sender_name=sender_name, inline_images=images)
            mark_sent(session, report)
            log(f"emailed {report} to {to} (session {session})")
            return {"outcome": "sent", "detail": to, "exit_code": 0}
        except Exception as exc:
            log(f"ERROR: {report} send failed: {exc}")
            return {"outcome": "error", "detail": str(exc), "exit_code": 1}

    reports: dict[str, dict] = {}
    status = 0
    out = None

    if close_pending:
        html_body, text_body = render_within_budget(ctx)
        images = inline_images(ctx)
        out = _archive("close", html_body, images)
        reports["close"] = _send("close", ctx["subject"], html_body, text_body,
                                 "Market Close", images)
        status = max(status, reports["close"]["exit_code"])

    if scan_pending:
        # Re-read: the ETF refresh may have landed during the ~3 min build.
        etf_blob = read_etf_cache() or etf_blob
        scan_ctx = build_scan_ctx(scan_blob, session,
                                  ctx["scan_top"], ctx["scan_liquid"],
                                  ctx["reasons"], etf_blob=etf_blob)
        if scan_ctx.get("etf_behind") or not scan_ctx.get("etf_close_date"):
            log(f"scan report: {_etf_stale_note(scan_ctx)}")
        s_html, s_text = render_within_budget(scan_ctx, render_scan_html,
                                              render_scan_text, label="scan render")
        s_out = _archive("scan", s_html)
        out = out or s_out
        reports["scan"] = _send("scan", scan_ctx["subject"], s_html, s_text,
                                "Daily Scan")
        status = max(status, reports["scan"]["exit_code"])

    # Worst outcome wins for the run as a whole; the per-report detail lives in
    # reports["close"] / reports["scan"].
    outcomes = [r["outcome"] for r in reports.values()]
    outcome = ("error" if "error" in outcomes
               else "sent" if "sent" in outcomes
               else "built" if outcomes else "skipped")
    detail = "; ".join(f'{k}={v["outcome"]}' for k, v in reports.items())

    _flush_log()
    _write_run_state(outcome, session, detail, status, reports)

    if args.open_html and out is not None:
        webbrowser.open(out.resolve().as_uri())
    return status


def mail_preflight() -> tuple[bool, str]:
    try:
        import mailer
        return mailer.credentials_available()
    except Exception as exc:
        return False, f"mailer unavailable ({type(exc).__name__}: {exc})"


# Whole-run watchdog -- two limits, polled every 15 s:
#
#  1. AWAKE time > RUN_WATCHDOG_S. Every network call has its own timeout, but a
#     hung run silently blocks every later launchd slot (launchd never starts a
#     second copy of a running job), so one backstop is worth having.
#  2. The Mac SLEPT for more than SLEEP_ABORT_S during the run. launchd fires
#     missed slots inside dark-wake maintenance windows; on battery with the lid
#     closed those last seconds and caffeinate cannot extend them. 2026-10-02:
#     a run started in a dark wake crawled for 5 h, both Gemini calls died
#     mid-sleep, and it held the job slot all evening. Anything fetched across
#     a sleep is suspect anyway, so give up and let a run on an awake Mac redo
#     it -- that takes ~3 min.
#
# time.monotonic() does not advance during sleep on macOS; time.time() does.
# Their drift is exactly how long the machine has slept since the run began.
RUN_WATCHDOG_S = 45 * 60
SLEEP_ABORT_S = 5 * 60


def _arm_watchdog() -> None:
    import os
    import threading

    mono0, wall0 = time.monotonic(), time.time()

    def _die(outcome: str, msg: str, detail: str, code: int) -> None:
        log(msg)
        _flush_log()
        _write_run_state(outcome, None, detail, code)
        os._exit(code)          # a hung C-level socket read cannot be interrupted

    def _watch() -> None:
        while True:
            time.sleep(15)
            awake = time.monotonic() - mono0
            slept = (time.time() - wall0) - awake
            if slept > SLEEP_ABORT_S:
                _die("skipped",
                     f"Mac slept {slept / 60:.0f} min during this run -- abandoning it; "
                     f"the next scheduled run on an awake Mac will send.",
                     f"slept {slept:.0f}s mid-run", 0)
            if awake > RUN_WATCHDOG_S:
                _die("error",
                     f"ERROR: watchdog -- run exceeded {RUN_WATCHDOG_S // 60} min of awake "
                     f"time; killing it so the next scheduled run can retry.",
                     f"watchdog: exceeded {RUN_WATCHDOG_S}s", 3)

    threading.Thread(target=_watch, daemon=True, name="watchdog").start()


if __name__ == "__main__":
    _arm_watchdog()
    # An exception out of main() otherwise leaves no trace anywhere: _flush_log()
    # never runs, so daily_close.log still shows the *previous* run and the
    # failure is invisible to anything watching.
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except BaseException as _exc:
        log(f"ERROR: unhandled {type(_exc).__name__}: {_exc}")
        _flush_log()
        _write_run_state("error", None, f"unhandled {type(_exc).__name__}: {_exc}", 1)
        raise
