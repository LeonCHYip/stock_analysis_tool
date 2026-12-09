"""
app.py — Streamlit UI for Stock Analysis Tool (v3)

Run: streamlit run app.py
"""

from __future__ import annotations
import copy
import uuid
import faulthandler
import json
import logging
import os
import resource
import subprocess
import sys
import threading
import concurrent.futures
import time
import traceback
from datetime import datetime, date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

# Catch native crashes (SIGSEGV, SIGBUS, SIGABRT from numpy/DuckDB/etc.)
# and print a full Python traceback to stderr even without a Python exception.
faulthandler.enable(all_threads=True)

# ─────────────────────────────────────────────────────────────────────────────
# Scan logger — writes to scan_debug.log in the project root so logs persist
# across browser reconnects and can be inspected after a crash or disconnect.
# ─────────────────────────────────────────────────────────────────────────────
_LOG_PATH = Path(__file__).parent / "scan_debug.log"
# Via scan_state so the check-and-add is locked: two sessions starting at once
# used to attach two handlers and double every line (see STARTUP_LOCK).
import scan_state as _scan_state_boot
_scan_logger = _scan_state_boot.ensure_scan_log_handler(_LOG_PATH)


try:
    import psutil
    _PSUTIL_PROC = psutil.Process()
except Exception:
    _PSUTIL_PROC = None


def _rss_mb() -> float:
    """Current RSS in MB (psutil). Falls back to peak RSS if psutil missing."""
    if _PSUTIL_PROC is not None:
        return _PSUTIL_PROC.memory_info().rss / 1024 / 1024
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 / 1024


def _peak_mb() -> float:
    """Peak RSS in MB (macOS: ru_maxrss is bytes). Never decreases."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 / 1024


def _nthreads() -> int:
    """OS-level thread count (includes native threads psutil sees but Python doesn't)."""
    if _PSUTIL_PROC is not None:
        return _PSUTIL_PROC.num_threads()
    return threading.active_count()


def _res_str() -> str:
    """One-line resource snapshot for log lines."""
    return (f"rss={_rss_mb():.0f}MB peak={_peak_mb():.0f}MB "
            f"threads={_nthreads()} pythreads={threading.active_count()}")


def _slog(msg: str) -> None:
    """Write to scan_debug.log and stdout, flushing immediately so an abrupt
    kill cannot leave the final lines buffered."""
    print(msg, flush=True)
    _scan_logger.info(msg)


# Unique ID for THIS script execution. Streamlit re-executes app.py in a fresh
# module namespace on every rerun (widget change, reconnect, hot-reload), so a
# new exec_id with the SAME pid = rerun inside the same process; a new pid =
# full process restart. PID alone cannot distinguish these.
_SCRIPT_EXEC_ID = f"{os.getpid()}-{time.time_ns()}"
_slog(f"[startup] SCRIPT EXEC  exec_id={_SCRIPT_EXEC_ID}  {_res_str()}")


# ─────────────────────────────────────────────────────────────────────────────
# User preferences (persisted to JSON)
# ─────────────────────────────────────────────────────────────────────────────

_PREFS_PATH = Path(__file__).parent / "user_prefs.json"


def _load_prefs() -> dict:
    if _PREFS_PATH.exists():
        try:
            return json.loads(_PREFS_PATH.read_text())
        except Exception:
            pass
    return {}


def _save_prefs(prefs: dict) -> None:
    _PREFS_PATH.write_text(json.dumps(prefs, indent=2))


# ─────────────────────────────────────────────────────────────────────────────
# Daily newsletter control (daily_email/)
# ─────────────────────────────────────────────────────────────────────────────
def _export_scan_cache(why: str) -> int:
    """Write daily_email/reports/scan_cache.json for the Daily Scan email.

    Returns the number of tickers exported (0 on any failure). Never raises --
    a failed export must not take down a scan or a sidebar click; the email has
    its own gate and simply refuses to send on stale or thin data.
    """
    try:
        nc = _newsletter_ctl()
        con = storage._conn()
        try:
            meta = nc.refresh_scan_cache(con, n_universe=len(load_ticker_list()))
        finally:
            del con                      # release the locked cursor promptly
        n = int(meta.get("n_scanned_session") or 0)
        _slog(f"[scan-export] {why}: {n} ticker(s) for session {meta.get('session')}")
        return n
    except Exception as e:
        _slog(f"[scan-export] {why}: failed: {e}")
        return 0


def _export_etf_cache(why: str) -> int:
    """Write daily_email/reports/etf_cache.json for the Daily Scan email's ETF
    lists. Same arrangement and the same never-raise contract as
    _export_scan_cache: the newsletter process cannot open DuckDB while this
    app holds it, so the app exports on its behalf. Returns rows exported."""
    try:
        nc = _newsletter_ctl()
        con = storage._conn()
        try:
            meta = nc.refresh_etf_cache(con)
        finally:
            del con                      # release the locked cursor promptly
        n = int(meta.get("n_etfs") or 0)
        _slog(f"[etf-export] {why}: {n} ETF(s), close {meta.get('close_date')}")
        return n
    except Exception as e:
        _slog(f"[etf-export] {why}: failed: {e}")
        return 0


def _newsletter_ctl():
    """Import daily_email/newsletter_control.py lazily.

    daily_email/ is deliberately NOT a package: daily_close.py does a top-level
    `import news_fetcher`, which only resolves with that directory itself on
    sys.path. So put it on the path the same way daily_close.py does, rather
    than adding an __init__.py that would break the scheduled job.
    """
    d = str(Path(__file__).parent / "daily_email")
    if d not in sys.path:
        sys.path.append(d)
    import newsletter_control
    return newsletter_control

import pandas as pd
import streamlit as st

from data_fetcher  import fetch_technical, fetch_technical_bulk
from technical_fetcher import (
    fetch_and_store_bulk as fetch_technical_bulk_v2,
    refetch_unfinalized as _tf_refetch_unfinalized,
    refetch_stale_tickers as _tf_refetch_stale,
    compute_indicators_history as _tf_compute_ind_history,
)
import fundamental_fetcher
from fundamental_fetcher import fetch_fundamental
from peers_fetcher import get_peer_valuations, clear_peer_cache
import vpn_switcher
from yf_session import get_fund_pool, close_thread_curl
from indicators    import evaluate_all
from scoring       import (compute_score, compute_tech_score, compute_fund_score,
                           compute_trend_score)
import storage
import fx_rates
import fx_display
import ticker_fetcher
import trigger_engine
from trigger_engine import (
    TRIG_FIELD_OPTIONS, TRIG_FIELD_DISPLAY, TRIG_OP_OPTIONS,
    get_trigger_date_field_values,
)
from column_catalog import render_column_reference_tab
from swing_analysis import analyze_swings, fetch_and_cache_swing_history, get_latest_quote_price
import backtester as bt
import ta
from storage import (
    init_db, save_results, update_field, save_comment_for_ticker, save_status_for_ticker,
    save_source_for_ticker, save_user_field_for_ticker,
    get_all_run_datetimes, get_latest_run_datetime,
    get_summary_for_run, get_detail_for_run, get_all_summaries,
    get_detail_filtered, get_all_tickers,
    get_datetimes_for_ticker, get_tickers_for_datetime,
    get_cached_peer_valuations, save_peer_valuations,
    get_all_fundamentals_for_run, get_tech_for_tickers,
    get_latest_earnings_for_tickers,
    MAIN_IND_COLS, ALL_SUB_COLS, SUB_COLS,
)


# ── Cached data loaders ────────────────────────────────────────────────────────
# Streamlit re-executes app.py on EVERY interaction (sort, filter, any widget),
# so the per-tab data load ran ~5s of DB queries every time even though the
# underlying data only changes on a scan or an edit. These @st.cache_data
# wrappers key on `ver` (a data-version token = latest run_dt + an edit counter,
# see scan_state.DATA_VERSION) so an interaction that doesn't change the data
# hits the cache instead of the DB. `ver` must NOT be underscore-prefixed --
# Streamlit excludes _-prefixed args from the cache key. Ticker lists are passed
# as sorted tuples so a set with a different iteration order still keys the same.
def _tset(tickers) -> tuple:
    return tuple(sorted(set(tickers))) if tickers else ()

@st.cache_data(show_spinner=False, max_entries=8)
def _cx_summaries(ver, tickers: tuple, datetimes: tuple, latest_only: bool) -> list[dict]:
    return get_all_summaries(
        tickers=list(tickers) if tickers else None,
        datetimes=list(datetimes) if datetimes else None,
        latest_only=latest_only,
    )

@st.cache_data(show_spinner=False, max_entries=8)
def _cx_fundamentals(ver, tickers: tuple) -> dict:
    return get_all_fundamentals_for_run(list(tickers))

@st.cache_data(show_spinner=False, max_entries=8)
def _cx_tech(ver, tickers: tuple) -> dict:
    return get_tech_for_tickers(list(tickers))

@st.cache_data(show_spinner=False, max_entries=8)
def _cx_returns(ver, tickers: tuple) -> dict:
    return storage.compute_returns_for_tickers(list(tickers))

@st.cache_data(show_spinner=False, max_entries=8)
def _cx_custom_returns(ver, tickers: tuple, start: str, end: str) -> dict:
    return storage.get_custom_period_returns(list(tickers), start, end)

@st.cache_data(show_spinner=False, max_entries=8)
def _cx_earnings(ver, tickers: tuple) -> dict:
    return get_latest_earnings_for_tickers(list(tickers))

def _bump_data_version() -> None:
    """Invalidate the cached loaders after a user-facing write (edit/scan)."""
    _scan_state.DATA_VERSION += 1

# ─────────────────────────────────────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────────────────────────────────────

CST = ZoneInfo("America/Chicago")

EMOJI = {"PASS": "✅", "PARTIAL": "⭕", "FAIL": "❌", "NA": "⚪️"}
EMOJI_TO_DB = {v: k for k, v in EMOJI.items()}
EMOJI_OPTIONS = ["✅", "⭕", "❌", "⚪️"]
STATUS_OPTIONS = ["", "必買", "買", "等", "研究", "賭", "X"]
SOURCE_OPTIONS = ["", "高分", "BO", "暴升", "財報升", "streak", "小紅書", "Twitter", "Reddit", "朋友", "其他"]

TICKERS_FILE = Path(__file__).parent / "tickers.txt"
ETF_FILE = Path(__file__).parent / "etfs.txt"

# ── Value table column groups ──────────────────────────────────────────────────
# IMPORTANT: Keep column_catalog.py in sync — update it whenever you add,
# rename, or remove columns here or in _build_value_record().
VALUE_COL_GROUPS: dict[str, list[str]] = {
    "User": ["Source", "Status"],
    # Curated "high-potential / stage-2 momentum" screen: the columns the 8-trait
    # screen filters on, grouped for convenience (several also appear in their
    # native groups). New columns (Med Vol Ratio, MA50>MA100/MA100>MA150, 26W-low
    # multiple, 20D Px%, Max RSI 60/90) computed in technical_fetcher.
    "Momentum Screen": [
        "Earns 1D Px%", "Earns 1D Vol%", "Last Earnings Date",
        "Med Vol Ratio 60D%", "Med Vol Ratio 90D%",
        "MA50>MA100", "MA100>MA150",
        "x Above 26W Low", "26W Low Close",
        "20D Px%", "From SMA200%", "From 20D High%",
        "Max RSI 60D", "Max RSI 90D",
        "SMA100", "From SMA100%",
    ],
    # ── Indicator-derived groups (from analysis detail JSON) ──────────────────
    "Price & Volume — Daily (T1)": [
        "3M Avg Px%", "3M Avg Vol%", "12M Avg Px%", "12M Avg Vol%",
    ],
    "Price & Volume — Weekly (T2)": [
        "3M Wkly Avg Px%", "3M Wkly Avg Vol%", "12M Wkly Avg Px%", "12M Wkly Avg Vol%",
    ],
    # ── price_history-derived groups ──────────────────────────────────────────
    "Spot Returns": [
        "5D Px%", "5D Vol%",
        "1M Px%", "1M Vol%",
        "3M Px%", "3M Vol%",
        "6M Px%", "6M Vol%",
        "12M Px%", "12M Vol%",
        "2Y Px%", "2Y Vol%",
        "3Y Px%", "3Y Vol%",
    ],
    "Rolling Returns (Daily)": [
        "1M Avg Px%", "1M Avg Vol%",
        "6M Avg Px%", "6M Avg Vol%",
        "2Y Avg Px%", "2Y Avg Vol%",
        "3Y Avg Px%", "3Y Avg Vol%",
    ],
    "Rolling Returns (Weekly)": [
        "1M Wkly Avg Px%", "1M Wkly Avg Vol%",
        "6M Wkly Avg Px%", "6M Wkly Avg Vol%",
        "2Y Wkly Avg Px%", "2Y Wkly Avg Vol%",
        "3Y Wkly Avg Px%", "3Y Wkly Avg Vol%",
    ],
    "Custom Period Returns": [
        "Cust Px%", "Cust Vol%", "Cust Avg Px%", "Cust Avg Vol%",
    ],
    "Trigger Returns": [
        "Trig Px%", "Trig Vol%", "Trig Avg Px%", "Trig Avg Vol%",
        "Trig Start Date", "Trig End Date",
    ],
    "MA Checks (T3)": [
        "MA10>20", "MA20>50", "MA50>150", "MA150>200",
    ],
    "MA Values (T3)": [
        "MA10", "MA20", "MA50", "MA150", "MA200",
    ],
    "Big Moves 90d (T4)": [
        "# Up≥5%", "# Dn≥5%", "# Up≥10%", "# Dn≥10%",
    ],
    "Quarterly (F1/F3)": [
        "Q Rev", "Q EPS", "Q End Date", "Q Rev YoY%", "Q EPS YoY%",
    ],
    "Annual (F2/F4)": [
        "A Rev", "A EPS", "A End Date", "A Rev YoY%", "A EPS YoY%",
    ],
    "Valuation (F5/F6)": [
        "Fwd PE", "Fwd PE vs Med%", "P/B", "P/B vs Med%",
    ],
    "Fundamentals": [
        "Mkt Cap ($B)", "Sector", "Industry", "Company Name", "Company Description",
        "Financial Currency",
    ],
    "Earnings Detail": [
        "Next Earnings Date", "Next Earnings Time",
        "Last Earnings Date", "Last Earnings Time", "Earns 1D Px%",
        "EPS Est", "EPS Act", "EPS Sur",
        "EPS GAAP Est", "EPS GAAP Act", "EPS GAAP Sur",
        "Rev Est ($M)", "Rev Act ($M)", "Rev Sur",
    ],
    "Earnings Extended": [
        "Earns 1D Px%", "Earns 1D Vol%", "Earns 5D Px%", "Earns 5D Vol%",
        "Earns 5D Roll Px%", "Earns 5D Roll Vol%",
        "Post-Earns Px%", "Post-Earns Vol%", "Post-Earns Avg Px%", "Post-Earns Avg Vol%",
    ],
    "Score": ["T Score", "F Score", "Score"],
    "Extended Valuation": [
        "Beta", "Trailing PE", "Trailing EPS", "Forward EPS", "PEG Ratio",
        "Div Yield%", "Div Rate", "Payout Ratio%",
        "Enterprise Value ($B)", "EV/EBITDA", "EV/Revenue",
        "Revenue/Share", "Cash/Share", "Book Value/Share",
        "Insiders%", "Institutions%",
        "Total Cash ($B)", "Total Debt ($B)", "FCF Spot ($B)",
    ],
    "Avg $Vol / Mkt Cap": [
        "Avg $Vol 20D / Mkt Cap%", "Avg $Vol 50D / Mkt Cap%",
    ],
    "Income Statement": [
        "Q Revenue ($B)", "A Revenue ($B)", "Q Revenue YoY%", "A Revenue YoY%",
        "Q EPS ($)", "A EPS ($)", "Q EPS YoY%", "A EPS YoY%",
        "Q Gross Profit ($B)", "A Gross Profit ($B)", "Q Gross Profit YoY%", "A Gross Profit YoY%",
        "Q Op Income ($B)", "A Op Income ($B)", "Q Op Income YoY%", "A Op Income YoY%",
        "Q Net Income ($B)", "A Net Income ($B)", "Q Net Income YoY%", "A Net Income YoY%",
        "Q EBITDA ($B)", "A EBITDA ($B)", "Q EBITDA YoY%", "A EBITDA YoY%",
        "Q R&D ($B)", "A R&D ($B)", "Q R&D YoY%", "A R&D YoY%",
    ],
    "Cash Flow": [
        "Q OCF ($B)", "A OCF ($B)", "Q OCF YoY%", "A OCF YoY%",
        "Q FCF ($B)", "A FCF ($B)", "Q FCF YoY%", "A FCF YoY%",
        "Q CapEx ($B)", "A CapEx ($B)", "Q CapEx YoY%", "A CapEx YoY%",
    ],
    "Balance Sheet": [
        "Q Total Debt ($B)", "A Total Debt ($B)", "Q Total Debt YoY%", "A Total Debt YoY%",
        "Q Net Debt ($B)", "A Net Debt ($B)", "Q Net Debt YoY%", "A Net Debt YoY%",
        "Q Cash ($B)", "A Cash ($B)", "Q Cash YoY%", "A Cash YoY%",
        "Q Working Cap ($B)", "A Working Cap ($B)", "Q Working Cap YoY%", "A Working Cap YoY%",
        "Q Total Assets ($B)", "A Total Assets ($B)", "Q Total Assets YoY%", "A Total Assets YoY%",
    ],
    "Short Interest": [
        "Short % Float (Y)", "Short % Float (Calc)",
        "Short % Out (Y)", "Short % Out (Calc)", "Short % Impl Out",
        "Days to Cover", "Shares Short (M)", "Shares Short PM (M)", "Float Shares (M)",
        "Shares Out (M)", "Short MoM Chg%", "Short Interest Date", "Avg Vol (M)",
    ],
    "Insider Activity (6M)": [
        "Ins Buy #", "Ins Sell #", "Ins Buy Shares (M)",
        "Ins Sell Shares (M)", "Ins Net Shares (M)",
        "Ins Buy %", "Ins Sell %", "Ins Net %",
    ],
    "Margins & Ratios": [
        "Gross Margin%", "EBITDA Margin%", "Op Margin%", "Net Margin%",
        "Current Ratio", "Quick Ratio", "D/E Ratio", "ROE%", "ROA%",
    ],
    "Analyst Targets": [
        "Target Median", "Target High", "Target Low", "Target Mean",
        "Price vs Target%", "Rec Score", "Rec Key", "Analyst Count",
    ],
    # ── tech_indicators groups ─────────────────────────────────────────────────
    "Price & 52W": [
        "Last Close Date", "Close", "Change %", "1D Vol%",
        "52W High", "52W Low", "From 52W High%", "From 52W Low%", "52W Pos%",
    ],
    "High/Low Now (Intraday)": [
        "5D High Now", "22D High Now", "3M High Now", "52W High Now", "3Y High Now",
        "5D Low Now",  "22D Low Now",  "52W Low Now",
        "Days Since 5D High", "Days Since 22D High", "Days Since 3M High",
        "Days Since 52W High", "Days Since 3Y High",
        "Days Since 52W Low",
        "Prior 5D High Days", "Prior 22D High Days", "Prior 3M High Days",
        "Prior 52W High Days", "Prior 3Y High Days",
    ],
    "High/Low Levels (Close-Based)": [
        "From 5D High Close%", "From 22D High Close%", "From 3M High Close%",
        "From 52W High Close%", "From 3Y High Close%",
        "52W High Close", "52W Low Close", "From 52W Low Close%",
        "3Y High Close",  "3Y Low Close",  "From 3Y Low Close%",
    ],
    "Up Streak": [
        "Up Streak Days",
        "Up Streak Px%", "Up Streak Vol%",
        "Up Streak Avg Px%", "Up Streak Avg Vol%",
    ],
    "Price vs MA (%)": [
        "From SMA10%", "From SMA20%", "From SMA50%", "From SMA150%", "From SMA200%",
        "From EMA9%", "From EMA21%", "From EMA50%", "From EMA200%",
    ],
    "MA Slopes": [
        "SMA10 Slope 10D", "SMA20 Slope 10D", "SMA50 Slope 20D",
        "SMA150 Slope 20D", "SMA200 Slope 20D",
    ],
    "EMA & Slope": [
        "EMA9", "EMA21", "EMA50", "EMA200",
    ],
    "Momentum": [
        "RSI14", "MACD Line", "MACD Signal", "MACD Hist", "Stoch K", "Stoch D",
    ],
    "Bollinger Bands": [
        "BB Upper", "BB Middle", "BB Lower", "BB %B",
    ],
    "Volatility": [
        "ATR14", "ATR%", "ADX14", "+DI", "-DI", "Real Vol 20D%", "Real Vol 60D%",
    ],
    "Drawdown": [
        "Max DD 63D%", "Max DD 252D%",
    ],
    "Volume": [
        "OBV", "CMF20", "AD Line",
        "Avg $Vol 20D", "Avg $Vol 50D", "Med Vol 50D",
        "Rel Vol 20D", "Rel Vol 50D", "Up/Dn Vol Ratio 20D",
    ],
    "Donchian": [
        "Don High 20", "Don Low 20", "Don High 55", "Don Low 55",
        "Don High 252", "Don Low 252",
        "From 20D High%", "From 55D High%", "From 252D High%",
        "Breakout 55D", "Breakout 3M",
    ],
    "Swing Points": [
        "Swing High", "Swing High Date", "From Swing High%",
        "Swing Low", "Swing Low Date", "From Swing Low%",
    ],
    "Rolling Stats 3M": [
        "Up Days 3M", "Down Days 3M", "UD Ratio 3M", "Max Win Str 3M", "Win Str 5% 3M",
    ],
    "Rolling Stats 1Y": [
        "Up Days 1Y", "Down Days 1Y", "UD Ratio 1Y", "Max Win Str 1Y", "Win Str 5% 1Y",
    ],
    "Gap Stats": [
        "Gap Rate 60D%", "Max Gap 60D%",
    ],
    "Big Moves 90D": [
        "# Big Up 90D", "# Big Down 90D",
    ],
    "Volume (Raw)": [
        "Volume",
    ],
    "SMA Values": [
        "SMA10", "SMA20", "SMA50", "SMA150", "SMA200",
    ],
    "MA Alignment (Raw)": [
        "MA10>MA20", "MA20>MA50", "MA50>MA150", "MA150>MA200",
    ],
    "MA Slope Alignment": [
        "Slope10>Slope20", "Slope20>Slope50", "Slope50>Slope150", "Slope150>Slope200",
    ],
    "Tech Metadata": [
        "Finalized",
    ],
}

# tech_indicators column name → display column name
TECH_COL_MAP: dict[str, str] = {
    "close":               "Close",
    "high_52w":            "52W High",
    "low_52w":             "52W Low",
    "pct_from_52w_high":   "From 52W High%",
    "pct_from_52w_low":    "From 52W Low%",
    "pos_52w_pct":         "52W Pos%",
    "ema9":                "EMA9",
    "ema21":               "EMA21",
    "ema50_e":             "EMA50",
    "ema200":              "EMA200",
    "sma50_slope_20d":     "SMA50 Slope 20D",
    "pct_from_sma200":     "From SMA200%",
    "rsi14":               "RSI14",
    "macd_line":           "MACD Line",
    "macd_signal":         "MACD Signal",
    "macd_hist":           "MACD Hist",
    "stoch_k":             "Stoch K",
    "stoch_d":             "Stoch D",
    "bb_upper":            "BB Upper",
    "bb_middle":           "BB Middle",
    "bb_lower":            "BB Lower",
    "bb_pct_b":            "BB %B",
    "atr14":               "ATR14",
    "atr_pct":             "ATR%",
    "adx14":               "ADX14",
    "plus_di":             "+DI",
    "minus_di":            "-DI",
    "realized_vol_20d":    "Real Vol 20D%",
    "realized_vol_60d":    "Real Vol 60D%",
    "max_drawdown_63d":    "Max DD 63D%",
    "max_drawdown_252d":   "Max DD 252D%",
    "obv":                 "OBV",
    "cmf20":               "CMF20",
    "ad_line":             "AD Line",
    "avg_dollar_vol_20d":  "Avg $Vol 20D",
    "avg_dollar_vol_50d":  "Avg $Vol 50D",
    "median_volume_50d":   "Med Vol 50D",
    "donchian_high_20":    "Don High 20",
    "donchian_low_20":     "Don Low 20",
    "donchian_high_55":    "Don High 55",
    "donchian_low_55":     "Don Low 55",
    "donchian_high_252":   "Don High 252",
    "donchian_low_252":    "Don Low 252",
    "pct_from_20d_high":   "From 20D High%",
    "pct_from_55d_high":   "From 55D High%",
    "pct_from_252d_high":  "From 252D High%",
    "breakout_55d_high":   "Breakout 55D",
    "breakout_3m_high":    "Breakout 3M",
    "up_days_3m":          "Up Days 3M",
    "down_days_3m":        "Down Days 3M",
    "up_down_ratio_3m":    "UD Ratio 3M",
    "max_win_streak_3m":   "Max Win Str 3M",
    "win_streaks_5p_3m":   "Win Str 5% 3M",
    "up_days_1y":          "Up Days 1Y",
    "down_days_1y":        "Down Days 1Y",
    "up_down_ratio_1y":    "UD Ratio 1Y",
    "max_win_streak_1y":   "Max Win Str 1Y",
    "win_streaks_5p_1y":   "Win Str 5% 1Y",
    "gap_rate_60d":        "Gap Rate 60D%",
    "max_gap_60d":         "Max Gap 60D%",
    "volume":              "Volume",
    "sma10":               "SMA10",
    "sma20":               "SMA20",
    "sma50":               "SMA50",
    "sma150":              "SMA150",
    "sma200":              "SMA200",
    "ma10_gt_ma20":        "MA10>MA20",
    "ma20_gt_ma50":        "MA20>MA50",
    "ma50_gt_ma150":       "MA50>MA150",
    "ma150_gt_ma200":      "MA150>MA200",
    "slope10_gt_slope20":   "Slope10>Slope20",
    "slope20_gt_slope50":   "Slope20>Slope50",
    "slope50_gt_slope150":  "Slope50>Slope150",
    "slope150_gt_slope200": "Slope150>Slope200",
    "as_of_date":          "Last Close Date",
    "is_finalized":        "Finalized",
    "daily_pct_change":    "Change %",
    "daily_vol_pct":       "1D Vol%",
    "pct_from_sma10":      "From SMA10%",
    "pct_from_sma20":      "From SMA20%",
    "pct_from_sma50":      "From SMA50%",
    "pct_from_sma150":     "From SMA150%",
    "pct_from_ema9":       "From EMA9%",
    "pct_from_ema21":      "From EMA21%",
    "pct_from_ema50":      "From EMA50%",
    "pct_from_ema200":     "From EMA200%",
    "sma10_slope_10d":     "SMA10 Slope 10D",
    "sma20_slope_10d":     "SMA20 Slope 10D",
    "sma150_slope_20d":    "SMA150 Slope 20D",
    "sma200_slope_20d":    "SMA200 Slope 20D",
    "rel_vol_20d":         "Rel Vol 20D",
    "rel_vol_50d":         "Rel Vol 50D",
    "up_down_vol_ratio_20d": "Up/Dn Vol Ratio 20D",
    "swing_high":          "Swing High",
    "swing_high_date":     "Swing High Date",
    "swing_low":           "Swing Low",
    "swing_low_date":      "Swing Low Date",
    "pct_from_swing_high": "From Swing High%",
    "pct_from_swing_low":  "From Swing Low%",
    # Close-based 52W & historical
    "high_close_52w":          "52W High Close",
    "low_close_52w":           "52W Low Close",
    "pct_from_high_close_52w": "From 52W High Close%",
    "pct_from_low_close_52w":  "From 52W Low Close%",
    "high_close_3y":           "3Y High Close",
    "low_close_3y":            "3Y Low Close",
    "pct_from_high_close_3y":  "From 3Y High Close%",
    "pct_from_low_close_3y":   "From 3Y Low Close%",
    "days_since_52w_high":     "Days Since 52W High",
    "days_since_52w_low":      "Days Since 52W Low",
    "made_high_5d":            "5D High Now",
    "made_high_22d":           "22D High Now",
    "made_high_252d":          "52W High Now",
    "made_high_3m":            "3M High Now",
    "made_high_3y":            "3Y High Now",
    "made_low_5d":             "5D Low Now",
    "made_low_22d":            "22D Low Now",
    "made_low_252d":           "52W Low Now",
    "days_since_5d_high":      "Days Since 5D High",
    "days_since_22d_high":     "Days Since 22D High",
    "days_since_3m_high":      "Days Since 3M High",
    "days_since_3y_high":      "Days Since 3Y High",
    "days_since_prior_high_5d":   "Prior 5D High Days",
    "days_since_prior_high_22d":  "Prior 22D High Days",
    "days_since_prior_high_63d":  "Prior 3M High Days",
    "days_since_prior_high_252d": "Prior 52W High Days",
    "days_since_prior_high_3y":   "Prior 3Y High Days",
    "pct_from_high_close_5d":  "From 5D High Close%",
    "pct_from_high_close_22d": "From 22D High Close%",
    "pct_from_high_close_3m":  "From 3M High Close%",
    "up_streak_days":          "Up Streak Days",
    "up_streak_px_pct":        "Up Streak Px%",
    "up_streak_vol_pct":       "Up Streak Vol%",
    "up_streak_avg_px_pct":    "Up Streak Avg Px%",
    "up_streak_avg_vol_pct":   "Up Streak Avg Vol%",
}
# Reverse map: display name → tech_indicators field
TECH_DISPLAY_COL_MAP: dict[str, str] = {v: k for k, v in TECH_COL_MAP.items()}

# Columns from tech_indicators that are boolean (rendered as ✅/❌)
TECH_BOOL_COLS = {
    "Breakout 55D", "Breakout 3M",
    "MA10>MA20", "MA20>MA50", "MA50>MA100", "MA100>MA150", "MA50>MA150", "MA150>MA200",
    "Slope10>Slope20", "Slope20>Slope50", "Slope50>Slope150", "Slope150>Slope200",
    "5D High Now", "22D High Now", "52W High Now", "3M High Now", "3Y High Now",
    "5D Low Now",  "22D Low Now",  "52W Low Now",
    "Finalized",
}

# Default groups shown on load (indicator-derived groups only)
DEFAULT_VALUE_GROUPS = [
    "Price & Volume — Daily (T1)", "Price & Volume — Weekly (T2)",
    "MA Checks (T3)", "MA Values (T3)", "Big Moves 90d (T4)",
    "Quarterly (F1/F3)", "Annual (F2/F4)", "Valuation (F5/F6)", "Fundamentals",
]

ALL_VALUE_COLS = list(dict.fromkeys(c for cols in VALUE_COL_GROUPS.values() for c in cols))

# ── Column filter classification ───────────────────────────────────────────────
_USER_NOTE_COLS = {
    "Company Summary", "Revenue Composition",
    "technical +ve", "fundamental +ve", "technical -ve", "fundamental -ve",
}

_COL_FILTER_SKIP = {
    "Ticker", "Company Description",
} | _USER_NOTE_COLS
_COL_FILTER_EMOJI = TECH_BOOL_COLS | {
    "MA10>20", "MA20>50", "MA50>150", "MA150>200",  # legacy column name variants
}
_COL_FILTER_TEXT_CAT: dict[str, list[str]] = {
    "Last Earnings Time":  ["BMO", "AMC"],
    "Next Earnings Time":  ["BMO", "AMC"],
    "Status":              ["", "必買", "買", "等", "研究", "賭", "X"],
    "Source":              ["", "高分", "BO", "暴升", "財報升", "streak", "小紅書", "Twitter", "Reddit", "朋友", "其他"],
    "Rec Key":             ["strongBuy", "buy", "hold", "underperform", "sell", "strongSell"],
    "Sector": [
        "Technology", "Healthcare", "Industrials", "Consumer Cyclical",
        "Basic Materials", "Consumer Defensive", "Financial Services",
        "Communication Services", "Energy", "Real Estate", "Utilities",
    ],
}
# Free-text contains-match columns (case-insensitive substring)
_COL_FILTER_TEXT_SEARCH: set[str] = {"Industry", "Company Name", "Financial Currency"}
_COL_FILTER_DATES = {"Q End Date", "A End Date", "Last Close Date", "Last Earnings Date", "Short Interest Date", "Next Earnings Date", "Swing High Date", "Swing Low Date"}
_COL_FILTER_OPS   = [">=", "<=", ">", "<", "="]
# All user-filterable value columns (ordered, deduplicated)
_FILTERABLE_COLS  = [c for c in ALL_VALUE_COLS if c not in _COL_FILTER_SKIP]
# Numeric-only filterable columns -- the pickable "second column" for
# column-vs-column numeric comparisons (excludes emoji/bool, categorical,
# free-text, and date columns).
_NUMERIC_FILTER_COLS = [
    c for c in _FILTERABLE_COLS
    if c not in _COL_FILTER_EMOJI and c not in _COL_FILTER_TEXT_CAT
    and c not in _COL_FILTER_TEXT_SEARCH and c not in _COL_FILTER_DATES
]

# ── ETF screener columns ───────────────────────────────────────────────────────
# ETFs reuse the generic column-value filter + evaluator; only their column set
# differs. Each spec entry: (display_name, source_field, source, kind) where
# source is 't' (tech_indicators row), 'p' (etf_profile row) or None (special),
# and kind drives display scaling: num/price/pct(raw %)/pct100(fraction→%)/
# scaleB(→$B)/bool/text.
_ETF_COL_SPEC: list[tuple[str, str | None, str | None, str]] = [
    # Overview
    ("Ticker",        None,               None, "text"),
    ("Trend Score",   "trend_score",      "t",  "num"),
    ("Close",         "close",            "t",  "price"),
    ("Change %",      "daily_pct_change", "t",  "pct"),
    ("Category",      "category",         "p",  "text"),
    ("AUM ($B)",      "aum",              "p",  "scaleB"),
    ("As Of",         "as_of_date",       "t",  "text"),
    # Performance
    ("1D %",          "ret_1d",           "t",  "pct"),
    ("5D %",          "ret_5d",           "t",  "pct"),
    ("10D %",         "ret_10d",          "t",  "pct"),
    ("20D %",         "ret_20d",          "t",  "pct"),
    ("60D %",         "ret_60d",          "t",  "pct"),
    ("126D %",        "ret_126d",         "t",  "pct"),
    ("252D %",        "ret_252d",         "t",  "pct"),
    # Trend
    ("From SMA20 %",  "pct_from_sma20",   "t",  "pct"),
    ("From SMA50 %",  "pct_from_sma50",   "t",  "pct"),
    ("From SMA100 %", "pct_from_sma100",  "t",  "pct"),
    ("From SMA200 %", "pct_from_sma200",  "t",  "pct"),
    ("From 52W High %","pct_from_52w_high","t", "pct"),
    ("From 52W Low %", "pct_from_52w_low", "t", "pct"),
    ("MA20>50",       "ma20_gt_ma50",     "t",  "bool"),
    ("MA50>150",      "ma50_gt_ma150",    "t",  "bool"),
    ("MA150>200",     "ma150_gt_ma200",   "t",  "bool"),
    # Momentum / relative strength
    ("RS SPY 20D",    "rs_spy_20d",       "t",  "num"),
    ("RS SPY 60D",    "rs_spy_60d",       "t",  "num"),
    ("RS SPY 126D",   "rs_spy_126d",      "t",  "num"),
    ("Beta SPY 60D",  "beta_spy_60d",     "t",  "num"),
    ("Corr SPY 60D",  "corr_spy_60d",     "t",  "num"),
    ("RSI 14",        "rsi14",            "t",  "num"),
    ("RSI Δ5D",       "rsi_change_5d",    "t",  "num"),
    ("MACD Hist",     "macd_hist",        "t",  "num"),
    # Volatility / risk
    ("ATR %",         "atr_pct",          "t",  "pct"),
    ("Real Vol 20D %","realized_vol_20d", "t",  "pct"),
    ("Real Vol 60D %","realized_vol_60d", "t",  "pct"),
    ("Vol Ratio",     "vol_ratio",        "t",  "num"),
    ("BB Width",      "bb_width",         "t",  "num"),
    ("BB Width %ile", "bb_width_percentile","t","pct"),
    ("Max DD 63D %",  "max_drawdown_63d", "t",  "pct"),
    ("Max DD 252D %", "max_drawdown_252d","t",  "pct"),
    # Fund
    # etf_profile stores these already normalised to percent (see etf_fetcher).
    ("Expense %",     "expense_ratio",    "p",  "num"),
    ("Yield %",       "yield_pct",        "p",  "num"),
    ("YTD Ret %",     "ytd_return",       "p",  "num"),
    ("3Y Ret %",      "three_year_return","p",  "num"),
    ("5Y Ret %",      "five_year_return", "p",  "num"),
    ("Beta 3Y",       "beta_3y",          "p",  "num"),
    ("Fund Family",   "fund_family",      "p",  "text"),
    ("NAV",           "nav",              "p",  "price"),
    ("Avg Volume",    "avg_volume",       "p",  "num"),
    # Custom period (src "r" = injected from get_custom_period_returns over the
    # user-chosen date range; needs price_history, stored by etf_fetcher).
    ("Cust Px%",      "Cust Px%",         "r",  "num"),
    ("Cust Vol%",     "Cust Vol%",        "r",  "num"),
    ("Cust Avg Px%",  "Cust Avg Px%",     "r",  "num"),
    ("Cust Avg Vol%", "Cust Avg Vol%",    "r",  "num"),
]
ETF_VALUE_COL_GROUPS: dict[str, list[str]] = {
    "Overview":   ["Ticker", "Trend Score", "Close", "Change %", "Category", "AUM ($B)", "As Of"],
    "Performance":["1D %", "5D %", "10D %", "20D %", "60D %", "126D %", "252D %"],
    "Trend":      ["From SMA20 %", "From SMA50 %", "From SMA100 %", "From SMA200 %",
                   "From 52W High %", "From 52W Low %",
                   "MA20>50", "MA50>150", "MA150>200"],
    "Momentum/RS":["RS SPY 20D", "RS SPY 60D", "RS SPY 126D", "Beta SPY 60D",
                   "Corr SPY 60D", "RSI 14", "RSI Δ5D", "MACD Hist"],
    "Volatility/Risk": ["ATR %", "Real Vol 20D %", "Real Vol 60D %", "Vol Ratio",
                        "BB Width", "BB Width %ile", "Max DD 63D %", "Max DD 252D %"],
    "Fund":       ["Expense %", "Yield %", "YTD Ret %", "3Y Ret %", "5Y Ret %",
                   "Beta 3Y", "Fund Family", "NAV", "Avg Volume"],
    "Custom Period": ["Cust Px%", "Cust Vol%", "Cust Avg Px%", "Cust Avg Vol%"],
}
ETF_ALL_VALUE_COLS = [c for c, *_ in _ETF_COL_SPEC]
_ETF_TEXT_COLS = {"Category", "Fund Family"}
_ETF_BOOL_COLS = {"MA20>50", "MA50>150", "MA150>200"}
# Not user-filterable: Ticker (identity) and As Of (informational date; the
# "Latest close date only" checkbox handles freshness).
_ETF_FILTER_SKIP = {"Ticker", "As Of"}
ETF_FILTERABLE_COLS = [c for c in ETF_ALL_VALUE_COLS if c not in _ETF_FILTER_SKIP]
ETF_NUMERIC_FILTER_COLS = [c for c in ETF_FILTERABLE_COLS
                           if c not in _ETF_TEXT_COLS and c not in _ETF_BOOL_COLS]
# Let the generic spec-builder treat ETF text/bool columns correctly. Adding
# names here is harmless to the stock screen (stocks never carry these columns).
_COL_FILTER_TEXT_SEARCH |= _ETF_TEXT_COLS
_COL_FILTER_EMOJI |= _ETF_BOOL_COLS


def _etf_cond(col: str, op: str, val: float) -> dict:
    """Build one ETF numeric filter condition (vs a fixed value)."""
    return {"col": col, "op": op, "numval": val, "mode": "vs value",
            "col2": None, "factor": 1.0, "offset": 0.0}


# Preset ETF filter groups (seeded into prefs['etf_filter_groups'] on first use).
# Starting points — tune freely in the UI. Each group is a set of AND conditions.
_ETF_PRESET_GROUPS: dict[str, dict] = {
    # Strong, broad uptrend that is also beating the market.
    "ETF Momentum": {"col_filt_conditions": [
        _etf_cond("Trend Score", ">=", 60),
        _etf_cond("60D %", ">=", 5),
        _etf_cond("126D %", ">=", 10),
        _etf_cond("RS SPY 126D", ">=", 1.05),
        _etf_cond("From SMA200 %", ">=", 0),
    ]},
    # Cheap + income-oriented + not overbought (an ETF "value" proxy — ETFs have
    # no PE-vs-peer, so low cost + yield + subdued RSI stand in).
    "ETF Value (low-cost income)": {"col_filt_conditions": [
        _etf_cond("Expense %", "<=", 0.20),
        _etf_cond("Yield %", ">=", 2.0),
        _etf_cond("RSI 14", "<=", 55),
    ]},
    # Room to run back toward the 52w high (upside), limited fresh downside
    # (shallow recent drawdown, still near/above long-term support), trend intact.
    "ETF Good Risk/Reward": {"col_filt_conditions": [
        _etf_cond("From 52W High %", "<=", -12),
        _etf_cond("Max DD 63D %", ">=", -18),
        _etf_cond("From SMA200 %", ">=", -5),
        _etf_cond("Trend Score", ">=", 45),
        _etf_cond("RS SPY 126D", ">=", 0.95),
    ]},
}

# Sub-indicator display labels (for column headers)
SUB_DISPLAY = {
    "T1_sub_3m_price":    "T1.1",
    "T1_sub_3m_vol":      "T1.2",
    "T1_sub_12m_price":   "T1.3",
    "T1_sub_12m_vol":     "T1.4",
    "T2_sub_3m_price":    "T2.1",
    "T2_sub_3m_vol":      "T2.2",
    "T2_sub_12m_price":   "T2.3",
    "T2_sub_12m_vol":     "T2.4",
    "T3_sub_ma10_20":     "T3.1",
    "T3_sub_ma20_50":     "T3.2",
    "T3_sub_ma50_150":    "T3.3",
    "T3_sub_ma150_200":   "T3.4",
    "T4_sub_has_big_up":  "T4.1",
    "T4_sub_no_big_down": "T4.2",
    "F1_sub_q_rev":       "F1.1",
    "F1_sub_q_eps":       "F1.2",
    "F2_sub_a_rev":       "F2.1",
    "F2_sub_a_eps":       "F2.2",
    "F3_sub_q_rev_yoy":   "F3.1",
    "F3_sub_q_eps_yoy":   "F3.2",
    "F4_sub_a_rev_yoy":   "F4.1",
    "F4_sub_a_eps_yoy":   "F4.2",
}

try:
    init_db()
except Exception as _init_err:
    print(f"[storage] init_db warning: {_init_err}")

# ─────────────────────────────────────────────────────────────────────────────
# Process-level startup tasks
#
# Previously guarded by a module-level dict + Lock intended to make each task
# run "exactly once per Python process" -- but that guard didn't actually
# work: the dict literal re-executes on every Streamlit rerun (each rerun
# gets a fresh module namespace), so the "already ran" flags reset every
# time. Confirmed via scan_debug.log: these threads were firing on ~every
# rerun (990+ times), not once per process.
#
# Fix: real persistent loop threads (while True: do_work(); sleep(interval)),
# started once via scan_state.start_thread_once(), a name-check held under
# scan_state.STARTUP_LOCK (process-level, unaffected by module namespace
# resets). The lock matters: a bare enumerate() check raced when two sessions
# loaded at once and started every loop twice (Oct 2026). A guard swap alone isn't enough since these were
# one-shot functions that exit after running; only converting them into
# actual loops stops a fresh one from spawning on the very next rerun.
# ─────────────────────────────────────────────────────────────────────────────
_STARTUP_TASK_POLL_SECS = 3600  # 1 hour -- shared re-check interval

# Cross-rerun shared state (running-scan registry + stale-banner counts)
# lives in scan_state.py -- a module defined THERE precisely because
# imported modules survive Streamlit's per-rerun namespace recreation,
# while anything defined here resets on every rerun. See scan_state.py's
# docstring for the full history (progress bar invisible for auto-scans,
# stop/overlap guards silently ineffective across executions).
import scan_state as _scan_state


def _finalize_loop() -> None:
    while True:
        try:
            storage.mark_old_tech_finalized()
        except Exception as _e:
            print(f"[startup] mark_old_tech_finalized failed: {_e}")
        time.sleep(_STARTUP_TASK_POLL_SECS)


def _refresh_stale_count() -> None:
    """Recompute the stale-ticker banner count/target. Called by the hourly
    loop below AND directly after any scan completes (_start_scan_thread's
    _scan_entry), so the banner reflects reality promptly instead of
    potentially showing a stale count for up to an hour after a scan fixes
    it."""
    try:
        from market_calendar import last_completed_trading_day
        _target = last_completed_trading_day()
        if _target:
            # Read tickers.txt directly: this runs on a thread started during
            # module exec, before load_ticker_list() (defined further down)
            # necessarily exists.
            _active = ({t.strip() for t in TICKERS_FILE.read_text().split(",") if t.strip()}
                       if TICKERS_FILE.exists() else set())
            _count = len([t for t in storage.get_tickers_with_stale_tech(_target)
                          if t in _active])
            with _scan_state.PROC_SCAN_LOCK:
                _scan_state.STARTUP["stale"]["count"] = _count
                _scan_state.STARTUP["stale"]["target"] = _target
    except Exception as _e:
        print(f"[startup] stale check failed: {_e}")


def _stale_check_loop() -> None:
    while True:
        _refresh_stale_count()
        time.sleep(_STARTUP_TASK_POLL_SECS)


def _earnings_loop() -> None:
    while True:
        try:
            _slog(f"[earnings] CHECK START  {_res_str()}")
            from earnings_fetcher import run_daily_fetch as _earnings_daily
            from storage import get_latest_earnings_date as _get_latest_earnings_date
            _since = _get_latest_earnings_date()
            if _since:
                print(f"[earnings] Latest earnings date in DB: {_since} — fetching from there")
                _earnings_daily(since_date=_since)
            else:
                _earnings_daily(lookback_days=7)
            _slog(f"[earnings] CHECK DONE  {_res_str()}")
        except Exception as _e:
            print(f"[earnings] Daily fetch failed: {_e}")
        time.sleep(_STARTUP_TASK_POLL_SECS)


def _post_earns_loop() -> None:
    while True:
        try:
            _slog(f"[post-earns] CHECK START  {_res_str()}")
            from earnings_fetcher import update_post_earns_columns as _update_post_earns, backfill_extended_columns as _backfill_earns
            _update_post_earns()
            _backfill_earns()
            _slog(f"[post-earns] CHECK DONE  {_res_str()}")
        except Exception as _e:
            print(f"[post-earns] Update failed: {_e}")
        time.sleep(_STARTUP_TASK_POLL_SECS)


for _name, _target_fn in [
    ("startup-finalize",    _finalize_loop),
    ("startup-stale-check", _stale_check_loop),
    ("earnings-daily",      _earnings_loop),
    ("post-earns-update",   _post_earns_loop),
]:
    if _scan_state.start_thread_once(_name, _target_fn):
        _slog(f"[startup] LOOP START  name={_name}")

# Sync stale count into session_state on every rerun so the banner updates
# once the background stale-check thread finishes.
st.session_state["_stale_count"]       = _scan_state.STARTUP["stale"]["count"]
st.session_state["_stale_target_date"] = _scan_state.STARTUP["stale"]["target"]

# ─────────────────────────────────────────────────────────────────────────────
# Session state init
# ─────────────────────────────────────────────────────────────────────────────

def _ss(key, default):
    if key not in st.session_state:
        st.session_state[key] = default

_ss("last_analysis_dt",       None)
_ss("last_tickers",           [])
_ss("last_detail_map",        {})
_ss("scan_thread",            None)
_ss("scan_pause_event",       None)
_ss("scan_stop_event",        None)
_ss("scan_progress",          {})

# Adopt any scan running from a prior session so a browser reconnect does not
# orphan the background thread (and so a new "Run Scan" properly stops it).
with _scan_state.PROC_SCAN_LOCK:
    _active_scan = _scan_state.PROC_SCAN
if _active_scan is not None:
    _prog = _active_scan.get("progress", {})
    if not _prog.get("finished"):
        st.session_state.scan_progress    = _prog
        st.session_state.scan_pause_event = _active_scan["pause_event"]
        st.session_state.scan_stop_event  = _active_scan["stop_event"]
        if not st.session_state.get("last_analysis_dt"):
            st.session_state.last_analysis_dt = _active_scan["analysis_dt"]


# ─────────────────────────────────────────────────────────────────────────────
# Formatting helpers
# ─────────────────────────────────────────────────────────────────────────────

def _e(val: str) -> str:
    """DB value → emoji."""
    return EMOJI.get(str(val).upper(), "⚪️")

def _pct(v) -> str:
    try:   return f"{float(v):+.2f}%" if v is not None else "N/A"
    except: return "N/A"

def _num(v, d=2) -> str:
    try:   return f"{float(v):,.{d}f}" if v is not None else "N/A"
    except: return str(v) if v is not None else "N/A"

def _vol(v) -> str:
    try:   return f"{int(v):,}" if v is not None else "N/A"
    except: return "N/A"

def _millify(v) -> str:
    try:
        v = float(v)
        if abs(v) >= 1e12: return f"${v/1e12:.2f}T"
        if abs(v) >= 1e9:  return f"${v/1e9:.2f}B"
        if abs(v) >= 1e6:  return f"${v/1e6:.2f}M"
        return f"${v:.2f}"
    except: return "N/A"

def _date_range(lst) -> str:
    if not lst or not isinstance(lst, list):
        return "N/A"
    try:
        parts = [str(x) for x in lst if x is not None]
        return " → ".join(parts) if parts else "N/A"
    except: return "N/A"

def _price_list(lst) -> str:
    if not lst:
        return "N/A"
    try:
        return ", ".join(f"{float(x):.2f}" for x in lst if x is not None)
    except: return str(lst)

def _now_cst() -> str:
    return datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S CST")

def _f(v) -> float | None:
    """Convert to float for native sorting; None if missing."""
    try:
        return float(v) if v is not None else None
    except Exception:
        return None


def _mkt_cap_b(v) -> float | None:
    """Market cap in billions (2 dp) for readable display without clicking."""
    f = _f(v)
    return round(f / 1e9, 2) if f is not None else None

def _parse_raw_info(f_db: dict) -> dict:
    rij = f_db.get("raw_info_json")
    if not rij:
        return {}
    try:
        return json.loads(rij)
    except Exception:
        return {}

def _extract_si(fund_map: dict) -> dict[str, tuple[str, str]]:
    """Extract {ticker: (sector, industry)} from a fund_map dict."""
    result: dict[str, tuple[str, str]] = {}
    for ticker, f_db in fund_map.items():
        raw_info = _parse_raw_info(f_db)
        result[ticker] = (
            raw_info.get("sector") or "N/A",
            raw_info.get("industry") or "N/A",
        )
    return result

def _extract_company(fund_map: dict) -> dict[str, tuple[str, str]]:
    """Extract {ticker: (longName, longBusinessSummary)} from a fund_map dict."""
    result: dict[str, tuple[str, str]] = {}
    for ticker, f_db in fund_map.items():
        raw_info = _parse_raw_info(f_db)
        result[ticker] = (
            raw_info.get("longName") or "N/A",
            raw_info.get("longBusinessSummary") or "N/A",
        )
    return result


def _earnings_ts_to_date_time(v) -> tuple[str, str]:
    """Convert a Yahoo Finance epoch earnings timestamp to (date_str, time_str).

    time_str is "BMO" if hour < 16 UTC (pre-market / before 4pm ET),
    "AMC" if hour >= 16 UTC (after-hours / 4pm+ ET), or "N/A" on error.
    """
    from datetime import timezone as _tz
    if v is None:
        return "N/A", "N/A"
    if isinstance(v, list):
        v = v[0] if v else None
    if v is None:
        return "N/A", "N/A"
    try:
        dt = datetime.fromtimestamp(float(v), tz=_tz.utc)
        date_str = dt.strftime("%Y-%m-%d")
        time_str = "BMO" if dt.hour < 16 else "AMC"
        return date_str, time_str
    except Exception:
        return "N/A", "N/A"


def _extract_ne(fund_map: dict) -> dict[str, str]:
    """Extract {ticker: next_earnings_date_str} from a fund_map dict."""
    result: dict[str, str] = {}
    for ticker, f_db in fund_map.items():
        raw_info = _parse_raw_info(f_db)
        v = raw_info.get("earningsDate") or raw_info.get("earningsTimestamp")
        result[ticker], _ = _earnings_ts_to_date_time(v)
    return result


def _extract_net(fund_map: dict) -> dict[str, str]:
    """Extract {ticker: next_earnings_time (BMO/AMC/N/A)} from a fund_map dict."""
    result: dict[str, str] = {}
    for ticker, f_db in fund_map.items():
        raw_info = _parse_raw_info(f_db)
        v = raw_info.get("earningsDate") or raw_info.get("earningsTimestamp")
        _, result[ticker] = _earnings_ts_to_date_time(v)
    return result


def _build_value_record(ticker: str, detail: dict, row: dict, f_db: dict,
                        tech: dict | None = None,
                        earnings: dict | None = None,
                        returns: dict | None = None) -> dict:
    """Build one value-table row. Numeric columns are native float for correct sorting."""
    t1 = detail.get("T1", {})
    t2 = detail.get("T2", {})
    t3 = detail.get("T3", {})
    t4 = detail.get("T4", {})
    f1 = detail.get("F1", {})
    f2 = detail.get("F2", {})
    f3 = detail.get("F3", {})
    f4 = detail.get("F4", {})
    f5 = detail.get("F5", {})
    f6 = detail.get("F6", {})
    sub3 = t3.get("sub_checks", {})
    tc = tech or {}
    raw_info = _parse_raw_info(f_db)

    def _bi(v):  # bool → icon
        if v is True:  return "✅"
        if v is False: return "❌"
        return "⚪️"

    def _big_count(json_str) -> int | None:
        if not json_str:
            return None
        try:
            events = json.loads(json_str)
            return len(events) if isinstance(events, list) else None
        except Exception:
            return None

    def _next_earnings_both(info: dict) -> tuple[str, str]:
        v = info.get("earningsDate") or info.get("earningsTimestamp")
        return _earnings_ts_to_date_time(v)

    # ── Currency conversion helpers ───────────────────────────────────────────
    # Yahoo reports financial-statement figures (quarterly/annual revenue,
    # EPS, net income, etc. plus the "spot" balance-sheet fields) in the
    # COMPANY'S reporting currency (financial_currency), not necessarily USD.
    # EXCEPTION: when the Finviz override fired at fetch time (a fresher
    # quarter than Yahoo's), q_revenue/q_eps hold Finviz figures which are
    # ALREADY USD -- the persisted q_rev_source/q_eps_source strings start
    # with "Finviz" exactly when that happened, so conversion must be
    # skipped for those two fields in that case (converting again produced
    # e.g. TSM Q Revenue $39.4B -> "1.24" by applying the TWD rate to an
    # already-USD number).
    # The actual conversion + source-data sanity logic lives in fx_display.py
    # so it is directly unit-testable -- these are thin closures over this
    # row's currency/market-cap context.
    _fin_currency = f_db.get("financial_currency")
    _fx_cache = storage.get_fx_rates()
    _q_rev_is_usd = str(f_db.get("q_rev_source") or "").startswith("Finviz")
    _q_eps_is_usd = str(f_db.get("q_eps_source") or "").startswith("Finviz")
    _mkt_cap_usd = _f(row.get("market_cap") or f_db.get("market_cap"))

    def _to_usd(v):  # local-currency raw value -> USD raw value
        return fx_display.to_usd(v, _fin_currency, _fx_cache)

    def _flow_pair(q_raw, a_raw, q_already_usd=False):
        """USD-convert a quarterly/annual flow pair with the unit-corruption
        guard (see fx_display.flow_pair_usd). Returns (q_usd, a_usd,
        q_blanked, a_blanked)."""
        return fx_display.flow_pair_usd(q_raw, a_raw, _fin_currency, _fx_cache,
                                        _mkt_cap_usd, q_already_usd=q_already_usd)

    # Revenue pair computed once here because it feeds BOTH the raw
    # "Q Rev"/"A Rev" columns (in the dict below) and the "($B)" columns
    # (further down) -- one source of truth, identically guarded.
    _rev_q_usd, _rev_a_usd, _rev_q_bad, _rev_a_bad = _flow_pair(
        f_db.get("q_revenue") if f_db.get("q_revenue") is not None else f1.get("Q Revenue"),
        f_db.get("a_revenue") if f_db.get("a_revenue") is not None else f2.get("Annual Revenue"),
        q_already_usd=_q_rev_is_usd,
    )

    rec = {
        "Ticker":              ticker,
        "Datetime":            row.get("analysis_datetime") or "",
        "Company Summary":     row.get("company_summary") or "",
        "Revenue Composition": row.get("revenue_composition") or "",
        "Source":              row.get("source") or "",
        "Status":              row.get("status") or "",
        "Comments":        row.get("comments") or "",
        "technical +ve":   row.get("tech_pos") or "",
        "fundamental +ve": row.get("fund_pos") or "",
        "technical -ve":   row.get("tech_neg") or "",
        "fundamental -ve": row.get("fund_neg") or "",
        "Score":           compute_score(row),
        "T Score":         compute_tech_score(row),
        "F Score":         compute_fund_score(row),
        # T1 — daily comparisons (float %) — renamed from "3M Daily Px%" etc.
        "3M Avg Px%":    _f(t1.get("3M Price Change %")),
        "3M Avg Vol%":   _f(t1.get("3M Volume Change %")),
        "12M Avg Px%":   _f(t1.get("12M Price Change %")),
        "12M Avg Vol%":  _f(t1.get("12M Volume Change %")),
        # T2 — weekly comparisons (float %) — renamed from "3M Wkly Px%" etc.
        "3M Wkly Avg Px%":  _f(t2.get("3M Price Change %")),
        "3M Wkly Avg Vol%": _f(t2.get("3M Volume Change %")),
        "12M Wkly Avg Px%": _f(t2.get("12M Price Change %")),
        "12M Wkly Avg Vol%":_f(t2.get("12M Volume Change %")),
        # T3 — MA booleans
        "MA10>20":        _bi(sub3.get("MA10>MA20")),
        "MA20>50":        _bi(sub3.get("MA20>MA50")),
        "MA50>150":       _bi(sub3.get("MA50>MA150")),
        "MA150>200":      _bi(sub3.get("MA150>MA200")),
        # T3 — MA values (float)
        "MA10":           _f(t3.get("MA10")),
        "MA20":           _f(t3.get("MA20")),
        "MA50":           _f(t3.get("MA50")),
        "MA150":          _f(t3.get("MA150")),
        "MA200":          _f(t3.get("MA200")),
        # T4 — big move counts (int)
        "# Up≥5%":        tc.get("big_up_5p_count_90d"),
        "# Dn≥5%":        tc.get("big_dn_5p_count_90d"),
        "# Up≥10%":       t4.get("Big Up Days Count"),
        "# Dn≥10%":       t4.get("Big Down Days Count"),
        # F1/F3 — quarterly (float). Displayed in USD via the guarded
        # revenue pair computed above (currency-converted unless Finviz
        # already supplied USD; unit-corrupted values blanked).
        "Q Rev":          _rev_q_usd,
        "Q EPS":          _f(f1.get("Q EPS") or f_db.get("q_eps")) if _q_eps_is_usd
                          else _to_usd(f1.get("Q EPS") or f_db.get("q_eps")),
        "Q End Date":     f_db.get("q_end_date") or "N/A",
        # YoY blanked when the underlying quarterly value was unit-corrupted --
        # the YoY was computed from the same bad series. Both this "Q Rev YoY%"
        # and the "Q Revenue YoY%" column (set below) resolve to the SAME DB
        # value (q_rev_yoy) so the two group views can never disagree. "Q EPS
        # YoY%" is intentionally NOT set here -- it is set once, canonically,
        # below (was previously set here too and silently overwritten).
        "Q Rev YoY%":     None if _rev_q_bad else _f(f_db.get("q_rev_yoy")),
        # F2/F4 — annual (float). Annual figures never get the Finviz
        # override, so they are always local currency -> always converted.
        "A Rev":          _rev_a_usd,
        "A EPS":          _to_usd(f2.get("Annual EPS") or f_db.get("a_eps")),
        "A End Date":     f_db.get("a_end_date") or "N/A",
        "A Rev YoY%":     None if _rev_a_bad else _f(f4.get("Annual Revenue YoY %") or f_db.get("a_rev_yoy")),
        "A EPS YoY%":     _f(f4.get("Annual EPS YoY %") or f_db.get("a_eps_yoy")),
        # F5/F6 — valuation vs peers (float)
        "Fwd PE":         _f(f5.get("Ticker Fwd PE") or f_db.get("forward_pe")),
        "Fwd PE vs Med%": _f(f5.get("Ticker vs Median %")),
        "P/B":            _f(f6.get("Ticker P/B") or f_db.get("pb_ratio")),
        "P/B vs Med%":    _f(f6.get("Ticker vs Median %")),
        # Fundamentals
        "Mkt Cap ($B)":   _mkt_cap_b(row.get("market_cap") or f_db.get("market_cap")),
        "Sector":              raw_info.get("sector") or "N/A",
        "Industry":            raw_info.get("industry") or "N/A",
        "Company Name":        raw_info.get("longName") or "N/A",
        "Company Description": raw_info.get("longBusinessSummary") or "N/A",
        # Next earnings (date + BMO/AMC time from same timestamp)
        "Next Earnings Date": _next_earnings_both(raw_info)[0],
        "Next Earnings Time": _next_earnings_both(raw_info)[1],
        # ── tech_indicators columns ───────────────────────────────────────────
        "Close":           _f(tc.get("close")),
        "52W High":        _f(tc.get("high_52w")),
        "52W Low":         _f(tc.get("low_52w")),
        "From 52W High%":  _f(tc.get("pct_from_52w_high")),
        "From 52W Low%":   _f(tc.get("pct_from_52w_low")),
        "52W Pos%":        _f(tc.get("pos_52w_pct")),
        "EMA9":            _f(tc.get("ema9")),
        "EMA21":           _f(tc.get("ema21")),
        "EMA50":           _f(tc.get("ema50_e")),
        "EMA200":          _f(tc.get("ema200")),
        "SMA50 Slope 20D": _f(tc.get("sma50_slope_20d")),
        "From SMA200%":    _f(tc.get("pct_from_sma200")),
        "RSI14":           _f(tc.get("rsi14")),
        "MACD Line":       _f(tc.get("macd_line")),
        "MACD Signal":     _f(tc.get("macd_signal")),
        "MACD Hist":       _f(tc.get("macd_hist")),
        "Stoch K":         _f(tc.get("stoch_k")),
        "Stoch D":         _f(tc.get("stoch_d")),
        "BB Upper":        _f(tc.get("bb_upper")),
        "BB Middle":       _f(tc.get("bb_middle")),
        "BB Lower":        _f(tc.get("bb_lower")),
        "BB %B":           _f(tc.get("bb_pct_b")),
        "ATR14":           _f(tc.get("atr14")),
        "ATR%":            _f(tc.get("atr_pct")),
        "ADX14":           _f(tc.get("adx14")),
        "+DI":             _f(tc.get("plus_di")),
        "-DI":             _f(tc.get("minus_di")),
        "Real Vol 20D%":   _f(tc.get("realized_vol_20d")),
        "Real Vol 60D%":   _f(tc.get("realized_vol_60d")),
        # ── Momentum / high-potential screen ──────────────────────────────
        "Max RSI 60D":       _f(tc.get("max_rsi_60d")),
        "Max RSI 90D":       _f(tc.get("max_rsi_90d")),
        "Med Vol Ratio 60D%": _f(tc.get("med_vol_ratio_60d")),
        "Med Vol Ratio 90D%": _f(tc.get("med_vol_ratio_90d")),
        "26W Low Close":     _f(tc.get("low_close_26w")),
        "x Above 26W Low":   _f(tc.get("px_over_26w_low")),
        "20D Px%":           _f(tc.get("ret_20d")),
        "Max DD 63D%":     _f(tc.get("max_drawdown_63d")),
        "Max DD 252D%":    _f(tc.get("max_drawdown_252d")),
        "OBV":             _f(tc.get("obv")),
        "CMF20":           _f(tc.get("cmf20")),
        "AD Line":         _f(tc.get("ad_line")),
        "Avg $Vol 20D":    _f(tc.get("avg_dollar_vol_20d")),
        "Avg $Vol 50D":    _f(tc.get("avg_dollar_vol_50d")),
        "Med Vol 50D":     _f(tc.get("median_volume_50d")),
        "Don High 20":     _f(tc.get("donchian_high_20")),
        "Don Low 20":      _f(tc.get("donchian_low_20")),
        "Don High 55":     _f(tc.get("donchian_high_55")),
        "Don Low 55":      _f(tc.get("donchian_low_55")),
        "Don High 252":    _f(tc.get("donchian_high_252")),
        "Don Low 252":     _f(tc.get("donchian_low_252")),
        "From 20D High%":  _f(tc.get("pct_from_20d_high")),
        "From 55D High%":  _f(tc.get("pct_from_55d_high")),
        "From 252D High%": _f(tc.get("pct_from_252d_high")),
        "Breakout 55D":    _bi(tc.get("breakout_55d_high")),
        "Breakout 3M":     _bi(tc.get("breakout_3m_high")),
        "Up Days 3M":      tc.get("up_days_3m"),
        "Down Days 3M":    tc.get("down_days_3m"),
        "UD Ratio 3M":     _f(tc.get("up_down_ratio_3m")),
        "Max Win Str 3M":  tc.get("max_win_streak_3m"),
        "Win Str 5% 3M":   tc.get("win_streaks_5p_3m"),
        "Up Days 1Y":      tc.get("up_days_1y"),
        "Down Days 1Y":    tc.get("down_days_1y"),
        "UD Ratio 1Y":     _f(tc.get("up_down_ratio_1y")),
        "Max Win Str 1Y":  tc.get("max_win_streak_1y"),
        "Win Str 5% 1Y":   tc.get("win_streaks_5p_1y"),
        "Gap Rate 60D%":   _f(tc.get("gap_rate_60d")),
        "Max Gap 60D%":    _f(tc.get("max_gap_60d")),
        "# Big Up 90D":    _big_count(tc.get("big_up_events_90d")),
        "# Big Down 90D":  _big_count(tc.get("big_down_events_90d")),
        # Additional tech_indicators columns
        "Volume":          tc.get("volume"),
        "SMA10":           _f(tc.get("sma10")),
        "SMA20":           _f(tc.get("sma20")),
        "SMA50":           _f(tc.get("sma50")),
        "SMA100":          _f(tc.get("sma100")),
        "SMA150":          _f(tc.get("sma150")),
        "SMA200":          _f(tc.get("sma200")),
        "MA10>MA20":       _bi(tc.get("ma10_gt_ma20")),
        "MA20>MA50":       _bi(tc.get("ma20_gt_ma50")),
        "MA50>MA100":      _bi(tc.get("ma50_gt_ma100")),
        "MA100>MA150":     _bi(tc.get("ma100_gt_ma150")),
        "MA50>MA150":      _bi(tc.get("ma50_gt_ma150")),
        "MA150>MA200":     _bi(tc.get("ma150_gt_ma200")),
        "Slope10>Slope20":   _bi(tc.get("slope10_gt_slope20")),
        "Slope20>Slope50":   _bi(tc.get("slope20_gt_slope50")),
        "Slope50>Slope150":  _bi(tc.get("slope50_gt_slope150")),
        "Slope150>Slope200": _bi(tc.get("slope150_gt_slope200")),
        "Last Close Date":  str(tc.get("as_of_date") or "N/A"),
        "Finalized":        _bi(tc.get("is_finalized")),
        "Change %":         _f(tc.get("daily_pct_change")),
        "1D Vol%":          _f(tc.get("daily_vol_pct")),
        # Price vs MA distances
        "From SMA10%":      _f(tc.get("pct_from_sma10")),
        "From SMA20%":      _f(tc.get("pct_from_sma20")),
        "From SMA50%":      _f(tc.get("pct_from_sma50")),
        "From SMA100%":     _f(tc.get("pct_from_sma100")),
        "From SMA150%":     _f(tc.get("pct_from_sma150")),
        "From EMA9%":       _f(tc.get("pct_from_ema9")),
        "From EMA21%":      _f(tc.get("pct_from_ema21")),
        "From EMA50%":      _f(tc.get("pct_from_ema50")),
        "From EMA200%":     _f(tc.get("pct_from_ema200")),
        # MA slopes
        "SMA10 Slope 10D":  _f(tc.get("sma10_slope_10d")),
        "SMA20 Slope 10D":  _f(tc.get("sma20_slope_10d")),
        "SMA150 Slope 20D": _f(tc.get("sma150_slope_20d")),
        "SMA200 Slope 20D": _f(tc.get("sma200_slope_20d")),
        # Relative volume & up/down vol ratio
        "Rel Vol 20D":           _f(tc.get("rel_vol_20d")),
        "Rel Vol 50D":           _f(tc.get("rel_vol_50d")),
        "Up/Dn Vol Ratio 20D":   _f(tc.get("up_down_vol_ratio_20d")),
        # Swing high/low
        "Swing High":       _f(tc.get("swing_high")),
        "Swing High Date":  str(tc.get("swing_high_date") or "N/A"),
        "Swing Low":        _f(tc.get("swing_low")),
        "Swing Low Date":   str(tc.get("swing_low_date") or "N/A"),
        "From Swing High%": _f(tc.get("pct_from_swing_high")),
        "From Swing Low%":  _f(tc.get("pct_from_swing_low")),
        # Close-based 52W & historical high/low
        "52W High Close":       _f(tc.get("high_close_52w")),
        "52W Low Close":        _f(tc.get("low_close_52w")),
        "From 52W High Close%": _f(tc.get("pct_from_high_close_52w")),
        "From 52W Low Close%":  _f(tc.get("pct_from_low_close_52w")),
        "3Y High Close":        _f(tc.get("high_close_3y")),
        "3Y Low Close":         _f(tc.get("low_close_3y")),
        "From 3Y High Close%":  _f(tc.get("pct_from_high_close_3y")),
        "From 3Y Low Close%":   _f(tc.get("pct_from_low_close_3y")),
        "Days Since 52W High":  tc.get("days_since_52w_high"),
        "Days Since 52W Low":   tc.get("days_since_52w_low"),
        "5D High Now":   _bi(tc.get("made_high_5d")),
        "22D High Now":  _bi(tc.get("made_high_22d")),
        "52W High Now":  _bi(tc.get("made_high_252d")),
        "3M High Now":   _bi(tc.get("made_high_3m")),
        "3Y High Now":   _bi(tc.get("made_high_3y")),
        "5D Low Now":    _bi(tc.get("made_low_5d")),
        "22D Low Now":   _bi(tc.get("made_low_22d")),
        "52W Low Now":   _bi(tc.get("made_low_252d")),
        "Days Since 5D High":  tc.get("days_since_5d_high"),
        "Days Since 22D High": tc.get("days_since_22d_high"),
        "Days Since 3M High":  tc.get("days_since_3m_high"),
        "Days Since 3Y High":  tc.get("days_since_3y_high"),
        "Prior 5D High Days":   tc.get("days_since_prior_high_5d"),
        "Prior 22D High Days":  tc.get("days_since_prior_high_22d"),
        "Prior 3M High Days":   tc.get("days_since_prior_high_63d"),
        "Prior 52W High Days":  tc.get("days_since_prior_high_252d"),
        "Prior 3Y High Days":   tc.get("days_since_prior_high_3y"),
        "From 5D High Close%":  _f(tc.get("pct_from_high_close_5d")),
        "From 22D High Close%": _f(tc.get("pct_from_high_close_22d")),
        "From 3M High Close%":  _f(tc.get("pct_from_high_close_3m")),
        # Up streak
        "Up Streak Days":       tc.get("up_streak_days"),
        "Up Streak Px%":        _f(tc.get("up_streak_px_pct")),
        "Up Streak Vol%":       _f(tc.get("up_streak_vol_pct")),
        "Up Streak Avg Px%":    _f(tc.get("up_streak_avg_px_pct")),
        "Up Streak Avg Vol%":   _f(tc.get("up_streak_avg_vol_pct")),
    }
    # ── Earnings columns (from earnings_history) ──────────────────────────────
    e = earnings or {}
    rec["Last Earnings Date"]      = e.get("earnings_date") or "N/A"
    rec["Last Earnings Time"]      = e.get("earnings_time") or "N/A"
    rec["Earns 1D Px%"] = _f(e.get("one_day_change"))
    rec["EPS Est"]       = _f(e.get("eps_est"))
    rec["EPS Act"]       = _f(e.get("eps_act"))
    rec["EPS Sur"]       = _f(e.get("eps_sur"))
    rec["EPS GAAP Est"]  = _f(e.get("eps_gaap_est"))
    rec["EPS GAAP Act"]  = _f(e.get("eps_gaap_act"))
    rec["EPS GAAP Sur"]  = _f(e.get("eps_gaap_sur"))
    rec["Rev Est ($M)"]  = _f(e.get("rev_est_m"))
    rec["Rev Act ($M)"]  = _f(e.get("rev_act_m"))
    rec["Rev Sur"]       = _f(e.get("rev_sur"))
    # ── Earnings extended columns ─────────────────────────────────────────────
    rec["Earns 1D Vol%"]          = _f(e.get("earns_1d_vol_pct"))
    rec["Earns 5D Px%"]           = _f(e.get("earns_5d_px_pct"))
    rec["Earns 5D Vol%"]          = _f(e.get("earns_5d_vol_pct"))
    rec["Earns 5D Roll Px%"]      = _f(e.get("earns_5d_roll_px_pct"))
    rec["Earns 5D Roll Vol%"]     = _f(e.get("earns_5d_roll_vol_pct"))
    rec["Post-Earns Px%"]         = _f(e.get("post_earns_px_pct"))
    rec["Post-Earns Vol%"]        = _f(e.get("post_earns_vol_pct"))
    rec["Post-Earns Avg Px%"]     = _f(e.get("post_earns_avg_px_pct"))
    rec["Post-Earns Avg Vol%"]    = _f(e.get("post_earns_avg_vol_pct"))

    # ── Short interest (from fundamentals DB) ─────────────────────────────────
    def _pct(v):
        return round(_f(v) * 100, 2) if v is not None else None

    sh      = f_db.get("shares_short")
    sh_pm   = f_db.get("shares_short_pm")
    fl      = f_db.get("float_shares")
    so      = f_db.get("shares_out")
    si      = f_db.get("implied_shares")
    spf     = f_db.get("short_pct_float")
    spo     = f_db.get("short_pct_out")
    avgvol  = f_db.get("avg_volume")

    rec["Short % Float (Y)"]    = _pct(spf)
    rec["Short % Float (Calc)"] = round(_f(sh) / _f(fl) * 100, 2) if sh and fl else None
    rec["Short % Out (Y)"]      = _pct(spo)
    rec["Short % Out (Calc)"]   = round(_f(sh) / _f(so) * 100, 2) if sh and so else None
    rec["Short % Impl Out"]     = round(_f(sh) / _f(si) * 100, 2) if sh and si else None
    rec["Days to Cover"]        = _f(f_db.get("short_ratio"))
    rec["Shares Short (M)"]     = round(_f(sh) / 1e6, 2) if sh else None
    rec["Shares Short PM (M)"]  = round(_f(sh_pm) / 1e6, 2) if sh_pm else None
    rec["Float Shares (M)"]     = round(_f(fl) / 1e6, 2) if fl else None
    rec["Shares Out (M)"]       = round(_f(so) / 1e6, 2) if so else None
    rec["Short MoM Chg%"]       = round((_f(sh) - _f(sh_pm)) / abs(_f(sh_pm)) * 100, 2) \
                                  if sh and sh_pm else None
    rec["Short Interest Date"]  = f_db.get("date_short_int") or "N/A"
    rec["Avg Vol (M)"]          = round(_f(avgvol) / 1e6, 2) if avgvol else None

    # ── Insider activity (6M) ─────────────────────────────────────────────────
    rec["Ins Buy #"]           = f_db.get("ins_buy_count")
    rec["Ins Sell #"]          = f_db.get("ins_sell_count")
    rec["Ins Buy Shares (M)"]  = round(_f(f_db.get("ins_buy_shares"))  / 1e6, 3) \
                                 if f_db.get("ins_buy_shares")  else None
    rec["Ins Sell Shares (M)"] = round(_f(f_db.get("ins_sell_shares")) / 1e6, 3) \
                                 if f_db.get("ins_sell_shares") else None
    rec["Ins Net Shares (M)"]  = round(_f(f_db.get("ins_net_shares"))  / 1e6, 3) \
                                 if f_db.get("ins_net_shares")  else None
    rec["Ins Buy %"]           = _pct(f_db.get("ins_buy_pct"))
    rec["Ins Sell %"]          = _pct(f_db.get("ins_sell_pct"))
    rec["Ins Net %"]           = _pct(f_db.get("ins_net_pct"))

    # ── Margins & ratios ──────────────────────────────────────────────────────
    rec["Gross Margin%"]  = _pct(f_db.get("gross_margin"))
    rec["EBITDA Margin%"] = _pct(f_db.get("ebitda_margin"))
    rec["Op Margin%"]     = _pct(f_db.get("op_margin"))
    rec["Net Margin%"]    = _pct(f_db.get("net_margin"))
    rec["Current Ratio"]  = _f(f_db.get("current_ratio"))
    rec["Quick Ratio"]    = _f(f_db.get("quick_ratio"))
    rec["D/E Ratio"]      = _f(f_db.get("debt_to_equity"))
    rec["ROE%"]           = _pct(f_db.get("roe"))
    rec["ROA%"]           = _pct(f_db.get("roa"))

    # ── Analyst targets ───────────────────────────────────────────────────────
    t_med = _f(f_db.get("target_median"))
    c_px  = _f(f_db.get("current_price_fd"))
    rec["Target Median"]    = t_med
    rec["Target High"]      = _f(f_db.get("target_high"))
    rec["Target Low"]       = _f(f_db.get("target_low"))
    rec["Target Mean"]      = _f(f_db.get("target_mean"))
    rec["Price vs Target%"] = round((c_px / t_med - 1) * 100, 2) if c_px and t_med else None
    rec["Rec Score"]        = _f(f_db.get("rec_mean"))
    rec["Rec Key"]          = f_db.get("rec_key") or "N/A"
    rec["Analyst Count"]    = f_db.get("analyst_count")

    # ── Price-history returns (spot, rolling avg, custom period) ──────────────
    ph = returns or {}
    # Spot
    for col in ("5D Px%", "5D Vol%", "1M Px%", "1M Vol%", "3M Px%", "3M Vol%",
                "6M Px%", "6M Vol%", "12M Px%", "12M Vol%", "2Y Px%", "2Y Vol%",
                "3Y Px%", "3Y Vol%"):
        rec[col] = _f(ph.get(col))
    # Daily rolling avg (new periods)
    for col in ("1M Avg Px%", "1M Avg Vol%", "6M Avg Px%", "6M Avg Vol%",
                "2Y Avg Px%", "2Y Avg Vol%", "3Y Avg Px%", "3Y Avg Vol%"):
        rec[col] = _f(ph.get(col))
    # Weekly rolling avg (new periods)
    for col in ("1M Wkly Avg Px%", "1M Wkly Avg Vol%",
                "6M Wkly Avg Px%", "6M Wkly Avg Vol%",
                "2Y Wkly Avg Px%", "2Y Wkly Avg Vol%",
                "3Y Wkly Avg Px%", "3Y Wkly Avg Vol%"):
        rec[col] = _f(ph.get(col))
    # Custom period
    for col in ("Cust Px%", "Cust Vol%", "Cust Avg Px%", "Cust Avg Vol%"):
        rec[col] = _f(ph.get(col))
    # Trigger-based columns (injected via ph dict from trigger_returns)
    for col in ("Trig Px%", "Trig Vol%", "Trig Avg Px%", "Trig Avg Vol%"):
        rec[col] = _f(ph.get(col))
    for col in ("Trig Start Date", "Trig End Date"):
        rec[col] = ph.get(col) or "N/A"

    # ── Extended valuation (from fundamentals DB) ─────────────────────────────
    def _b(v):  # raw value → $B (2dp)
        f = _f(v)
        return round(f / 1e9, 2) if f is not None else None

    # _fin_currency / _fx_cache / _to_usd are defined near the top of this
    # function (before the main rec dict, which also needs them for the raw
    # Q Rev / A Rev / Q EPS / A EPS columns). A spot conversion using the
    # current rate, not a historical period-specific rate -- adequate for
    # screening, not accounting-grade precision. market_cap is NOT
    # converted: it's (USD share price) x shares for any US-exchange-listed
    # ticker, already USD regardless of financial_currency.
    def _b_fx(v):  # local-currency raw value -> USD $B
        return _b(_to_usd(v))

    def _f_fx(v):  # local-currency raw per-share/EPS value -> USD $
        return _to_usd(v)

    rec["Financial Currency"]     = _fin_currency or "N/A"
    rec["Beta"]                   = _f(f_db.get("beta"))
    rec["Trailing PE"]            = _f(f_db.get("trailing_pe"))
    rec["Trailing EPS"]           = _f(f_db.get("trailing_eps"))
    rec["Forward EPS"]            = _f(f_db.get("forward_eps"))
    rec["PEG Ratio"]              = _f(f_db.get("peg_ratio"))
    rec["Div Yield%"]             = round(_f(f_db.get("dividend_yield")) * 100, 4) \
                                    if f_db.get("dividend_yield") else None
    rec["Div Rate"]               = _f(f_db.get("dividend_rate"))
    rec["Payout Ratio%"]          = round(_f(f_db.get("payout_ratio")) * 100, 4) \
                                    if f_db.get("payout_ratio") else None
    # Enterprise Value is recomputed from already-USD-converted components
    # rather than converting Yahoo's raw enterpriseValue: Yahoo's own figure
    # is itself already a mixed-currency number for foreign tickers (USD
    # market cap + local-currency debt - local-currency cash), so applying a
    # single FX rate to the whole thing would incorrectly also rescale the
    # already-USD market-cap portion.
    _mkt_cap_for_ev = _f(row.get("market_cap") or f_db.get("market_cap"))
    _debt_usd = _to_usd(f_db.get("total_debt_spot"))
    _cash_usd = _to_usd(f_db.get("total_cash"))
    if _mkt_cap_for_ev is not None and _debt_usd is not None and _cash_usd is not None:
        rec["Enterprise Value ($B)"] = round((_mkt_cap_for_ev + _debt_usd - _cash_usd) / 1e9, 2)
    else:
        rec["Enterprise Value ($B)"] = None
    rec["EV/EBITDA"]              = _f(f_db.get("ev_to_ebitda"))
    rec["EV/Revenue"]             = _f(f_db.get("ev_to_revenue"))
    rec["Revenue/Share"]          = _f_fx(f_db.get("revenue_per_share"))
    rec["Cash/Share"]             = _f_fx(f_db.get("total_cash_per_share"))
    rec["Book Value/Share"]       = _f_fx(f_db.get("book_value_per_share"))
    rec["Insiders%"]              = round(_f(f_db.get("held_pct_insiders")) * 100, 4) \
                                    if f_db.get("held_pct_insiders") else None
    rec["Institutions%"]          = round(_f(f_db.get("held_pct_institutions")) * 100, 4) \
                                    if f_db.get("held_pct_institutions") else None
    rec["Total Cash ($B)"]        = _b_fx(f_db.get("total_cash"))
    rec["Total Debt ($B)"]        = _b_fx(f_db.get("total_debt_spot"))
    rec["FCF Spot ($B)"]          = _b_fx(f_db.get("fcf_spot"))

    # ── Avg $Vol / Mkt Cap% ────────────────────────────────────────────────────
    mkt_cap_raw = _f(row.get("market_cap") or f_db.get("market_cap"))
    avg_dvol_20 = _f(tc.get("avg_dollar_vol_20d"))
    avg_dvol_50 = _f(tc.get("avg_dollar_vol_50d"))
    rec["Avg $Vol 20D / Mkt Cap%"] = round(avg_dvol_20 / mkt_cap_raw * 100, 4) \
                                      if avg_dvol_20 and mkt_cap_raw else None
    rec["Avg $Vol 50D / Mkt Cap%"] = round(avg_dvol_50 / mkt_cap_raw * 100, 4) \
                                      if avg_dvol_50 and mkt_cap_raw else None

    # ── Income statement + cash flow Q+A (flow metrics) ───────────────────────
    # All USD-converted via the guarded pair helper: quarterly revenue/EPS
    # skip conversion when the Finviz override already supplied USD (see
    # _q_rev_is_usd/_q_eps_is_usd -- double-converting corrupted TSM), and
    # unit-corrupted source values are blanked along with their YoY (Yahoo
    # shipped CIG/CIG-C's latest quarter at exactly 1000x reality; a
    # plausible-looking wrong number is worse than a blank).
    rec["Q Revenue ($B)"]         = _b(_rev_q_usd)
    rec["A Revenue ($B)"]         = _b(_rev_a_usd)
    rec["Q Revenue YoY%"]         = None if _rev_q_bad else _f(f_db.get("q_rev_yoy"))
    rec["A Revenue YoY%"]         = None if _rev_a_bad else _f(f_db.get("a_rev_yoy"))
    rec["Q EPS ($)"]              = _f(f_db.get("q_eps")) if _q_eps_is_usd \
                                    else _f_fx(f_db.get("q_eps"))
    rec["A EPS ($)"]              = _f_fx(f_db.get("a_eps"))
    rec["Q EPS YoY%"]             = _f(f_db.get("q_eps_yoy"))
    rec["A EPS YoY%"]             = _f(f_db.get("a_eps_yoy"))
    for _qk, _ak, _yqk, _yak, _label in [
        ("q_gross_profit", "a_gross_profit", "q_gross_profit_yoy", "a_gross_profit_yoy", "Gross Profit"),
        ("q_op_income",    "a_op_income",    "q_op_income_yoy",    "a_op_income_yoy",    "Op Income"),
        ("q_net_income",   "a_net_income",   "q_net_income_yoy",   "a_net_income_yoy",   "Net Income"),
        ("q_ebitda",       "a_ebitda",       "q_ebitda_yoy",       "a_ebitda_yoy",       "EBITDA"),
        ("q_rd",           "a_rd",           "q_rd_yoy",           "a_rd_yoy",           "R&D"),
        ("q_ocf",          "a_ocf",          "q_ocf_yoy",          "a_ocf_yoy",          "OCF"),
        ("q_fcf",          "a_fcf",          "q_fcf_yoy",          "a_fcf_yoy",          "FCF"),
        ("q_capex",        "a_capex",        "q_capex_yoy",        "a_capex_yoy",        "CapEx"),
    ]:
        _qv, _av, _qbad, _abad = _flow_pair(f_db.get(_qk), f_db.get(_ak))
        rec[f"Q {_label} ($B)"] = _b(_qv)
        rec[f"A {_label} ($B)"] = _b(_av)
        rec[f"Q {_label} YoY%"] = None if _qbad else _f(f_db.get(_yqk))
        rec[f"A {_label} YoY%"] = None if _abad else _f(f_db.get(_yak))

    # ── Balance sheet Q+A ─────────────────────────────────────────────────────
    rec["Q Total Debt ($B)"]      = _b_fx(f_db.get("q_total_debt"))
    rec["A Total Debt ($B)"]      = _b_fx(f_db.get("a_total_debt"))
    rec["Q Total Debt YoY%"]      = _f(f_db.get("q_total_debt_yoy"))
    rec["A Total Debt YoY%"]      = _f(f_db.get("a_total_debt_yoy"))
    rec["Q Net Debt ($B)"]        = _b_fx(f_db.get("q_net_debt"))
    rec["A Net Debt ($B)"]        = _b_fx(f_db.get("a_net_debt"))
    rec["Q Net Debt YoY%"]        = _f(f_db.get("q_net_debt_yoy"))
    rec["A Net Debt YoY%"]        = _f(f_db.get("a_net_debt_yoy"))
    rec["Q Cash ($B)"]            = _b_fx(f_db.get("q_cash"))
    rec["A Cash ($B)"]            = _b_fx(f_db.get("a_cash"))
    rec["Q Cash YoY%"]            = _f(f_db.get("q_cash_yoy"))
    rec["A Cash YoY%"]            = _f(f_db.get("a_cash_yoy"))
    rec["Q Working Cap ($B)"]     = _b_fx(f_db.get("q_working_cap"))
    rec["A Working Cap ($B)"]     = _b_fx(f_db.get("a_working_cap"))
    rec["Q Working Cap YoY%"]     = _f(f_db.get("q_working_cap_yoy"))
    rec["A Working Cap YoY%"]     = _f(f_db.get("a_working_cap_yoy"))
    rec["Q Total Assets ($B)"]    = _b_fx(f_db.get("q_total_assets"))
    rec["A Total Assets ($B)"]    = _b_fx(f_db.get("a_total_assets"))
    rec["Q Total Assets YoY%"]    = _f(f_db.get("q_total_assets_yoy"))
    rec["A Total Assets YoY%"]    = _f(f_db.get("a_total_assets_yoy"))

    return rec


# ─────────────────────────────────────────────────────────────────────────────
# Tickers list
# ─────────────────────────────────────────────────────────────────────────────

def load_ticker_list() -> list[str]:
    if TICKERS_FILE.exists():
        return [t.strip() for t in TICKERS_FILE.read_text().split(",") if t.strip()]
    return []


def load_etf_list() -> list[str]:
    """ETF universe from etfs.txt (written by ticker_fetcher.py)."""
    if ETF_FILE.exists():
        return [t.strip() for t in ETF_FILE.read_text().split(",") if t.strip()]
    return []


# Liquidity floor for the ETF fetch queue. etfs.txt is the raw NASDAQ directory
# classification (ETFs + ETNs + CEFs + BDCs, ~5,700 names) and its long tail
# trades a few hundred shares a day, where a trend screen means nothing. Either
# threshold alone is enough to keep a fund: a cheap new ETF can be liquid before
# it is large, and a large one can be thinly traded.
ETF_MIN_AUM        = 50e6     # $50M assets under management
ETF_MIN_AVG_VOLUME = 50e3     # 50k average daily shares


def _etf_liquid_universe(tickers: list[str]) -> tuple[list[str], int]:
    """Filter `tickers` to the liquid ones, returning (kept, n_dropped).

    A ticker with NO stored profile row is KEPT -- a newly listed fund has to be
    fetched once before there is anything to screen it on. Falls back to the
    full list if the screen can't be read, because fetching too much is a
    slow day and fetching too little is a silently incomplete screen."""
    try:
        screen = storage.get_etf_liquidity_screen(ETF_MIN_AUM, ETF_MIN_AVG_VOLUME)
    except Exception as e:
        _slog(f"[etf] liquidity screen unavailable ({e}) — fetching all.")
        return tickers, 0
    kept = [t for t in tickers if screen.get(t, True)]
    return kept, len(tickers) - len(kept)


def _build_etf_record(ticker: str, tech: dict, prof: dict,
                      returns: dict | None = None) -> dict:
    """Flatten a tech_indicators row + etf_profile row into the ETF value
    record keyed by ETF display column names (see _ETF_COL_SPEC).

    `returns`: optional {col: value} of custom-period returns (Cust Px% etc.)
    computed from price_history over the user-chosen date range."""
    rec: dict = {}
    for disp, field, src, kind in _ETF_COL_SPEC:
        if disp == "Ticker":
            rec[disp] = ticker
            continue
        if src == "r":                       # custom-period returns (injected)
            row = returns
        else:
            row = tech if src == "t" else prof
        v = row.get(field) if row else None
        if kind == "bool":
            rec[disp] = "✅" if v is True else ("❌" if v is False else "⚪️")
        elif v is None:
            rec[disp] = None
        elif kind == "scaleB":
            try: rec[disp] = round(float(v) / 1e9, 2)
            except (TypeError, ValueError): rec[disp] = None
        elif kind == "pct100":
            try: rec[disp] = round(float(v) * 100, 2)
            except (TypeError, ValueError): rec[disp] = None
        elif kind in ("price", "pct", "num"):
            try: rec[disp] = round(float(v), 2)
            except (TypeError, ValueError): rec[disp] = v
        else:  # text (also normalises date objects like as_of_date to str)
            rec[disp] = str(v)

    # Trend Score is recomputed from the stored tech row on every read rather
    # than taken from tech_indicators.trend_score, which is only a cache written
    # at fetch time. Tuning a weight or band in scoring.py would otherwise need
    # a full refetch of the ~5,700-name universe to show up; this way it lands
    # on the next rerun. Falls back to the cached column if the row is too thin
    # to score at all (compute_trend_score -> None).
    if tech:
        _ts = compute_trend_score(tech)
        if _ts is not None:
            rec["Trend Score"] = _ts
    return rec


# ─────────────────────────────────────────────────────────────────────────────
# Scan thread
# ─────────────────────────────────────────────────────────────────────────────

# Batch scan settings
SCAN_BATCH_SIZE     = 150   # tickers per bulk technical download
SCAN_FUND_WORKERS   = 4     # parallel threads for fundamental + peer fetches (keep low to avoid Yahoo rate limits)
# Adaptive cooldown: a fixed 30s rest between EVERY batch was wasteful when
# nothing went wrong. Now: short rest after a clean batch (no rate-limited
# tickers and no reactive VPN switch), full rest after a batch that showed
# any sign of Yahoo rate-limiting -- same protection when it's actually
# needed, near-zero cost when it isn't.
SCAN_BATCH_COOLDOWN_CLEAN = 10   # seconds to rest after a batch with zero rate-limit failures
SCAN_BATCH_COOLDOWN_DIRTY = 30   # seconds to rest after a batch that hit rate limiting

# Mullvad VPN rotation — countries cycled through between batches
VPN_COUNTRIES = ["us", "nl", "de", "se", "ch", "gb", "ca", "fr"]


def _run_one(ticker: str, daily_date, weekly_date, fetch_peers: bool = True) -> tuple[dict, dict, dict]:
    """Run full analysis for one ticker (used in manual/single-ticker mode)."""
    tech      = fetch_technical(ticker, daily_date, weekly_date)
    if "error" in tech: tech = {}
    fund      = fetch_fundamental(ticker)
    if "error" in fund: fund = {}
    peer_data = get_peer_valuations(ticker, skip_peers=not fetch_peers)
    return tech, fund, peer_data


def _run_fund_and_peers(ticker: str, fetch_peers: bool = True) -> tuple[dict, dict]:
    """Fetch fundamentals + peer valuations for one ticker (runs in thread pool).

    Peer valuations are served from DuckDB peer_cache when fresh (< 7 days),
    avoiding redundant API calls across scans.
    """
    fund = fetch_fundamental(ticker, skip_normalize=True)
    if "error" in fund:
        fund = {}

    if not fetch_peers:
        empty_peers = {
            "peers": [], "peer_forward_pe_values": [],
            "peer_pb_values": [], "pe_median": None, "pb_median": None,
        }
        return fund, empty_peers

    # DB-first peer lookup
    cached = get_cached_peer_valuations(ticker)
    if cached is not None:
        return fund, cached

    time.sleep(0.5)   # brief gap between fund and peer calls
    peer_data = get_peer_valuations(ticker, skip_peers=False)

    # Persist to DB peer cache
    save_peer_valuations(ticker, peer_data)

    return fund, peer_data


def scan_thread_func(tickers, analysis_dt, daily_date, weekly_date,
                     pause_event, stop_event, progress,
                     fetch_peers: bool = True, vpn_rotate: bool = False):
    fundamental_fetcher.set_stop_event(stop_event)
    clear_peer_cache()   # fresh cache for each scan run
    total = len(tickers)
    progress.update({
        "total": total, "done": 0, "current": "", "finished": False,
        "error": None, "failures": {},  # {ticker: {reason, missing_fields}}
    })
    _slog(f"[scan] START  {total} tickers  run={analysis_dt}")

    done = 0
    for batch_start in range(0, total, SCAN_BATCH_SIZE):
        if stop_event.is_set():
            break

        # Pause loop
        while pause_event.is_set():
            progress["paused"] = True
            time.sleep(0.3)
            if stop_event.is_set():
                break
        progress["paused"] = False

        batch = tickers[batch_start: batch_start + SCAN_BATCH_SIZE]
        batch_num = batch_start // SCAN_BATCH_SIZE + 1
        total_batches = (total + SCAN_BATCH_SIZE - 1) // SCAN_BATCH_SIZE
        _slog(f"[scan] BATCH {batch_num}/{total_batches}  {batch[0]}…{batch[-1]}  ({len(batch)} tickers)  done={done}  {_res_str()}")
        progress["current"] = f"Batch {batch_num}: {batch[0]}…{batch[-1]} (bulk download)"

        # ── Step 1: one bulk download for the whole batch ─────────────────────
        # V2 fetcher stores extended indicators (Close/as_of_date/etc.) to DuckDB.
        # Use V1 only when daily_date is set (historical backtest: Close itself is
        # historical).  When only weekly_date is set, V2 is used so that Close /
        # Last Close Date / Change % always reflect today's data; the weekly cutoff
        # is passed through to limit only the T2 weekly comparison window.
        if daily_date:
            bulk_tech = fetch_technical_bulk(batch, daily_date, weekly_date)
        else:
            # Pass _slog (not a silent lambda) so the yf.download START/DONE
            # diagnostic lines inside fetch_and_store_bulk reach scan_debug.log.
            bulk_tech = fetch_technical_bulk_v2(batch, weekly_latest_date=weekly_date,
                                                log=_slog)
        _slog(f"[scan] BATCH {batch_num} tech done  {_res_str()}")

        # ── Step 2: parallel fund + peer fetches ──────────────────────────────
        progress["current"] = f"Batch {batch_num}: {batch[0]}…{batch[-1]} (fund + peers)"
        consecutive_failures   = 0
        vpn_switched_this_batch = False
        rate_limited_tickers:  list[str] = []

        def _do_vpn_switch(reason: str):
            nonlocal consecutive_failures, vpn_switched_this_batch
            country = VPN_COUNTRIES[batch_num % len(VPN_COUNTRIES)]
            progress["current"] = f"{reason} — switching VPN to {country.upper()}…"
            # Logged so a bad batch can be matched to the exit it ran through.
            _slog(f"[scan] VPN SWITCH  after batch {batch_num} ({reason}) -> {country.upper()}")
            vpn_switcher.switch_server(
                country,
                log=lambda msg: progress.update({"current": msg}),
            )
            consecutive_failures   = 0
            vpn_switched_this_batch = True

        # Skip tickers the bulk download already flagged as delisted / no data
        def _is_delisted(t):
            err = bulk_tech.get(t, {}).get("error", "")
            return "No price data" in err or "delisted" in err.lower() or "No bulk data" in err

        valid_batch   = [t for t in batch if not _is_delisted(t)]
        skipped_count = len(batch) - len(valid_batch)
        if skipped_count:
            _skips: dict[str, str] = {}
            for t in batch:
                if _is_delisted(t):
                    err = bulk_tech.get(t, {}).get("error", "no price data")
                    progress["failures"][t] = {"reason": err, "missing": ["all tech data"]}
                    _skips[t] = err
            # Record the skip so the auto-scan poll treats these as attempted
            # today -- otherwise a batch whose bulk download returned empty
            # (delisted OR transient throttling) has no analysis_runs row and
            # the 5-min poll relaunches the same batch all day. See storage
            # scan_skip_log + _auto_scan_poll.
            try:
                storage.save_scan_skips(_skips, datetime.now(CST).date().isoformat())
            except Exception as _e:
                _slog(f"[scan] save_scan_skips failed: {_e}")
            done += skipped_count
            progress["done"] = done

        # Persistent process-lifetime pool: fund workers use yfinance's curl
        # session, and curl handles owned by dead threads crash the process
        # when garbage-collected. Never create per-batch pools here.
        pool = get_fund_pool(SCAN_FUND_WORKERS)
        future_map = {pool.submit(_run_fund_and_peers, t, fetch_peers): t for t in valid_batch}
        try:
            for future in concurrent.futures.as_completed(future_map):
                if stop_event.is_set():
                    break
                t = future_map[future]
                try:
                    fund, peer_data = future.result()
                    if fund.get("rate_limited"):
                        consecutive_failures += 1
                        rate_limited_tickers.append(t)
                        progress["failures"][t] = {"reason": "rate limited (fund fetch)", "missing": ["fundamentals", "peers"]}
                    else:
                        consecutive_failures = 0
                        tech = bulk_tech.get(t, {"error": "Not in bulk data"})
                        # Collect missing fields for this ticker
                        missing = []
                        if tech.get("error"):
                            missing.append(f"tech: {tech['error']}")
                        for f_key, f_label in [("market_cap","market_cap"),
                                               ("q_revenue","q_revenue"), ("q_eps","q_eps"),
                                               ("a_revenue","a_revenue"), ("a_eps","a_eps"),
                                               ("q_rev_yoy","q_rev_yoy"), ("q_eps_yoy","q_eps_yoy"),
                                               ("a_rev_yoy","a_rev_yoy"), ("a_eps_yoy","a_eps_yoy"),
                                               ("forward_pe","forward_pe"), ("pb_ratio","pb_ratio")]:
                            if fund.get(f_key) is None:
                                missing.append(f_label)
                        if missing:
                            progress["failures"][t] = {"reason": "partial data", "missing": missing}
                        indicators = evaluate_all(t, tech, fund, peer_data)
                        save_results(t, indicators, analysis_dt, fund.get("market_cap"))
                    # Reactive VPN switch: 3 consecutive auth blocks, once per batch
                    if vpn_rotate and consecutive_failures >= 3 and not vpn_switched_this_batch:
                        _do_vpn_switch("Persistent auth block detected")
                except Exception as ex:
                    progress["failures"][t] = {"reason": str(ex), "missing": ["all"]}
                done += 1
                progress["done"] = done
        finally:
            # Cancel not-yet-started work for this batch; keep the pool alive.
            for f in future_map:
                f.cancel()
        rl_count = len(rate_limited_tickers)
        _slog(f"[scan] BATCH {batch_num} fund done  done={done}/{total}  {_res_str()}"
              + (f"  rate-limited={rl_count}" if rl_count else ""))

        # ── Step 2b: re-queue rate-limited tickers after VPN switch ───────────
        if rate_limited_tickers and vpn_switched_this_batch and not stop_event.is_set():
            progress["current"] = (
                f"Re-processing {len(rate_limited_tickers)} rate-limited tickers on new IP…"
            )
            # Reuse the persistent pool (per-batch pools leave dead threads
            # whose curl handles crash the process when garbage-collected)
            retry_map = {
                pool.submit(_run_fund_and_peers, t, fetch_peers): t
                for t in rate_limited_tickers
            }
            try:
                for future in concurrent.futures.as_completed(retry_map):
                    if stop_event.is_set():
                        break
                    t = retry_map[future]
                    try:
                        fund, peer_data = future.result()
                        if not fund.get("rate_limited"):
                            tech = bulk_tech.get(t, {"error": "Not in bulk data"})
                            indicators = evaluate_all(t, tech, fund, peer_data)
                            save_results(t, indicators, analysis_dt, fund.get("market_cap"))
                    except Exception:
                        pass
            finally:
                for f in retry_map:
                    f.cancel()

        # ── Step 3: cooldown + optional proactive VPN switch ──────────────────
        if batch_start + SCAN_BATCH_SIZE < total and not stop_event.is_set():
            _batch_had_failures = bool(rate_limited_tickers) or vpn_switched_this_batch
            _cooldown = SCAN_BATCH_COOLDOWN_DIRTY if _batch_had_failures else SCAN_BATCH_COOLDOWN_CLEAN
            _slog(f"[scan] COOLDOWN {_cooldown}s"
                  + (" (rate-limit failures observed)" if _batch_had_failures else " (clean batch)"))
            progress["current"] = f"Cooldown {_cooldown}s before next batch…"
            for _ in range(_cooldown * 10):
                if stop_event.is_set():
                    break
                time.sleep(0.1)

            # Proactive switch — skip if reactive already fired this batch
            if vpn_rotate and not stop_event.is_set() and not vpn_switched_this_batch:
                _do_vpn_switch("Batch complete")

    # ── Auto re-scan: recover tickers with missing F1-F6 data ────────────────
    if not stop_event.is_set():
        missing_f6 = storage.get_tickers_missing_f1f6(analysis_dt)
        if missing_f6:
            progress["rescan_total"]     = len(missing_f6)
            progress["rescan_done"]      = 0
            progress["rescan_recovered"] = 0
            tech_map_rescan = get_tech_for_tickers(missing_f6)
            rescan_done = 0
            RESCAN_BATCH = 50
            for rs_start in range(0, len(missing_f6), RESCAN_BATCH):
                if stop_event.is_set():
                    break
                rs_batch = missing_f6[rs_start: rs_start + RESCAN_BATCH]
                progress["current"] = (
                    f"Re-scan missing F1-F6 ({rescan_done}/{len(missing_f6)}): "
                    f"{rs_batch[0]}…{rs_batch[-1]}"
                )
                rs_pool = get_fund_pool(SCAN_FUND_WORKERS)
                rs_map  = {rs_pool.submit(_run_fund_and_peers, t, fetch_peers): t
                           for t in rs_batch}
                try:
                    for future in concurrent.futures.as_completed(rs_map):
                        if stop_event.is_set():
                            break
                        t = rs_map[future]
                        try:
                            fund, peer_data = future.result()
                            if not fund.get("rate_limited") and not fund.get("error"):
                                tech = tech_map_rescan.get(t, {})
                                indicators = evaluate_all(t, tech, fund, peer_data)
                                save_results(t, indicators, analysis_dt, fund.get("market_cap"))
                                progress["rescan_recovered"] = progress["rescan_recovered"] + 1
                                # Remove from failures if it was listed there
                                progress["failures"].pop(t, None)
                        except Exception:
                            pass
                        rescan_done += 1
                        progress["rescan_done"] = rescan_done
                finally:
                    for f in rs_map:
                        f.cancel()
                # Brief cooldown between re-scan batches
                if rs_start + RESCAN_BATCH < len(missing_f6) and not stop_event.is_set():
                    for _ in range(30):
                        if stop_event.is_set():
                            break
                        time.sleep(0.1)

    fundamental_fetcher.set_stop_event(None)

    # Backfill any AMC/BMO earnings rows whose next-day price is now available
    try:
        from earnings_fetcher import backfill_extended_columns as _backfill_earns
        _backfill_earns()
    except Exception as _e:
        print(f"[scan] post-scan earnings backfill failed: {_e}")

    # Recompute rolling post-earnings metrics with fresh price data
    try:
        from earnings_fetcher import update_post_earns_columns as _update_post_earns
        _update_post_earns()
    except Exception as _e:
        print(f"[scan] post-scan post-earns update failed: {_e}")

    # Close this thread's curl handle before the scan thread exits — a handle
    # left behind by a dead thread aborts the process when garbage-collected.
    close_thread_curl()

    progress["finished"] = True
    progress["current"]  = ""
    _slog(f"[scan] DONE  {done}/{total} tickers processed")

    # Invalidate cached loaders so the finished scan's data is picked up
    # (latest_run_dt also advances, but bump explicitly so it's immediate).
    _bump_data_version()

    # Export the scan for the Daily Scan email. It has to happen here: the
    # newsletter runs as a separate process and DuckDB refuses every other
    # connection while this app holds its writable one, so the email can only
    # ever read a snapshot. This is the point where the data it needs has just
    # been written and the connection is already in hand.
    _export_scan_cache("after scan")

    # Clear the process-level scan record so a reconnecting session doesn't
    # re-adopt a finished scan and block launching a fresh one.
    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.PROC_SCAN is not None and _scan_state.PROC_SCAN.get("stop_event") is stop_event:
            _scan_state.PROC_SCAN = None

    # Run the scheduler's check now rather than at its next 5-minute tick: if
    # this completed the day's scan, the stale retry / ETF refresh start
    # immediately, which is what lets the Daily Scan email carry same-day ETF
    # lists without waiting an extra newsletter slot. A no-op before 16:30 ET
    # and when the auto-scan is switched off.
    if not stop_event.is_set():
        _auto_scan_poll_serialised("post-scan")


# ─────────────────────────────────────────────────────────────────────────────
# Summary DataFrame builder
# ─────────────────────────────────────────────────────────────────────────────

def build_summary_df(rows: list[dict],
                     show_sub: bool = False,
                     selected_inds: list[str] | None = None,
                     include_datetime: bool = False,
                     si_map: dict | None = None,
                     ne_map: dict | None = None,
                     net_map: dict | None = None,
                     tech_map: dict | None = None,
                     company_map: dict | None = None) -> pd.DataFrame:
    """
    Build the indicator summary DataFrame.
    si_map:      {ticker: (sector, industry)}
    ne_map:      {ticker: next_earnings_date_str}
    net_map:     {ticker: next_earnings_time ("BMO"/"AMC"/"N/A")}
    tech_map:    {ticker: tech_indicators dict} for Close / Change % / Last Close Date
    company_map: {ticker: (longName, longBusinessSummary)}
    """
    if not rows:
        return pd.DataFrame()

    inds_to_show = selected_inds if selected_inds else MAIN_IND_COLS
    si  = si_map      or {}
    ne  = ne_map      or {}
    net = net_map     or {}
    tm  = tech_map    or {}
    cm  = company_map or {}

    records = []
    for r in rows:
        rec: dict = {}
        if include_datetime:
            rec["Datetime"] = r.get("analysis_datetime", "")
        rec["Ticker"] = r.get("ticker", "")

        for ind in inds_to_show:
            grade = r.get(ind, "NA")
            subs  = SUB_COLS.get(ind, [])
            # If ANY sub-indicator is NA, show ⚪️ for the parent (data incomplete)
            if subs and any(r.get(sc, "NA") == "NA" for sc in subs):
                rec[ind] = "⚪️"
            else:
                rec[ind] = _e(grade)

        if show_sub:
            for ind in inds_to_show:
                for sc in SUB_COLS.get(ind, []):
                    rec[SUB_DISPLAY.get(sc, sc)] = _e(r.get(sc, "NA"))

        rec["Score"]           = compute_score(r)
        rec["T Score"]         = compute_tech_score(r)
        rec["F Score"]         = compute_fund_score(r)
        rec["Company Summary"]     = r.get("company_summary") or ""
        rec["Revenue Composition"] = r.get("revenue_composition") or ""
        rec["Source"]              = r.get("source") or ""
        rec["Status"]              = r.get("status") or ""
        rec["Comments"]        = r.get("comments") or ""
        rec["technical +ve"]   = r.get("tech_pos") or ""
        rec["fundamental +ve"] = r.get("fund_pos") or ""
        rec["technical -ve"]   = r.get("tech_neg") or ""
        rec["fundamental -ve"] = r.get("fund_neg") or ""

        # Rightmost: Mkt Cap, Sector, Industry, Next Earnings, Close, Change %, Last Close Date
        ticker = r.get("ticker", "")
        rec["Mkt Cap ($B)"] = _mkt_cap_b(r.get("market_cap"))
        sector, industry = si.get(ticker, ("N/A", "N/A"))
        rec["Sector"]          = sector
        rec["Industry"]        = industry
        name, desc = cm.get(ticker, ("N/A", "N/A"))
        rec["Company Name"]        = name
        rec["Company Description"] = desc
        rec["Next Earnings Date"] = ne.get(ticker, "N/A")
        rec["Next Earnings Time"] = net.get(ticker, "N/A")
        tc = tm.get(ticker, {})
        rec["Close"]           = tc.get("close")
        rec["Change %"]        = tc.get("daily_pct_change")
        rec["Last Close Date"] = str(tc.get("as_of_date") or "N/A")

        records.append(rec)

    return pd.DataFrame(records)


# ─────────────────────────────────────────────────────────────────────────────
# Save edits from data_editor
# ─────────────────────────────────────────────────────────────────────────────

def save_edits(original_rows: list[dict], edited_df: pd.DataFrame,
               include_datetime: bool = False):
    """Compare edited_df to original_rows and persist any changes."""
    orig_lookup: dict = {}
    for r in original_rows:
        key = (r["analysis_datetime"], r["ticker"])
        orig_lookup[key] = r

    # Build reverse col name map: display → DB col
    disp_to_db = {v: k for k, v in SUB_DISPLAY.items()}
    disp_to_db.update({ind: ind for ind in MAIN_IND_COLS})
    disp_to_db["Comments"]        = "comments"
    disp_to_db["Source"]          = "source"
    disp_to_db["Status"]          = "status"
    disp_to_db["Company Summary"]     = "company_summary"
    disp_to_db["Revenue Composition"] = "revenue_composition"
    disp_to_db["technical +ve"]       = "tech_pos"
    disp_to_db["fundamental +ve"] = "fund_pos"
    disp_to_db["technical -ve"]   = "tech_neg"
    disp_to_db["fundamental -ve"] = "fund_neg"

    for ticker, row in edited_df.iterrows():
        # ticker comes from the DataFrame index (set_index("Ticker"))
        if include_datetime:
            analysis_dt = row.get("Datetime", "")
        else:
            # Find the analysis_dt from original rows matching this ticker
            matches = [r for r in original_rows if r["ticker"] == ticker]
            if not matches:
                continue
            analysis_dt = matches[0]["analysis_datetime"]

        key = (analysis_dt, ticker)
        orig = orig_lookup.get(key, {})

        for col in row.index:
            if col in ("Datetime", "Score"):
                continue
            db_col = disp_to_db.get(col)
            if not db_col:
                continue

            new_val = row[col]
            # Convert emoji back to DB string for indicator cols
            if col in MAIN_IND_COLS or col in SUB_DISPLAY.values():
                new_val = EMOJI_TO_DB.get(str(new_val), str(new_val))

            update_field(analysis_dt, ticker, db_col, str(new_val) if new_val is not None else "")
            # Keep all rows for this ticker in sync when comments or status change
            if db_col == "comments":
                save_comment_for_ticker(str(ticker), str(new_val) if new_val is not None else "")
            elif db_col == "status":
                save_status_for_ticker(str(ticker), str(new_val) if new_val is not None else "")
            elif db_col == "source":
                save_source_for_ticker(str(ticker), str(new_val) if new_val is not None else "")
            elif db_col in ("company_summary", "revenue_composition", "tech_pos", "fund_pos", "tech_neg", "fund_neg"):
                save_user_field_for_ticker(str(ticker), db_col, str(new_val) if new_val is not None else "")

    # Invalidate the cached loaders so the edits show on the next rerun.
    _bump_data_version()


# ─────────────────────────────────────────────────────────────────────────────
# Column config for data_editor
# ─────────────────────────────────────────────────────────────────────────────

def make_column_config(df: pd.DataFrame) -> dict:
    config = {}
    for col in df.columns:
        if col == "#":
            config[col] = st.column_config.NumberColumn("#", format="%d", disabled=True)
        elif col in ("Ticker", "Datetime"):
            config[col] = st.column_config.TextColumn(col, disabled=True)
        elif col in MAIN_IND_COLS or col in SUB_DISPLAY.values():
            config[col] = st.column_config.SelectboxColumn(
                col, options=EMOJI_OPTIONS, required=True
            )
        elif col == "Score":
            config[col] = st.column_config.NumberColumn("Score", format="%.1f", disabled=True)
        elif col == "Source":
            config[col] = st.column_config.SelectboxColumn(
                "Source", options=SOURCE_OPTIONS, required=False
            )
        elif col == "Status":
            config[col] = st.column_config.SelectboxColumn(
                "Status", options=STATUS_OPTIONS, required=False
            )
        elif col == "Comments":
            config[col] = st.column_config.TextColumn("Comments", width="large")
        elif col in ("Company Summary", "Revenue Composition"):
            config[col] = st.column_config.TextColumn(col, width="medium")
        elif col in ("technical +ve", "fundamental +ve", "technical -ve", "fundamental -ve"):
            config[col] = st.column_config.TextColumn(col, width="medium")
        elif col == "Mkt Cap ($B)":
            config[col] = st.column_config.NumberColumn(
                "Mkt Cap ($B)", format="%.2f", disabled=True
            )
        elif col in ("Sector", "Industry", "Next Earnings Date", "Next Earnings Time", "Last Close Date"):
            config[col] = st.column_config.TextColumn(col, disabled=True)
        elif col == "Company Name":
            config[col] = st.column_config.TextColumn("Company Name", width="medium", disabled=True)
        elif col == "Company Description":
            config[col] = st.column_config.TextColumn("Company Description", width="large", disabled=True)
        elif col == "Close":
            config[col] = st.column_config.NumberColumn("Close", format="%.2f", disabled=True)
        elif col == "Change %":
            config[col] = st.column_config.NumberColumn("Change %", format="%.2f", disabled=True)
    return config


# ─────────────────────────────────────────────────────────────────────────────
# Detail section renderer
# ─────────────────────────────────────────────────────────────────────────────

def _sub_emoji(sub_checks: dict, key: str) -> str:
    v = sub_checks.get(key)
    if v is True:  return "✅"
    if v is False: return "❌"
    return "⚪️"

def _grade_to_emoji(grade: str) -> str:
    return EMOJI.get(grade.upper(), "⚪️")


def render_detail_t1(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})

    with st.expander(f"{_grade_to_emoji(grade)} T1: Daily Price & Volume — {ticker}", expanded=True):
        sub_items = [
            ("3M Daily Price Up",   sub.get("3M Daily Price Up")),
            ("3M Daily Volume Up",  sub.get("3M Daily Volume Up")),
            ("12M Daily Price Up",  sub.get("12M Daily Price Up")),
            ("12M Daily Volume Up", sub.get("12M Daily Volume Up")),
        ]
        for label, val in sub_items:
            e = "✅" if val is True else ("❌" if val is False else "⚪️")
            st.markdown(f"  {e} **{label}**")

        st.markdown("---")
        for period, key in [("3M", "3M"), ("12M", "12M")]:
            st.markdown(f"**{period} Comparison**")
            rows = [
                ("Latest Date Range",  _date_range(detail.get(f"{period} Latest Date Range"))),
                ("Prior Date Range",   _date_range(detail.get(f"{period} Prior Date Range"))),
                ("Latest Prices",      _price_list(detail.get(f"{period} Latest Prices"))),
                ("Prior Prices",       _price_list(detail.get(f"{period} Prior Prices"))),
                ("Latest Price Avg",   _num(detail.get(f"{period} Latest Price Avg"))),
                ("Prior Price Avg",    _num(detail.get(f"{period} Prior Price Avg"))),
                ("Price Change %",     _pct(detail.get(f"{period} Price Change %"))),
                ("Latest Volume Avg",  _vol(detail.get(f"{period} Latest Volume Avg"))),
                ("Prior Volume Avg",   _vol(detail.get(f"{period} Prior Volume Avg"))),
                ("Volume Change %",    _pct(detail.get(f"{period} Volume Change %"))),
            ]
            st.dataframe(pd.DataFrame(rows, columns=["Field", "Value"]),
                         width="stretch", hide_index=True)


def render_detail_t2(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})

    with st.expander(f"{_grade_to_emoji(grade)} T2: Weekly Price & Volume — {ticker}", expanded=True):
        sub_items = [
            ("3M Weekly Price Up",   sub.get("3M Weekly Price Up")),
            ("3M Weekly Volume Up",  sub.get("3M Weekly Volume Up")),
            ("12M Weekly Price Up",  sub.get("12M Weekly Price Up")),
            ("12M Weekly Volume Up", sub.get("12M Weekly Volume Up")),
        ]
        for label, val in sub_items:
            e = "✅" if val is True else ("❌" if val is False else "⚪️")
            st.markdown(f"  {e} **{label}**")

        st.markdown("---")
        for period, key in [("3M", "3M"), ("12M", "12M")]:
            st.markdown(f"**{period} Comparison**")
            rows = [
                ("Latest Date Range",  _date_range(detail.get(f"{period} Latest Date Range"))),
                ("Prior Date Range",   _date_range(detail.get(f"{period} Prior Date Range"))),
                ("Latest Prices",      _price_list(detail.get(f"{period} Latest Prices"))),
                ("Prior Prices",       _price_list(detail.get(f"{period} Prior Prices"))),
                ("Latest Price Avg",   _num(detail.get(f"{period} Latest Price Avg"))),
                ("Prior Price Avg",    _num(detail.get(f"{period} Prior Price Avg"))),
                ("Price Change %",     _pct(detail.get(f"{period} Price Change %"))),
                ("Latest Volume Avg",  _vol(detail.get(f"{period} Latest Volume Avg"))),
                ("Prior Volume Avg",   _vol(detail.get(f"{period} Prior Volume Avg"))),
                ("Volume Change %",    _pct(detail.get(f"{period} Volume Change %"))),
            ]
            st.dataframe(pd.DataFrame(rows, columns=["Field", "Value"]),
                         width="stretch", hide_index=True)


def render_detail_t3(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})

    with st.expander(f"{_grade_to_emoji(grade)} T3: MA Alignment — {ticker}", expanded=True):
        sub_items = [
            ("MA10>MA20",   sub.get("MA10>MA20")),
            ("MA20>MA50",   sub.get("MA20>MA50")),
            ("MA50>MA150",  sub.get("MA50>MA150")),
            ("MA150>MA200", sub.get("MA150>MA200")),
        ]
        for label, val in sub_items:
            e = "✅" if val is True else ("❌" if val is False else "⚪️")
            st.markdown(f"  {e} **{label}**")
        st.markdown("---")
        rows = [
            ("MA10",  _num(detail.get("MA10"))),
            ("MA20",  _num(detail.get("MA20"))),
            ("MA50",  _num(detail.get("MA50"))),
            ("MA150", _num(detail.get("MA150"))),
            ("MA200", _num(detail.get("MA200"))),
        ]
        st.dataframe(pd.DataFrame(rows, columns=["Field", "Value"]),
                     width="stretch", hide_index=True)


def render_detail_t4(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})

    with st.expander(f"{_grade_to_emoji(grade)} T4: Big Moves ≥10% (90d) — {ticker}", expanded=True):
        up_ok   = sub.get("Big Up Days (≥+10%)")
        down_ok = sub.get("No Big Down Days (≥10% down)")
        st.markdown(f"  {'✅' if up_ok is True else ('❌' if up_ok is False else '⚪️')} **Has ≥1 day +10% up** (count: {detail.get('Big Up Days Count', 0)})")
        st.markdown(f"  {'✅' if down_ok is True else ('❌' if down_ok is False else '⚪️')} **No day −10% down** (count: {detail.get('Big Down Days Count', 0)})")

        up_evts = detail.get("Big Up Events") or []
        dn_evts = detail.get("Big Down Events") or []
        if up_evts:
            st.markdown("**⬆️ Big Up Events:**")
            rows = [[ev["date"], f"{ev['pct_change']:+.1f}%",
                     _vol(ev.get("volume")), _vol(ev.get("vol_30d_avg")),
                     "✅" if ev.get("vol_above_avg") else "❌"]
                    for ev in up_evts]
            st.dataframe(pd.DataFrame(rows, columns=["Date","Change%","Volume","30d Avg Vol","Vol>Avg"]),
                         width="stretch", hide_index=True)
        if dn_evts:
            st.markdown("**⬇️ Big Down Events:**")
            rows = [[ev["date"], f"{ev['pct_change']:+.1f}%",
                     _vol(ev.get("volume")), _vol(ev.get("vol_30d_avg")),
                     "✅" if ev.get("vol_above_avg") else "❌"]
                    for ev in dn_evts]
            st.dataframe(pd.DataFrame(rows, columns=["Date","Change%","Volume","30d Avg Vol","Vol>Avg"]),
                         width="stretch", hide_index=True)


def render_detail_f1(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})
    with st.expander(f"{_grade_to_emoji(grade)} F1: Latest Quarter Profitability — {ticker}", expanded=True):
        for label, key in [("Positive Q Revenue","Positive Q Revenue"),("Positive Q EPS","Positive Q EPS")]:
            v = sub.get(key)
            e = "✅" if v is True else ("❌" if v is False else "⚪️")
            st.markdown(f"  {e} **{label}**")
        st.markdown("---")
        rows = [("Q Revenue", _millify(detail.get("Q Revenue"))), ("Q EPS", _num(detail.get("Q EPS")))]
        st.dataframe(pd.DataFrame(rows, columns=["Field","Value"]), width="stretch", hide_index=True)


def render_detail_f2(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})
    with st.expander(f"{_grade_to_emoji(grade)} F2: Latest Year Profitability — {ticker}", expanded=True):
        for label, key in [("Positive Annual Revenue","Positive Annual Revenue"),("Positive Annual EPS","Positive Annual EPS")]:
            v = sub.get(key)
            e = "✅" if v is True else ("❌" if v is False else "⚪️")
            st.markdown(f"  {e} **{label}**")
        st.markdown("---")
        rows = [("Annual Revenue", _millify(detail.get("Annual Revenue"))), ("Annual EPS", _num(detail.get("Annual EPS")))]
        st.dataframe(pd.DataFrame(rows, columns=["Field","Value"]), width="stretch", hide_index=True)


def render_detail_f3(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})
    with st.expander(f"{_grade_to_emoji(grade)} F3: Quarter YoY Growth — {ticker}", expanded=True):
        for label, key in [("Q Revenue YoY > +10%","Q Revenue YoY > +10%"),("Q EPS YoY > +30%","Q EPS YoY > +30%")]:
            v = sub.get(key)
            e = "✅" if v is True else ("❌" if v is False else "⚪️")
            st.markdown(f"  {e} **{label}**")
        st.markdown("---")
        rows = [
            ("Q Revenue YoY %",  _pct(detail.get("Q Revenue YoY %"))),
            ("Q EPS YoY %",      _pct(detail.get("Q EPS YoY %"))),
            ("Quarter End Date",  detail.get("Quarter End Date") or "N/A"),
            ("Q Revenue Source",  detail.get("Q Revenue Source") or "N/A"),
            ("Q EPS Source",      detail.get("Q EPS Source") or "N/A"),
            ("Threshold",         "Revenue > +10%  |  EPS > +30%"),
        ]
        st.dataframe(pd.DataFrame(rows, columns=["Field","Value"]), width="stretch", hide_index=True)


def render_detail_f4(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    sub   = detail.get("sub_checks", {})
    with st.expander(f"{_grade_to_emoji(grade)} F4: Annual YoY Growth — {ticker}", expanded=True):
        for label, key in [("Annual Revenue YoY > +10%","Annual Revenue YoY > +10%"),("Annual EPS YoY > +30%","Annual EPS YoY > +30%")]:
            v = sub.get(key)
            e = "✅" if v is True else ("❌" if v is False else "⚪️")
            st.markdown(f"  {e} **{label}**")
        st.markdown("---")
        rows = [
            ("Annual Revenue YoY %", _pct(detail.get("Annual Revenue YoY %"))),
            ("Annual EPS YoY %",     _pct(detail.get("Annual EPS YoY %"))),
            ("Fiscal Year End Date", detail.get("Fiscal Year End Date") or "N/A"),
            ("Annual Revenue Source",detail.get("Annual Revenue Source") or "N/A"),
            ("Annual EPS Source",    detail.get("Annual EPS Source") or "N/A"),
            ("Threshold",            "Revenue > +10%  |  EPS > +30%"),
        ]
        st.dataframe(pd.DataFrame(rows, columns=["Field","Value"]), width="stretch", hide_index=True)


def render_detail_f5(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    with st.expander(f"{_grade_to_emoji(grade)} F5: Forward PE vs Peers — {ticker}", expanded=True):
        pct_diff = detail.get("Ticker vs Median %")
        rows = [
            ("Ticker Fwd PE",       _num(detail.get("Ticker Fwd PE"))),
            ("Peer Median Fwd PE",  _num(detail.get("Peer Median Fwd PE"))),
            ("Ticker vs Median %",  _pct(pct_diff)),
            ("Peers with PE Data",  str(detail.get("Peers with PE Data", 0))),
            ("Peer Tickers",        ", ".join(detail.get("Peer Tickers") or [])),
            ("Peer Fwd PE Values",  str(detail.get("Peer Fwd PE Values") or [])),
        ]
        st.dataframe(pd.DataFrame(rows, columns=["Field","Value"]), width="stretch", hide_index=True)


def render_detail_f6(ticker: str, ind_result: dict, detail: dict):
    grade = ind_result.get("pass", "NA")
    with st.expander(f"{_grade_to_emoji(grade)} F6: P/B Ratio vs Peers — {ticker}", expanded=True):
        pct_diff = detail.get("Ticker vs Median %")
        rows = [
            ("Ticker P/B",          _num(detail.get("Ticker P/B"))),
            ("Peer Median P/B",     _num(detail.get("Peer Median P/B"))),
            ("Ticker vs Median %",  _pct(pct_diff)),
            ("Peers with P/B Data", str(detail.get("Peers with P/B Data", 0))),
            ("Peer Tickers",        ", ".join(detail.get("Peer Tickers") or [])),
            ("Peer P/B Values",     str(detail.get("Peer P/B Values") or [])),
        ]
        st.dataframe(pd.DataFrame(rows, columns=["Field","Value"]), width="stretch", hide_index=True)


DETAIL_RENDERERS = {
    "T1": render_detail_t1, "T2": render_detail_t2,
    "T3": render_detail_t3, "T4": render_detail_t4,
    "F1": render_detail_f1, "F2": render_detail_f2,
    "F3": render_detail_f3, "F4": render_detail_f4,
    "F5": render_detail_f5, "F6": render_detail_f6,
}


def render_detail_for_tickers(tickers: list[str], detail_map: dict,
                               indicators_live: dict | None = None,
                               state_key: str = "default",
                               dt_label: str | None = None):
    """Render collapsible detail tables for each ticker, with per-ticker collapse toggle."""
    collapsed_key = f"collapsed_tickers_{state_key}"
    if collapsed_key not in st.session_state:
        st.session_state[collapsed_key] = set()

    for ticker in sorted(tickers):
        is_collapsed = ticker in st.session_state[collapsed_key]

        hcol, bcol = st.columns([10, 1])
        with hcol:
            arrow = "▶" if is_collapsed else "▼"
            header = f"### {arrow} 📋 {ticker}"
            if dt_label:
                header += f"  —  {dt_label}"
            st.markdown(header)
        with bcol:
            btn_label = "Expand" if is_collapsed else "Collapse"
            if st.button(btn_label, key=f"ticker_toggle_{state_key}_{ticker}"):
                if is_collapsed:
                    st.session_state[collapsed_key].discard(ticker)
                else:
                    st.session_state[collapsed_key].add(ticker)
                st.rerun()

        if is_collapsed:
            continue

        ticker_detail = detail_map.get(ticker, {})
        ticker_inds   = indicators_live.get(ticker, {}) if indicators_live else {}

        for ind_id, renderer in DETAIL_RENDERERS.items():
            detail    = ticker_detail.get(ind_id, {})
            ind_result = ticker_inds.get(ind_id, {"pass": "NA"}) if ticker_inds else {"pass": "NA"}

            # If we don't have live results, reconstruct pass from detail (best effort)
            if not ticker_inds and detail:
                sub = detail.get("sub_checks", {})
                if sub:
                    vals = list(sub.values())
                    if any(v is None for v in vals):
                        grade = "NA"
                    elif all(v is True for v in vals):
                        grade = "PASS"
                    elif all(v is False for v in vals):
                        grade = "FAIL"
                    else:
                        grade = "PARTIAL"
                    ind_result = {"pass": grade}
                elif "Result" in detail:
                    # F5/F6 store grade directly (no sub_checks)
                    ind_result = {"pass": detail["Result"]}

            renderer(ticker, ind_result, detail)


# ─────────────────────────────────────────────────────────────────────────────
# Scan progress UI
# ─────────────────────────────────────────────────────────────────────────────

def render_scan_progress():
    prog = st.session_state.scan_progress
    if not prog:
        return

    total     = prog.get("total", 0)
    done      = prog.get("done", 0)
    current   = prog.get("current", "")
    finished  = prog.get("finished", False)
    paused    = prog.get("paused", False)

    if finished:
        failures        = prog.get("failures", {})
        rescan_total    = prog.get("rescan_total", 0)
        rescan_recovered= prog.get("rescan_recovered", 0)

        summary = f"✅ Scan complete — {done} tickers processed"
        if rescan_total:
            summary += f" | 🔄 Re-scan: {rescan_recovered}/{rescan_total} recovered"
        if failures:
            summary += f" | ⚠️ {len(failures)} still missing data"
        st.success(summary)

        if failures:
            with st.expander(f"⚠️ Data issues ({len(failures)} tickers)", expanded=False):
                for tkr, info in sorted(failures.items()):
                    reason  = info.get("reason", "unknown")
                    missing = info.get("missing", [])
                    st.markdown(f"**{tkr}** — {reason}"
                                + (f"  \n&nbsp;&nbsp;&nbsp;&nbsp;missing: `{', '.join(missing)}`"
                                   if missing else ""))
        return

    frac = done / total if total else 0
    st.progress(frac, text=f"{'⏸ PAUSED — ' if paused else ''}Processed {done}/{total} tickers"
                           + (f" | Current: {current}" if current and not paused else ""))

    col1, col2 = st.columns(2)
    with col1:
        if paused:
            if st.button("▶ Resume", key="resume_scan"):
                st.session_state.scan_pause_event.clear()
        else:
            if st.button("⏸ Pause", key="pause_scan"):
                st.session_state.scan_pause_event.set()
    with col2:
        if st.button("⏹ Stop Scan", key="stop_scan"):
            st.session_state.scan_stop_event.set()


@st.fragment(run_every=2)
def _scan_progress_autorefresh():
    """Auto-refreshes progress every 2 s without triggering a full-page rerun.

    Adopts the live progress dict from scan_state.PROC_SCAN each tick, so a
    scan started ANYWHERE -- this session's sidebar button, another session,
    or the headless auto-scan scheduler -- surfaces within 2 s in every open
    tab, without needing a full-page rerun to run the top-of-script mirror.
    Renders inside a stable container so run_every keeps firing while idle.
    """
    with _scan_state.PROC_SCAN_LOCK:
        _active = _scan_state.PROC_SCAN
    if _active is not None:
        st.session_state.scan_progress = _active.get("progress", {})
    with st.container():
        if st.session_state.scan_progress:
            render_scan_progress()


# ─────────────────────────────────────────────────────────────────────────────
# AI Detailed Analysis
# ─────────────────────────────────────────────────────────────────────────────

AI_MODEL       = "gemini-3.1-pro-preview"
AI_MAX_TICKERS = 50
AI_MAX_WORKERS = 3

_ss("ai_progress",     None)   # shared progress dict (written by bg thread)
_ss("ai_cancel_event", None)   # threading.Event to cancel
_ss("ai_thread",       None)   # background Thread


def _launch_ai_analysis(tickers: list[str]) -> None:
    """Start a background thread to run AI analysis on up to AI_MAX_TICKERS tickers."""
    from ai_analyzer import synthesize_analysis  # lazy import

    run_dt      = _now_cst()
    cancel_evt  = threading.Event()
    error_evt   = threading.Event()   # set when any error occurs → stop new tasks
    lock        = threading.Lock()
    progress: dict = {
        "done":       0,
        "total":      len(tickers),
        "active":     [],
        "run_dt":     run_dt,
        "errors":     [],       # list of "TICKER: message" strings
        "status":     "running",
    }

    def _analyze_one(ticker: str) -> None:
        # Skip if cancelled or a prior task errored
        if cancel_evt.is_set() or error_evt.is_set():
            with lock:
                progress["done"] += 1
            return
        with lock:
            progress["active"].append(ticker)
        report_status = "complete"
        try:
            report = synthesize_analysis(ticker, model=AI_MODEL)
        except Exception as e:
            err_msg = str(e)
            report  = f"Error generating analysis: {err_msg}"
            report_status = "error"
            with lock:
                progress["errors"].append(f"{ticker}: {err_msg}")
            error_evt.set()   # stop dispatching new tasks
        try:
            storage.save_ai_report(run_dt, ticker, report, AI_MODEL, status=report_status)
        except Exception:
            pass
        with lock:
            progress["done"] += 1
            if ticker in progress["active"]:
                progress["active"].remove(ticker)

    def _run_all() -> None:
        with concurrent.futures.ThreadPoolExecutor(max_workers=AI_MAX_WORKERS) as ex:
            futures = [ex.submit(_analyze_one, t) for t in tickers]
            for f in concurrent.futures.as_completed(futures):
                try:
                    f.result()
                except Exception:
                    pass
        with lock:
            progress["status"] = "done"

    st.session_state.ai_cancel_event = cancel_evt
    st.session_state.ai_progress     = progress
    t = threading.Thread(target=_run_all, daemon=True)
    st.session_state.ai_thread = t
    t.start()


@st.fragment(run_every=2)
def _ai_progress_autorefresh():
    """Auto-refreshes AI analysis progress every 2 s."""
    progress = st.session_state.get("ai_progress")
    if not progress:
        return

    status  = progress.get("status", "running")
    done    = progress.get("done", 0)
    total   = progress.get("total", 1)
    active  = progress.get("active", [])
    run_dt  = progress.get("run_dt", "")
    errors  = progress.get("errors", [])

    if status == "done":
        # When done: show a refresh button instead of auto-rerunning the full app,
        # which would clear all widget states (unsaved comments, filter thresholds, etc.)
        if not progress.get("shown"):
            progress["shown"] = True
        if errors:
            st.warning(f"⚠️ AI analysis finished with errors — {done} ticker(s) processed | Run: {run_dt}")
            with st.expander("Error details", expanded=True):
                for err_line in errors:
                    st.code(err_line)
        else:
            st.success(f"✅ AI analysis complete — {done} ticker(s) | Run: {run_dt}")
        if st.button("Clear", key="ai_clear_status"):
            st.session_state.ai_progress = None
            st.rerun(scope="app")
        return

    frac       = done / total if total else 0
    active_str = ", ".join(active) if active else "queuing…"
    is_stopped = bool(errors)   # error_evt fired → tasks being skipped
    status_txt = (f"🛑 Error — waiting for active tasks ({done}/{total})" if is_stopped
                  else f"🤖 AI analyzing… {done}/{total} complete | Active: {active_str}")
    st.progress(frac, text=status_txt)
    if errors and not is_stopped:
        pass  # already shown above
    if st.button("⏹ Cancel AI Analysis", key="ai_cancel_btn"):
        evt = st.session_state.get("ai_cancel_event")
        if evt:
            evt.set()


@st.dialog("Confirm AI Analysis")
def _ai_confirm_dialog(tickers: list[str]) -> None:
    n       = len(tickers)
    preview = ", ".join(tickers[:15]) + ("…" if n > 15 else "")
    st.markdown(
        f"**Run AI analysis on {n} ticker(s)?**\n\n"
        f"{preview}\n\n"
        f"Uses Gemini ({AI_MODEL}) with live web search. "
        f"Up to {AI_MAX_WORKERS} tickers run in parallel.",
    )
    c1, c2 = st.columns(2)
    with c1:
        if st.button("✅ Confirm", type="primary", width="stretch"):
            _launch_ai_analysis(tickers)
            del st.session_state["ai_confirm_pending"]
            st.rerun()
    with c2:
        if st.button("❌ Cancel", width="stretch"):
            del st.session_state["ai_confirm_pending"]
            st.rerun()




# ── Per-tab filter session-state key mapping ──────────────────────────────────
_TAB_FILTER_KEYS: dict[str, dict[str, str]] = {
    "latest": {
        "f_ticker_text": "latest_f_ticker_name",
        "f_sector":      "latest_f_sector",
        "f_industry":    "latest_f_industry",
        "mc_lo":         "latest_mc_lo",
        "mc_hi":         "latest_mc_hi",
        "show_sub":      "latest_show_sub",
    },
    "history": {
        "f_ticker_multi": "hist_f_tick",
        "f_dt":           "hist_f_dt",
        "f_sector":       "hist_f_sector",
        "f_industry":     "hist_f_industry",
        "mc_lo":          "hist_mc_lo",
        "mc_hi":          "hist_mc_hi",
        "show_sub":          "all_queries_show_sub",
        "only_latest":       "hist_only_latest",
        "only_latest_close": "hist_only_latest_close",
    },
}

_TAB_FILTER_DEFAULTS: dict[str, dict[str, object]] = {
    "latest": {
        "f_ticker_text": "",
        "f_sector":      [],
        "f_industry":    [],
        "mc_lo":         None,
        "mc_hi":         None,
        "show_sub":      False,
    },
    "history": {
        "f_ticker_multi": [],
        "f_dt":           [],
        "f_sector":       [],
        "f_industry":     [],
        "mc_lo":          1.0,
        "mc_hi":          None,
        "show_sub":          False,
        "only_latest":       False,
        "only_latest_close": True,
    },
}


def _tab_filter_keys(tab_id: str) -> dict:
    """Return the logical→session-state key mapping for any scan tab."""
    if tab_id in _TAB_FILTER_KEYS:
        return _TAB_FILTER_KEYS[tab_id]
    # Auto-generate for dynamic scan tabs
    return {
        "f_ticker_multi": f"{tab_id}_f_tick",
        "f_dt":           f"{tab_id}_f_dt",
        "f_sector":       f"{tab_id}_f_sector",
        "f_industry":     f"{tab_id}_f_industry",
        "mc_lo":          f"{tab_id}_mc_lo",
        "mc_hi":          f"{tab_id}_mc_hi",
        "show_sub":          f"{tab_id}_show_sub",
        "only_latest":       f"{tab_id}_only_latest",
        "only_latest_close": f"{tab_id}_only_latest_close",
    }


def _tab_extra_ss(tab_id: str, key: str) -> str:
    """Return the session-state key for extra per-tab state (sort, cust dates, etc.)."""
    if tab_id == "history":
        _hist_map = {
            "sort_col":   "sort_col_history",
            "sort_dir":   "sort_dir_history",
            "find_rank":  "find_rank_history",
            "cust_start": "hist_cust_start",
            "cust_end":   "hist_cust_end",
            "det_ticker": "det_ticker",
            "det_dt":     "det_dt",
            "emoji_editor": "all_sum_editor",
            "save_all":   "save_all",
            "ai_run":     "ai_run_history_btn",
        }
        return _hist_map.get(key, f"history_{key}")
    return f"{tab_id}_{key}"


def _register_scan_tab(tab_id: str) -> None:
    """Ensure tab_id is registered in _TAB_FILTER_KEYS/_TAB_FILTER_DEFAULTS."""
    if tab_id not in _TAB_FILTER_KEYS:
        _TAB_FILTER_KEYS[tab_id] = _tab_filter_keys(tab_id)
    if tab_id not in _TAB_FILTER_DEFAULTS:
        _TAB_FILTER_DEFAULTS[tab_id] = {
            "f_ticker_multi":    [],
            "f_dt":              [],
            "f_sector":          [],
            "f_industry":        [],
            "mc_lo":             1.0,
            "mc_hi":             None,
            "show_sub":          False,
            "only_latest":       True,
            "only_latest_close": True,
        }


def _migrate_filter_groups_global(prefs: dict) -> bool:
    """If filter_groups is in old per-tab format {tab_key: {name: group}}, flatten to {name: group}."""
    fg = prefs.get("filter_groups", {})
    if not fg:
        return False
    known_tab_ids = {"history", "latest"}
    if any(k in known_tab_ids for k in fg):
        merged: dict = {}
        for key, val in list(fg.items()):
            if key in known_tab_ids and isinstance(val, dict):
                merged.update(val)
            elif key not in known_tab_ids:
                merged[key] = val
        prefs["filter_groups"] = merged
        return True
    return False


def _copy_tab_settings(src_id: str, dst_id: str) -> None:
    """Copy all filter/column/sort session state from src_id tab to dst_id tab."""
    src_tk = _tab_filter_keys(src_id)
    dst_tk = _tab_filter_keys(dst_id)
    # Filter keys
    for lk in src_tk:
        src_k = src_tk[lk]
        dst_k = dst_tk[lk]
        if src_k in st.session_state:
            st.session_state[dst_k] = copy.deepcopy(st.session_state[src_k])
    # Indicator filter values per ind
    for ind in MAIN_IND_COLS:
        sk = f"filt_vals_{src_id}_{ind}"
        if sk in st.session_state:
            st.session_state[f"filt_vals_{dst_id}_{ind}"] = copy.deepcopy(st.session_state[sk])
    # filt_inds
    sk = f"filt_inds_{src_id}"
    if sk in st.session_state:
        st.session_state[f"filt_inds_{dst_id}"] = copy.deepcopy(st.session_state[sk])
    # Column filter rows (id list + counter + every per-row widget key)
    for _base in [f"col_filt_rows_{src_id}", f"col_filt_nextid_{src_id}"]:
        if _base in st.session_state:
            st.session_state[_base.replace(src_id, dst_id, 1)] = copy.deepcopy(
                st.session_state[_base])
    for rid in st.session_state.get(f"col_filt_rows_{src_id}", []):
        for field in _COL_FILTER_ROW_FIELDS:
            sk = f"col_filt_{field}_{src_id}_{rid}"
            if sk in st.session_state:
                st.session_state[f"col_filt_{field}_{dst_id}_{rid}"] = copy.deepcopy(
                    st.session_state[sk])
    # Column group selection
    for sfx in [f"val_cols_{src_id}", f"_val_cols_shadow_{src_id}"]:
        if sfx in st.session_state:
            st.session_state[sfx.replace(src_id, dst_id)] = copy.deepcopy(st.session_state[sfx])
    # Sort + cust dates
    for key in ["sort_col", "sort_dir", "cust_start", "cust_end"]:
        sk = _tab_extra_ss(src_id, key)
        if sk in st.session_state:
            st.session_state[_tab_extra_ss(dst_id, key)] = copy.deepcopy(st.session_state[sk])
    # Trigger config
    for _trig_key in [
        f"{src_id}_trig_start_conds", f"{src_id}_trig_start_logic",
        f"{src_id}_trig_end_conds",   f"{src_id}_trig_end_logic",
    ]:
        if _trig_key in st.session_state:
            st.session_state[_trig_key.replace(src_id, dst_id, 1)] = copy.deepcopy(
                st.session_state[_trig_key]
            )


# ─────────────────────────────────────────────────────────────────────────────
# Trigger conditions UI
# ─────────────────────────────────────────────────────────────────────────────

def _trig_load_defaults(tab_id: str) -> None:
    """Initialise trigger ss from user_prefs (called once per tab per session)."""
    init_key = f"_trig_init_{tab_id}"
    if st.session_state.get(init_key):
        return
    prefs = _load_prefs()
    trig: dict = {}
    # Look in scan_tabs list first
    for tc in prefs.get("scan_tabs", []):
        if tc.get("id") == tab_id:
            trig = tc.get("trigger_config", {})
            break
    # Fallback: global trigger_configs dict (used for tabs not in scan_tabs list)
    if not trig:
        trig = prefs.get("trigger_configs", {}).get(tab_id, {})
    st.session_state[f"{tab_id}_trig_start_conds"] = trig.get("start_conditions", [])
    st.session_state[f"{tab_id}_trig_start_logic"] = trig.get("start_logic", "AND")
    st.session_state[f"{tab_id}_trig_end_conds"]   = trig.get("end_conditions", [])
    st.session_state[f"{tab_id}_trig_end_logic"]   = trig.get("end_logic", "AND")
    st.session_state[init_key] = True


def _render_cond_list(tab_id: str, prefix: str, label: str) -> None:
    """Render an editable condition list (start or end) for tab_id.

    prefix is 'tsc' for start-conditions, 'tec' for end-conditions.
    ids_key  = f"{tab_id}_{prefix}_ids"   — list of UUID hex strings
    For each uuid: ss keys are f"{tab_id}_{prefix}_{uuid}_field" etc.
    """
    ids_key = f"{tab_id}_{prefix}_ids"
    field_display_list = list(TRIG_FIELD_OPTIONS.keys())

    # Bootstrap id list from stored conds if not yet in ss
    if ids_key not in st.session_state:
        conds_key = f"{tab_id}_trig_start_conds" if prefix == "tsc" else f"{tab_id}_trig_end_conds"
        stored = st.session_state.get(conds_key, [])
        ids = []
        for c in stored:
            uid = c.get("_key") or __import__("uuid").uuid4().hex
            # Always store display name in ss (convert from internal if needed)
            internal = c.get("field", "daily_px_pct")
            disp = TRIG_FIELD_DISPLAY.get(internal, field_display_list[0])
            st.session_state[f"{tab_id}_{prefix}_{uid}_field"] = disp
            st.session_state[f"{tab_id}_{prefix}_{uid}_op"]    = c.get("op", ">")
            st.session_state[f"{tab_id}_{prefix}_{uid}_val"]   = float(c.get("value", 0))
            ids.append(uid)
        st.session_state[ids_key] = ids

    ids: list[str] = list(st.session_state[ids_key])
    to_delete = None

    st.markdown(f"**{label}**")
    for uid in ids:
        c1, c2, c3, c4 = st.columns([3, 1.5, 2, 0.5])
        with c1:
            # ss stores display name; fall back to first option if stale
            cur_disp = st.session_state.get(f"{tab_id}_{prefix}_{uid}_field", field_display_list[0])
            if cur_disp not in field_display_list:
                cur_disp = TRIG_FIELD_DISPLAY.get(cur_disp, field_display_list[0])
            fidx = field_display_list.index(cur_disp) if cur_disp in field_display_list else 0
            st.selectbox("Field", field_display_list, index=fidx,
                         key=f"{tab_id}_{prefix}_{uid}_field",
                         label_visibility="collapsed")
        with c2:
            cur_op = st.session_state.get(f"{tab_id}_{prefix}_{uid}_op", ">")
            oidx = TRIG_OP_OPTIONS.index(cur_op) if cur_op in TRIG_OP_OPTIONS else 0
            st.selectbox("Op", TRIG_OP_OPTIONS, index=oidx,
                         key=f"{tab_id}_{prefix}_{uid}_op",
                         label_visibility="collapsed")
        with c3:
            cur_val = float(st.session_state.get(f"{tab_id}_{prefix}_{uid}_val", 0))
            st.number_input("Val", value=cur_val, format="%.1f", step=1.0,
                            key=f"{tab_id}_{prefix}_{uid}_val",
                            label_visibility="collapsed")
        with c4:
            if st.button("✕", key=f"{tab_id}_{prefix}_{uid}_del"):
                to_delete = uid

    if to_delete:
        ids.remove(to_delete)
        st.session_state[ids_key] = ids
        st.rerun()

    if st.button(f"＋ Add condition", key=f"{tab_id}_{prefix}_add"):
        uid = __import__("uuid").uuid4().hex
        st.session_state[f"{tab_id}_{prefix}_{uid}_field"] = field_display_list[0]
        st.session_state[f"{tab_id}_{prefix}_{uid}_op"]    = ">"
        st.session_state[f"{tab_id}_{prefix}_{uid}_val"]   = 0.0
        ids.append(uid)
        st.session_state[ids_key] = ids
        st.rerun()


def _read_cond_list(tab_id: str, prefix: str) -> list[dict]:
    """Read current condition list from widget session state."""
    ids_key = f"{tab_id}_{prefix}_ids"
    ids: list[str] = st.session_state.get(ids_key, [])
    conds = []
    for uid in ids:
        field_disp = st.session_state.get(f"{tab_id}_{prefix}_{uid}_field", "daily_px_pct")
        field      = TRIG_FIELD_OPTIONS.get(field_disp, field_disp)
        op         = st.session_state.get(f"{tab_id}_{prefix}_{uid}_op", ">")
        val        = float(st.session_state.get(f"{tab_id}_{prefix}_{uid}_val", 0))
        conds.append({"_key": uid, "field": field, "op": op, "value": val})
    return conds


def _render_trigger_ui(tab_id: str) -> bool:
    """Render ⚡ Trigger Conditions expander.

    Returns True if start conditions are currently configured (non-empty).
    Saves config to user_prefs when Apply is clicked.
    """
    _trig_load_defaults(tab_id)

    with st.expander("⚡ Trigger Conditions"):
        # ── Start conditions ──────────────────────────────────────────────────
        logic_options = ["AND", "OR"]
        start_logic = st.radio(
            "Start logic", logic_options, horizontal=True,
            index=logic_options.index(
                st.session_state.get(f"{tab_id}_trig_start_logic", "AND")
            ),
            key=f"{tab_id}_trig_start_logic",
        )
        _render_cond_list(tab_id, "tsc", "Start Trigger (latest date where conditions are met)")

        st.divider()

        # ── End conditions ────────────────────────────────────────────────────
        st.caption("End Trigger — leave blank to use each ticker's latest available date")
        end_logic = st.radio(
            "End logic", logic_options, horizontal=True,
            index=logic_options.index(
                st.session_state.get(f"{tab_id}_trig_end_logic", "AND")
            ),
            key=f"{tab_id}_trig_end_logic",
        )
        _render_cond_list(tab_id, "tec", "End Trigger (latest date where conditions are met)")

        st.divider()

        # ── Apply button ──────────────────────────────────────────────────────
        if st.button("⚡ Apply Trigger", key=f"{tab_id}_trig_apply_btn", type="primary"):
            start_conds = _read_cond_list(tab_id, "tsc")
            end_conds   = _read_cond_list(tab_id, "tec")
            # Persist to user_prefs
            prefs = _load_prefs()
            saved = False
            for tc in prefs.get("scan_tabs", []):
                if tc.get("id") == tab_id:
                    tc["trigger_config"] = {
                        "start_conditions": start_conds,
                        "start_logic": start_logic,
                        "end_conditions": end_conds,
                        "end_logic": end_logic,
                    }
                    saved = True
                    break
            if not saved:
                # tab not yet in prefs (e.g. "history" tab) — store globally
                prefs.setdefault("trigger_configs", {})[tab_id] = {
                    "start_conditions": start_conds,
                    "start_logic": start_logic,
                    "end_conditions": end_conds,
                    "end_logic": end_logic,
                }
            _save_prefs(prefs)
            # Update ss so computation uses the latest values immediately
            st.session_state[f"{tab_id}_trig_start_conds"] = start_conds
            st.session_state[f"{tab_id}_trig_end_conds"]   = end_conds

    # Return True if start conditions are active
    start_conds_live = _read_cond_list(tab_id, "tsc")
    return bool(start_conds_live)


def _actually_clear_filter_keys(tab_key: str) -> None:
    """Reset all filter session state keys for tab_key. Call before widgets render."""
    defaults = _TAB_FILTER_DEFAULTS.get(tab_key, {})
    mapping  = _TAB_FILTER_KEYS.get(tab_key, {})
    for logical_key, ss_key in mapping.items():
        st.session_state[ss_key] = defaults.get(logical_key)
    st.session_state[f"filt_inds_{tab_key}"] = []
    for ind in MAIN_IND_COLS:
        k = f"filt_vals_{tab_key}_{ind}"
        if k in st.session_state:
            del st.session_state[k]
    # Clear column filter rows + all per-row widget keys (also sweeps any
    # legacy per-column keys, which share the same col_filt_{field}_ prefixes).
    st.session_state[f"col_filt_rows_{tab_key}"]   = []
    st.session_state[f"col_filt_nextid_{tab_key}"] = 0
    st.session_state.pop(f"col_filt_cols_{tab_key}", None)  # legacy multiselect key
    stale = [k for k in st.session_state
             if any(k.startswith(f"col_filt_{f}_{tab_key}_") for f in _COL_FILTER_ROW_FIELDS)]
    for k in stale:
        del st.session_state[k]


def _actually_apply_filter_group(tab_key: str, group: dict) -> None:
    """Apply a saved filter group dict to session state. Call before widgets render."""
    mapping  = _TAB_FILTER_KEYS.get(tab_key, {})
    defaults = _TAB_FILTER_DEFAULTS.get(tab_key, {})
    _list_keys = {"f_ticker_multi", "f_dt", "f_sector", "f_industry"}
    for logical_key, ss_key in mapping.items():
        if logical_key in group:
            val = group[logical_key]
        else:
            # Key absent from old saved group — use registered default so widgets never get None
            val = defaults.get(logical_key)
        if val is None and logical_key in _list_keys:
            val = []
        st.session_state[ss_key] = val
    st.session_state[f"filt_inds_{tab_key}"] = group.get("selected_inds", [])
    for ind, vals in group.get("ind_vals", {}).items():
        st.session_state[f"filt_vals_{tab_key}_{ind}"] = vals
    # Column filter — clear any existing rows, then load from the saved group
    # (new col_filt_conditions format, or migrated legacy per-column format).
    for _k in [k for k in st.session_state
               if any(k.startswith(f"col_filt_{f}_{tab_key}_") for f in _COL_FILTER_ROW_FIELDS)]:
        del st.session_state[_k]
    _load_col_filter_conditions(tab_key, _col_filter_conditions_from_group(group))


def _queue_filter_clear(tab_key: str) -> None:
    """Queue a filter clear to be applied before next widget render."""
    st.session_state[f"_pending_filt_clear_{tab_key}"] = True


def _queue_filter_group(tab_key: str, group: dict) -> None:
    """Queue a filter group load to be applied before next widget render."""
    st.session_state[f"_pending_filt_group_{tab_key}"] = group


def _process_pending_ops() -> None:
    """Apply any pending filter/column ops. Must be called before any widgets render."""
    _active_ids = [t["id"] for t in _load_prefs().get("scan_tabs", [{"id": "history"}])]
    # "etf" is a non-stock filter tab (its own group namespace) — include it so
    # its queued group-load / clear ops are applied before widgets render.
    for tab_key in list(set(list(_TAB_FILTER_KEYS.keys()) + _active_ids + ["etf"])):
        # Filter pending ops
        clear_key = f"_pending_filt_clear_{tab_key}"
        group_key = f"_pending_filt_group_{tab_key}"
        if st.session_state.pop(clear_key, False):
            _actually_clear_filter_keys(tab_key)
        if group_key in st.session_state:
            _actually_apply_filter_group(tab_key, st.session_state.pop(group_key))
        # Column group pending ops
        col_cols_key = f"_pending_col_cols_{tab_key}"
        if col_cols_key in st.session_state:
            cols = st.session_state.pop(col_cols_key)
            st.session_state[f"val_cols_{tab_key}"] = cols
            st.session_state[f"_val_cols_shadow_{tab_key}"] = cols


# ── Column-value filter rows ──────────────────────────────────────────────────
# Each row is one condition. A column may appear in multiple rows so it can be
# compared against different values/columns (e.g. Close >= 1.1*SMA50 AND
# Close <= 1.3*SMA200). Rows are identified by a stable integer id in
# session_state[f"col_filt_rows_{tab}"]; per-row widget keys are
# f"col_filt_{field}_{tab}_{rid}" for field in _COL_FILTER_ROW_FIELDS.
# "numval" is the numeric number_input; "dateval" is the date text_input. They
# are kept separate so a row whose column switches numeric<->date never feeds a
# float into a text_input (which raises in Streamlit).
_COL_FILTER_ROW_FIELDS = ("col", "op", "numval", "dateval", "catvals", "textval",
                          "mode", "col2", "factor", "offset")


def _cf_get(tab_key: str, rid, field, default=None):
    return st.session_state.get(f"col_filt_{field}_{tab_key}_{rid}", default)


def _col_filter_row_ids(tab_key: str) -> list:
    return list(st.session_state.get(f"col_filt_rows_{tab_key}", []))


def _build_col_row_spec(tab_key: str, rid):
    """Return (col, spec) for one filter row, or (None, None) if incomplete."""
    col = _cf_get(tab_key, rid, "col")
    if not col:
        return None, None
    if col in _COL_FILTER_EMOJI or col in _COL_FILTER_TEXT_CAT:
        catvals = _cf_get(tab_key, rid, "catvals", [])
        if catvals:
            return col, {"type": "cat", "vals": set(catvals)}
    elif col in _COL_FILTER_TEXT_SEARCH:
        val = _cf_get(tab_key, rid, "textval", "")
        if val:
            return col, {"type": "text", "val": val}
    elif col in _COL_FILTER_DATES:
        op   = _cf_get(tab_key, rid, "op", ">=")
        mode = _cf_get(tab_key, rid, "mode", "vs value")
        if mode == "vs column":
            col2 = _cf_get(tab_key, rid, "col2")
            if col2:
                return col, {"type": "datecol", "op": op, "col2": col2}
        else:
            val = _cf_get(tab_key, rid, "dateval", "")
            if val:
                return col, {"type": "date", "op": op, "val": str(val)}
    else:
        op   = _cf_get(tab_key, rid, "op", ">=")
        mode = _cf_get(tab_key, rid, "mode", "vs value")
        if mode == "vs column":
            col2 = _cf_get(tab_key, rid, "col2")
            if col2:
                return col, {"type": "numcol", "op": op, "col2": col2,
                             "factor": float(_cf_get(tab_key, rid, "factor", 1.0) or 1.0),
                             "offset": float(_cf_get(tab_key, rid, "offset", 0.0) or 0.0)}
        else:
            val = _cf_get(tab_key, rid, "numval")
            if val is not None:
                return col, {"type": "num", "op": op, "val": float(val)}
    return None, None


def _build_col_filter(tab_key: str) -> list:
    """List of (col, spec) for all complete filter rows, in display order."""
    out = []
    for rid in _col_filter_row_ids(tab_key):
        col, spec = _build_col_row_spec(tab_key, rid)
        if spec is not None:
            out.append((col, spec))
    return out


def _active_filter_columns(tab_key: str) -> list:
    """Columns referenced by any filter row (primary col + comparison col2)."""
    cols: list = []
    for rid in _col_filter_row_ids(tab_key):
        for fld in ("col", "col2"):
            c = _cf_get(tab_key, rid, fld)
            if c and c not in cols:
                cols.append(c)
    return cols


def _col_filter_conditions_snapshot(tab_key: str) -> list:
    """Serialise current filter rows to a list of plain-dict conditions."""
    conditions = []
    for rid in _col_filter_row_ids(tab_key):
        col = _cf_get(tab_key, rid, "col")
        if not col:
            continue
        cond = {"col": col}
        if col in _COL_FILTER_EMOJI or col in _COL_FILTER_TEXT_CAT:
            cond["catvals"] = _cf_get(tab_key, rid, "catvals", [])
        elif col in _COL_FILTER_TEXT_SEARCH:
            cond["textval"] = _cf_get(tab_key, rid, "textval", "")
        elif col in _COL_FILTER_DATES:
            cond["op"]      = _cf_get(tab_key, rid, "op", ">=")
            cond["mode"]    = _cf_get(tab_key, rid, "mode", "vs value")
            cond["col2"]    = _cf_get(tab_key, rid, "col2")
            cond["dateval"] = _cf_get(tab_key, rid, "dateval", "")
        else:
            cond["op"]     = _cf_get(tab_key, rid, "op", ">=")
            cond["numval"] = _cf_get(tab_key, rid, "numval")
            cond["mode"]   = _cf_get(tab_key, rid, "mode", "vs value")
            cond["col2"]   = _cf_get(tab_key, rid, "col2")
            cond["factor"] = _cf_get(tab_key, rid, "factor", 1.0)
            cond["offset"] = _cf_get(tab_key, rid, "offset", 0.0)
        conditions.append(cond)
    return conditions


def _col_filter_conditions_from_group(group: dict) -> list:
    """Read a saved group's column filters as a conditions list, migrating the
    legacy per-column format (col_filt_cols + _cf*_{col}) when needed."""
    conditions = group.get("col_filt_conditions")
    if conditions is not None:
        return conditions
    conditions = []
    for col in group.get("col_filt_cols", []):
        cond = {"col": col}
        if col in _COL_FILTER_EMOJI or col in _COL_FILTER_TEXT_CAT:
            cond["catvals"] = group.get(f"_cfcatvals_{col}", [])
        elif col in _COL_FILTER_TEXT_SEARCH:
            cond["textval"] = group.get(f"_cftextval_{col}", "")
        elif col in _COL_FILTER_DATES:
            cond["op"]      = group.get(f"_cfop_{col}", ">=")
            cond["mode"]    = group.get(f"_cfmode_{col}", "vs value")
            cond["col2"]    = group.get(f"_cfcol2_{col}")
            cond["dateval"] = group.get(f"_cfval_{col}") or ""  # legacy date value
        else:
            cond["op"]     = group.get(f"_cfop_{col}", ">=")
            cond["numval"] = group.get(f"_cfval_{col}")
            cond["mode"]   = group.get(f"_cfmode_{col}", "vs value")
            cond["col2"]   = group.get(f"_cfcol2_{col}")
            cond["factor"] = group.get(f"_cffactor_{col}", 1.0)
            cond["offset"] = group.get(f"_cfoffset_{col}", 0.0)
        conditions.append(cond)
    return conditions


def _load_col_filter_conditions(tab_key: str, conditions: list) -> None:
    """Populate row session state from a conditions list. Call before widgets."""
    rids = list(range(len(conditions)))
    for rid, cond in zip(rids, conditions):
        st.session_state[f"col_filt_col_{tab_key}_{rid}"]     = cond.get("col")
        st.session_state[f"col_filt_catvals_{tab_key}_{rid}"] = cond.get("catvals", [])
        st.session_state[f"col_filt_textval_{tab_key}_{rid}"] = cond.get("textval", "")
        st.session_state[f"col_filt_op_{tab_key}_{rid}"]      = cond.get("op", ">=")
        st.session_state[f"col_filt_numval_{tab_key}_{rid}"]  = cond.get("numval")
        st.session_state[f"col_filt_dateval_{tab_key}_{rid}"] = cond.get("dateval", "")
        st.session_state[f"col_filt_mode_{tab_key}_{rid}"]    = cond.get("mode", "vs value")
        st.session_state[f"col_filt_col2_{tab_key}_{rid}"]    = cond.get("col2")
        st.session_state[f"col_filt_factor_{tab_key}_{rid}"]  = cond.get("factor", 1.0) or 1.0
        st.session_state[f"col_filt_offset_{tab_key}_{rid}"]  = cond.get("offset", 0.0) or 0.0
    st.session_state[f"col_filt_rows_{tab_key}"]   = rids
    st.session_state[f"col_filt_nextid_{tab_key}"] = len(rids)


def _snapshot_filter_group(tab_key: str) -> dict:
    """Snapshot current filter state into a serialisable dict."""
    mapping = _TAB_FILTER_KEYS.get(tab_key, {})
    group: dict = {}
    for logical_key, ss_key in mapping.items():
        group[logical_key] = st.session_state.get(ss_key)
    group["selected_inds"] = list(st.session_state.get(f"filt_inds_{tab_key}", []))
    ind_vals: dict[str, list] = {}
    for ind in group["selected_inds"]:
        k = f"filt_vals_{tab_key}_{ind}"
        ind_vals[ind] = st.session_state.get(k, ["PASS"])
    group["ind_vals"] = ind_vals
    # Column filter snapshot — list of condition rows (a column may repeat)
    group["col_filt_conditions"] = _col_filter_conditions_snapshot(tab_key)
    return group


def render_indicator_filter(
    tab_key: str,
    *,
    filterable_cols: list[str] | None = None,
    numeric_cols: list[str] | None = None,
    show_indicator_filter: bool = True,
    show_filter_groups: bool = True,
    groups_key: str = "filter_groups",
    default_key: str = "filter_default",
) -> tuple[dict[str, set[str]], list]:
    """
    Renders per-indicator value filter UI inline.
    Returns (ind_filters, col_filter):
      ind_filters: {indicator_id: set_of_accepted_values} for active filters only.
      col_filter:  list of (col_name, {"type":..., ...}) condition rows; a column
                   may appear more than once (compared to different values/cols).
    Includes clear/reset buttons, a filter group manager, and column value filter.

    Optional params let a non-stock screen (e.g. the ETF tab) reuse the generic
    column-value filter with its own column set:
      filterable_cols  — column picker options (default: stock `_FILTERABLE_COLS`).
      numeric_cols     — pickable "second column" for column-vs-column numeric
                         compares (default: stock `_NUMERIC_FILTER_COLS`).
      show_indicator_filter — render the T1–F6 PASS/FAIL section (stock-only).
      show_filter_groups    — render the saved-filter-group manager (stock-only).
    """
    filterable_cols = filterable_cols if filterable_cols is not None else _FILTERABLE_COLS
    numeric_cols = numeric_cols if numeric_cols is not None else _NUMERIC_FILTER_COLS
    # ── Auto-load custom default group (once per session per tab) ─────────────
    _loaded_key = f"filt_group_loaded_{tab_key}"
    if show_filter_groups and _loaded_key not in st.session_state:
        prefs = _load_prefs()
        if groups_key == "filter_groups":       # legacy migration is stock-only
            _migrate_filter_groups_global(prefs)
        fd = prefs.get(default_key, {}).get(tab_key)
        fg = prefs.get(groups_key, {})
        st.session_state[_loaded_key] = True
        if fd and fd in fg:
            _queue_filter_group(tab_key, fg[fd])
            st.rerun()

    # ── Indicator filter (stock T1–F6 PASS/FAIL; N/A for ETFs) ─────────────────
    ind_filters: dict[str, set[str]] = {}
    if show_indicator_filter:
        st.markdown("**Filter by Indicator Values**")
        selected_inds = st.multiselect(
            "Filter on indicators:",
            options=MAIN_IND_COLS,
            key=f"filt_inds_{tab_key}",
            label_visibility="collapsed",
            placeholder="Select indicators to filter by value…",
        )
        if selected_inds:
            vcols = st.columns(min(len(selected_inds), 5))
            for i, ind in enumerate(selected_inds):
                with vcols[i % 5]:
                    vals = st.multiselect(
                        f"{ind}:",
                        options=["PASS", "PARTIAL", "FAIL", "NA"],
                        default=["PASS"],
                        format_func=lambda v: f"{EMOJI.get(v, v)} {v}",
                        key=f"filt_vals_{tab_key}_{ind}",
                    )
                    if vals:
                        ind_filters[ind] = set(vals)

    # ── Column value filter (list of condition rows; a column may repeat) ───────
    st.markdown("**Filter by Column Values**")
    st.caption("Each row is one condition. Add the same column more than once to "
               "compare it against different values or columns (all conditions "
               "combine with AND).")
    st.session_state.setdefault(f"col_filt_rows_{tab_key}", [])
    st.session_state.setdefault(f"col_filt_nextid_{tab_key}", 0)
    _rows = st.session_state[f"col_filt_rows_{tab_key}"]
    for rid in list(_rows):
      # Keyed container anchors each row so its internal st.columns child-count
      # change (vs value ↔ vs column) stays isolated and doesn't shift the
      # downstream Sort/checkbox rows (which would leave a ghost/overlap copy).
      with st.container(key=f"colfilt_row_{tab_key}_{rid}"):
        _hc1, _hc2 = st.columns([5, 1])
        with _hc1:
            col = st.selectbox(f"col_{rid}", options=filterable_cols, index=None,
                               key=f"col_filt_col_{tab_key}_{rid}",
                               placeholder="Select column…", label_visibility="collapsed")
        with _hc2:
            if st.button("🗑", key=f"col_filt_del_{tab_key}_{rid}",
                         help="Remove this condition"):
                st.session_state[f"col_filt_rows_{tab_key}"] = [x for x in _rows if x != rid]
                for _f in _COL_FILTER_ROW_FIELDS:
                    st.session_state.pop(f"col_filt_{_f}_{tab_key}_{rid}", None)
                st.rerun()
        if not col:
            continue
        if col in _COL_FILTER_EMOJI:
            st.multiselect(f"vals_{rid}", options=["✅", "❌", "⚪️"],
                           key=f"col_filt_catvals_{tab_key}_{rid}",
                           label_visibility="collapsed")
        elif col in _COL_FILTER_TEXT_CAT:
            st.multiselect(f"vals_{rid}", options=_COL_FILTER_TEXT_CAT[col],
                           key=f"col_filt_catvals_{tab_key}_{rid}",
                           label_visibility="collapsed")
        elif col in _COL_FILTER_TEXT_SEARCH:
            st.text_input(f"contains_{rid}", key=f"col_filt_textval_{tab_key}_{rid}",
                          placeholder="contains… (case-insensitive)",
                          label_visibility="collapsed")
        elif col in _COL_FILTER_DATES:
            _dmode = st.radio(f"mode_{rid}", ["vs value", "vs column"],
                              horizontal=True, key=f"col_filt_mode_{tab_key}_{rid}",
                              label_visibility="collapsed")
            dc1, dc2 = st.columns([1, 3])
            with dc1:
                st.selectbox(f"op_{rid}", options=_COL_FILTER_OPS,
                             key=f"col_filt_op_{tab_key}_{rid}",
                             label_visibility="collapsed")
            with dc2:
                if _dmode == "vs column":
                    st.selectbox(f"col2_{rid}",
                                 options=[c for c in sorted(_COL_FILTER_DATES) if c != col],
                                 key=f"col_filt_col2_{tab_key}_{rid}", index=None,
                                 placeholder="compare to date column…",
                                 label_visibility="collapsed")
                else:
                    st.text_input(f"dval_{rid}", key=f"col_filt_dateval_{tab_key}_{rid}",
                                  label_visibility="collapsed", placeholder="YYYY-MM-DD")
        else:
            _nmode = st.radio(f"mode_{rid}", ["vs value", "vs column"],
                              horizontal=True, key=f"col_filt_mode_{tab_key}_{rid}",
                              label_visibility="collapsed")
            if _nmode == "vs column":
                nc1, nc2, nc3, nc4 = st.columns([1, 1, 3, 1])
                with nc1:
                    st.selectbox(f"op_{rid}", options=_COL_FILTER_OPS,
                                 key=f"col_filt_op_{tab_key}_{rid}",
                                 label_visibility="collapsed")
                with nc2:
                    st.number_input(f"factor_{rid}", value=1.0, step=0.1,
                                    key=f"col_filt_factor_{tab_key}_{rid}",
                                    label_visibility="collapsed", help="× second column")
                with nc3:
                    st.selectbox(f"col2_{rid}",
                                 options=[c for c in numeric_cols if c != col],
                                 key=f"col_filt_col2_{tab_key}_{rid}", index=None,
                                 placeholder="× column…", label_visibility="collapsed")
                with nc4:
                    st.number_input(f"offset_{rid}", value=0.0, step=1.0,
                                    key=f"col_filt_offset_{tab_key}_{rid}",
                                    label_visibility="collapsed", help="+ offset")
            else:
                nc1, nc2 = st.columns([1, 3])
                with nc1:
                    st.selectbox(f"op_{rid}", options=_COL_FILTER_OPS,
                                 key=f"col_filt_op_{tab_key}_{rid}",
                                 label_visibility="collapsed")
                with nc2:
                    st.number_input(f"val_{rid}", key=f"col_filt_numval_{tab_key}_{rid}",
                                    label_visibility="collapsed", value=None,
                                    placeholder="numeric value")
    if st.button("➕ Add condition", key=f"col_filt_add_{tab_key}"):
        _nid = st.session_state[f"col_filt_nextid_{tab_key}"]
        st.session_state[f"col_filt_nextid_{tab_key}"] = _nid + 1
        st.session_state[f"col_filt_rows_{tab_key}"] = _rows + [_nid]
        st.rerun()

    # Build col_filter: list of (col, spec) for all complete rows
    col_filter = _build_col_filter(tab_key)

    # ── Custom filter groups manager (stock tabs only) ────────────────────────
    if show_filter_groups:
      with st.expander("Manage filter groups"):
        prefs = _load_prefs()
        if groups_key == "filter_groups":       # legacy migration is stock-only
            _migrate_filter_groups_global(prefs)
        fg = prefs.setdefault(groups_key, {})
        fd = prefs.get(default_key, {}).get(tab_key)
        group_names = list(fg.keys())

        if fd:
            st.caption(f"Default group: **{fd}**")

        # Save current filters as a named group
        sg1, sg2 = st.columns([3, 1])
        with sg1:
            save_name = st.text_input(
                "Save current filters as group name:",
                key=f"filt_save_name_{tab_key}",
                label_visibility="collapsed",
                placeholder="Group name…",
            )
        with sg2:
            if st.button("Save", key=f"filt_save_{tab_key}"):
                if save_name:
                    fg[save_name] = _snapshot_filter_group(tab_key)
                    _save_prefs(prefs)
                    st.success(f"Saved '{save_name}'")
                    st.rerun()
                else:
                    st.warning("Enter a group name first.")

        # Load / Set default / Rename / Delete existing groups
        if group_names:
            gg1, gg2, gg3, gg4 = st.columns([3, 1, 1, 1])
            with gg1:
                sel_group = st.selectbox(
                    "Group:", options=group_names,
                    key=f"filt_sel_group_{tab_key}",
                    label_visibility="collapsed",
                )
            with gg2:
                if st.button("Load", key=f"filt_load_{tab_key}"):
                    _queue_filter_group(tab_key, fg[sel_group])
                    st.rerun()
            with gg3:
                if st.button("Update", key=f"filt_update_{tab_key}"):
                    fg[sel_group] = _snapshot_filter_group(tab_key)
                    _save_prefs(prefs)
                    st.success(f"Updated '{sel_group}'")
                    st.rerun()
            with gg4:
                if st.button("Set default", key=f"filt_setdef_{tab_key}"):
                    prefs.setdefault(default_key, {})[tab_key] = sel_group
                    _save_prefs(prefs)
                    st.success(f"'{sel_group}' set as default")
                    st.rerun()
            rn1, rn2, rn3 = st.columns([3, 1, 1])
            with rn1:
                filt_new_name = st.text_input(
                    "Rename to:",
                    key=f"filt_rename_val_{tab_key}",
                    label_visibility="collapsed",
                    placeholder="New name…",
                )
            with rn2:
                if st.button("Rename", key=f"filt_rename_{tab_key}"):
                    new_n = filt_new_name.strip()
                    if new_n and new_n != sel_group:
                        fg[new_n] = fg.pop(sel_group)
                        if prefs.get(default_key, {}).get(tab_key) == sel_group:
                            prefs[default_key][tab_key] = new_n
                        _save_prefs(prefs)
                        st.rerun()
            with rn3:
                if st.button("Delete", key=f"filt_del_{tab_key}"):
                    fg.pop(sel_group, None)
                    if prefs.get(default_key, {}).get(tab_key) == sel_group:
                        prefs[default_key].pop(tab_key, None)
                    _save_prefs(prefs)
                    st.rerun()
        else:
            st.caption("No saved groups yet.")

    # ── Action buttons (after manage groups) ──────────────────────────────────
    bc1, bc2 = st.columns(2)
    with bc1:
        if st.button("Clear all filters", key=f"filt_clear_{tab_key}"):
            _queue_filter_clear(tab_key)
            st.rerun()
    if show_filter_groups:
        with bc2:
            if st.button("Reset to default", key=f"filt_reset_{tab_key}"):
                _queue_filter_clear(tab_key)
                st.rerun()

    return ind_filters, col_filter


def apply_indicator_filter(rows: list[dict],
                           ind_filters: dict[str, set[str]]) -> list[dict]:
    if not ind_filters:
        return rows
    return [
        r for r in rows
        if all(str(r.get(ind, "NA")).upper() in vals
               for ind, vals in ind_filters.items())
    ]


def _col_filter_passes(rec: dict, col: str, spec: dict) -> bool:
    """Return True if a value-table record passes one column filter spec.

    Spec types: "cat", "text", "num"/"date" (vs a fixed value), and
    "numcol"/"datecol" (vs a SECOND column). numcol compares
    col1 <op> factor*col2 + offset; datecol compares the two ISO date strings.
    """
    val = rec.get(col)
    if val is None:
        return False
    t = spec["type"]
    if t == "cat":
        return str(val) in spec["vals"]
    if t == "text":
        return spec["val"].lower() in str(val).lower()

    op = spec["op"]
    def _cmp(a, b):  # works for floats and (ISO) date strings alike
        return (op == "=" and a == b) or (op == ">" and a > b) \
            or (op == "<" and a < b) or (op == ">=" and a >= b) \
            or (op == "<=" and a <= b)

    _BADDATE = ("N/A", "", "None", "nan")

    if t == "numcol":
        try:
            n1 = float(val); n2 = float(rec.get(spec["col2"]))
        except (TypeError, ValueError):
            return False
        # Round the computed target: factor*col2 introduces float noise
        # (e.g. 1.1*100 = 110.00000000000001) that would break boundary
        # equality; 9 dp keeps ample precision for financial values.
        target = round(spec.get("factor", 1.0) * n2 + spec.get("offset", 0.0), 9)
        return _cmp(round(n1, 9), target)
    if t == "datecol":
        s1, s2 = str(val), str(rec.get(spec["col2"]))
        if s1 in _BADDATE or s2 in _BADDATE:
            return False
        return _cmp(s1, s2)

    fv = spec["val"]
    if t == "date":
        sval = str(val)
        if sval in _BADDATE:
            return False
        return _cmp(sval, fv)
    # numeric (vs fixed value)
    try:
        nval = float(val)
    except (TypeError, ValueError):
        return False
    return _cmp(nval, fv)


def apply_col_filter(tickers: list[str], col_filter: list,
                     detail_map: dict, rows_by_ticker: dict,
                     fund_map: dict, tech_map: dict,
                     earnings_map: dict | None = None,
                     returns_map: dict | None = None) -> list[str]:
    """Return subset of tickers whose value-table records pass all column filters.

    col_filter is a list of (col, spec) tuples (a column may appear more than
    once); a ticker must satisfy every one of them (AND).

    returns_map must be supplied to filter correctly on any price_history-derived
    column (5D/1M/.../Cust/Trig Px%/Vol%) -- those columns are populated from
    _build_value_record's `returns` argument, not detail/fund/tech, so without
    it every such column is None for every ticker and any filter on them
    silently excludes everything.
    """
    if not col_filter:
        return tickers
    em = earnings_map or {}
    rm = returns_map or {}
    out = []
    for t in tickers:
        rec = _build_value_record(
            t,
            detail_map.get(t, {}),
            rows_by_ticker.get(t, {}),
            fund_map.get(t, {}),
            tech_map.get(t, {}),
            em.get(t),
            rm.get(t),
        )
        if all(_col_filter_passes(rec, col, spec) for col, spec in col_filter):
            out.append(t)
    return out


def _value_col_config(cols: list[str]) -> dict:
    """Build st.column_config for the value table based on column names."""
    cfg: dict = {}
    pct_suffix = {"%"}
    for col in cols:
        if col == "#":
            cfg[col] = st.column_config.NumberColumn("#", format="%d", disabled=True)
        elif col in ("Ticker", "Datetime"):
            cfg[col] = st.column_config.TextColumn(col, disabled=True)
        elif col in ("Sector", "Industry", "Q End Date", "A End Date",
                     "Next Earnings Date", "Last Close Date",
                     "Breakout 55D", "Breakout 3M", "Finalized",
                     "MA10>20", "MA20>50", "MA50>150", "MA150>200",
                     "MA10>MA20", "MA20>MA50", "MA50>MA150", "MA150>MA200"):
            cfg[col] = st.column_config.TextColumn(col, disabled=True)
        elif col == "Score":
            cfg[col] = st.column_config.NumberColumn(col, format="%.1f", disabled=True)
        elif col == "Comments":
            try:
                cfg[col] = st.column_config.TextColumn("Comments", width="large", wrap_text=True)
            except TypeError:
                cfg[col] = st.column_config.TextColumn("Comments", width="large")
        elif col in ("Company Summary", "Revenue Composition"):
            cfg[col] = st.column_config.TextColumn(col, width="medium")
        elif col in ("technical +ve", "fundamental +ve", "technical -ve", "fundamental -ve"):
            cfg[col] = st.column_config.TextColumn(col, width="medium")
        elif col in ("Last Earnings Date", "Last Earnings Time",
                     "Next Earnings Time"):
            cfg[col] = st.column_config.TextColumn(col, disabled=True)
        elif col == "Company Name":
            cfg[col] = st.column_config.TextColumn("Company Name", width="medium", disabled=True)
        elif col == "Company Description":
            cfg[col] = st.column_config.TextColumn("Company Description", width="large", disabled=True)
        elif col == "Source":
            cfg[col] = st.column_config.SelectboxColumn(
                "Source", options=SOURCE_OPTIONS, required=False, disabled=False
            )
        elif col == "Status":
            cfg[col] = st.column_config.SelectboxColumn(
                "Status", options=STATUS_OPTIONS, required=False, disabled=False
            )
        elif col in ("Earns 1D Px%", "EPS Sur", "EPS GAAP Sur", "Rev Sur"):
            cfg[col] = st.column_config.NumberColumn(col, format="%.2f%%", disabled=True)
        elif col in ("EPS Est", "EPS Act", "EPS GAAP Est", "EPS GAAP Act"):
            cfg[col] = st.column_config.NumberColumn(col, format="%.2f", disabled=True)
        elif col in ("Rev Est ($M)", "Rev Act ($M)"):
            cfg[col] = st.column_config.NumberColumn(col, format="%.1f", disabled=True)
        elif col == "Mkt Cap ($B)":
            cfg[col] = st.column_config.NumberColumn(col, format="%.2f", disabled=True)
        elif col == "Volume":
            cfg[col] = st.column_config.NumberColumn(col, format="%d", disabled=True)
        elif col in (
            "Short % Float (Y)", "Short % Float (Calc)",
            "Short % Out (Y)", "Short % Out (Calc)", "Short % Impl Out",
            "Short MoM Chg%", "Ins Buy %", "Ins Sell %", "Ins Net %",
            "Gross Margin%", "EBITDA Margin%", "Op Margin%", "Net Margin%",
            "ROE%", "ROA%", "Price vs Target%",
        ):
            cfg[col] = st.column_config.NumberColumn(col, format="%.2f%%", disabled=True)
        elif col in (
            "Shares Short (M)", "Float Shares (M)", "Shares Out (M)", "Avg Vol (M)",
            "Ins Buy Shares (M)", "Ins Sell Shares (M)", "Ins Net Shares (M)",
            "Target Median", "Target High", "Target Low", "Target Mean",
            "Days to Cover", "D/E Ratio", "Rec Score",
            "Current Ratio", "Quick Ratio",
        ):
            cfg[col] = st.column_config.NumberColumn(col, format="%.2f", disabled=True)
        elif col in ("Ins Buy #", "Ins Sell #", "Analyst Count"):
            cfg[col] = st.column_config.NumberColumn(col, format="%d", disabled=True)
        elif col in ("Short Interest Date", "Rec Key"):
            cfg[col] = st.column_config.TextColumn(col, disabled=True)
        elif col.endswith("%"):
            cfg[col] = st.column_config.NumberColumn(col, format="%.2f", disabled=True)
        else:
            cfg[col] = st.column_config.NumberColumn(col, format="%.4g", disabled=True)
    return cfg


def render_value_table(tickers: list[str], detail_map: dict,
                       rows_by_ticker: dict, fund_map: dict,
                       tab_key: str, tech_map: dict | None = None,
                       sort_col: str | None = None,
                       pre_built_records: dict | None = None,
                       pre_built_earnings: dict | None = None,
                       rank_map: dict | None = None,
                       returns_map: dict | None = None):
    """
    Render the Indicator Values Table with:
      - Group multiselect + individual column multiselect
      - Select all / Clear all / Reset to default buttons
      - Custom named column groups (saved to user_prefs.json)
      - Numeric columns as native floats for correct sorting
      - tech_indicators columns when tech_map is provided
    """
    tm = tech_map or {}

    # ── Load custom groups and build merged group dict ────────────────────────
    prefs = _load_prefs()
    custom_col_groups: dict[str, list[str]] = prefs.get("col_groups", {})
    # Build effective group dict: built-in + custom (prefixed with ⭐)
    effective_groups: dict[str, list[str]] = dict(VALUE_COL_GROUPS)
    for name, cols in custom_col_groups.items():
        effective_groups[f"⭐ {name}"] = cols
    all_groups = list(effective_groups.keys())

    st.markdown("### 📐 Indicator Values Table")

    # ── Auto-load custom default column group (once per session per tab) ─────
    _col_loaded_key = f"col_group_loaded_{tab_key}"
    if _col_loaded_key not in st.session_state:
        cd = prefs.get("col_default", {}).get(tab_key)
        if cd and cd in custom_col_groups:
            st.session_state[f"val_cols_{tab_key}"] = list(custom_col_groups[cd])
        st.session_state[_col_loaded_key] = True

    # ── Shadow-key restore: protect col selection from Streamlit widget-key
    # cleanup that can occur when st.rerun() fires before this widget renders
    # (e.g. from render_indicator_filter which runs above render_value_table).
    _shadow_key = f"_val_cols_shadow_{tab_key}"
    if f"val_cols_{tab_key}" not in st.session_state and _shadow_key in st.session_state:
        st.session_state[f"val_cols_{tab_key}"] = list(st.session_state[_shadow_key])

    # all_cols: every column across all groups (options for individual selector)
    # Computed here so button handlers can reference it before widgets are rendered.
    all_cols = list(dict.fromkeys(c for g in all_groups for c in effective_groups.get(g, [])))

    # ── Select all / Clear all / Reset to default buttons ────────────────────
    # No st.rerun() — session state changes made before the multiselects below
    # are picked up immediately in the same render pass.
    vb1, vb2, vb3 = st.columns(3)
    with vb1:
        if st.button("Select all columns", key=f"val_sel_all_{tab_key}"):
            st.session_state[f"val_cols_{tab_key}"] = list(all_cols)
            st.session_state[_shadow_key] = list(all_cols)
    with vb2:
        if st.button("Clear all columns", key=f"val_clear_{tab_key}"):
            st.session_state[f"val_groups_{tab_key}"] = []
            st.session_state[f"val_cols_{tab_key}"] = []
            st.session_state[_shadow_key] = []
    with vb3:
        if st.button("Reset to default", key=f"val_reset_{tab_key}"):
            st.session_state[f"val_groups_{tab_key}"] = DEFAULT_VALUE_GROUPS
            st.session_state[f"val_cols_{tab_key}"] = []
            st.session_state[_shadow_key] = []

    # ── Column group selector ────────────────────────────────────────────────
    sel_groups = st.multiselect(
        "Column groups:",
        options=all_groups,
        default=DEFAULT_VALUE_GROUPS,
        key=f"val_groups_{tab_key}",
    )

    # group_cols: columns from selected groups (fallback when no individual cols chosen)
    group_cols = list(dict.fromkeys(c for g in sel_groups for c in effective_groups.get(g, [])))
    # Filter stale val_cols to valid options (avoid Streamlit invalid-default error)
    cur_val_cols = st.session_state.get(f"val_cols_{tab_key}", [])
    if any(c not in all_cols for c in cur_val_cols):
        st.session_state[f"val_cols_{tab_key}"] = [c for c in cur_val_cols if c in all_cols]
    sel_cols = st.multiselect(
        "Individual columns (leave blank = all columns in selected groups):",
        options=all_cols,
        default=[],
        key=f"val_cols_{tab_key}",
    )
    # Keep shadow in sync with current multiselect value so future restores are correct
    st.session_state[_shadow_key] = list(sel_cols)

    # ── Custom column group manager ───────────────────────────────────────────
    with st.expander("Manage column groups"):
        cg_default = prefs.get("col_default", {}).get(tab_key)
        if cg_default:
            st.caption(f"Default group: **{cg_default}**")

        cg1, cg2 = st.columns([3, 1])
        with cg1:
            cg_save_name = st.text_input(
                "Save current column selection as group:",
                key=f"col_save_name_{tab_key}",
                label_visibility="collapsed",
                placeholder="Column group name…",
            )
        with cg2:
            if st.button("Save", key=f"col_save_{tab_key}"):
                if cg_save_name:
                    cols_to_save = sel_cols if sel_cols else group_cols
                    prefs.setdefault("col_groups", {})[cg_save_name] = cols_to_save
                    _save_prefs(prefs)
                    st.success(f"Saved '{cg_save_name}'")
                    st.rerun()
                else:
                    st.warning("Enter a group name first.")

        cg_names = list(custom_col_groups.keys())
        if cg_names:
            cc1, cc2, cc3 = st.columns([3, 1, 1])
            with cc1:
                sel_cg = st.selectbox(
                    "Column group:", options=cg_names,
                    key=f"col_sel_group_{tab_key}",
                    label_visibility="collapsed",
                )
            with cc2:
                if st.button("Load", key=f"col_load_{tab_key}"):
                    st.session_state[f"_pending_col_cols_{tab_key}"] = list(custom_col_groups[sel_cg])
                    st.rerun()
            with cc3:
                if st.button("Set default", key=f"col_setdef_{tab_key}"):
                    prefs.setdefault("col_default", {})[tab_key] = sel_cg
                    _save_prefs(prefs)
                    st.success(f"'{sel_cg}' set as default")
                    st.rerun()
            crn1, crn2, crn3 = st.columns([3, 1, 1])
            with crn1:
                col_new_name = st.text_input(
                    "Rename to:",
                    key=f"col_rename_val_{tab_key}",
                    label_visibility="collapsed",
                    placeholder="New name…",
                )
            with crn2:
                if st.button("Rename", key=f"col_rename_{tab_key}"):
                    new_cn = col_new_name.strip()
                    if new_cn and new_cn != sel_cg:
                        cg_store = prefs.setdefault("col_groups", {})
                        cg_store[new_cn] = cg_store.pop(sel_cg)
                        if prefs.get("col_default", {}).get(tab_key) == sel_cg:
                            prefs["col_default"][tab_key] = new_cn
                        _save_prefs(prefs)
                        st.rerun()
            with crn3:
                if st.button("Delete", key=f"col_del_{tab_key}"):
                    prefs.get("col_groups", {}).pop(sel_cg, None)
                    if prefs.get("col_default", {}).get(tab_key) == sel_cg:
                        prefs["col_default"].pop(tab_key, None)
                    _save_prefs(prefs)
                    st.rerun()
        else:
            st.caption("No saved column groups yet.")

    _fixed_right = {"Mkt Cap ($B)", "Sector", "Industry", "Company Name", "Company Description",
                    "Next Earnings Date", "Next Earnings Time",
                    "Last Earnings Date", "Last Earnings Time", "Earns 1D Px%",
                    "Close", "Change %", "Last Close Date"}
    data_cols = [c for c in (sel_cols if sel_cols else group_cols)
                 if c not in _fixed_right and c != "Score" and c != "Source" and c != "Status" and c != "Comments"
                 and c not in _USER_NOTE_COLS]
    # Sort col auto-inject: placed after Score (not prepended to data_cols)
    _sort_inject = []
    if (sort_col and sort_col not in data_cols
            and sort_col not in _fixed_right
            and sort_col not in ("Score", "Comments", "#", "Ticker", "Datetime")
            and sort_col not in _USER_NOTE_COLS):
        _sort_inject = [sort_col]
    # Order: Ticker | # | Datetime | T1-F6 data cols | Score | sort col |
    #        Mkt Cap | Sector | Industry | Status | Comments | note cols |
    #        Company Summary | Revenue Composition | Company Name | Company Description |
    #        Next Earnings Date | Next Earnings Time | Close | Change % | Last Close Date |
    #        Last Earnings Date | Last Earnings Time | Earns 1D Px%
    show_cols = (
        ["Ticker", "#", "Datetime"] + data_cols + ["Score"] + _sort_inject
        + ["Mkt Cap ($B)", "Sector", "Industry",
           "Source", "Status", "Comments",
           "technical +ve", "fundamental +ve", "technical -ve", "fundamental -ve",
           "Company Summary", "Revenue Composition",
           "Company Name", "Company Description",
           "Next Earnings Date", "Next Earnings Time",
           "Close", "Change %", "Last Close Date",
           "Last Earnings Date", "Last Earnings Time", "Earns 1D Px%"]
    )

    # ── Build records ────────────────────────────────────────────────────────
    if pre_built_records is None:
        earnings_map = pre_built_earnings or (get_latest_earnings_for_tickers(tickers) if tickers else {})
    else:
        earnings_map = pre_built_earnings or {}
    records = []
    for ticker in tickers:
        if pre_built_records is not None and ticker in pre_built_records:
            rec = pre_built_records[ticker]
        else:
            detail = detail_map.get(ticker, {})
            row    = rows_by_ticker.get(ticker, {})
            f_db   = fund_map.get(ticker, {})
            tc     = tm.get(ticker, {})
            rm = returns_map or {}
            rec    = _build_value_record(ticker, detail, row, f_db, tc,
                                         earnings_map.get(ticker), rm.get(ticker))
        records.append({c: rec.get(c) for c in show_cols})

    if records:
        # ── Build + assign # (order comes from caller's pre-sorted tickers list) ──
        ordered_cols = [c for c in show_cols if c != "Ticker"]
        df = pd.DataFrame(records)[show_cols].set_index("Ticker")
        if rank_map:
            df["#"] = [rank_map.get(t, i + 1) for i, t in enumerate(df.index)]
        else:
            df["#"] = range(1, len(df) + 1)

        st.caption(f"{len(df)} rows")
        col_cfg = _value_col_config(ordered_cols)
        try:
            val_edited = st.data_editor(
                df, column_config=col_cfg, column_order=ordered_cols,
                width="stretch", hide_index=False,
                height=1200, key=f"val_editor_{tab_key}", row_height=80,
            )
        except TypeError:
            val_edited = st.data_editor(
                df, column_config=col_cfg, column_order=ordered_cols,
                width="stretch", hide_index=False,
                height=1200, key=f"val_editor_{tab_key}",
            )
        if st.button("💾 Save", key=f"save_val_comments_{tab_key}"):
            _user_note_map = {
                "Company Summary":     "company_summary",
                "Revenue Composition": "revenue_composition",
                "technical +ve":       "tech_pos",
                "fundamental +ve": "fund_pos",
                "technical -ve":   "tech_neg",
                "fundamental -ve": "fund_neg",
            }
            for ticker, vrow in val_edited.iterrows():
                new_comment = str(vrow.get("Comments") or "")
                orig_comment = str(df.loc[ticker, "Comments"]) if ticker in df.index else ""
                if new_comment != orig_comment:
                    save_comment_for_ticker(str(ticker), new_comment)
                new_source = str(vrow.get("Source") or "")
                orig_source = str(df.loc[ticker, "Source"]) if ticker in df.index else ""
                if new_source != orig_source:
                    save_source_for_ticker(str(ticker), new_source)
                new_status = str(vrow.get("Status") or "")
                orig_status = str(df.loc[ticker, "Status"]) if ticker in df.index else ""
                if new_status != orig_status:
                    save_status_for_ticker(str(ticker), new_status)
                for disp_col, db_col in _user_note_map.items():
                    new_val = str(vrow.get(disp_col) or "")
                    orig_val = str(df.loc[ticker, disp_col]) if ticker in df.index else ""
                    if new_val != orig_val:
                        save_user_field_for_ticker(str(ticker), db_col, new_val)
            _bump_data_version()   # invalidate cached loaders so edits show
            st.success("Saved.")
            st.rerun()
    else:
        st.info("No data available.")


# ─────────────────────────────────────────────────────────────────────────────
# Page layout
# ─────────────────────────────────────────────────────────────────────────────

DASHBOARD_TICKERS = ["SOXL", "DRAM", "QQQ", "VOO"]
DASHBOARD_SOXL_RSI_BUY_THRESHOLD  = 35.0
DASHBOARD_SOXL_RSI_SELL_THRESHOLD = 70.2
# Recent NYSE sessions that must be present (gapless) for the SOXL RSI(14) to be
# trusted. RSI is a Wilder EMA (alpha 1/14); 30 sessions carry ~89% of its
# weight, so a gapless 30-day tail makes the value accurate to <1 RSI point.
_RSI_GAPLESS_SESSIONS = 30

st.set_page_config(page_title="Stock Analysis Tool", page_icon="📈", layout="wide")
st.title("📈 Stock Analysis Tool")
st.caption("Evaluates stocks across 10 technical & fundamental indicators · Times in CST")

# ── Daily newsletter control ─────────────────────────────────────────────────
# Polled rather than rendered once, for two reasons: a run launched from here
# lives in a detached subprocess that finishes minutes later with nothing to
# trigger a rerun, and launchd starts and finishes runs from outside this
# process entirely. A fragment reruns only itself, so polling never disturbs
# scan progress or filter widget state elsewhere on the page.
def _nl_msg(kind: str, text: str) -> None:
    """Stash an action result so it survives the fragment rerun that follows."""
    st.session_state["_nl_msg"] = (kind, text, time.time())


def _nl_rerun() -> None:
    """Rerun just this panel, falling back to a full rerun.

    scope="fragment" is only legal *during* a fragment rerun. A click that lands
    on a full script run instead raises StreamlitAPIException and takes the whole
    sidebar down with it, so the narrow scope is an optimisation, never a
    requirement. RerunException derives from BaseException, not from
    StreamlitAPIException, so a successful rerun still propagates.
    """
    try:
        st.rerun(scope="fragment")
    except st.errors.StreamlitAPIException:
        st.rerun()


def _nl_dow(iso: str | None) -> str:
    try:
        return date.fromisoformat(iso).strftime("%a")
    except Exception:
        return "?"


@st.fragment(run_every=15)
def _render_newsletter_panel() -> None:
    nc = _newsletter_ctl()
    try:
        sched = nc.schedule_state()
        run_st = nc.manual_run_state()
        hlth = nc.health()
        last_session, sent_at = nc.last_sent()
        recips, rsource = nc.get_recipients()
    except Exception as exc:
        st.error(f"Newsletter status unavailable: {type(exc).__name__}: {exc}")
        return

    _msg = st.session_state.get("_nl_msg")
    if _msg and time.time() - _msg[2] < 30:
        {"success": st.success, "error": st.error}.get(_msg[0], st.info)(_msg[1])
    elif _msg:
        st.session_state.pop("_nl_msg", None)

    launchd_pid = sched.get("pid")
    manual_running = bool(run_st.get("running"))
    running = manual_running or bool(launchd_pid)

    # ── Badge, and the single action that matches it ─────────────────────────
    if running:
        if manual_running:
            _el = int(run_st.get("elapsed_s") or 0)
            st.markdown(f"🟡 **Running** · {_el // 60}m {_el % 60:02d}s")
            if st.button("⏹ Cancel run", key="nl_cancel", width="stretch"):
                ok, msg = nc.cancel_manual_run()
                _nl_msg("success" if ok else "error", msg)
                _nl_rerun()
        else:
            st.markdown(f"🟡 **Running** — started by the schedule (pid {launchd_pid})")
    elif not sched["installed"]:
        st.markdown("⚪️ **Not installed**")
        st.caption("The launchd job has never been installed on this Mac.")
        if st.button("Install & start", key="nl_install", width="stretch", type="primary"):
            ok, msg = nc.start_schedule()
            _nl_msg("success" if ok else "error", msg)
            _nl_rerun()
    elif sched["loaded"] and not sched["in_sync"]:
        st.markdown("🟠 **Schedule out of date**")
        st.caption("The installed job differs from the plist in the repo.")
        if st.button("Reinstall schedule", key="nl_reinstall", width="stretch"):
            ok, msg = nc.start_schedule()
            _nl_msg("success" if ok else "error", msg)
            _nl_rerun()
    elif sched["on"]:
        st.markdown("🟢 **Scheduled**")
        _nxt = nc.next_fire_dt()
        if _nxt:
            st.caption(f"Next attempt {_nxt:%a %d %b, %H:%M} ET")
        if st.button("⏸ Stop schedule", key="nl_stop", width="stretch"):
            ok, msg = nc.stop_schedule()
            _nl_msg("success" if ok else "error", msg)
            _nl_rerun()
    else:
        st.markdown("🔴 **Stopped**")
        st.caption("No newsletter will go out until this is started again.")
        if st.button("▶ Start schedule", key="nl_start", width="stretch", type="primary"):
            ok, msg = nc.start_schedule()
            _nl_msg("success" if ok else "error", msg)
            _nl_rerun()

    # ── Delivery history ─────────────────────────────────────────────────────
    if last_session:
        _when = f" · {sent_at:%d %b %H:%M}" if sent_at else ""
        st.caption(f"**Last sent** {last_session} ({_nl_dow(last_session)}){_when}")
    else:
        st.caption("**Last sent** — never")

    # Daily Scan is a second, independent email: it rides the same run but has
    # its own sent-ledger entry and its own completeness gate, so it can be
    # pending long after the close report has gone out.
    try:
        _sc = nc.scan_state()
    except Exception:
        _sc = None
    if _sc:
        if _sc["blocked"]:
            st.caption(f"**Scan email** ⏳ {_sc['blocked']}")
        elif _sc["sent"]:
            st.caption(f"**Scan email** sent · {_sc['n_scanned']:,}"
                       + (f"/{_sc['n_universe']:,}" if _sc["n_universe"] else "")
                       + " scanned")
        else:
            st.caption(f"**Scan email** ready · {_sc['n_scanned']:,}"
                       + (f"/{_sc['n_universe']:,}" if _sc["n_universe"] else "")
                       + " scanned")
        if _sc.get("etf_wait") and not _sc["sent"]:
            st.caption(f"**ETF lists** ⏳ {_sc['etf_wait']}")
        elif _sc.get("etf_close"):
            st.caption(f"**ETF lists** {_sc['etf_n']:,} ETFs · close {_sc['etf_close']}")
        else:
            st.caption("**ETF lists** no ETF data exported yet")
    st.caption(f"**To** {', '.join(recips)}" if recips
               else "**To** ⚠️ no recipients configured")

    if hlth.get("last_outcome") == "error":
        st.error(f"Last run failed: {hlth.get('last_detail') or 'see the log'}")
    elif sched.get("last_exit_code"):
        st.warning(f"The schedule's last run exited {sched['last_exit_code']}.")

    # ── Missing session + manual send ────────────────────────────────────────
    # A missing session needs NO --force: the trading-day gate in daily_close.py
    # is gone, so a completed-but-unsent session is now sendable on any later
    # day, and the staleness and no-clobber guards stay armed. Only a deliberate
    # resend of an already-sent session forces past them.
    missing = hlth.get("missing")
    if missing:
        st.warning(f"⚠️ {missing} ({_nl_dow(missing)}) was never sent")

    allow_resend = st.checkbox(
        "allow resend of an already-sent session",
        key="nl_allow_resend",
        help="Re-sends a session listed in sent_sessions.txt, and lets the run "
             "overwrite its archived report.",
    )
    if missing:
        _label, _force, _disabled = f"📤 Send {missing} now", False, running
    elif allow_resend and last_session:
        _label, _force, _disabled = f"🔁 Resend {last_session}", True, running
    else:
        _label, _force, _disabled = "📤 Send now", False, True

    if st.button(_label, key="nl_send", width="stretch",
                 type="primary" if missing and not running else "secondary",
                 disabled=_disabled,
                 help=None if (missing or running) else
                      "Every completed session has been sent. Tick the box above "
                      "to send one again."):
        # Streamlit holds the only writable DuckDB connection for its whole
        # lifetime, so the subprocess cannot open the DB and would fall back to
        # whatever universe snapshot was last written. Refresh it here, where
        # the connection already exists.
        _n_uni = 0
        try:
            _con = storage._conn()
            _n_uni = nc.refresh_universe_cache(_con)
            del _con
        except Exception as _exc:
            _slog(f"[newsletter] universe cache refresh failed: {_exc}")
        # Same reasoning for the scan and ETF snapshots the Daily Scan email reads.
        _n_scan = _export_scan_cache("send-now")
        _export_etf_cache("send-now")
        ok, msg = nc.start_manual_run(force=_force, email=True)
        if ok and _n_uni:
            msg = (f"{msg} Caches refreshed ({_n_uni:,} stocks, "
                   f"{_n_scan:,} scanned).")
        _nl_msg("success" if ok else "error", msg)
        _nl_rerun()

    # ── Recipients ───────────────────────────────────────────────────────────
    with st.expander("✏️ Recipients"):
        if rsource == "recipients.json":
            st.caption("Source: `recipients.json` (overrides NEWSLETTER_TO in .env)")
        else:
            st.caption("Source: `NEWSLETTER_TO` in .env — saving here creates "
                       "`recipients.json`, which then takes precedence.")
        if "nl_recipients_text" not in st.session_state:
            st.session_state["nl_recipients_text"] = "\n".join(recips)
        st.text_area("One address per line", key="nl_recipients_text", height=90)
        _c1, _c2 = st.columns(2)
        if _c1.button("Save", key="nl_save_recips", width="stretch", type="primary"):
            _lines = [ln.strip() for ln in
                      st.session_state["nl_recipients_text"].splitlines() if ln.strip()]
            ok, err = nc.set_recipients(_lines)
            _nl_msg("success" if ok else "error",
                    f"Saved {len(_lines)} recipient(s)." if ok else err)
            _nl_rerun()
        if _c2.button("Reset", key="nl_reset_recips", width="stretch"):
            st.session_state["nl_recipients_text"] = "\n".join(recips)
            _nl_rerun()

    # ── Log ──────────────────────────────────────────────────────────────────
    with st.expander("Log"):
        _cache_asof = nc.universe_cache_asof()
        if _cache_asof:
            st.caption(f"Universe cache as of {_cache_asof}")
        _tail = nc.log_tail(nc.MANUAL_LOG, 20) or nc.log_tail(nc.DAILY_LOG, 20)
        st.code("\n".join(_tail) or "(no log yet)", language="text")


# ── Index dashboard ───────────────────────────────────────────────────────────
# Refreshed by _refresh_index_dashboard() (background thread spawned from
# _launch_scan on every market scan). Wrapped in a polling fragment -- this
# code sits near the top of the script, well BEFORE the "Run" button's
# click-handler further down, so on the very script run that starts a scan
# it would otherwise render once with the OLD data (the background thread
# hasn't finished yet) and then never update again, since nothing else
# triggers a further rerun. Polling independently (same pattern as
# _scan_progress_autorefresh) picks up the new DB values automatically a
# few seconds later, without a full-page rerun.
@st.fragment(run_every=3)
def _render_index_dashboard():
    _dash_snap = storage.get_dashboard_snapshot()
    if _dash_snap:
        # Scoped to this dashboard's own keyed container (st-key-index_dashboard)
        # so it never touches st.metric elsewhere on the page (e.g. the
        # backtester tab's headline metrics also use st.metric/labels).
        st.markdown(
            "<style>"
            ".st-key-index_dashboard [data-testid='stMetricDelta'] { font-size: 1.8rem; } "
            ".st-key-index_dashboard [data-testid='stMetricDelta'] svg { width: 1.4rem; height: 1.4rem; } "
            ".st-key-index_dashboard [data-testid='stMetricLabel'] { font-size: 1.1rem; }"
            "</style>",
            unsafe_allow_html=True,
        )
        # "Last updated date" = the freshest as-of date across all figures.
        # Any figure whose own as-of date is behind it is flagged so a stale
        # metric (e.g. RSI computed from settled data while the close was
        # advanced via the live-quote fallback) is never silently shown as
        # current. Dates are ISO strings, so max() is chronological.
        _all_asof = [v.get("close_date") for v in _dash_snap.values() if v.get("close_date")]
        _all_asof += [v.get("rsi_date") for v in _dash_snap.values() if v.get("rsi_date")]
        _ref_asof = max(_all_asof) if _all_asof else None

        def _asof_note(d):
            # d: ISO 'YYYY-MM-DD' or None. Return "as of DD/MM" only when it
            # lags the reference date; None means "current, no indicator".
            if d and _ref_asof and d != _ref_asof:
                return f"as of {d[8:10]}/{d[5:7]}"
            return None

        with st.container(key="index_dashboard"):
            _dash_cols = st.columns(5)
            _soxl = _dash_snap.get("SOXL", {})
            with _dash_cols[0]:
                _rsi = _soxl.get("rsi_14")
                st.metric("SOXL RSI 14", f"{_rsi:.1f}" if _rsi is not None else "N/A")
                _rsi_note = _asof_note(_soxl.get("rsi_date"))
                if _rsi_note:
                    st.caption(f"⚠️ {_rsi_note}")
                if _rsi is not None:
                    if _rsi <= DASHBOARD_SOXL_RSI_BUY_THRESHOLD:
                        st.success(f"🟢 Buy (RSI ≤ {DASHBOARD_SOXL_RSI_BUY_THRESHOLD:.0f})")
                    elif _rsi > DASHBOARD_SOXL_RSI_SELL_THRESHOLD:
                        st.error(f"🔴 Sell (RSI > {DASHBOARD_SOXL_RSI_SELL_THRESHOLD:.1f})")
            for _i, _tkr in enumerate(DASHBOARD_TICKERS, start=1):
                with _dash_cols[_i]:
                    _row = _dash_snap.get(_tkr, {})
                    _close, _chg = _row.get("close"), _row.get("change_pct")
                    st.metric(
                        _tkr,
                        value=f"${_close:.2f}" if _close is not None else "N/A",
                        delta=f"{_chg:+.2f}%" if _chg is not None else None,
                    )
                    _close_note = _asof_note(_row.get("close_date"))
                    if _close_note:
                        st.caption(f"⚠️ {_close_note}")
        _updates = [r["updated_at"] for r in _dash_snap.values() if r.get("updated_at")]
        if _updates:
            st.caption(f"Last updated: {min(_updates).strftime('%d/%m/%Y %H:%M:%S')} CST")
    else:
        st.caption("Index dashboard: run a market scan to populate SOXL / DRAM / QQQ / VOO metrics.")


_render_index_dashboard()

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.header("📊 Market Scan")
    st.caption("Leave blank to scan all tickers from tickers.txt")

    ticker_input = st.text_input("Tickers (comma-separated)", placeholder="AAPL, TSLA, MU")

    st.markdown("**Date Cutoffs** *(optional)*")
    daily_date_input  = st.date_input("Latest Date for Daily",  value=None, key="daily_date", format="DD/MM/YYYY")
    weekly_date_input = st.date_input("Latest Date for Weekly", value=None, key="weekly_date", format="DD/MM/YYYY")

    fetch_peers_cb = st.checkbox(
        "Fetch peer valuations (F5 & F6)",
        value=True,
        key="fetch_peers",
        help="Uncheck to skip peer API calls. F5 & F6 will show N/A.",
    )

    vpn_rotate_cb = st.checkbox(
        "Switch Mullvad VPN between batches",
        value=True,
        key="vpn_rotate",
        help="Rotates Mullvad server after each batch to avoid rate limiting. Requires Mullvad CLI.",
    )

    def _on_auto_scan_toggle() -> None:
        p = _load_prefs()
        p["auto_scan_enabled"] = st.session_state["auto_scan_enabled_cb"]
        _save_prefs(p)

    st.checkbox(
        "Auto-run market scan at 4:30pm ET",
        value=_load_prefs().get("auto_scan_enabled", True),
        key="auto_scan_enabled_cb",
        help="Automatically scans all tickers.txt tickers ~30 min after NYSE close "
             "on trading days, as long as this Streamlit process is running.",
        on_change=_on_auto_scan_toggle,
    )

    def _on_etf_auto_toggle() -> None:
        p = _load_prefs()
        p["etf_auto_refresh"] = st.session_state["etf_auto_refresh_cb"]
        _save_prefs(p)

    st.checkbox(
        "Refresh ETFs after the daily scan",
        value=_load_prefs().get("etf_auto_refresh", True),
        key="etf_auto_refresh_cb",
        help="Once the stock scan for a session is done, fetch the liquid ETF "
             "universe (~3,700 funds, ~20 min) so the ETF Screen and the Daily "
             "Scan email's ETF lists are current. While this is on, the Daily "
             "Scan email waits for it until 19:00 ET.",
        on_change=_on_etf_auto_toggle,
    )

    run_btn      = st.button("▶ Run Market Scan", type="primary", width="stretch")
    run_unseen_btn = st.button(
        "▶ Run Unseen Today",
        width="stretch",
        help="Scans only tickers whose last run was before today 3 pm CST (not yet run today after market close).",
    )
    _stale_n_sidebar = st.session_state.get("_stale_count", 0)
    run_stale_btn = st.button(
        f"▶ Refresh Stale Data ({_stale_n_sidebar})" if _stale_n_sidebar else "▶ Refresh Stale Data",
        width="stretch",
        disabled=(_stale_n_sidebar == 0),
        help="Re-scans tickers whose Close/Change% is from a prior trading day.",
    )
    st.divider()

    # ── Ticker universe refresh (NASDAQ Trader symbol directory) ──────────────
    with st.expander("🔄 Ticker universe"):
        st.caption(
            "Refresh the US-listed symbol universe from the NASDAQ Trader "
            "directory. Writes **tickers_common.txt** (common stocks / ADRs — "
            "kept separate from the in-use tickers.txt for comparison) and "
            "**etfs.txt** (ETFs / ETNs / closed-end funds)."
        )
        if st.button("Fetch latest ticker lists", width="stretch",
                     key="refresh_ticker_universe_btn"):
            with st.spinner("Downloading NASDAQ Trader symbol directory…"):
                try:
                    st.session_state["_ticker_refresh_result"] = \
                        ticker_fetcher.refresh_ticker_universe(write=True)
                except Exception as e:
                    st.session_state["_ticker_refresh_result"] = {"error": str(e)}
        _res = st.session_state.get("_ticker_refresh_result")
        if _res:
            if _res.get("error"):
                st.error(f"Fetch failed: {_res['error']}")
            else:
                m = _res["meta"]
                st.success(
                    f"Common: {m['n_common']} · Funds: {m['n_funds']} · "
                    f"Dropped: {m['n_dropped']}"
                )
                for _k, _lbl in (("common", "tickers_common.txt"),
                                 ("etf", "etfs.txt")):
                    d = _res[_k]
                    st.caption(
                        f"**{_lbl}**: {d['n_old']} → {d['n_new']} "
                        f"(+{len(d['added'])} / −{len(d['removed'])})"
                    )
                    if d["added"]:
                        st.caption(f"➕ {', '.join(d['added'][:15])}"
                                   f"{' …' if len(d['added']) > 15 else ''}")
                    if d["removed"]:
                        st.caption(f"➖ {', '.join(d['removed'][:15])}"
                                   f"{' …' if len(d['removed']) > 15 else ''}")

    st.markdown("""
**Indicators**  
T1 Daily Price & Volume  
T2 Weekly Price & Volume  
T3 MA Alignment (10>20>50>150>200)  
T4 Big Moves ≥10% (90d)  
F1 Qtr: +Revenue & +EPS  
F2 Year: +Revenue & +EPS  
F3 Qtr YoY (Rev>+10%, EPS>+30%)  
F4 Year YoY (Rev>+10%, EPS>+30%)  
F5 Fwd PE ≤ Peer Median  
F6 P/B ≤ Peer Median  
    """)
    st.markdown("""
**Sub-indicators**  
T1.1 3M Daily Price↑  
T1.2 3M Daily Vol↑  
T1.3 12M Daily Price↑  
T1.4 12M Daily Vol↑  
T2.1 3M Weekly Price↑  
T2.2 3M Weekly Vol↑  
T2.3 12M Weekly Price↑  
T2.4 12M Weekly Vol↑  
T3.1 MA10>MA20  
T3.2 MA20>MA50  
T3.3 MA50>MA150  
T3.4 MA150>MA200  
T4.1 Has ≥1 day +10%  
T4.2 No day ≥−10%  
F1.1 Q Rev+  
F1.2 Q EPS+  
F2.1 A Rev+  
F2.2 A EPS+  
F3.1 Q Rev YoY>+10%  
F3.2 Q EPS YoY>+30%  
F4.1 A Rev YoY>+10%  
F4.2 A EPS YoY>+30%  
F5 Fwd PE ≤ Peer Median  
F6 P/B ≤ Peer Median  
    """)

    st.divider()
    st.markdown("**📧 Daily Newsletter**")
    _render_newsletter_panel()

    st.divider()
    st.markdown("**🤖 AI Analysis**")
    ai_sidebar_input = st.text_area(
        "Tickers (comma-separated)",
        placeholder="MU, SNDK, LITE",
        key="ai_sidebar_tickers",
        height=80,
        label_visibility="collapsed",
    )
    if st.button("Run AI Analysis", key="ai_sidebar_run", width="stretch"):
        raw_ai = ai_sidebar_input.strip()
        if not raw_ai:
            st.error("Enter at least one ticker.")
        else:
            ai_tickers = [t.strip().upper() for t in raw_ai.split(",") if t.strip()]
            if len(ai_tickers) > AI_MAX_TICKERS:
                st.error(f"Max {AI_MAX_TICKERS} tickers. You entered {len(ai_tickers)}.")
            else:
                st.session_state["ai_confirm_pending"] = {"tickers": ai_tickers}
                st.rerun()

# ── Handle Run buttons ────────────────────────────────────────────────────────

# ── Index dashboard (shown below the page title; constants defined earlier,
# near the top of the file, since the title/metrics render before this
# point in the script) ───────────────────────────────────────────────────────


def _refresh_index_dashboard() -> None:
    """Fetch SOXL/DRAM/QQQ/VOO, compute RSI(14) for SOXL and 1-day change%
    for all four, and persist to index_dashboard.

    Runs in its own daemon thread spawned from _launch_scan() -- fully
    isolated with try/except (per-ticker AND overall) so a fetch failure
    here can never block or break the actual market scan. Independent of
    whatever tickers the user chose to scan.
    """
    try:
        now = datetime.now(CST)
        # Most-recent COMPLETED trading day -- used to detect when the settled
        # series is behind (Yahoo's newest daily bar still has a null close and
        # was dropped) so we can fall back to the live quote. Must be a real
        # completed session, not just "today after 4pm" -- see
        # last_completed_trading_day (a weekend date would spuriously fire the
        # fallback and yield a 0% change).
        from market_calendar import (last_completed_trading_day,
                                      et_today as _et_today, get_trading_days)
        _expected_latest = last_completed_trading_day() or _et_today().isoformat()

        def _consecutive_sessions(d1: str, d2: str) -> bool:
            # True iff d1 and d2 are adjacent NYSE trading days (no session in
            # between). Guards against a transient Yahoo hole -- e.g. a null
            # close on Fri that dropna removes, leaving Thu and Mon as the last
            # two bars, which would make a Thu->Mon move masquerade as a 1-day
            # change (the SOXL -8.34% bug). ISO date strings sort chronologically.
            if not d1 or not d2 or d1 >= d2:
                return False
            span = get_trading_days(d1, d2)
            return span == [d1, d2]

        def _recent_window_gapless(present: set[str], as_of: str, n: int) -> bool:
            # True iff the last `n` NYSE trading days ending at `as_of` are all
            # present in `present` (the dates actually in the fetched series).
            # RSI(14) is a Wilder EMA, so a missing recent session would pair
            # non-adjacent closes and skew the value; requiring a gapless recent
            # window (self-healed by fetching fresh each refresh) keeps it honest.
            from datetime import date as _date, timedelta as _td
            try:
                start = (_date.fromisoformat(as_of) - _td(days=int(n * 2.2) + 15)).isoformat()
            except ValueError:
                return False
            sessions = get_trading_days(start, as_of)
            if len(sessions) < n:
                return False  # not enough history to trust the indicator
            return all(d in present for d in sessions[-n:])

        rows = []
        for ticker in DASHBOARD_TICKERS:
            try:
                # Always fetch fresh and derive the 1-day change from the two
                # most recent bars Yahoo itself returns -- never from a stored
                # prev_close. A persisted prev can silently go stale/gapped and
                # get "locked in" for the rest of the day; recomputing fresh
                # every refresh self-heals once Yahoo's data is corrected.
                data = fetch_and_cache_swing_history(ticker, years=1, force_refresh=True)
                # Drop any None/NaN close (stale or partially-written bar) so
                # float() below can't crash this ticker's whole iteration.
                data = data.dropna(subset=["close"])
                if data.empty or len(data) < 2:
                    _slog(f"[dashboard] Skipped {ticker}: insufficient valid price history")
                    continue
                settled_close = float(data["close"].iloc[-1])
                settled_prev  = float(data["close"].iloc[-2])
                settled_date  = data.index[-1].date().isoformat()
                settled_prev_date = data.index[-2].date().isoformat()

                # RSI is computed from the SETTLED series only (never the live
                # fallback price), so it is as-of settled_date -- which the UI
                # flags when it lags the (fallback-advanced) close date. It is
                # recomputed fresh from the just-downloaded closes each refresh
                # (no stored RSI reused), and only when the recent window is
                # gapless -- a dropped session (transient Yahoo null) would pair
                # non-adjacent closes and skew the value.
                rsi_14 = None
                rsi_date = None
                if ticker == "SOXL":
                    _present = {ix.date().isoformat() for ix in data.index}
                    if _recent_window_gapless(_present, settled_date, _RSI_GAPLESS_SESSIONS):
                        rsi_val = ta.momentum.RSIIndicator(data["close"], window=14).rsi().iloc[-1]
                        rsi_14 = float(rsi_val) if not pd.isna(rsi_val) else None
                        rsi_date = settled_date if rsi_14 is not None else None
                    else:
                        _slog(f"[dashboard] SOXL RSI omitted: recent sessions gapped "
                              f"near {settled_date}")

                # Fallback: if the settled series is behind the expected latest
                # trading day, Yahoo's newest daily bar had a null close (see
                # get_latest_quote_price). Use the live quote as the latest
                # figure, changed vs the last settled close.
                if settled_date < _expected_latest:
                    _live = get_latest_quote_price(ticker)
                    if _live is not None:
                        close, prev_close = _live, settled_close
                        close_date, prev_date = _expected_latest, settled_date
                    else:
                        close, prev_close = settled_close, settled_prev
                        close_date, prev_date = settled_date, settled_prev_date
                else:
                    close, prev_close = settled_close, settled_prev
                    close_date, prev_date = settled_date, settled_prev_date

                # Only report a 1-day change when the two prices are from
                # consecutive trading sessions. If a session is missing between
                # them (Yahoo hole), show no delta rather than a misleading
                # multi-day figure -- the next fresh refresh recovers it.
                if prev_close and _consecutive_sessions(prev_date, close_date):
                    change_pct = (close / prev_close - 1) * 100
                else:
                    change_pct = None
                    if prev_close:
                        _slog(f"[dashboard] {ticker}: non-consecutive sessions "
                              f"{prev_date} -> {close_date}; change omitted")
                rows.append({"ticker": ticker, "close": close, "change_pct": change_pct,
                             "rsi_14": rsi_14, "close_date": close_date, "rsi_date": rsi_date,
                             "updated_at": now})
            except Exception as e:
                _slog(f"[dashboard] Failed to refresh {ticker}: {e}")
        if rows:
            storage.save_dashboard_snapshot(rows)
            _slog(f"[dashboard] Refreshed {len(rows)}/{len(DASHBOARD_TICKERS)} tickers")
    except Exception as e:
        _slog(f"[dashboard] Refresh failed: {e}")
    finally:
        # This is a short-lived thread that touches YF_SESSION (via
        # fetch_and_cache_swing_history's yf.download) -- without this, its
        # thread-local curl handle leaks every time a scan is launched (see
        # yf_session.py's module docstring). Not a crash risk on its own
        # (Curl.__del__ is neutralized there), but an unbounded number of
        # scans over a long-running process means an unbounded number of
        # leaked native handles.
        close_thread_curl()


def _refresh_fx_rates_bg() -> None:
    """Refresh USD conversion rates for every non-USD financial_currency
    currently in use. Runs in its own daemon thread spawned alongside the
    index dashboard refresh -- isolated so a failure here can never block or
    break the actual market scan."""
    try:
        fx_rates.refresh_fx_rates(log=_slog)
    except Exception as e:
        _slog(f"[fx] Refresh failed: {e}")
    finally:
        close_thread_curl()  # see the matching note in _refresh_index_dashboard above


def _start_scan_thread(ticker_list: list[str], daily_str: str | None, weekly_str: str | None,
                       fetch_peers: bool, vpn_rotate: bool) -> dict | None:
    """UI/session-state-free scan launcher. Stops any existing scan, registers
    the new one in scan_state.PROC_SCAN (process-level, survives reruns), and
    starts scan-thread. Safe to call from a bare background thread (no
    Streamlit ScriptRunContext) as well as from the main script -- never
    touches st.* or st.session_state.

    Returns {"progress","pause_event","stop_event","analysis_dt","thread"},
    or None if ticker_list was empty.
    """
    if not ticker_list:
        return None

    # Refresh the index dashboard at scan START (not completion) so it
    # reflects current market conditions right away rather than waiting on
    # a full "scan all tickers" run that can take many minutes. Independent
    # daemon thread -- never blocks this function or the scan it launches.
    threading.Thread(target=_refresh_index_dashboard, daemon=True,
                     name="dashboard-refresh").start()

    # NOTE: FX rates are deliberately NOT refreshed here at scan start.
    # An earlier version fired a concurrent fx-rates yf.download() thread
    # right here, and it directly coincided with FX pairs failing
    # (TypeError NoneType) AND the same-currency tickers' quoteSummary/
    # timeseries fundamentals coming back empty through all retries --
    # three yfinance request streams (tech bulk, dashboard, fx) hammering
    # one shared session at the same instant. The post-scan refresh inside
    # _scan_entry's finally block is the sole FX refresh point now: it runs
    # when nothing else is in flight, and it already covers the
    # new-currency bootstrapping case by definition (it runs after the scan
    # that discovered the currency).

    analysis_dt = _now_cst()

    # Stop any running scan — the module-level event (which may belong to a
    # different session that has since disconnected, or a headless-launched
    # scan with no session at all). Just capturing the reference here is
    # cheap and synchronous; the actual WAIT for it to exit happens inside
    # the new scan's own thread below (_scan_entry), not here -- this
    # function runs inline on whatever thread called it, which for the
    # sidebar button is the MAIN STREAMLIT SCRIPT THREAD. Blocking here
    # would freeze the entire page (no rendering at all) until the old scan
    # finishes; deferring the wait into the new background thread keeps this
    # function fast while still preventing the two scans from running
    # concurrently -- see the comment in _scan_entry for why that matters.
    _old_scan = None
    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.PROC_SCAN is not None:
            _scan_state.PROC_SCAN["stop_event"].set()
            _old_scan = _scan_state.PROC_SCAN

    pause_event = threading.Event()
    stop_event  = threading.Event()
    # Initialize synchronously with real values so the progress bar renders at
    # 0% on the very first paint -- the background thread (scan_thread_func)
    # only populates total/done AFTER waiting for any prior scan to exit, so an
    # empty {} here left a window (whole duration of a fast few-ticker scan)
    # where the renderer/fragment saw nothing and drew no bar. Same dict object
    # is registered in PROC_SCAN and returned as rec["progress"], so the thread
    # keeps refining it in place.
    progress    = {"total": len(ticker_list), "done": 0, "current": "Starting…",
                   "finished": False, "failures": {}}

    # Register at process level BEFORE starting the thread so a reconnect
    # during the first batch can already adopt this scan.
    with _scan_state.PROC_SCAN_LOCK:
        _scan_state.PROC_SCAN = {
            "progress":    progress,
            "pause_event": pause_event,
            "stop_event":  stop_event,
            "analysis_dt": analysis_dt,
            "thread":      None,  # filled in below once the thread object exists
        }

    def _scan_entry():
        # Wait for the previous scan's thread to actually exit before doing
        # any work, so two overlapping launches run strictly sequentially
        # instead of concurrently. This runs on the NEW scan's own
        # background thread (not the caller's thread), so it never freezes
        # the page even if the old scan takes a while to wind down.
        #
        # Why this matters: stop_event (set on _old_scan just above) is only
        # checked once per outer BATCH iteration in scan_thread_func --
        # fetch_and_store_bulk itself (the bulk yf.download() + per-ticker
        # processing within a single batch) has no stop awareness at all.
        # For a single-batch scan (the common case for a small manual
        # re-run), setting stop_event does NOT interrupt an in-flight
        # download. Without this join, two overlapping launches (e.g.
        # Streamlit double-executing a script for one click -- confirmed via
        # duplicate exec_ids in scan_debug.log for the same click) run two
        # FULLY INDEPENDENT concurrent yf.download() calls for the same
        # tickers, each writing to the same DB rows -- wasteful, and the
        # suspected direct cause of tickers intermittently coming back with
        # no tech data.
        if _old_scan is not None:
            _old_thread = _old_scan.get("thread")
            if _old_thread is not None and _old_thread.is_alive():
                _slog("[scan] Waiting for previous scan-thread to exit before starting…")
                _old_thread.join(timeout=180)
                if _old_thread.is_alive():
                    _slog("[scan] Previous scan-thread still alive after 180s wait — proceeding anyway")
        # Prevent macOS idle sleep for the duration of this scan. Suspected
        # cause of a scan "starting but pausing" (2026-08-24): while the Mac
        # is actually asleep, NO Python code runs at all -- not just network
        # I/O, everything freezes, including the heartbeat and every timer
        # in this process -- so no in-process timeout can detect or recover
        # from it. `caffeinate -i` blocks idle sleep (not display sleep) for
        # exactly as long as this subprocess lives; explicitly terminated in
        # the finally block below so the Mac is free to sleep again the
        # instant the scan ends. Silently skipped on non-Mac (caffeinate
        # missing) or if spawning it fails for any reason -- never blocks
        # the scan itself.
        #
        # Known limitation this does NOT cover: macOS "clamshell sleep"
        # (lid closed while unplugged, or lid closed with no external
        # display even on AC power) is enforced by the hardware/firmware
        # and cannot be blocked by ANY software assertion, caffeinate
        # included. Keep the lid open (or an external display connected)
        # for the 4:30pm ET auto-scan window if this recurs.
        _caffeinate = None
        try:
            _caffeinate = subprocess.Popen(
                ["caffeinate", "-i"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except Exception as e:
            _slog(f"[scan] caffeinate unavailable, sleep not blocked: {e}")

        try:
            scan_thread_func(ticker_list, analysis_dt, daily_str, weekly_str,
                             pause_event, stop_event, progress, fetch_peers, vpn_rotate)
        except Exception:
            _slog(f"[scan] scan-thread crashed: {traceback.format_exc()}")
        finally:
            if _caffeinate is not None:
                try:
                    _caffeinate.terminate()
                except Exception:
                    pass
            # Always release this thread's curl handle, even if the scan
            # raised — a dead thread's handle aborts the process when GC'd.
            close_thread_curl()
            # Refresh the stale-ticker banner right after any scan (manual or
            # scheduled) finishes, instead of waiting for the next hourly
            # background check -- avoids the banner showing a stale count for
            # up to an hour right after a scan that actually fixed it.
            _refresh_stale_count()
            # Refresh FX rates AGAIN after the scan completes, not just at
            # scan start (see the call in _start_scan_thread above). The
            # scan-start refresh only knows about currencies already in the
            # DB *before* this scan ran -- if this scan is the first time a
            # ticker in a brand-new currency gets scanned, that currency's
            # rate wouldn't exist yet, and every $ column for that ticker
            # would show None instead of a converted value until some LATER
            # scan happened to refresh rates again. Re-running here closes
            # that gap: by the time results are actually viewed, any
            # currency this scan just discovered already has a rate cached.
            try:
                fx_rates.refresh_fx_rates(log=_slog)
            except Exception as e:
                _slog(f"[fx] Post-scan refresh failed: {e}")
            # Safety net: scan_thread_func already clears scan_state.PROC_SCAN
            # on its own happy-path completion (matching stop_event identity
            # so it never clobbers a newer scan's registration). If it raised
            # before reaching that point, this ensures PROC_SCAN still gets
            # cleared -- otherwise it would stay stuck non-None forever,
            # silently blocking every future scan (manual or scheduled)
            # behind the "already running" guard. No-op if already cleared.
            with _scan_state.PROC_SCAN_LOCK:
                if _scan_state.PROC_SCAN is not None and _scan_state.PROC_SCAN.get("stop_event") is stop_event:
                    _scan_state.PROC_SCAN = None

    t = threading.Thread(target=_scan_entry, daemon=True, name="scan-thread")
    # Store the thread object in scan_state.PROC_SCAN (matched by stop_event
    # identity, same guard used elsewhere) so a LATER overlapping
    # _start_scan_thread call can join() this one before starting its own
    # scan, instead of running concurrently with it.
    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.PROC_SCAN is not None and _scan_state.PROC_SCAN.get("stop_event") is stop_event:
            _scan_state.PROC_SCAN["thread"] = t
    t.start()
    return {"progress": progress, "pause_event": pause_event, "stop_event": stop_event,
            "analysis_dt": analysis_dt, "thread": t}


def _launch_scan(ticker_list: list[str], label: str) -> None:
    """Sidebar-button entry point: reads widget/session state, starts the
    scan via _start_scan_thread, mirrors the result into st.session_state,
    and renders the sidebar confirmation/error."""
    daily_str   = str(daily_date_input)  if daily_date_input  else None
    weekly_str  = str(weekly_date_input) if weekly_date_input else None
    fetch_peers = st.session_state.get("fetch_peers", True)
    vpn_rotate  = st.session_state.get("vpn_rotate",  False)

    # Also stop this session's own previously-tracked scan (covers the case
    # where st.session_state's copy has drifted from scan_state.PROC_SCAN,
    # e.g. after a reconnect) -- _start_scan_thread only stops via PROC_SCAN.
    if st.session_state.scan_stop_event:
        st.session_state.scan_stop_event.set()

    rec = _start_scan_thread(ticker_list, daily_str, weekly_str, fetch_peers, vpn_rotate)
    if rec is None:
        st.sidebar.error("No tickers to process. Enter tickers or check tickers.txt.")
        return

    st.session_state.scan_pause_event  = rec["pause_event"]
    st.session_state.scan_stop_event   = rec["stop_event"]
    st.session_state.scan_progress     = rec["progress"]
    st.session_state.last_analysis_dt  = rec["analysis_dt"]
    st.session_state.last_tickers      = []
    st.session_state.last_detail_map   = {}
    st.session_state["last_inds_live"] = {}
    st.session_state.scan_thread       = rec["thread"]
    st.sidebar.success(label)


def _launch_scan_headless(ticker_list: list[str], label: str,
                          fetch_peers: bool = True, vpn_rotate: bool = True) -> bool:
    """Scheduler entry point -- no Streamlit context available, so logs via
    _slog instead of st.sidebar.*. fetch_peers/vpn_rotate default True since
    an unattended run has no one watching to react to errors."""
    rec = _start_scan_thread(ticker_list, None, None, fetch_peers, vpn_rotate)
    if rec is None:
        _slog(f"[auto-scan] launch skipped: empty ticker list ({label})")
        return False
    _slog(f"[auto-scan] LAUNCHED  {label}  analysis_dt={rec['analysis_dt']}")
    return True


_AUTO_SCAN_POLL_SECS = 300  # 5 min -- trigger is a single afternoon instant, no need for tight polling


def _auto_scan_poll() -> None:
    """Checked every _AUTO_SCAN_POLL_SECS by the auto-scan-scheduler thread.
    Launches a full scan of any tickers not yet scanned since 4:30pm ET on a
    trading day, once. Idempotent via storage.get_tickers_run_since (the
    same mechanism "Run Unseen Today" uses) rather than a separate in-memory
    "did I fire today" flag -- naturally a no-op once today's scan (whether
    scheduled or manually started) has completed, and naturally resumes just
    the remainder if this process restarts mid-afternoon."""
    prefs = _load_prefs()
    if not prefs.get("auto_scan_enabled", True):
        return                                   # toggle off

    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.PROC_SCAN is not None:
            return                                # a scan (scheduled or manual) is already running -- never overlap
        if _scan_state.ETF_FETCH_RUNNING:
            # An ETF fetch holds the same YF_DL_LOCK and the same single DuckDB
            # writer. A full-universe ETF run takes hours, so one started in the
            # afternoon is still going at 16:30 ET; overlapping turns both into
            # a crawl and the 17:30 newsletter scan gate is what fails. The poll
            # runs every 5 min and is idempotent, so deferring costs nothing --
            # it resumes the moment the fetch ends.
            _slog("[auto-scan] DEFER  ETF fetch in progress")
            return

    from market_calendar import now_et, get_trading_days
    _now = now_et()
    if not get_trading_days(_now.date(), _now.date()):
        return                                    # weekend/holiday
    if (_now.hour, _now.minute) < (16, 30):
        return                                    # not yet 4:30pm ET

    _cutoff = datetime.now(CST).replace(hour=15, minute=30, second=0, microsecond=0)
    cutoff_str = _cutoff.strftime("%Y-%m-%d %H:%M:%S CST")   # 15:30 CST == 16:30 ET
    # "Done" = scanned since cutoff OR skipped today (bulk download returned no
    # data -- delisted or a transient empty batch). Without the skip union, a
    # ticker that never gets an analysis_runs row would be relaunched every
    # poll all day, re-hitting Yahoo. Scoped to the auto poll only; manual
    # Run Unseen/Stale intentionally ignore scan_skip_log.
    already_done = storage.get_tickers_run_since(cutoff_str)
    already_done |= storage.get_scan_skip_tickers(datetime.now(CST).date().isoformat())
    all_tickers  = load_ticker_list()
    ticker_list  = [t for t in all_tickers if t not in already_done]

    if not ticker_list:
        _slog(f"[auto-scan] SKIP  already done  {len(already_done)}/{len(all_tickers)} "
              f"tickers scanned/skipped since {cutoff_str}")
        _auto_stale_retry(set(all_tickers))
        _auto_etf_refresh()
        return

    label = f"Auto scan 4:30pm ET — {len(ticker_list)} tickers ({len(already_done)} already run)"
    _launch_scan_headless(ticker_list, label, fetch_peers=True, vpn_rotate=True)


_AUTO_STALE_MAX_ATTEMPTS = 3
_AUTO_STALE_SPACING_SECS = 30 * 60


def _auto_stale_retry(universe: set[str]) -> None:
    """Re-scan tickers the day's scan left a session behind.

    "Done" in _auto_scan_poll means *scanned*, not *got today's bar*. On
    2026-10-01 Yahoo served 30 Sep as the newest bar for ~1,130 tickers in the
    second half of the auto scan; they were stored, counted as done, and --
    because storage.mark_old_tech_finalized() flips any pre-today row to
    finalized -- invisible to refetch_unfinalized too. Only the manual
    "Refresh Stale Data" button could repair them.

    Retries only tickers whose newest row is the PREVIOUS session (fresh
    yesterday, missing today), so delisted names drop out by themselves.
    Capped at _AUTO_STALE_MAX_ATTEMPTS per session, spaced
    _AUTO_STALE_SPACING_SECS apart, and run WITHOUT VPN rotation -- the
    stale batches on 10-01 all ran after rotating to non-US exits.
    """
    from market_calendar import last_completed_trading_day, get_trading_days
    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.ETF_FETCH_RUNNING:
            return      # same reason as _auto_scan_poll; reached via its
                        # "already done" branch, which returns before that guard
    target = last_completed_trading_day()
    if not target:
        return
    st_ = _scan_state.AUTO_STALE
    if st_["date"] != target:
        st_.update(date=target, attempts=0, last=0.0)
    if st_["attempts"] >= _AUTO_STALE_MAX_ATTEMPTS:
        return
    if st_["last"] and time.monotonic() - st_["last"] < _AUTO_STALE_SPACING_SECS:
        return

    t = date.fromisoformat(target)
    sessions = get_trading_days((t - timedelta(days=10)).isoformat(), target)
    if len(sessions) < 2:
        return
    prev = sessions[-2]
    behind = sorted(storage.get_tickers_latest_tech_on(prev) & universe)
    if not behind:
        return

    st_["attempts"] += 1
    st_["last"] = time.monotonic()
    label = (f"Auto stale retry {st_['attempts']}/{_AUTO_STALE_MAX_ATTEMPTS} — "
             f"{len(behind)} tickers still on {prev}, want {target}")
    _slog(f"[auto-scan] STALE RETRY  {label}")
    _launch_scan_headless(behind, label, fetch_peers=False, vpn_rotate=False)


_AUTO_ETF_MAX_ATTEMPTS = 2
_AUTO_ETF_SPACING_SECS = 30 * 60
# Share of the fetch universe that must already have the session's bar for the
# refresh to count as done. Not 100%: ~20-30 funds a day return nothing
# (delistings, renames) and would otherwise relaunch the fetch every poll.
_AUTO_ETF_DONE_SHARE = 0.90


def _auto_etf_refresh() -> None:
    """Fetch the liquid ETF universe once the day's stock scan is done.

    Reached only from _auto_scan_poll's "already done" branch (after the stale
    retry, which goes first), so it never competes with the stock scan for
    YF_DL_LOCK and the DuckDB writer. The fetch is the same one the ETF tab's
    Fetch button starts (liquid universe, 30-day profile age), under the
    _ETF_FETCH_STATE key "auto" so the tab can show its progress. It ends by
    exporting etf_cache.json, which the Daily Scan email reads -- the email
    waits for it until 19:00 ET while this is enabled.

    Measured Dec 2026: ~20 min for ~3,700 ETFs once incremental, the first run
    (one-time full rewrite of every history) a few minutes longer.
    """
    if not _load_prefs().get("etf_auto_refresh", True):
        return
    from market_calendar import last_completed_trading_day
    target = last_completed_trading_day()
    if not target:
        return
    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.PROC_SCAN is not None or _scan_state.ETF_FETCH_RUNNING:
            return
    st_ = _scan_state.AUTO_ETF
    if st_["date"] != target:
        st_.update(date=target, attempts=0, last=0.0)
    if st_["attempts"] >= _AUTO_ETF_MAX_ATTEMPTS:
        return
    if st_["last"] and time.monotonic() - st_["last"] < _AUTO_ETF_SPACING_SECS:
        return

    universe, _dropped = _etf_liquid_universe(load_etf_list())
    if not universe:
        return
    try:
        latest = storage.get_latest_tech_dates(universe)
        have = sum(1 for d, _ in latest.values() if d == target)
    except Exception as e:
        _slog(f"[etf-auto] could not read ETF dates ({e}) -- fetching anyway")
        have = 0
    if have >= _AUTO_ETF_DONE_SHARE * len(universe):
        return                                   # already refreshed for target

    st_["attempts"] += 1
    st_["last"] = time.monotonic()
    refused = _start_etf_fetch("auto", universe)
    if refused:
        _slog(f"[etf-auto] not started: {refused}")
    else:
        _slog(f"[etf-auto] LAUNCHED attempt {st_['attempts']}/{_AUTO_ETF_MAX_ATTEMPTS} "
              f"for {target}: {len(universe)} ETFs ({have} already current, "
              f"{_dropped} below the liquidity floor)")


def _auto_scan_poll_serialised(caller: str) -> None:
    """_auto_scan_poll under scan_state.AUTO_POLL_LOCK -- see there for why.
    Never raises (both callers are background threads)."""
    if not _scan_state.AUTO_POLL_LOCK.acquire(blocking=False):
        return
    try:
        _auto_scan_poll()
    except Exception:
        _slog(f"[auto-scan] {caller} poll failed: {traceback.format_exc()}")
    finally:
        _scan_state.AUTO_POLL_LOCK.release()


def _auto_scan_loop() -> None:
    while True:
        time.sleep(_AUTO_SCAN_POLL_SECS)
        _auto_scan_poll_serialised("scheduled")


if _scan_state.start_thread_once("auto-scan-scheduler", _auto_scan_loop):
    _slog("[auto-scan] SCHEDULER START")


if run_btn:
    raw = ticker_input.strip()
    if raw:
        ticker_list = [t.strip().upper() for t in raw.split(",") if t.strip()]
        label = f"Analyzing {len(ticker_list)} ticker(s): {', '.join(ticker_list)}"
    else:
        ticker_list = load_ticker_list()
        label = f"Scan started — {len(ticker_list)} tickers"
    _launch_scan(ticker_list, label)

if run_unseen_btn:
    # Build cutoff: today at 15:00 CST in the same format as run_dt
    _cutoff = datetime.now(CST).replace(hour=15, minute=0, second=0, microsecond=0)
    cutoff_str = _cutoff.strftime("%Y-%m-%d %H:%M:%S CST")
    already_done = storage.get_tickers_run_since(cutoff_str)

    raw = ticker_input.strip()
    if raw:
        all_tickers = [t.strip().upper() for t in raw.split(",") if t.strip()]
    else:
        all_tickers = load_ticker_list()

    ticker_list = [t for t in all_tickers if t not in already_done]
    if not ticker_list:
        st.sidebar.info("All tickers already scanned today after 3 pm CST.")
    else:
        label = (
            f"Unseen scan — {len(ticker_list)} tickers "
            f"({len(already_done)} already run today skipped)"
        )
        _launch_scan(ticker_list, label)

if run_stale_btn:
    from market_calendar import last_completed_trading_day
    _stale_target = last_completed_trading_day()
    if _stale_target:
        # Only the active universe -- tickers dropped from tickers.txt stay
        # stale forever and would otherwise be re-scanned on every click.
        _active = set(load_ticker_list())
        _stale_tickers = [t for t in storage.get_tickers_with_stale_tech(_stale_target)
                          if t in _active]
        if not _stale_tickers:
            st.sidebar.info("No stale tickers found.")
        else:
            _launch_scan(_stale_tickers, f"Stale data refresh — {len(_stale_tickers)} tickers")
    else:
        st.sidebar.warning("Could not determine target trading day.")

# ─────────────────────────────────────────────────────────────────────────────
# Scan progress (fragment — auto-refreshes every 2 s without full-page rerun)
# ─────────────────────────────────────────────────────────────────────────────
_scan_progress_autorefresh()

# ─────────────────────────────────────────────────────────────────────────────
# AI Analysis progress (fragment — auto-refreshes every 2 s)
# ─────────────────────────────────────────────────────────────────────────────
_ai_progress_autorefresh()

# ─────────────────────────────────────────────────────────────────────────────
# AI Analysis confirmation dialog (modal — freezes page)
# ─────────────────────────────────────────────────────────────────────────────
if "ai_confirm_pending" in st.session_state:
    _ai_confirm_dialog(st.session_state["ai_confirm_pending"]["tickers"])

# ── Register all saved tabs so their filter state is available before pending ops
for _saved_tab in _load_prefs().get("scan_tabs", [{"id": "history", "name": "Market Scan"}]):
    _register_scan_tab(_saved_tab["id"])

# ─────────────────────────────────────────────────────────────────────────────
# Apply any pending filter/column ops (must run before any filter widgets render)
# ─────────────────────────────────────────────────────────────────────────────
_process_pending_ops()

# ─────────────────────────────────────────────────────────────────────────────
# Tabs
# ─────────────────────────────────────────────────────────────────────────────
def render_scan_tab(tab_id: str) -> None:
    """Render a full Market Scan tab for the given tab_id."""
    _register_scan_tab(tab_id)
    tk = _tab_filter_keys(tab_id)

    # ── Tab rename / delete controls ─────────────────────────────────────────
    _prefs_tabs = _load_prefs()
    _scan_tabs_cfg = _prefs_tabs.get("scan_tabs", [{"id": "history", "name": "Market Scan"}])
    _this_tab_cfg = next((t for t in _scan_tabs_cfg if t["id"] == tab_id), None)
    _tab_display_name = _this_tab_cfg["name"] if _this_tab_cfg else tab_id
    _can_delete = len(_scan_tabs_cfg) > 1

    with st.expander("⚙️ Tab settings", expanded=False):
        _tc1, _tc2, _tc3 = st.columns([3, 1, 1])
        with _tc1:
            _new_tab_name = st.text_input(
                "Tab name", value=_tab_display_name,
                key=f"_tab_rename_input_{tab_id}",
                label_visibility="collapsed",
            )
        with _tc2:
            if st.button("Rename", key=f"_tab_rename_btn_{tab_id}"):
                _nn = _new_tab_name.strip()
                if _nn and _nn != _tab_display_name and _this_tab_cfg:
                    _this_tab_cfg["name"] = _nn
                    _save_prefs(_prefs_tabs)
                    st.rerun()
        with _tc3:
            if st.button("🗑️ Delete tab", key=f"_tab_del_btn_{tab_id}",
                         disabled=not _can_delete,
                         help="Cannot delete the last remaining scan tab" if not _can_delete else ""):
                _prefs_tabs["scan_tabs"] = [t for t in _scan_tabs_cfg if t["id"] != tab_id]
                _save_prefs(_prefs_tabs)
                st.rerun()

    all_dts = get_all_run_datetimes()

    if not all_dts:
        st.info("No historical data yet.")
        return

    # ── Stale data warning ────────────────────────────────────────────────────
    _stale_n = st.session_state.get("_stale_count", 0)
    _stale_target = st.session_state.get("_stale_target_date", "")
    if _stale_n and _stale_target:
        st.warning(
            f"{_stale_n} tickers have Close/Change% data older than {_stale_target}. "
            f"Run a new scan to refresh.",
            icon="⚠️",
        )

    st.caption("Rows sorted: newest datetime first, then alphabetical ticker")

    # Pre-read widget states for data fetching before widget rendering
    _f_tickers_pre   = st.session_state.get(tk["f_ticker_multi"], [])
    _f_dts_pre       = st.session_state.get(tk["f_dt"], [])
    _only_latest_pre       = st.session_state.get(tk["only_latest"], False)
    _only_latest_close_pre = st.session_state.get(tk["only_latest_close"], True)
    _show_sub_pre          = st.session_state.get(tk["show_sub"], False)
    _f_sectors_pre   = st.session_state.get(tk["f_sector"], [])
    _mc_lo_pre       = st.session_state.get(tk["mc_lo"], 1.0)
    _mc_hi_pre       = st.session_state.get(tk["mc_hi"], None)
    _cust_start_pre_raw = st.session_state.get(_tab_extra_ss(tab_id, "cust_start"), None)
    _cust_end_pre_raw   = st.session_state.get(_tab_extra_ss(tab_id, "cust_end"), None)
    _cust_start_pre  = _cust_start_pre_raw.isoformat() if _cust_start_pre_raw else ""
    _cust_end_pre    = _cust_end_pre_raw.isoformat() if _cust_end_pre_raw else ""
    # Trigger config (pre-read before widget rendering)
    _trig_load_defaults(tab_id)
    _trig_start_conds_pre = st.session_state.get(f"{tab_id}_trig_start_conds", [])
    _trig_start_logic_pre = st.session_state.get(f"{tab_id}_trig_start_logic", "AND")
    _trig_end_conds_pre   = st.session_state.get(f"{tab_id}_trig_end_conds", [])
    _trig_end_logic_pre   = st.session_state.get(f"{tab_id}_trig_end_logic", "AND")

    # ── Fetch rows ────────────────────────────────────────────────────────────
    # Data-version token: latest run_dt (advances on any scan, any process) +
    # a local edit counter (scan_state.DATA_VERSION, bumped on edits). Filter/
    # sort reruns keep the same token -> the cached loaders below are hits.
    _data_ver = f"{get_latest_run_datetime()}::{_scan_state.DATA_VERSION}"
    # Latest-run-per-ticker fast path: only when the user wants one row per
    # ticker (_only_latest) and isn't pinning specific historical datetimes.
    # NOT triggered by _only_latest_close alone -- that's a per-ticker close-
    # date filter applied over full history, a different semantic. Fetches
    # ~120x fewer rows (see get_all_summaries).
    _latest_only = _only_latest_pre and not _f_dts_pre
    filt_rows = _cx_summaries(
        _data_ver,
        _tset(_f_tickers_pre),
        tuple(_f_dts_pre) if _f_dts_pre else (),
        _latest_only,
    )
    total_before = len(filt_rows)

    if _only_latest_pre or _only_latest_close_pre:
        _seen: dict[str, str] = {}
        for r in filt_rows:
            t, dt = r["ticker"], r.get("analysis_datetime", "")
            if t not in _seen or dt > _seen[t]:
                _seen[t] = dt
        filt_rows = [r for r in filt_rows
                     if r.get("analysis_datetime") == _seen.get(r["ticker"])]

    # Rows with unknown (None) market cap are NEVER excluded by these filters --
    # min/max cap should only screen out stocks confirmed to be outside the
    # range, not stocks we simply failed to fetch a market cap for (e.g. a
    # transient fundamentals-fetch gap). Excluding unknowns here made freshly
    # scanned tickers silently vanish from the table with no visible cause.
    if _mc_lo_pre is not None:
        filt_rows = [r for r in filt_rows
                     if _mkt_cap_b(r.get("market_cap")) is None
                     or _mkt_cap_b(r.get("market_cap")) >= _mc_lo_pre]
    if _mc_hi_pre is not None:
        filt_rows = [r for r in filt_rows
                     if _mkt_cap_b(r.get("market_cap")) is None
                     or _mkt_cap_b(r.get("market_cap")) <= _mc_hi_pre]

    # ── Fetch fund/tech data ──────────────────────────────────────────────────
    _tickers_pre   = list({r["ticker"] for r in filt_rows})
    fund_map       = _cx_fundamentals(_data_ver, _tset(_tickers_pre))
    tech_map       = _cx_tech(_data_ver, _tset(_tickers_pre))

    if _only_latest_close_pre:
        _close_dates = {t: tc.get("as_of_date", "") for t, tc in tech_map.items() if tc.get("as_of_date")}
        if _close_dates:
            _max_close = max(_close_dates.values())
            filt_rows = [r for r in filt_rows if _close_dates.get(r["ticker"], "") == _max_close]

    si_map         = _extract_si(fund_map)
    ne_map         = _extract_ne(fund_map)
    net_map        = _extract_net(fund_map)
    company_map    = _extract_company(fund_map)

    _s2i: dict[str, set[str]] = {}
    for s, i in si_map.values():
        if s != "N/A" and i != "N/A":
            _s2i.setdefault(s, set()).add(i)
    all_sectors = sorted({s for s, _ in si_map.values() if s != "N/A"})
    if _f_sectors_pre:
        avail_industries = sorted({i for s in _f_sectors_pre for i in _s2i.get(s, set())})
    else:
        avail_industries = sorted({i for _, i in si_map.values() if i != "N/A"})

    # ── Row 1: ticker | datetime | sector | industry ──────────────────────────
    all_stored_tickers = get_all_tickers()
    fc1, fc2, fc3, fc4 = st.columns(4)
    with fc1:
        f_tickers = st.multiselect("Filter by Ticker", options=all_stored_tickers,
                                   key=tk["f_ticker_multi"])
    with fc2:
        f_dts = st.multiselect("Filter by Datetime", options=all_dts, key=tk["f_dt"])
    with fc3:
        f_sectors = st.multiselect("Filter by Sector", options=all_sectors,
                                   key=tk["f_sector"])
    with fc4:
        f_industries = st.multiselect("Filter by Industry", options=avail_industries,
                                      key=tk["f_industry"])

    # ── Row 2: Mkt cap + custom period dates ──────────────────────────────────
    mc1, mc2, cp1, cp2 = st.columns(4)
    with mc1:
        mc_lo = st.number_input("Mkt Cap min ($B)", value=1.0, min_value=0.0,
                                placeholder="no min", key=tk["mc_lo"],
                                format="%.2f", step=1.0)
    with mc2:
        mc_hi = st.number_input("Mkt Cap max ($B)", value=None, min_value=0.0,
                                placeholder="no max", key=tk["mc_hi"],
                                format="%.2f", step=1.0)
    with cp1:
        _cust_start_val = st.date_input(
            "Custom Period Start (blank = Jan 1 this year)", value=None,
            format="DD/MM/YYYY",
            key=_tab_extra_ss(tab_id, "cust_start"),
        )
    with cp2:
        _cust_end_val = st.date_input(
            "Custom Period End (blank = today)", value=None,
            format="DD/MM/YYYY",
            key=_tab_extra_ss(tab_id, "cust_end"),
        )

    # ── Trigger conditions UI ─────────────────────────────────────────────────
    _render_trigger_ui(tab_id)

    # ── Indicator filter ──────────────────────────────────────────────────────
    ind_filter, col_filter = render_indicator_filter(tab_id)

    if f_sectors:
        filt_rows = [r for r in filt_rows
                     if si_map.get(r["ticker"], ("N/A",))[0] in f_sectors]
    if f_industries:
        filt_rows = [r for r in filt_rows
                     if si_map.get(r["ticker"], ("N/A", "N/A"))[1] in f_industries]

    filt_rows = apply_indicator_filter(filt_rows, ind_filter)

    _ticker_latest: dict[str, str] = {}
    for r in filt_rows:
        t  = r["ticker"]
        dt = r.get("analysis_datetime", "")
        if t not in _ticker_latest or dt > _ticker_latest[t]:
            _ticker_latest[t] = dt
    detail_map: dict = {}
    for t, dt in _ticker_latest.items():
        t_det = get_detail_filtered(ticker=t, analysis_dt=dt)
        if t in t_det:
            detail_map[t] = t_det[t]

    # ── Price-history-derived returns (spot/rolling, custom period, trigger) ──
    # Computed BEFORE the column filter runs, over the FULL pre-filter ticker
    # set. Any filter on a returns-derived column (5D/1M/.../Cust/Trig Px%/
    # Vol%) needs this data to evaluate correctly -- these columns are
    # populated from _build_value_record's `returns` arg, not detail/fund/
    # tech. Previously this block ran only AFTER col_filter, so during
    # filtering every such column was None for every ticker and any filter
    # on them silently excluded everything, no matter how many records
    # actually matched.
    _ph_tickers_all = [r["ticker"] for r in filt_rows]
    _ph_returns: dict[str, dict] = _cx_returns(_data_ver, _tset(_ph_tickers_all)) if _ph_tickers_all else {}

    from datetime import date as _date, timedelta as _td
    _today_str = _date.today().isoformat()
    _cust_s = _cust_start_pre or _date(_date.today().year, 1, 1).isoformat()
    _cust_e = _cust_end_pre or _today_str
    _cust_returns = _cx_custom_returns(_data_ver, _tset(_ph_tickers_all), _cust_s, _cust_e) if _ph_tickers_all else {}
    for _t, _cr in _cust_returns.items():
        _ph_returns.setdefault(_t, {}).update(_cr)

    if _ph_tickers_all and _trig_start_conds_pre:
        _trig_results = trigger_engine.compute_trigger_returns(
            _ph_tickers_all,
            _trig_start_conds_pre,
            _trig_start_logic_pre,
            _trig_end_conds_pre,
            _trig_end_logic_pre,
        )
        for _t, _tr in _trig_results.items():
            _ph_returns.setdefault(_t, {}).update(_tr)

    if col_filter:
        _rows_by_ticker_all = {r["ticker"]: r for r in filt_rows}
        _earnings_map_cf = _cx_earnings(_data_ver, _tset(_ph_tickers_all)) if filt_rows else {}
        _pass = set(apply_col_filter(
            _ph_tickers_all, col_filter, detail_map,
            _rows_by_ticker_all, fund_map, tech_map,
            earnings_map=_earnings_map_cf,
            returns_map=_ph_returns,
        ))
        filt_rows = [r for r in filt_rows if r["ticker"] in _pass]

    # ── Pre-build value records ───────────────────────────────────────────────
    _rows_by_ticker = {r["ticker"]: r for r in filt_rows}
    _earnings_map   = _cx_earnings(_data_ver, _tset(_rows_by_ticker)) if filt_rows else {}
    _ph_tickers     = list(_rows_by_ticker.keys())   # post-filter subset of _ph_tickers_all

    _pre_val_records: dict[str, dict] = {
        t: _build_value_record(
            t,
            detail_map.get(t, {}),
            _rows_by_ticker[t],
            fund_map.get(t, {}),
            tech_map.get(t, {}),
            _earnings_map.get(t),
            _ph_returns.get(t),
        )
        for t in _rows_by_ticker
    }

    all_df = build_summary_df(filt_rows, show_sub=_show_sub_pre,
                              include_datetime=True, si_map=si_map,
                              ne_map=ne_map, net_map=net_map,
                              company_map=company_map,
                              tech_map=tech_map)

    # ── Sort controls ─────────────────────────────────────────────────────────
    _sort_rank = pd.Series(dtype=int)
    if not all_df.empty:
        sc1, sc2, sc3 = st.columns([2, 1, 2])
        with sc1:
            _sort_col = st.selectbox(
                "Sort by", _FILTERABLE_COLS,
                index=_FILTERABLE_COLS.index("Score") if "Score" in _FILTERABLE_COLS else 0,
                key=_tab_extra_ss(tab_id, "sort_col"),
            )
        with sc2:
            _sort_asc = st.radio(
                "Order", ["Desc", "Asc"],
                key=_tab_extra_ss(tab_id, "sort_dir"), horizontal=True,
            ) == "Asc"
        with sc3:
            _find_ticker = st.text_input(
                "Find ranking", placeholder="e.g. AAPL",
                key=_tab_extra_ss(tab_id, "find_rank"),
            ).upper().strip()

        _sort_vals = pd.Series({t: _pre_val_records.get(t, {}).get(_sort_col)
                                 for t in all_df["Ticker"]})
        # Normalize all empty/missing sentinels so None is always sorted last
        _SORT_NONE = {"N/A", "", "None", "nan", "NaN"}
        _sort_vals = _sort_vals.map(
            lambda v: pd.NA if (v is None or (isinstance(v, str) and v in _SORT_NONE)
                                or (isinstance(v, float) and pd.isna(v))) else v
        )
        # Rank with nulls at bottom; separate non-null / null to avoid dtype issues
        _sv_non_null = _sort_vals.dropna()
        _sv_null     = _sort_vals[_sort_vals.isna()]
        try:
            _rank_non_null = _sv_non_null.rank(method="min", ascending=_sort_asc).astype(int)
        except TypeError:
            _rank_non_null = pd.Series(range(1, len(_sv_non_null) + 1),
                                       index=_sv_non_null.sort_values(ascending=_sort_asc).index,
                                       dtype=int)
        _rank_null  = pd.Series(len(_sv_non_null) + 1, index=_sv_null.index, dtype=int)
        _sort_rank  = pd.concat([_rank_non_null, _rank_null])
        # Sorted order: non-null values first (in correct direction), nulls last
        try:
            _sv_sorted = _sv_non_null.sort_values(ascending=_sort_asc)
        except TypeError:
            _sv_sorted = _sv_non_null
        _sort_vals = pd.concat([_sv_sorted, _sv_null])
        _sorted_tickers = list(_sort_vals.index)
        _t_order_map = {t: i for i, t in enumerate(_sorted_tickers)}
        all_df = (all_df
                  .assign(_si=all_df["Ticker"].map(_t_order_map))
                  .sort_values("_si")
                  .drop(columns=["_si"])
                  .reset_index(drop=True))

        if _sort_col not in all_df.columns:
            all_df[_sort_col] = all_df["Ticker"].map(
                lambda t: _pre_val_records.get(t, {}).get(_sort_col)
            )

        all_df.insert(0, "#", all_df["Ticker"].map(_sort_rank))

        if _find_ticker:
            _match = all_df[all_df["Ticker"] == _find_ticker]
            if not _match.empty:
                st.info(f"**{_find_ticker}** is ranked **#{int(_match['#'].iloc[0])}** "
                        f"out of {len(all_df)} "
                        f"(sorted by {_sort_col} {'↑' if _sort_asc else '↓'})")
            else:
                st.warning(f"**{_find_ticker}** not found in current filtered results")
    else:
        _sort_col = st.session_state.get(_tab_extra_ss(tab_id, "sort_col"), "Score")
        _sorted_tickers = []

    # ── Show sub-indicators | Show key columns | Latest per ticker | Latest close | Row count ─
    row8c1, row8c2, row8c3, row8c4, row8c5 = st.columns(5)
    with row8c1:
        all_show_sub = st.checkbox("Show sub-indicators", value=False,
                                   key=tk["show_sub"])
    with row8c2:
        all_show_key = st.checkbox("Show key columns", value=True,
                                   key=_tab_extra_ss(tab_id, "show_key_cols"))
    with row8c3:
        only_latest = st.checkbox("Latest entry per ticker only", value=False,
                                  key=tk["only_latest"])
    with row8c4:
        st.checkbox("Latest close date only", value=True,
                    key=tk["only_latest_close"])
    with row8c5:
        st.caption(f"Showing **{len(filt_rows)}** / {total_before} rows")

    st.markdown(
        """<style>
        .stDataEditor [col-id="Comments"] .ag-cell-value,
        .stDataEditor [col-id="Comments"] .ag-group-value,
        .stDataEditor [col-id="Company Summary"] .ag-cell-value,
        .stDataEditor [col-id="Company Summary"] .ag-group-value,
        .stDataEditor [col-id="Revenue Composition"] .ag-cell-value,
        .stDataEditor [col-id="Revenue Composition"] .ag-group-value,
        .stDataEditor [col-id="technical +ve"] .ag-cell-value,
        .stDataEditor [col-id="technical +ve"] .ag-group-value,
        .stDataEditor [col-id="fundamental +ve"] .ag-cell-value,
        .stDataEditor [col-id="fundamental +ve"] .ag-group-value,
        .stDataEditor [col-id="technical -ve"] .ag-cell-value,
        .stDataEditor [col-id="technical -ve"] .ag-group-value,
        .stDataEditor [col-id="fundamental -ve"] .ag-cell-value,
        .stDataEditor [col-id="fundamental -ve"] .ag-group-value {
            white-space: pre-wrap !important;
        }
        .stDataEditor [col-id="Sector"] { min-width: 29px; max-width: 29px; }
        .stDataEditor [col-id="Industry"] { min-width: 11px; max-width: 11px; }
        .stDataEditor [col-id="Mkt Cap ($B)"] { min-width: 25px; max-width: 25px; }
        </style>""",
        unsafe_allow_html=True,
    )

    all_df_disp = all_df.set_index("Ticker") if "Ticker" in all_df.columns else all_df
    all_col_cfg = make_column_config(all_df_disp)

    _emoji_ind_cols: list[str] = []
    for _ind in MAIN_IND_COLS:
        if _ind in all_df_disp.columns:
            _emoji_ind_cols.append(_ind)
        if all_show_sub:
            for _sd in SUB_DISPLAY.values():
                if _sd.startswith(_ind + ".") and _sd in all_df_disp.columns:
                    _emoji_ind_cols.append(_sd)

    _emoji_base = ["#"] + _emoji_ind_cols + ["Score"]
    _emoji_placed = set(_emoji_base)
    # "Show key columns" (checkbox, default on): a fixed curated set placed
    # immediately after Score, in this exact order, BEFORE any active filter
    # cols. Deduped via _emoji_placed, so a filter col that is also a key col
    # stays in this group and is NOT injected again below (no duplicate); the
    # filter-col loop that follows therefore lands remaining filter cols to the
    # right of this group (i.e. right of EV/EBITDA).
    _key_emoji_cols = [
        "PEG Ratio", "Institutions%", "Short % Float (Y)", "Ins Net %",
        "Earns 1D Px%", "Earns 1D Vol%", "Earns 5D Px%", "Earns 5D Vol%",
        "Up Streak Days", "From 52W High%", "ATR%", "Avg $Vol 20D / Mkt Cap%",
        "Q Revenue ($B)", "Q EBITDA ($B)", "Q Net Income ($B)",
        "EV/Revenue", "EV/EBITDA",
    ]
    if all_show_key:
        for _kc in _key_emoji_cols:
            if _kc not in _emoji_placed:
                if _kc not in all_df_disp.columns:
                    _kc_vals = {t: _pre_val_records.get(t, {}).get(_kc) for t in all_df_disp.index}
                    all_df_disp = all_df_disp.copy()
                    all_df_disp[_kc] = all_df_disp.index.map(_kc_vals)
                # Read-only (computed value); "small" preset ≈ half default width.
                all_col_cfg.setdefault(_kc, st.column_config.Column(_kc, width="small", disabled=True))
                _emoji_base.append(_kc)
                _emoji_placed.add(_kc)
    # Auto-inject active column filter cols then sort col immediately after Score
    _active_filt_cols = _active_filter_columns(tab_id)
    for _fc in _active_filt_cols:
        if _fc not in _emoji_placed:
            if _fc not in all_df_disp.columns:
                _fc_vals = {t: _pre_val_records.get(t, {}).get(_fc) for t in all_df_disp.index}
                all_df_disp = all_df_disp.copy()
                all_df_disp[_fc] = all_df_disp.index.map(_fc_vals)
            _emoji_base.append(_fc)
            _emoji_placed.add(_fc)
    if _sort_col not in _emoji_placed and _sort_col in all_df_disp.columns:
        _emoji_base.append(_sort_col)
        _emoji_placed.add(_sort_col)
    # Mkt Cap / Sector / Industry sit right after filter and sort cols
    for _msi in ["Mkt Cap ($B)", "Sector", "Industry"]:
        if _msi not in _emoji_placed and _msi in all_df_disp.columns:
            _emoji_base.append(_msi)
            _emoji_placed.add(_msi)
    # Extra fixed value cols shown after Mkt Cap / Sector / Industry
    _extra_emoji_cols = [
        "3M Wkly Avg Px%", "3M Wkly Avg Vol%",
        "12M Wkly Avg Px%", "12M Wkly Avg Vol%",
        "# Up≥10%", "# Dn≥10%",
        "Q Rev YoY%", "Q EPS YoY%",
        "A Rev YoY%", "A EPS YoY%",
        "Fwd PE", "P/B",
    ]
    for _ec in _extra_emoji_cols:
        if _ec not in _emoji_placed:
            if _ec not in all_df_disp.columns:
                _ec_vals = {t: _pre_val_records.get(t, {}).get(_ec) for t in all_df_disp.index}
                all_df_disp = all_df_disp.copy()
                all_df_disp[_ec] = all_df_disp.index.map(_ec_vals)
            _emoji_base.append(_ec)
            _emoji_placed.add(_ec)

    # Apply narrow column_config widths for compact extra cols.
    # make_column_config runs before injection so these cols have no entry yet;
    # adding them here forces AG Grid to use "small" (~75px) instead of auto-wide.
    _narrow_fmt: dict[str, str] = {
        "3M Wkly Avg Px%":  "%.2f",
        "3M Wkly Avg Vol%": "%.2f",
        "12M Wkly Avg Px%": "%.2f",
        "12M Wkly Avg Vol%":"%.2f",
        "# Up≥10%":         "%d",
        "# Dn≥10%":         "%d",
        "Q Rev YoY%":       "%.2f",
        "Q EPS YoY%":       "%.2f",
        "A Rev YoY%":       "%.2f",
        "A EPS YoY%":       "%.2f",
        "Fwd PE":           "%.2f",
        "P/B":              "%.2f",
    }
    for _nc, _nfmt in _narrow_fmt.items():
        if _nc in all_df_disp.columns:
            all_col_cfg[_nc] = st.column_config.NumberColumn(
                _nc, format=_nfmt, width="small", disabled=True
            )

    # Active column-filter cols default to the narrow ("small") preset --
    # roughly half the default column width -- so the injected filter columns
    # stay compact. Only cols without an existing typed config are touched, so
    # indicators / Source / Status / Mkt Cap keep their own width & behavior;
    # bare value cols (e.g. RSI, returns) that otherwise render auto-wide get
    # narrowed and marked read-only (they are computed values, not editable).
    for _fc in _active_filt_cols:
        if _fc in all_df_disp.columns and _fc not in all_col_cfg:
            all_col_cfg[_fc] = st.column_config.Column(
                _fc, width="small", disabled=True
            )

    _emoji_fixed_right = [
        "Status", "Source", "Comments",
        "technical +ve", "fundamental +ve", "technical -ve", "fundamental -ve",
        "Company Summary", "Revenue Composition",
        "Company Name", "Company Description",
        "Next Earnings Date", "Next Earnings Time",
        "Close", "Change %", "Last Close Date",
        "Datetime",
    ]
    _emoji_col_order = [c for c in _emoji_base if c in all_df_disp.columns]
    _emoji_placed = set(_emoji_col_order)
    _emoji_col_order += [c for c in _emoji_fixed_right if c in all_df_disp.columns and c not in _emoji_placed]
    _emoji_placed = set(_emoji_col_order)
    _emoji_col_order += [c for c in all_df_disp.columns if c not in _emoji_placed]

    all_edited = st.data_editor(
        all_df_disp, column_config=all_col_cfg,
        column_order=_emoji_col_order,
        width="stretch", hide_index=False,
        height=1260,
        key=_tab_extra_ss(tab_id, "emoji_editor"),
    )
    if st.button("💾 Save", key=_tab_extra_ss(tab_id, "save_all")):
        save_edits(filt_rows, all_edited, include_datetime=True)
        st.success("Saved.")
        st.rerun()

    _ai_tickers = list(dict.fromkeys(r["ticker"] for r in filt_rows))
    _n_ai = len(_ai_tickers)
    if _n_ai > 0:
        if st.button(f"🤖 Run AI Analysis on {_n_ai} filtered ticker(s)",
                     key=_tab_extra_ss(tab_id, "ai_run")):
            if _n_ai > AI_MAX_TICKERS:
                st.error(f"Too many tickers ({_n_ai}). Max is {AI_MAX_TICKERS}.")
            else:
                st.session_state["ai_confirm_pending"] = {"tickers": _ai_tickers}
                st.rerun()

    st.markdown("---")

    # ── Value Table ───────────────────────────────────────────────────────────
    hist_tickers = _sorted_tickers if _sorted_tickers else [r["ticker"] for r in filt_rows]
    render_value_table(hist_tickers, detail_map,
                       _rows_by_ticker, fund_map, tab_id,
                       tech_map=tech_map,
                       sort_col=_sort_col,
                       pre_built_records=_pre_val_records,
                       pre_built_earnings=_earnings_map,
                       rank_map=dict(_sort_rank) if not _sort_rank.empty else None,
                       returns_map=_ph_returns)

    st.markdown("---")

    # ── Detail by Analysis Run ────────────────────────────────────────────────
    st.markdown("### 🔍 Detail by Analysis Run")
    st.caption("Ticker dropdown filters to datetimes for that ticker, and vice versa")

    cur_ticker = st.session_state.get(_tab_extra_ss(tab_id, "det_ticker"), "")
    cur_dt     = st.session_state.get(_tab_extra_ss(tab_id, "det_dt"), "")

    avail_dts     = get_datetimes_for_ticker(cur_ticker) if cur_ticker else all_dts
    avail_tickers = get_tickers_for_datetime(cur_dt)     if cur_dt     else all_stored_tickers

    if cur_dt and cur_dt not in avail_dts:
        st.session_state[_tab_extra_ss(tab_id, "det_dt")] = ""
        cur_dt = ""
        avail_dts = get_datetimes_for_ticker(cur_ticker) if cur_ticker else all_dts
    if cur_ticker and cur_ticker not in avail_tickers:
        st.session_state[_tab_extra_ss(tab_id, "det_ticker")] = ""
        cur_ticker = ""
        avail_tickers = get_tickers_for_datetime(cur_dt) if cur_dt else all_stored_tickers

    dcol1, dcol2 = st.columns(2)
    with dcol1:
        det_ticker = st.selectbox("Ticker (optional)", options=[""] + avail_tickers,
                                  key=_tab_extra_ss(tab_id, "det_ticker"))
    with dcol2:
        det_dt = st.selectbox("Datetime (optional)", options=[""] + avail_dts,
                              key=_tab_extra_ss(tab_id, "det_dt"))

    det_ticker_val = det_ticker if det_ticker else None
    det_dt_val     = det_dt     if det_dt     else None

    if det_ticker_val and not det_dt_val:
        dts = get_datetimes_for_ticker(det_ticker_val)
        if not dts:
            st.info(f"No data found for {det_ticker_val}.")
        for dt in dts:
            det_map = get_detail_filtered(ticker=det_ticker_val, analysis_dt=dt)
            render_detail_for_tickers(
                [det_ticker_val], det_map,
                dt_label=dt,
                state_key=f"{tab_id}_{det_ticker_val}_{dt}",
            )
    elif det_ticker_val and det_dt_val:
        det_map = get_detail_filtered(ticker=det_ticker_val, analysis_dt=det_dt_val)
        render_detail_for_tickers(
            [det_ticker_val], det_map,
            dt_label=det_dt_val,
            state_key=f"{tab_id}_{det_ticker_val}_{det_dt_val}",
        )
    elif det_dt_val:
        det_map = get_detail_filtered(analysis_dt=det_dt_val)
        render_detail_for_tickers(
            sorted(det_map.keys()), det_map,
            state_key=f"{tab_id}_dt_{det_dt_val}",
        )
    else:
        st.info("Select a ticker and/or datetime above to view detail.")


# ══════════════════════════════════════════════════════════════════════════════
# Tab management helpers
# ══════════════════════════════════════════════════════════════════════════════

def _get_scan_tabs() -> list[dict]:
    prefs = _load_prefs()
    tabs = prefs.get("scan_tabs", [])
    if not tabs:
        tabs = [{"id": "history", "name": "Market Scan"}]
        prefs["scan_tabs"] = tabs
        _save_prefs(prefs)
    return tabs


def _add_scan_tab() -> None:
    prefs = _load_prefs()
    tabs  = prefs.get("scan_tabs", [{"id": "history", "name": "Market Scan"}])
    if len(tabs) >= 5:
        return
    existing_nums = set()
    for t in tabs:
        if t["id"].startswith("scan_"):
            try:
                existing_nums.add(int(t["id"].split("_")[1]))
            except ValueError:
                pass
    n = 2
    while n in existing_nums:
        n += 1
    new_id   = f"scan_{n}"
    new_name = f"Market Scan {n}"
    tabs.append({"id": new_id, "name": new_name})
    prefs["scan_tabs"] = tabs
    _save_prefs(prefs)
    _register_scan_tab(new_id)
    _copy_tab_settings("history", new_id)


# ══════════════════════════════════════════════════════════════════════════════
# ETF Screen tab
# ══════════════════════════════════════════════════════════════════════════════

# Per-tab background-fetch state. Lives in scan_state (NOT here): app.py's
# module globals reset on every rerun, and _start_etf_fetch calls st.rerun()
# right after starting the thread, so a dict here was always empty by the time
# anything read it. See scan_state.ETF_FETCH.
_ETF_FETCH_STATE = _scan_state.ETF_FETCH


def _start_etf_fetch(tab_id: str, tickers: list[str],
                     profile_max_age_days: int = 30) -> str | None:
    """Start a background ETF fetch. Returns None on success, or a reason string
    if it was refused (a stock scan is already running -- see
    scan_state.ETF_FETCH_RUNNING for why the two must not overlap)."""
    import etf_fetcher
    with _scan_state.PROC_SCAN_LOCK:
        if _scan_state.PROC_SCAN is not None:
            return ("A stock scan is running. Both jobs serialise behind the "
                    "same Yahoo lock and the single DuckDB writer, so running "
                    "them together makes both much slower — wait for the scan.")
        if _scan_state.ETF_FETCH_RUNNING:
            return "An ETF fetch is already running."
        _scan_state.ETF_FETCH_RUNNING = True
    stop = threading.Event()
    log_lines: list[str] = []

    def _log(msg: str) -> None:
        # Unbounded would mean ~6k lines for a full-universe run with errors;
        # the file log (scan_debug.log) keeps everything, this is just the pane.
        log_lines.append(str(msg))
        if len(log_lines) > 500:
            del log_lines[:-500]

    def _progress(done: int, total: int, info: dict | None = None) -> None:
        _st = _ETF_FETCH_STATE.get(tab_id)
        if _st is None:
            return
        _st["done"] = done
        _st["total"] = total
        if info:
            _st.update(info)          # ok / failed / profile_failed / ticker /
                                      # elapsed / eta -- see fetch_and_store_etfs

    def _run() -> None:
        try:
            res = etf_fetcher.fetch_and_store_etfs(
                tickers, log=_log, stop_event=stop, progress=_progress,
                profile_max_age_days=profile_max_age_days)
            _ETF_FETCH_STATE[tab_id]["result"] = res
        except Exception as e:                       # never let the thread die silently
            _ETF_FETCH_STATE[tab_id]["result"] = {"error": str(e)}
            _log(f"ERROR: {e}")
            _log(traceback.format_exc())
            _slog(f"[etf] fetch thread died: {traceback.format_exc()}")
        finally:
            # Must clear on EVERY exit path, or a crashed fetch blocks the
            # 16:30 auto-scan until Streamlit restarts.
            with _scan_state.PROC_SCAN_LOCK:
                _scan_state.ETF_FETCH_RUNNING = False
            _slog("[etf] FETCH END")
            # Snapshot for the Daily Scan email's ETF lists (the newsletter
            # cannot open DuckDB while this app runs). After the flag is
            # cleared, so a slow export never blocks the auto-scan.
            _export_etf_cache(f"after ETF fetch ({tab_id})")

    th = threading.Thread(target=_run, name=f"etf-fetch-{tab_id}", daemon=True)
    _ETF_FETCH_STATE[tab_id] = {"thread": th, "stop": stop, "log": log_lines,
                                "result": None, "n": len(tickers),
                                "done": 0, "total": len(tickers),
                                "ok": 0, "failed": 0, "profile_failed": 0,
                                "ticker": "", "elapsed": 0.0, "eta": 0.0,
                                "started": time.time()}
    _slog(f"[etf] FETCH START {len(tickers)} tickers (tab {tab_id})")
    try:
        th.start()
    except Exception as e:
        # _run's finally only runs if the thread actually started, so clear the
        # flag here or a failed start blocks the auto-scan until a restart.
        with _scan_state.PROC_SCAN_LOCK:
            _scan_state.ETF_FETCH_RUNNING = False
        _slog(f"[etf] FETCH START FAILED: {e}")
        return f"Could not start the fetch thread: {e}"
    return None


def _etf_render_error_groups(errors: dict[str, str], limit: int = 8) -> None:
    """Show failures grouped by message, not one line per ticker.

    A rate-limited run produces the SAME message for hundreds of tickers; the
    per-ticker listing was 50 identical lines of "429 Too Many Requests", which
    buries the one message that is actually different and tells you nothing
    about how widespread each cause is."""
    groups: dict[str, list[str]] = {}
    for tkr, msg in errors.items():
        groups.setdefault(str(msg)[:200], []).append(tkr)
    for msg, tks in sorted(groups.items(), key=lambda kv: -len(kv[1]))[:limit]:
        shown = ", ".join(tks[:12]) + (f" … +{len(tks) - 12}" if len(tks) > 12 else "")
        st.caption(f"**{len(tks)}×** {msg}  \n  ↳ {shown}")
    if len(groups) > limit:
        st.caption(f"… and {len(groups) - limit} other error type(s) — "
                   f"see `{_LOG_PATH.name}`.")


def _etf_fmt_secs(secs: float) -> str:
    secs = int(max(0, secs or 0))
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m{secs % 60:02d}s"
    return f"{secs // 3600}h{(secs % 3600) // 60:02d}m"


@st.fragment(run_every=2)
def _render_etf_fetch_progress(tab_id: str) -> None:
    """Live progress for a running/finished ETF fetch (auto-refresh 2 s).

    Rendered OUTSIDE the "Fetch / refresh" expander on purpose. It used to live
    inside it, which meant you saw nothing at all after clicking Fetch: the
    button calls st.rerun(), the rerun re-renders the expander with its
    hard-coded expanded=False, and the whole panel -- bar, counters and log --
    was collapsed out of sight while the thread ran.
    """
    state = _ETF_FETCH_STATE.get(tab_id)
    if not state:
        return
    running = state["thread"].is_alive()
    # run_every reruns only THIS fragment, so when the thread finishes the rest
    # of the page keeps the state it had while the fetch was in flight: the
    # table still shows pre-fetch records and the Fetch button stays disabled.
    # Promote the completion to one full-app rerun, guarded by a flag so it
    # happens exactly once and cannot loop.
    if not running and not state.get("_finish_announced"):
        state["_finish_announced"] = True
        st.rerun(scope="app")
    total = state.get("total") or state.get("n") or 0
    done  = state.get("done", 0)
    ok    = state.get("ok", 0)
    failed = state.get("failed", 0)
    pf    = state.get("profile_failed", 0)
    r     = state.get("result")

    with st.container(border=True):
        if running:
            frac = (done / total) if total else 0.0
            # Wall clock, not the worker's counter: until the first ticker
            # finishes, `elapsed` is still 0 and a slow first batch would look
            # like a dead thread -- the exact doubt this panel exists to settle.
            wall = time.time() - state.get("started", time.time())
            eta = state.get("eta") or 0.0
            head = f"⏳ Fetching ETFs… **{done:,}/{total:,}**"
            if total:
                head += f" ({frac * 100:.1f}%)"
            head += f" · {_etf_fmt_secs(wall)} elapsed"
            if done and eta:
                head += f" · ~{_etf_fmt_secs(eta)} left"
            st.progress(frac, text=head)
            m1, m2, m3, m4, m5 = st.columns(5)
            m1.metric("Stored", f"{ok:,}")
            m2.metric("Failed", f"{failed:,}")
            m3.metric("No profile", f"{pf:,}")
            # Makes a fast run legible as fast-because-cached rather than
            # fast-because-it-skipped-everything-silently.
            m4.metric("Cached", f"{state.get('profile_skipped', 0):,}",
                      help="Fund profiles already fresh, so not re-fetched")
            m5.metric("Current", state.get("ticker") or "—")
            if done == 0:
                st.caption("Downloading the SPY benchmark and the first batch of "
                           "100 — the bar stays at 0 until the first batch lands.")
        elif r is None:
            # Thread gone but no result recorded: it died before the try block
            # (or was killed with the process). Say so instead of showing nothing.
            st.warning("Fetch thread is no longer running and recorded no result. "
                       "Check the log below / scan_debug.log.")
        elif r.get("error"):
            st.error(f"Fetch failed: {r['error']}")
        else:
            _pf = r.get("profile_failed", 0)
            st.success(f"Done: {r.get('ok', 0):,} stored, {r.get('failed', 0):,} failed"
                       + (f", {_pf:,} without a fund profile" if _pf else "")
                       + f" · {_etf_fmt_secs(time.time() - state.get('started', time.time()))} total")
            _skipped, _tail = r.get("profile_skipped", 0), r.get("history_tail_only", 0)
            _cur, _defer = r.get("already_current", 0), r.get("profile_deferred", 0)
            _div = r.get("dividend_reanchored", 0)
            if _skipped or _tail or _cur:
                _why = ", ".join(f"{v:,} {k}" for k, v in
                                 (r.get("full_reasons") or {}).items())
                st.caption(
                    f"Reused: **{_skipped:,}** fund profiles still fresh"
                    + (f" ({_defer:,} due but deferred to later runs)" if _defer else "")
                    + f" · **{_tail:,}** price histories updated incrementally "
                    f"vs {r.get('history_full', 0):,} rewritten in full"
                    + (f" ({_why})" if _why else "")
                    + (f" · {_cur:,} already had the latest bar" if _cur else "")
                    + (f" · {_div:,} re-anchored for a dividend" if _div else "")
                    + f" · {r.get('history_rows', 0):,} price rows written")
            if r.get("errors"):
                with st.expander(f"{len(r['errors'])} failed"):
                    _etf_render_error_groups(r["errors"])
            if _pf:
                # Technicals stored, fund columns blank -- usually Yahoo
                # rate-limiting the per-ticker .info calls. Re-fetching just
                # these tickers fills them in.
                with st.expander(f"{_pf} tickers missing fund profile "
                                 "(Category/Expense/Yield/AUM blank)"):
                    st.caption("Paste into the Tickers box above and re-fetch "
                               "just these:")
                    st.code(", ".join(r.get("profile_errors", {}).keys()))
                    _etf_render_error_groups(r.get("profile_errors", {}))

        # ── Log ───────────────────────────────────────────────────────────────
        _log = state.get("log") or []
        if _log:
            st.caption(f"Latest: `{_log[-1].strip()}`")
            with st.expander(f"📜 Fetch log ({len(_log)} lines)", expanded=running):
                # newest first so a long run doesn't need scrolling
                st.code("\n".join(reversed(_log[-200:])), language="text")
        st.caption("Full history (survives a restart): "
                   f"`{_LOG_PATH.name}` — "
                   f"`grep -F '[etf]' {_LOG_PATH.name} | tail -40`")


def render_etf_tab(tab_id: str) -> None:
    st.caption(
        "Fetch ETF price + fund data from Yahoo, derive the same technical "
        "indicators as the stock screener plus SPY relative-strength, and rank "
        "by a composite **Trend Score** (0–100). Universe list: **etfs.txt** "
        "(refresh it from the sidebar '🔄 Ticker universe')."
    )

    # ── Fetch controls ────────────────────────────────────────────────────────
    _etf_universe = load_etf_list()
    state = _ETF_FETCH_STATE.get(tab_id)
    running = bool(state and state["thread"].is_alive())
    # The after-scan refresh (_auto_etf_refresh) runs under its own key. Show
    # it here too, or a fetch started by the scheduler is invisible and the
    # Fetch button looks usable while _start_etf_fetch would refuse it.
    auto_state = _ETF_FETCH_STATE.get("auto") if tab_id != "auto" else None
    auto_running = bool(auto_state and auto_state["thread"].is_alive())
    # Stays open while a fetch runs so the controls (Stop) remain reachable;
    # the progress panel itself is rendered below, never inside the expander.
    with st.expander("⏬ Fetch / refresh ETF data", expanded=running or auto_running):
        _tk_raw = st.text_input(
            "Tickers (comma/space separated) — leave blank to fetch the whole "
            f"etfs.txt universe ({len(_etf_universe)} ETFs)",
            key=f"etf_fetch_tickers_{tab_id}", placeholder="QQQ, SOXL, VOO, ARKK",
        )
        oc1, oc2 = st.columns(2)
        with oc1:
            _liquid_only = st.checkbox(
                "Liquid only", value=True, key=f"etf_liquid_only_{tab_id}",
                help=f"Skip funds whose last fetch showed under "
                     f"${ETF_MIN_AUM/1e6:.0f}M AUM *and* under "
                     f"{ETF_MIN_AVG_VOLUME/1e3:.0f}k average daily shares. "
                     "Funds with no stored profile yet are always fetched, so "
                     "new listings still get picked up. Untick for a full pass.",
            )
        with oc2:
            _prof_age = st.number_input(
                "Refetch fund profile after (days)", min_value=0, max_value=365,
                value=30, step=1, key=f"etf_prof_age_{tab_id}",
                help="Expense ratio, category, AUM, holdings and sector weights "
                     "change quarterly at most; re-pulling them costs 2 Yahoo "
                     "calls per ticker, which is most of an incremental run. "
                     "At most 250 due profiles are refreshed per run, oldest "
                     "(and missing) first; the rest wait for the next run. "
                     "NAV and Avg Volume come from the profile, so they can be "
                     "this many days old. 0 = always refetch, no cap.",
            )
        fc1, fc2, fc3 = st.columns([1, 1, 3])
        with fc1:
            if st.button("Fetch", key=f"etf_fetch_btn_{tab_id}",
                         disabled=running or auto_running, type="primary"):
                _tks = [t.strip().upper() for t in
                        (_tk_raw or "").replace(",", " ").split() if t.strip()]
                _explicit = bool(_tks)
                if not _tks:
                    _tks = _etf_universe
                # An explicit ticker list is never screened out -- if you typed
                # it, you want it.
                _dropped = 0
                if _liquid_only and not _explicit:
                    _tks, _dropped = _etf_liquid_universe(_tks)
                if _tks:
                    _refused = _start_etf_fetch(tab_id, _tks,
                                                profile_max_age_days=int(_prof_age))
                    if _refused:
                        st.warning(_refused)
                    else:
                        if _dropped:
                            _slog(f"[etf] liquidity screen dropped {_dropped} "
                                  f"illiquid tickers, fetching {len(_tks)}")
                        st.rerun()
                elif _dropped:
                    st.warning(f"The liquidity screen dropped all "
                               f"{_dropped} tickers. Untick 'Liquid only'.")
                else:
                    st.warning("No tickers to fetch (etfs.txt is empty).")
        with fc2:
            if running and st.button("Stop", key=f"etf_stop_{tab_id}"):
                state["stop"].set()
            elif auto_running and st.button("Stop auto refresh",
                                            key=f"etf_stop_auto_{tab_id}"):
                auto_state["stop"].set()
        with fc3:
            if (running or auto_running) and st.button(
                    "↻ Refresh status", key=f"etf_refresh_{tab_id}"):
                st.rerun()
        if running:
            st.caption(f"A fetch of {state.get('total') or state.get('n', 0):,} "
                       "tickers is running — progress is below.")
        elif auto_running:
            st.caption(f"The after-scan ETF refresh "
                       f"({auto_state.get('total') or auto_state.get('n', 0):,} "
                       "tickers) is running — progress is below. Switch it off "
                       "with the sidebar's 'Refresh ETFs after the daily scan'.")

    # Progress panel: outside the expander, and BEFORE the "no data yet" return
    # below, so the first-ever fetch (which has nothing to screen) still shows it.
    if state:
        _render_etf_fetch_progress(tab_id)
    # The scheduler's run: while it is going, and for the rest of the evening
    # so its result (and any failures) can still be read.
    if auto_state and (auto_running or
                       time.time() - auto_state.get("started", 0) < 12 * 3600):
        st.caption("**After-scan auto refresh** (started "
                   + datetime.fromtimestamp(auto_state.get("started", 0),
                                            tz=CST).strftime("%H:%M CST") + ")")
        _render_etf_fetch_progress("auto")

    # ── Load stored ETF data ──────────────────────────────────────────────────
    etf_tickers = storage.get_etf_tickers()
    if not etf_tickers:
        st.info("No ETF data stored yet. Use **Fetch / refresh ETF data** above "
                "to populate the screen.")
        return
    tech_map = storage.get_tech_for_tickers(etf_tickers)
    prof_map = storage.get_all_etf_profiles(etf_tickers)

    # ── Custom period range → Cust Px%/Vol%/Avg columns (from price_history) ───
    from datetime import date as _date
    cp1, cp2 = st.columns(2)
    with cp1:
        _etf_cust_start = st.date_input(
            "Custom Period Start (blank = Jan 1 this year)", value=None,
            format="DD/MM/YYYY", key=f"etf_cust_start_{tab_id}")
    with cp2:
        _etf_cust_end = st.date_input(
            "Custom Period End (blank = today)", value=None,
            format="DD/MM/YYYY", key=f"etf_cust_end_{tab_id}")
    _cust_s = (_etf_cust_start.isoformat() if _etf_cust_start
               else _date(_date.today().year, 1, 1).isoformat())
    _cust_e = (_etf_cust_end.isoformat() if _etf_cust_end
               else _date.today().isoformat())
    # Direct (uncached) read — matches the tab's fresh tech_map/prof_map reads
    # and stays correct after an ETF fetch (which doesn't bump DATA_VERSION).
    _etf_cust_returns = storage.get_custom_period_returns(
        etf_tickers, _cust_s, _cust_e)

    records = {t: _build_etf_record(t, tech_map.get(t, {}), prof_map.get(t, {}),
                                    _etf_cust_returns.get(t))
               for t in etf_tickers}

    # Seed preset ETF filter groups on first use (respects later user deletion:
    # only seeds when the namespace key is entirely absent).
    _prefs = _load_prefs()
    if "etf_filter_groups" not in _prefs:
        _prefs["etf_filter_groups"] = {k: copy.deepcopy(v)
                                       for k, v in _ETF_PRESET_GROUPS.items()}
        _save_prefs(_prefs)

    # ── Filters: generic column-value filter + saved groups (ETF namespace);
    #    no stock T1–F6 indicator section. ─────────────────────────────────────
    _, col_filter = render_indicator_filter(
        tab_id,
        filterable_cols=ETF_FILTERABLE_COLS,
        numeric_cols=ETF_NUMERIC_FILTER_COLS,
        show_indicator_filter=False,
        show_filter_groups=True,
        groups_key="etf_filter_groups",
        default_key="etf_filter_default",
    )
    if col_filter:
        kept = [t for t, rec in records.items()
                if all(_col_filter_passes(rec, c, s) for c, s in col_filter)]
    else:
        kept = list(records.keys())

    # ── Sort + column-group controls ──────────────────────────────────────────
    sc1, sc2, sc3 = st.columns([2, 1, 3])
    with sc1:
        sort_col = st.selectbox(
            "Sort by", ETF_FILTERABLE_COLS,
            index=ETF_FILTERABLE_COLS.index("Trend Score"),
            key=f"etf_sort_col_{tab_id}",
        )
    with sc2:
        sort_desc = st.radio("Order", ["Desc", "Asc"], horizontal=True,
                             key=f"etf_sort_dir_{tab_id}") == "Desc"
    with sc3:
        shown_groups = st.multiselect(
            "Column groups", list(ETF_VALUE_COL_GROUPS.keys()),
            default=list(ETF_VALUE_COL_GROUPS.keys()),
            key=f"etf_groups_{tab_id}",
        )

    # Latest close date only: hide ETFs not refreshed on the most recent close
    # date across the fetched universe (mixed-freshness guard; no duplicate rows
    # exist because tech_indicators is one-row-per-(ticker,date) and the table
    # already shows each ticker's latest row).
    latest_only = st.checkbox(
        "Latest close date only", value=True, key=f"etf_latest_close_{tab_id}",
        help="Show only ETFs whose latest stored close date equals the most "
             "recent close date across all fetched ETFs.",
    )
    if latest_only and kept:
        _max_asof = max(
            (tech_map[t].get("as_of_date") for t in etf_tickers
             if tech_map.get(t, {}).get("as_of_date") is not None),
            default=None)
        if _max_asof is not None:
            kept = [t for t in kept
                    if tech_map.get(t, {}).get("as_of_date") == _max_asof]

    # numeric-aware sort with None always last (regardless of direction)
    _numeric_sort = sort_col not in _ETF_TEXT_COLS and sort_col not in _ETF_BOOL_COLS
    if _numeric_sort:
        kept.sort(key=lambda t: (records[t].get(sort_col) is None,
                                 records[t].get(sort_col) if records[t].get(sort_col) is not None else 0),
                  reverse=sort_desc)
        # None must stay last regardless of reverse -> re-append
        _none = [t for t in kept if records[t].get(sort_col) is None]
        _val  = [t for t in kept if records[t].get(sort_col) is not None]
        kept = _val + _none
    else:
        kept.sort(key=lambda t: (records[t].get(sort_col) is None,
                                 str(records[t].get(sort_col) or "")), reverse=sort_desc)

    # ── Build display DataFrame ───────────────────────────────────────────────
    display_cols = ["Ticker"]
    for g in ETF_VALUE_COL_GROUPS:
        if g in shown_groups:
            for c in ETF_VALUE_COL_GROUPS[g]:
                if c != "Ticker" and c not in display_cols:
                    display_cols.append(c)
    df = pd.DataFrame([records[t] for t in kept], columns=display_cols)
    df.insert(0, "#", range(1, len(df) + 1))
    st.caption(f"Showing **{len(df)}** / {len(etf_tickers)} ETFs"
               + (f" (filtered from {len(etf_tickers)})" if col_filter else ""))
    st.dataframe(df, hide_index=True, width="stretch",
                 height=min(700, 40 + 35 * min(len(df), 18)))

    # ── Detail drill-down (top holdings + sector weights) ─────────────────────
    with st.expander("🔎 ETF detail (holdings + sector weights)"):
        pick = st.selectbox("ETF", kept, key=f"etf_detail_pick_{tab_id}")
        if pick:
            p = prof_map.get(pick, {})
            st.markdown(f"**{p.get('long_name') or pick}** — "
                        f"{p.get('category') or 'N/A'} · {p.get('fund_family') or 'N/A'}")
            if p.get("description"):
                st.caption(p["description"])
            dc1, dc2 = st.columns(2)
            with dc1:
                st.markdown("**Top holdings**")
                try:
                    hold = json.loads(p.get("top_holdings_json") or "[]")
                except Exception:
                    hold = []
                if hold:
                    hdf = pd.DataFrame(hold)
                    if "pct" in hdf.columns:
                        hdf["pct"] = (hdf["pct"] * 100).round(2)
                    st.dataframe(hdf, hide_index=True, width="stretch")
                else:
                    st.caption("No holdings data.")
            with dc2:
                st.markdown("**Sector weights**")
                try:
                    sw = json.loads(p.get("sector_weightings_json") or "{}")
                except Exception:
                    sw = {}
                if sw:
                    swdf = pd.DataFrame(
                        [{"Sector": k.replace("_", " ").title(),
                          "Weight %": round((v or 0) * 100, 2)} for k, v in sw.items()]
                    ).sort_values("Weight %", ascending=False)
                    st.dataframe(swdf, hide_index=True, width="stretch")
                else:
                    st.caption("No sector data.")


# ── Dynamic tabs ──────────────────────────────────────────────────────────────
_scan_tabs_list = _get_scan_tabs()

# + button row above the tabs
_plus_col_l, _plus_col_r = st.columns([9, 1])
with _plus_col_r:
    if st.button("＋", key="_add_tab_btn",
                 disabled=len(_scan_tabs_list) >= 5,
                 help="Add a new Market Scan tab (max 5)" if len(_scan_tabs_list) < 5 else "Maximum 5 tabs"):
        _add_scan_tab()
        st.rerun()

_all_tab_labels = [f"📊 {t['name']}" for t in _scan_tabs_list] + [
    "🧺 ETF Screen",
    "🤖 AI Analysis", "📡 Event Scanner", "🔀 Swing Cycle Analysis",
    "🧪 Strategy Backtester", "📤 Export Data", "📖 Column Reference",
]
_all_tab_widgets = st.tabs(_all_tab_labels)
_scan_tab_widgets = _all_tab_widgets[:-7]
tab_etf      = _all_tab_widgets[-7]
tab_ai       = _all_tab_widgets[-6]
tab_event    = _all_tab_widgets[-5]
tab_swing    = _all_tab_widgets[-4]
tab_backtest = _all_tab_widgets[-3]
tab_export   = _all_tab_widgets[-2]
tab_ref      = _all_tab_widgets[-1]


# ══════════════════════════════════════════════════════════════════════════════
# Market Scan tabs (dynamic)
# ══════════════════════════════════════════════════════════════════════════════

for _scan_tab_widget, _scan_tab_cfg in zip(_scan_tab_widgets, _scan_tabs_list):
    with _scan_tab_widget:
        st.markdown(f"### 📊 {_scan_tab_cfg['name']}")
        render_scan_tab(_scan_tab_cfg["id"])

# ══════════════════════════════════════════════════════════════════════════════
# ETF Screen
# ══════════════════════════════════════════════════════════════════════════════

with tab_etf:
    st.markdown("### 🧺 ETF Screen")
    render_etf_tab("etf")

# ══════════════════════════════════════════════════════════════════════════════
# TAB 2: AI Analysis
# ══════════════════════════════════════════════════════════════════════════════

with tab_ai:
    st.markdown("### 🤖 AI Analysis")
    st.caption(
        "Reports are generated by Gemini with live web search. "
        "Use the sidebar or the Run AI Analysis buttons to start an analysis."
    )

    all_rpt_tickers = storage.get_ai_report_tickers()
    all_rpt_run_dts = storage.get_ai_report_run_dts()

    if not all_rpt_tickers:
        st.info("No AI reports yet. Run an analysis from the sidebar or the emoji table buttons.")
    else:
        ai_col1, ai_col2 = st.columns(2)
        with ai_col1:
            ai_f_tickers = st.multiselect(
                "Filter by ticker",
                options=all_rpt_tickers,
                key="ai_rpt_f_ticker",
            )
        with ai_col2:
            ai_f_dt_opts = ["All"] + all_rpt_run_dts
            ai_f_dt = st.selectbox(
                "Filter by run datetime",
                options=ai_f_dt_opts,
                key="ai_rpt_f_dt",
            )

        ai_cb1, ai_cb2 = st.columns(2)
        with ai_cb1:
            ai_completed_only = st.checkbox(
                "Show completed analysis only",
                value=True,
                key="ai_rpt_completed_only",
            )
        with ai_cb2:
            ai_latest_only = st.checkbox(
                "Latest entry per ticker only",
                value=False,
                key="ai_rpt_latest_only",
            )

        filter_dts = [ai_f_dt] if ai_f_dt != "All" else None
        reports = storage.get_ai_reports(
            tickers=ai_f_tickers or None,
            run_dts=filter_dts,
            status="complete" if ai_completed_only else None,
            latest_per_ticker=ai_latest_only,
        )

        if not reports:
            st.info("No reports match the current filter.")
        else:
            st.caption(f"Showing **{len(reports)}** report(s)")
            for rep in reports:
                rep_status = rep.get("status", "complete")
                status_icon = "✅" if rep_status == "complete" else "❌"
                hdr = (f"{status_icon} **{rep['ticker']}** — {rep['run_dt']}"
                       f"  ·  model: {rep['model'] or 'unknown'}")
                with st.expander(hdr, expanded=(len(reports) == 1)):
                    content = rep["report"] or "_No content returned._"
                    if rep_status == "error":
                        st.error(content)
                    else:
                        st.markdown(content)

# ══════════════════════════════════════════════════════════════════════════════
# TAB: Event Scanner
# ══════════════════════════════════════════════════════════════════════════════

_ES_ID = "event_scanner"

with tab_event:
    st.markdown("### 📡 Event Scanner")
    st.caption(
        "Find tickers where a custom condition was recently met in price/earnings history, "
        "then show returns since that date."
    )

    # ── Ticker filter (optional) ───────────────────────────────────────────────
    _es_all_tickers = get_all_tickers()
    _es_ticker_filter = st.multiselect(
        "Ticker filter (leave empty = all tickers)",
        options=_es_all_tickers,
        default=[],
        key="es_ticker_filter",
        placeholder="Filter to specific tickers…",
    )
    _es_tickers = _es_ticker_filter if _es_ticker_filter else _es_all_tickers

    # ── Condition builder ──────────────────────────────────────────────────────
    with st.expander("🔍 Scan Conditions", expanded=True):
        _es_logic_opts = ["AND", "OR"]
        _es_logic = st.radio(
            "Logic", _es_logic_opts, horizontal=True,
            key="es_logic",
        )
        _render_cond_list(_ES_ID, "esc", "Conditions (latest date per ticker where ALL/ANY are met)")

    # ── Date range (optional) ──────────────────────────────────────────────────
    with st.expander("📅 Optional Date Range", expanded=False):
        _es_c1, _es_c2 = st.columns(2)
        with _es_c1:
            _es_date_from = st.text_input("From date (YYYY-MM-DD)", key="es_date_from",
                                          placeholder="e.g. 2024-01-01")
        with _es_c2:
            _es_date_to = st.text_input("To date (YYYY-MM-DD)", key="es_date_to",
                                        placeholder="e.g. 2025-12-31")

    # ── Run button ─────────────────────────────────────────────────────────────
    _es_run = st.button("🚀 Run Scan", type="primary", key="es_run_btn")

    if _es_run:
        _es_conds = _read_cond_list(_ES_ID, "esc")
        if not _es_conds:
            st.warning("Add at least one condition to scan.")
        else:
            with st.spinner(f"Scanning {len(_es_tickers)} tickers…"):
                from trigger_engine import _get_all_trigger_dates as _es_get_all
                _es_pairs = _es_get_all(_es_tickers, _es_conds, _es_logic)

                # Apply date range filter if set
                _esdf = _es_date_from.strip()
                _esdt = _es_date_to.strip()
                if _esdf or _esdt:
                    _es_pairs = [
                        (t, d) for t, d in _es_pairs
                        if (not _esdf or d >= _esdf) and (not _esdt or d <= _esdt)
                    ]

                st.session_state["_es_last_pairs"] = _es_pairs
                st.session_state["_es_last_conds"] = _es_conds

    # ── Results ────────────────────────────────────────────────────────────────
    _es_pairs      = st.session_state.get("_es_last_pairs", [])
    _es_last_conds = st.session_state.get("_es_last_conds", [])

    if _es_pairs:
        _es_n_events  = len(_es_pairs)
        _es_n_tickers = len(dict.fromkeys(t for t, _ in _es_pairs))
        st.caption(f"**{_es_n_events}** trigger event(s) across **{_es_n_tickers}** ticker(s)")

        with st.spinner("Loading stats…"):
            _es_stats = storage.get_event_scan_stats(_es_pairs)
            _es_cond_fields = [c["field"] for c in _es_last_conds]
            _es_cond_vals = (
                get_trigger_date_field_values(_es_pairs, _es_cond_fields)
                if _es_cond_fields else {}
            )

        _es_cond_disp = [TRIG_FIELD_DISPLAY.get(f, f) for f in _es_cond_fields]

        # Build result table — one row per (ticker, trigger_date) pair
        _es_rows = []
        for _s in _es_stats:
            _t         = _s["ticker"]
            _td        = _s["trigger_date"]
            _run_row   = _s.get("_run_row", {})
            _score     = compute_score(_run_row)     if _run_row else None
            _latest_mc = _run_row.get("market_cap")
            _mkt_b     = round(_latest_mc / 1e9, 2) if _latest_mc else None
            _cond_data = _es_cond_vals.get((_t, _td), {})

            _row: dict = {
                "Ticker":        _t,
                "Score":         _score,
                "Mkt Cap ($B)":  _mkt_b,
                "Sector":        _s.get("sector")   or "N/A",
                "Industry":      _s.get("industry") or "N/A",
                "Trigger Date":  _td or "N/A",
            }
            for _cf, _cd in zip(_es_cond_fields, _es_cond_disp):
                _row[_cd] = _f(_cond_data.get(_cf))
            _row.update({
                "Trigger Mkt Cap (Calc) ($B)": _s.get("trig_mkt_cap_b"),
                "Px%":              _f(_s.get("px_pct")),
                "Vol%":             _f(_s.get("vol_pct")),
                "Max Px%":          _f(_s.get("max_high_pct")),
                "Max Date":         _s.get("max_date") or "",
                "Vol% at Max":      _f(_s.get("max_vol_pct")),
                "Min Px%":          _f(_s.get("min_low_pct")),
                "Min Date":         _s.get("min_date") or "",
                "Vol% at Min":      _f(_s.get("min_vol_pct")),
                "Last Date":        _s.get("latest_date") or "",
                "Days Since Trigger": _s.get("days_since_trig"),
                "Days to Max":      _s.get("days_to_max"),
                "Days to Min":      _s.get("days_to_min"),
                "Last Close":       _f(_s.get("latest_close")),
                "Last Vol":         _s.get("latest_vol"),
                "Last $Vol":        _f(_s.get("latest_dollar_vol")),
                "Trigger Close":    _f(_s.get("trig_close")),
                "Trigger Vol":      _s.get("trig_vol"),
                "Trigger $Vol":     _f(_s.get("trig_dollar_vol")),
                "Max Close":        _f(_s.get("max_close")),
                "Max Vol":          _s.get("max_vol"),
                "Max $Vol":         _f(_s.get("max_dollar_vol")),
                "Min Close":        _f(_s.get("min_close")),
                "Min Vol":          _s.get("min_vol"),
                "Min $Vol":         _f(_s.get("min_dollar_vol")),
            })
            _es_rows.append(_row)

        _es_df = pd.DataFrame(_es_rows)
        if not _es_df.empty:
            _es_sort_opts = ["Score", "Px%", "Vol%", "Max Px%", "Min Px%",
                             "Trigger Date", "Days Since Trigger"] + _es_cond_disp
            _es_sort = st.selectbox("Sort by", _es_sort_opts, key="es_sort_col")
            _es_asc  = st.radio("Order", ["Desc", "Asc"], horizontal=True,
                                key="es_sort_dir") == "Asc"
            if _es_sort in _es_df.columns:
                _es_df = _es_df.sort_values(_es_sort, ascending=_es_asc, na_position="last")

            _es_col_cfg = {
                "Ticker":          st.column_config.TextColumn("Ticker", width="small"),
                "Score":           st.column_config.NumberColumn("Score", format="%.1f"),
                "Mkt Cap ($B)":    st.column_config.NumberColumn("Mkt Cap ($B)", format="%.2f"),
                "Sector":          st.column_config.TextColumn("Sector"),
                "Industry":        st.column_config.TextColumn("Industry"),
                "Trigger Date":    st.column_config.TextColumn("Trigger Date", width="small"),
                "Trigger Mkt Cap (Calc) ($B)": st.column_config.NumberColumn(
                    "Trig Mkt Cap ($B)", format="%.2f"),
                "Px%":             st.column_config.NumberColumn("Px%",    format="%.2f"),
                "Vol%":            st.column_config.NumberColumn("Vol%",   format="%.2f"),
                "Max Px%":         st.column_config.NumberColumn("Max Px%",format="%.2f"),
                "Max Date":        st.column_config.TextColumn("Max Date", width="small"),
                "Vol% at Max":     st.column_config.NumberColumn("Vol% at Max", format="%.2f"),
                "Min Px%":         st.column_config.NumberColumn("Min Px%",format="%.2f"),
                "Min Date":        st.column_config.TextColumn("Min Date", width="small"),
                "Vol% at Min":     st.column_config.NumberColumn("Vol% at Min", format="%.2f"),
                "Last Date":       st.column_config.TextColumn("Last Date", width="small"),
                "Days Since Trigger": st.column_config.NumberColumn("Days Since Trigger", format="%d"),
                "Days to Max":     st.column_config.NumberColumn("Days to Max", format="%d"),
                "Days to Min":     st.column_config.NumberColumn("Days to Min", format="%d"),
                "Last Close":      st.column_config.NumberColumn("Last Close",    format="%.2f"),
                "Last Vol":        st.column_config.NumberColumn("Last Vol",      format="%d"),
                "Last $Vol":       st.column_config.NumberColumn("Last $Vol",     format="%.0f"),
                "Trigger Close":   st.column_config.NumberColumn("Trigger Close", format="%.2f"),
                "Trigger Vol":     st.column_config.NumberColumn("Trigger Vol",   format="%d"),
                "Trigger $Vol":    st.column_config.NumberColumn("Trigger $Vol",  format="%.0f"),
                "Max Close":       st.column_config.NumberColumn("Max Close",     format="%.2f"),
                "Max Vol":         st.column_config.NumberColumn("Max Vol",       format="%d"),
                "Max $Vol":        st.column_config.NumberColumn("Max $Vol",      format="%.0f"),
                "Min Close":       st.column_config.NumberColumn("Min Close",     format="%.2f"),
                "Min Vol":         st.column_config.NumberColumn("Min Vol",       format="%d"),
                "Min $Vol":        st.column_config.NumberColumn("Min $Vol",      format="%.0f"),
            }
            # Add configs for condition field columns
            for _cd in _es_cond_disp:
                _es_col_cfg[_cd] = st.column_config.NumberColumn(_cd, format="%.2f")

            # Fixed column order per spec
            _es_fixed_cols = [
                "Ticker", "Score", "Mkt Cap ($B)", "Sector", "Industry", "Trigger Date",
            ]
            _es_mid_cols = _es_cond_disp + [
                "Trigger Mkt Cap (Calc) ($B)",
                "Px%", "Vol%",
                "Max Px%", "Max Date", "Vol% at Max",
                "Min Px%", "Min Date", "Vol% at Min",
                "Last Date", "Days Since Trigger", "Days to Max", "Days to Min",
                "Last Close", "Last Vol", "Last $Vol",
                "Trigger Close", "Trigger Vol", "Trigger $Vol",
                "Max Close", "Max Vol", "Max $Vol",
                "Min Close", "Min Vol", "Min $Vol",
            ]
            _es_col_order = [c for c in _es_fixed_cols + _es_mid_cols
                             if c in _es_df.columns]

            st.dataframe(
                _es_df.reset_index(drop=True),
                column_config=_es_col_cfg,
                column_order=_es_col_order,
                hide_index=True,
                height=600,
                width="stretch",
            )
    elif "es_run_btn" in st.session_state or "_es_last_pairs" in st.session_state:
        if not _es_pairs:
            st.info("No tickers matched the conditions.")

# ══════════════════════════════════════════════════════════════════════════════
# TAB: Swing Cycle Analysis
# ══════════════════════════════════════════════════════════════════════════════

with tab_swing:
    st.markdown("### 🔀 Swing Cycle Analysis")
    st.caption(
        "Detect Bottom → Peak → Bottom price-swing cycles for one ticker using a "
        "reproducible, rule-based percentage-reversal method (no subjective chart-reading). "
        "Price history is fully split/dividend-adjusted and cached per ticker for the "
        "rest of the trading day."
    )
    st.info(
        "**Look-ahead-bias note:** turning-point dates mark the historical price "
        "extreme. Confirmation dates mark when the reversal rule had accumulated "
        "enough information to recognize that turning point — always later. "
        "Any trading-signal use must be based on confirmation dates, not the "
        "extreme dates, to avoid look-ahead bias.",
        icon="⚠️",
    )

    with st.form("swing_analysis_form"):
        _sw_c1, _sw_c2, _sw_c3 = st.columns(3)
        with _sw_c1:
            _sw_ticker = st.text_input("Ticker", value="", placeholder="e.g. AAPL",
                                       key="sw_ticker").strip().upper()
        with _sw_c2:
            _sw_price_col_label = st.selectbox(
                "Price field for detection",
                options=["Close", "High", "Low", "Typical (H+L+C)/3"],
                key="sw_price_col",
            )
        with _sw_c3:
            _sw_reversal_pct = st.number_input(
                "Reversal threshold %", min_value=0.5, max_value=90.0,
                value=8.0, step=0.5, key="sw_reversal_pct",
            )

        _sw_c4, _sw_c5, _sw_c6 = st.columns(3)
        with _sw_c4:
            _sw_min_duration = st.number_input(
                "Minimum swing duration (trading days)", min_value=0, max_value=60,
                value=5, step=1, key="sw_min_duration",
            )
        with _sw_c5:
            _sw_start_date = st.date_input("Start date (optional)", value=None, key="sw_start_date", format="DD/MM/YYYY")
        with _sw_c6:
            _sw_end_date = st.date_input("End date (optional)", value=None, key="sw_end_date", format="DD/MM/YYYY")

        _sw_run = st.form_submit_button("Run Swing Analysis", type="primary")

    _SW_PRICE_COL_MAP = {
        "Close": "close", "High": "high", "Low": "low", "Typical (H+L+C)/3": "typical",
    }

    if _sw_run:
        if not _sw_ticker:
            st.error("Enter a ticker.")
        else:
            with st.spinner(f"Analyzing {_sw_ticker}…"):
                try:
                    _sw_cycles_df, _sw_data = analyze_swings(
                        ticker=_sw_ticker,
                        reversal_pct=_sw_reversal_pct,
                        min_duration=int(_sw_min_duration),
                        price_column=_SW_PRICE_COL_MAP[_sw_price_col_label],
                        start_date=_sw_start_date.isoformat() if _sw_start_date else None,
                        end_date=_sw_end_date.isoformat() if _sw_end_date else None,
                    )
                    st.session_state["sw_result"] = (_sw_ticker, _sw_cycles_df)
                except ValueError as e:
                    st.error(str(e))
                    st.session_state.pop("sw_result", None)

    if "sw_result" in st.session_state:
        _sw_res_ticker, _sw_res_df = st.session_state["sw_result"]
        if _sw_res_df.empty:
            st.info(f"No complete swing cycles found for {_sw_res_ticker} with the current settings. "
                    "Try a lower reversal threshold or a wider date range.")
        else:
            st.markdown(f"#### Results — {_sw_res_ticker}")
            _sw_m1, _sw_m2, _sw_m3, _sw_m4 = st.columns(4)
            _sw_m1.metric("Completed cycles", len(_sw_res_df))
            _sw_m2.metric("Median up return", f"{_sw_res_df['Up Return %'].median():.1f}%")
            _sw_m3.metric("Median drawdown", f"{_sw_res_df['Down Return %'].median():.1f}%")
            _sw_m4.metric("Median days to peak", f"{_sw_res_df['Bottom-to-Peak Trading Days'].median():.0f}")

            _sw_col_cfg = {
                "Up Return %":   st.column_config.NumberColumn("Up Return %", format="%.2f%%"),
                "Down Return %": st.column_config.NumberColumn("Down Return %", format="%.2f%%"),
                "Cycle Return %": st.column_config.NumberColumn("Cycle Return %", format="%.2f%%"),
                "Start Bottom Price": st.column_config.NumberColumn("Start Bottom Price", format="%.2f"),
                "Peak Price":         st.column_config.NumberColumn("Peak Price", format="%.2f"),
                "End Bottom Price":   st.column_config.NumberColumn("End Bottom Price", format="%.2f"),
            }
            st.dataframe(
                _sw_res_df, column_config=_sw_col_cfg, hide_index=True,
                height=500, width="stretch",
            )

            st.download_button(
                "Download CSV",
                data=_sw_res_df.to_csv(index=False).encode("utf-8"),
                file_name=f"swing_cycles_{_sw_res_ticker}.csv",
                mime="text/csv",
            )

# ══════════════════════════════════════════════════════════════════════════════
# TAB: Strategy Backtester
# ══════════════════════════════════════════════════════════════════════════════

_BT_BUY_METHODS = {
    "Fixed monetary amount per buy": "fixed_amount",
    "Fixed share quantity per buy": "fixed_shares",
    "Fixed % of starting capital": "pct_starting_capital",
    "Fixed % of available cash": "pct_available_cash",
    "Fixed % of total portfolio value at first buy (same $ amount every buy)": "pct_total_value_at_first_buy",
    "Equal allocation of remaining cash across remaining buys": "equal_cash_remaining",
    "Equal $ amount = starting capital / max buys": "equal_starting_capital_over_max_buys",
    "Custom per-trade table": "custom_table",
}
_BT_SELL_METHODS = {
    "Sell entire position": "entire_position",
    "Fixed monetary amount": "fixed_amount",
    "Fixed share quantity": "fixed_shares",
    "Fixed % of current shares": "pct_shares",
    "Fixed % of position at first sell (same share count every sell)": "pct_shares_at_first_sell",
    "Custom per-trade table": "custom_table",
}
_BT_FIRST_BUY_KINDS = {
    "Price X% below historical high": "pct_below_historical_high",
    "Rolling Y-day high/low breakout": "rolling_high_low_pct",
    "Price X% above/below a moving average": "ma_state_pct",
    "RSI oversold (state condition)": "rsi_state",
}
_BT_SELL_KINDS = {
    "Price X% above avg purchase price (profit target)": "profit_target_pct",
    "Price X% below avg purchase price (stop loss)": "stop_loss_pct",
    "Trailing stop X% from peak since first buy": "trailing_stop_pct",
    "Hold for X trading days": "hold_days",
    "Rolling Y-day high/low breakout/breakdown": "rolling_high_low_pct",
    "Price X% above/below a moving average": "ma_state_pct",
    "RSI overbought (state condition)": "rsi_state",
}


def _bt_label(key: str) -> str:
    return key.replace("_", " ").title().replace("Pct", "%")


def _bt_render_metrics_table(d: dict) -> None:
    rows = [{"Metric": _bt_label(k), "Value": v} for k, v in d.items() if not k.startswith("_")]
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")


def _bt_render_result(result_dict: dict) -> None:
    """Render a backtest result (from a live run or a loaded prior run).
    result_dict keys: ticker, summary (with a nested "buy_and_hold" key --
    folded in rather than stored as a separate DB column/field, see the
    save/load call sites), warnings, transactions (df), daily_history (df)."""
    for w in result_dict.get("warnings") or []:
        st.warning(w)

    summary = result_dict["summary"]
    bh = summary.get("buy_and_hold", {})
    perf = summary.get("performance", {})
    risk = summary.get("risk", {})

    st.markdown(f"#### Results — {result_dict['ticker']}")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Final Value", f"${perf.get('final_portfolio_value', 0):,.0f}")
    m2.metric("Total Return", f"{perf.get('total_return_pct', 0):.2f}%")
    excess = bh.get("excess_return_pct", "N/A")
    m3.metric("Excess Return vs B&H", f"{excess:.2f}%" if excess != "N/A" else "N/A")
    m4.metric("Max Drawdown", f"{risk.get('max_drawdown_pct', 0):.2f}%" if risk.get('max_drawdown_pct') != "N/A" else "N/A")

    with st.expander("Strategy Period"):
        _bt_render_metrics_table(summary.get("strategy_period", {}))
    with st.expander("Trading Activity"):
        _bt_render_metrics_table(summary.get("trading_activity", {}))
    with st.expander("Performance"):
        _bt_render_metrics_table(perf)
    with st.expander("Risk"):
        _bt_render_metrics_table(risk)
    with st.expander("Trade Statistics"):
        _bt_render_metrics_table(summary.get("trade_statistics", {}))
    with st.expander("Buy & Hold Comparison"):
        _bt_render_metrics_table(bh)

    txn_df = result_dict["transactions"]
    st.markdown("**Transactions**")
    if txn_df.empty:
        st.info("No transactions were executed for this run.")
    else:
        bt_txn_col_cfg = {
            "realized_return_pct": st.column_config.NumberColumn("Realized Return %", format="%.2f%%"),
            "portfolio_return_pct_after": st.column_config.NumberColumn("Portfolio Return %", format="%.2f%%"),
            "execution_price": st.column_config.NumberColumn("Execution Price", format="%.2f"),
            "avg_purchase_price_after": st.column_config.NumberColumn("Avg Purchase Price", format="%.2f"),
        }
        st.dataframe(txn_df, column_config=bt_txn_col_cfg, hide_index=True,
                     height=400, width="stretch")
        st.download_button(
            "Download Transactions CSV",
            data=txn_df.to_csv(index=False).encode("utf-8"),
            file_name=f"backtest_transactions_{result_dict['ticker']}.csv",
            mime="text/csv",
            key=f"bt_dl_txn_{result_dict.get('run_id', 'live')}",
        )

    daily_df = result_dict["daily_history"]
    with st.expander(f"Daily Portfolio History ({len(daily_df)} rows)"):
        if daily_df.empty:
            st.info("No daily history recorded.")
        else:
            st.dataframe(daily_df, hide_index=True, height=400, width="stretch")
            st.download_button(
                "Download Daily History CSV",
                data=daily_df.to_csv(index=False).encode("utf-8"),
                file_name=f"backtest_daily_history_{result_dict['ticker']}.csv",
                mime="text/csv",
                key=f"bt_dl_daily_{result_dict.get('run_id', 'live')}",
            )


with tab_backtest:
    st.markdown("### 🧪 Strategy Backtester")
    st.caption(
        "Simulate buying/selling one ticker historically under configurable entry, "
        "recurring-buy, exit, and position-sizing rules — cash, shares, transactions, "
        "and daily portfolio value, without look-ahead bias. Price history is fully "
        "split/dividend-adjusted and cached per ticker, same as Swing Cycle Analysis."
    )

    with st.expander("Load a previous run"):
        _bt_load_tickers = storage.get_backtest_run_tickers()
        _bt_load_ticker_f = st.multiselect("Filter by ticker", options=_bt_load_tickers, key="bt_load_ticker_f")
        _bt_load_runs = storage.get_backtest_runs(
            ticker=_bt_load_ticker_f[0] if len(_bt_load_ticker_f) == 1 else None
        )
        if _bt_load_ticker_f and len(_bt_load_ticker_f) > 1:
            _bt_load_runs = [r for r in _bt_load_runs if r["ticker"] in _bt_load_ticker_f]
        if not _bt_load_runs:
            st.info("No saved backtest runs yet.")
        else:
            _bt_run_opts = {
                f"{r['ticker']} · {r['start_date']}→{r['end_date']} · saved {r['created_at']} · {r['status']}": r["run_id"]
                for r in _bt_load_runs
            }
            _bt_sel_label = st.selectbox("Select a run", options=list(_bt_run_opts.keys()), key="bt_load_sel")
            if st.button("Load", key="bt_load_btn"):
                _bt_run_id = _bt_run_opts[_bt_sel_label]
                _bt_run = storage.get_backtest_run(_bt_run_id)
                _bt_txns = pd.DataFrame(storage.get_backtest_transactions(_bt_run_id))
                _bt_daily = pd.DataFrame(storage.get_backtest_daily_history(_bt_run_id))
                st.session_state["bt_result"] = {
                    "run_id": _bt_run_id, "ticker": _bt_run["ticker"],
                    "summary": _bt_run["summary"],   # buy_and_hold already nested inside, see save path
                    "warnings": _bt_run["warnings"], "transactions": _bt_txns, "daily_history": _bt_daily,
                }

    st.markdown("**Structural choices (reactive — pick these before filling in the rest)**")
    _bt_s1, _bt_s2, _bt_s3, _bt_s4 = st.columns(4)
    with _bt_s1:
        _bt_max_buys = st.number_input("Max buys", min_value=1, max_value=2000, value=20, key="bt_max_buys")
    with _bt_s2:
        _bt_max_sells = st.number_input("Max sells", min_value=1, max_value=2000, value=20, key="bt_max_sells")
    with _bt_s3:
        _bt_buy_method_label = st.selectbox("Buy sizing method", options=list(_BT_BUY_METHODS.keys()), key="bt_buy_method")
    with _bt_s4:
        _bt_sell_method_label = st.selectbox("Sell sizing method", options=list(_BT_SELL_METHODS.keys()), key="bt_sell_method")
    _bt_buy_method = _BT_BUY_METHODS[_bt_buy_method_label]
    _bt_sell_method = _BT_SELL_METHODS[_bt_sell_method_label]

    _bt_s5, _bt_s6 = st.columns(2)
    with _bt_s5:
        _bt_fb_kind_label = st.selectbox("First-buy trigger type", options=list(_BT_FIRST_BUY_KINDS.keys()), key="bt_fb_kind")
    with _bt_s6:
        _bt_sell_kind_label = st.selectbox("Sell trigger type", options=list(_BT_SELL_KINDS.keys()), key="bt_sell_kind")
    _bt_fb_kind = _BT_FIRST_BUY_KINDS[_bt_fb_kind_label]
    _bt_sell_kind = _BT_SELL_KINDS[_bt_sell_kind_label]

    with st.form("backtest_form"):
        st.markdown("**Basic Settings**")
        _bt_c1, _bt_c2, _bt_c3 = st.columns(3)
        with _bt_c1:
            _bt_ticker = st.text_input("Ticker", value="", placeholder="blank = SOXL", key="bt_ticker").strip().upper()
        with _bt_c2:
            _bt_start_date = st.date_input("Start date (blank = max history)", value=None, key="bt_start_date", format="DD/MM/YYYY")
        with _bt_c3:
            _bt_end_date = st.date_input("End date (blank = latest available)", value=None, key="bt_end_date", format="DD/MM/YYYY")

        _bt_c4, _bt_c5, _bt_c6 = st.columns(3)
        with _bt_c4:
            _bt_capital = st.number_input("Starting capital ($)", min_value=1.0, value=1_000_000.0,
                                          step=10_000.0, key="bt_capital")
        with _bt_c5:
            _bt_fee = st.number_input("Transaction fee ($)", min_value=0.0, value=0.0, step=1.0, key="bt_fee")
        with _bt_c6:
            _bt_slippage = st.number_input("Slippage (%)", min_value=0.0, value=0.0, step=0.1, key="bt_slippage")

        _bt_c7, _bt_c8, _bt_c9 = st.columns(3)
        with _bt_c7:
            _bt_fractional = st.checkbox("Allow fractional shares", value=True, key="bt_fractional")
        with _bt_c8:
            _bt_eob_label = st.selectbox(
                "End of backtest",
                options=["Mark to market (keep position)", "Sell entire position on final date"],
                key="bt_eob",
            )
        with _bt_c9:
            _bt_exec_basis_label = st.selectbox(
                "Recurring-buy execution basis", options=["Adjusted Close", "Adjusted Open"], key="bt_exec_basis"
            )

        _bt_c10, _bt_c11 = st.columns(2)
        with _bt_c10:
            _bt_overflow_label = st.selectbox(
                "If a buy exceeds available cash",
                options=["Reduce to max affordable", "Skip transaction", "Stop backtest with error"],
                key="bt_overflow",
            )
        with _bt_c11:
            _bt_prevent_same_day = st.checkbox("Prevent same-day sell-then-buy", value=False, key="bt_prevent_same_day")

        st.markdown(f"**First-Buy Trigger — {_bt_fb_kind_label}**")
        _bt_fb_pct_below = _bt_fb_lookback = _bt_fb_reference = _bt_fb_direction = None
        _bt_fb_pct = _bt_fb_ma_type = _bt_fb_ma_period = None
        _bt_fb_rsi_period = _bt_fb_rsi_threshold = None
        if _bt_fb_kind == "pct_below_historical_high":
            _bt_fb_pct_below = st.number_input("X% below historical high", min_value=0.1, max_value=99.0,
                                               value=8.0, step=0.5, key="bt_fb_pct_below")
        elif _bt_fb_kind == "rolling_high_low_pct":
            _bt_fbr1, _bt_fbr2, _bt_fbr3, _bt_fbr4 = st.columns(4)
            with _bt_fbr1:
                _bt_fb_reference = st.selectbox("Reference", options=["rolling_high", "rolling_low"], key="bt_fb_reference")
            with _bt_fbr2:
                _bt_fb_direction = st.selectbox("Direction", options=["below", "above"], key="bt_fb_direction_roll")
            with _bt_fbr3:
                _bt_fb_lookback = st.number_input("Lookback (trading days)", min_value=2, max_value=1000,
                                                  value=20, key="bt_fb_lookback")
            with _bt_fbr4:
                _bt_fb_pct = st.number_input("X% distance", min_value=0.01, value=10.0, step=0.5, key="bt_fb_pct_roll")
        elif _bt_fb_kind == "ma_state_pct":
            _bt_fbm1, _bt_fbm2, _bt_fbm3, _bt_fbm4 = st.columns(4)
            with _bt_fbm1:
                _bt_fb_ma_type = st.selectbox("MA type", options=["SMA", "EMA"], key="bt_fb_ma_type")
            with _bt_fbm2:
                _bt_fb_ma_period = st.number_input("MA period", min_value=2, max_value=500, value=50, key="bt_fb_ma_period")
            with _bt_fbm3:
                _bt_fb_direction = st.selectbox("Direction", options=["below", "above"], key="bt_fb_direction_ma")
            with _bt_fbm4:
                _bt_fb_pct = st.number_input("X% distance", min_value=0.01, value=5.0, step=0.5, key="bt_fb_pct_ma")
        else:  # rsi_state
            _bt_fbi1, _bt_fbi2 = st.columns(2)
            with _bt_fbi1:
                _bt_fb_rsi_period = st.number_input("RSI period", min_value=2, max_value=100, value=14, key="bt_fb_rsi_period")
            with _bt_fbi2:
                _bt_fb_rsi_threshold = st.number_input("Buy when RSI below", min_value=1.0, max_value=99.0,
                                                        value=30.0, step=1.0, key="bt_fb_rsi_threshold")

        st.markdown("**Recurring-Buy Trigger**")
        _bt_c14, _bt_c15 = st.columns(2)
        with _bt_c14:
            st.selectbox("Trigger type", options=["Periodic — every X trading days"], key="bt_rb_type")
        with _bt_c15:
            _bt_rb_interval = st.number_input("Interval (trading days)", min_value=1, max_value=500,
                                              value=20, key="bt_rb_interval")

        st.markdown(f"**Sell Trigger — {_bt_sell_kind_label}**")
        _bt_sell_pct = _bt_sell_hold_days = None
        _bt_sell_s_lookback = _bt_sell_s_reference = _bt_sell_s_direction = None
        _bt_sell_s_ma_type = _bt_sell_s_ma_period = None
        _bt_sell_s_rsi_period = _bt_sell_s_rsi_threshold = None
        if _bt_sell_kind in ("profit_target_pct", "stop_loss_pct", "trailing_stop_pct"):
            _bt_sell_pct = st.number_input("X%", min_value=0.01, value=20.0, step=0.5, key="bt_sell_pct",
                                           help="Trailing stop must be under 100% (100%+ implies selling at $0). "
                                                "Profit target and stop loss have no upper limit.")
        elif _bt_sell_kind == "hold_days":
            _bt_sell_hold_days = st.number_input("Hold for X trading days", min_value=1, max_value=2000,
                                                 value=20, key="bt_sell_hold_days")
        elif _bt_sell_kind == "rolling_high_low_pct":
            _bt_sr1, _bt_sr2, _bt_sr3, _bt_sr4 = st.columns(4)
            with _bt_sr1:
                _bt_sell_s_reference = st.selectbox("Reference", options=["rolling_high", "rolling_low"], key="bt_sell_reference")
            with _bt_sr2:
                _bt_sell_s_direction = st.selectbox("Direction", options=["below", "above"], key="bt_sell_direction_roll")
            with _bt_sr3:
                _bt_sell_s_lookback = st.number_input("Lookback (trading days)", min_value=2, max_value=1000,
                                                      value=20, key="bt_sell_lookback")
            with _bt_sr4:
                _bt_sell_pct = st.number_input("X% distance", min_value=0.01, value=10.0, step=0.5, key="bt_sell_pct_roll")
        elif _bt_sell_kind == "ma_state_pct":
            _bt_sm1, _bt_sm2, _bt_sm3, _bt_sm4 = st.columns(4)
            with _bt_sm1:
                _bt_sell_s_ma_type = st.selectbox("MA type", options=["SMA", "EMA"], key="bt_sell_ma_type")
            with _bt_sm2:
                _bt_sell_s_ma_period = st.number_input("MA period", min_value=2, max_value=500, value=50, key="bt_sell_ma_period")
            with _bt_sm3:
                _bt_sell_s_direction = st.selectbox("Direction", options=["below", "above"], key="bt_sell_direction_ma")
            with _bt_sm4:
                _bt_sell_pct = st.number_input("X% distance", min_value=0.01, value=5.0, step=0.5, key="bt_sell_pct_ma")
        else:  # rsi_state
            _bt_si1, _bt_si2 = st.columns(2)
            with _bt_si1:
                _bt_sell_s_rsi_period = st.number_input("RSI period", min_value=2, max_value=100, value=14, key="bt_sell_rsi_period")
            with _bt_si2:
                _bt_sell_s_rsi_threshold = st.number_input("Sell when RSI above", min_value=1.0, max_value=99.0,
                                                            value=70.0, step=1.0, key="bt_sell_rsi_threshold")

        st.markdown("**Buy Sizing Parameters**")
        _bt_buy_amount = _bt_buy_shares = _bt_buy_pct = None
        _bt_buy_custom_df = None
        if _bt_buy_method == "fixed_amount":
            _bt_buy_amount = st.number_input("Amount per buy ($)", min_value=0.01, value=50_000.0, key="bt_buy_amount")
        elif _bt_buy_method == "fixed_shares":
            _bt_buy_shares = st.number_input("Shares per buy", min_value=0.01, value=100.0, key="bt_buy_shares")
        elif _bt_buy_method in ("pct_starting_capital", "pct_available_cash", "pct_total_value_at_first_buy"):
            _bt_buy_pct = st.number_input("Percent (%)", min_value=0.01, max_value=100.0, value=5.0, key="bt_buy_pct")
        elif _bt_buy_method == "custom_table":
            _bt_buy_default_tbl = pd.DataFrame({
                "seq": list(range(1, int(_bt_max_buys) + 1)),
                "unit": ["amount"] * int(_bt_max_buys),
                "value": [50_000.0] * int(_bt_max_buys),
            })
            _bt_buy_custom_df = st.data_editor(
                _bt_buy_default_tbl, hide_index=True, key="bt_buy_custom_tbl",
                column_config={"unit": st.column_config.SelectboxColumn(options=["amount", "shares", "pct_cash"])},
            )
        else:
            st.caption("No extra parameter needed for this method.")

        st.markdown("**Sell Sizing Parameters**")
        _bt_sell_amount = _bt_sell_shares = _bt_sell_pct_param = None
        _bt_sell_custom_df = None
        if _bt_sell_method == "fixed_amount":
            _bt_sell_amount = st.number_input("Amount per sell ($)", min_value=0.01, value=50_000.0, key="bt_sell_amount")
        elif _bt_sell_method == "fixed_shares":
            _bt_sell_shares = st.number_input("Shares per sell", min_value=0.01, value=100.0, key="bt_sell_shares")
        elif _bt_sell_method == "pct_shares":
            _bt_sell_pct_param = st.number_input("Percent of current shares (%)", min_value=0.01, max_value=100.0,
                                                 value=100.0, key="bt_sell_pct_param")
        elif _bt_sell_method == "pct_shares_at_first_sell":
            _bt_sell_pct_param = st.number_input(
                "Percent of position at first sell (%)", min_value=0.01, max_value=100.0,
                value=50.0, key="bt_sell_pct_first_sell",
                help="E.g. 50% sells the original position in exactly 2 equal-sized sells, "
                     "regardless of how the price moves in between.",
            )
        elif _bt_sell_method == "custom_table":
            _bt_sell_default_tbl = pd.DataFrame({
                "seq": list(range(1, int(_bt_max_sells) + 1)),
                "unit": ["pct_shares"] * int(_bt_max_sells),
                "value": [100.0] * int(_bt_max_sells),
            })
            _bt_sell_custom_df = st.data_editor(
                _bt_sell_default_tbl, hide_index=True, key="bt_sell_custom_tbl",
                column_config={"unit": st.column_config.SelectboxColumn(options=["amount", "shares", "pct_shares"])},
            )
        else:
            st.caption("No extra parameter needed for this method.")

        _bt_run = st.form_submit_button("Run Backtest", type="primary")

    if _bt_run:
        _bt_ticker = _bt_ticker or "SOXL"
        _bt_buy_sizing = bt.BuySizingConfig(
            method=_bt_buy_method, amount=_bt_buy_amount, shares=_bt_buy_shares, pct=_bt_buy_pct,
            custom_table=_bt_buy_custom_df.to_dict("records") if _bt_buy_custom_df is not None else None,
        )
        _bt_sell_sizing = bt.SellSizingConfig(
            method=_bt_sell_method, amount=_bt_sell_amount, shares=_bt_sell_shares, pct=_bt_sell_pct_param,
            custom_table=_bt_sell_custom_df.to_dict("records") if _bt_sell_custom_df is not None else None,
        )
        _bt_params = bt.BacktestParams(
            ticker=_bt_ticker,
            start_date=str(_bt_start_date) if _bt_start_date else None,
            end_date=str(_bt_end_date) if _bt_end_date else None,
            starting_capital=_bt_capital, max_buys=int(_bt_max_buys), max_sells=int(_bt_max_sells),
            allow_fractional_shares=_bt_fractional, transaction_fee=_bt_fee, slippage_pct=_bt_slippage,
            end_of_backtest_action=("sell_final_date" if _bt_eob_label.startswith("Sell") else "mark_to_market"),
            execution_price_basis=("adjusted_open" if _bt_exec_basis_label == "Adjusted Open" else "adjusted_close"),
            cash_overflow_policy={
                "Reduce to max affordable": "reduce_to_max_affordable",
                "Skip transaction": "skip",
                "Stop backtest with error": "stop_with_error",
            }[_bt_overflow_label],
            prevent_same_day_buy_sell=_bt_prevent_same_day,
            first_buy=bt.FirstBuyTriggerConfig(
                kind=_bt_fb_kind,
                pct_below=_bt_fb_pct_below if _bt_fb_pct_below is not None else 8.0,
                lookback_days=int(_bt_fb_lookback) if _bt_fb_lookback is not None else None,
                reference=_bt_fb_reference, direction=_bt_fb_direction, pct=_bt_fb_pct,
                ma_type=_bt_fb_ma_type, ma_period=int(_bt_fb_ma_period) if _bt_fb_ma_period is not None else None,
                rsi_period=int(_bt_fb_rsi_period) if _bt_fb_rsi_period is not None else 14,
                rsi_threshold=_bt_fb_rsi_threshold if _bt_fb_rsi_threshold is not None else 30.0,
            ),
            recurring_buy=bt.RecurringBuyTriggerConfig(interval_trading_days=int(_bt_rb_interval)),
            sell=bt.SellTriggerConfig(
                kind=_bt_sell_kind,
                pct=_bt_sell_pct if _bt_sell_pct is not None else 20.0,
                hold_days=int(_bt_sell_hold_days) if _bt_sell_hold_days is not None else None,
                lookback_days=int(_bt_sell_s_lookback) if _bt_sell_s_lookback is not None else None,
                reference=_bt_sell_s_reference, direction=_bt_sell_s_direction,
                ma_type=_bt_sell_s_ma_type,
                ma_period=int(_bt_sell_s_ma_period) if _bt_sell_s_ma_period is not None else None,
                rsi_period=int(_bt_sell_s_rsi_period) if _bt_sell_s_rsi_period is not None else 14,
                rsi_threshold=_bt_sell_s_rsi_threshold if _bt_sell_s_rsi_threshold is not None else 70.0,
            ),
            buy_sizing=_bt_buy_sizing, sell_sizing=_bt_sell_sizing,
        )
        with st.spinner(f"Backtesting {_bt_ticker}…"):
            try:
                _bt_result = bt.run_backtest(_bt_params)
            except ValueError as e:
                st.error(str(e))
                _bt_result = None

        if _bt_result is not None:
            if _bt_result.status == "error":
                st.error(f"Backtest stopped: {_bt_result.error_message}")
            # Fold buy_and_hold into summary before persisting/caching --
            # backtest_runs has no separate column for it, and this keeps
            # the live-run and loaded-run result shapes identical (see
            # _bt_render_result's docstring).
            _bt_summary = {**_bt_result.summary, "buy_and_hold": _bt_result.buy_and_hold}
            _bt_run_id = uuid.uuid4().hex
            storage.save_backtest_run(
                # _bt_params.start_date/end_date, not the raw widget values:
                # run_backtest() resolves a blank date to the actual earliest/
                # latest available price-history date in place on _bt_params.
                run_id=_bt_run_id, ticker=_bt_ticker,
                start_date=_bt_params.start_date, end_date=_bt_params.end_date,
                params=bt.params_to_dict(_bt_params), summary=_bt_summary,
                warnings=_bt_result.warnings, status=_bt_result.status,
                error_message=_bt_result.error_message,
                transactions=_bt_result.transactions.to_dict("records"),
                daily_history=_bt_result.daily_history.to_dict("records"),
            )
            st.session_state["bt_result"] = {
                "run_id": _bt_run_id, "ticker": _bt_ticker,
                "summary": _bt_summary,
                "warnings": _bt_result.warnings,
                "transactions": _bt_result.transactions, "daily_history": _bt_result.daily_history,
            }

    if "bt_result" in st.session_state:
        _bt_render_result(st.session_state["bt_result"])

# ══════════════════════════════════════════════════════════════════════════════
# TAB: Export Data
# ══════════════════════════════════════════════════════════════════════════════

def _build_export_files(tickers: list[str], start: str | None, end: str | None,
                        want_ohlcv: bool, want_ind: bool, want_fund: bool,
                        fmt: str, progress_cb=None) -> list[tuple[str, bytes]]:
    """Return [(filename, bytes), ...]. Time-series (OHLCV, indicators) and
    non-time-series (fundamentals snapshot, earnings history) each go to their
    OWN file; filenames encode ticker + data-type + the actual date range of
    the data returned. fmt is "CSV" or "JSON".

    Indicators are computed ON DEMAND from price_history for the full requested
    range (tech_indicators only holds rows since scanning began) -- the slow
    step, so progress_cb(frac, label) is reported through it."""
    ext = "csv" if fmt == "CSV" else "json"

    def _bytes(df: pd.DataFrame) -> bytes:
        if fmt == "CSV":
            return df.to_csv(index=False).encode("utf-8")
        return df.to_json(orient="records", indent=2, date_format="iso").encode("utf-8")

    def _rng(rows: list[dict], key: str) -> str:
        ds = sorted(str(r[key]) for r in rows if r.get(key))
        return f"{ds[0]}_{ds[-1]}" if ds else f"{start or 'earliest'}_{end or 'latest'}"

    files: list[tuple[str, bytes]] = []
    n = len(tickers)
    for i, t in enumerate(tickers):
        if want_ohlcv:
            rows = storage.get_price_history_ohlcv_range(t, start, end)
            if rows:
                files.append((f"{t}_ohlcv_{_rng(rows,'date')}.{ext}", _bytes(pd.DataFrame(rows))))
        if want_ind:
            def _sub(done, total, _t=t, _i=i):
                if progress_cb:
                    progress_cb((_i + done / max(total, 1)) / n, f"{_t}: indicators {done:,}/{total:,} days")
            rows = _tf_compute_ind_history(t, start, end, progress=_sub)
            if rows:
                files.append((f"{t}_indicators_{_rng(rows,'as_of_date')}.{ext}", _bytes(pd.DataFrame(rows))))
        if want_fund:
            fund = storage.get_latest_fundamental(t)
            if fund:
                fund = {k: v for k, v in fund.items() if k != "raw_info_json"}  # drop bulky blob
                _fd = str(fund.get("fetch_date") or "latest")
                files.append((f"{t}_fundamentals_{_fd}.{ext}", _bytes(pd.DataFrame([fund]))))
            earn = storage.get_earnings_range(t, start, end)
            if earn:
                files.append((f"{t}_earnings_{_rng(earn,'earnings_date')}.{ext}", _bytes(pd.DataFrame(earn))))
        if progress_cb:
            progress_cb((i + 1) / n, f"{t}: done")
    return files


with tab_export:
    st.markdown("### 📤 Export Data")
    st.caption("Export raw OHLCV, computed indicators, latest fundamentals and earnings "
               "history for one or more tickers as CSV or JSON. Time-series and "
               "fundamental data go to separate files; multiple files download as a .zip.")

    _ex_tk_raw = st.text_input("Tickers (comma or space separated)",
                               key="export_tickers", placeholder="e.g. AAPL, MSFT NVDA")
    _exc1, _exc2 = st.columns(2)
    with _exc1:
        _ex_start = st.date_input("Start date (blank = earliest)", value=None,
                                  key="export_start", format="YYYY-MM-DD")
    with _exc2:
        _ex_end = st.date_input("End date (blank = latest)", value=None,
                                key="export_end", format="YYYY-MM-DD")

    st.write("**Data to include:**")
    _exd1, _exd2, _exd3 = st.columns(3)
    with _exd1:
        _ex_ohlcv = st.checkbox("OHLCV (raw price/volume)", value=True, key="export_ohlcv")
    with _exd2:
        _ex_ind = st.checkbox("Indicators (computed)", value=True, key="export_ind")
    with _exd3:
        _ex_fund = st.checkbox("Fundamentals + earnings", value=True, key="export_fund")

    _ex_fmt = st.radio("File format", ["CSV", "JSON"], horizontal=True, key="export_fmt")

    if st.button("Prepare export", type="primary", key="export_prepare"):
        _tickers = [x.upper() for x in (_ex_tk_raw or "").replace(",", " ").split() if x.strip()]
        _s = _ex_start.isoformat() if _ex_start else None
        _e = _ex_end.isoformat() if _ex_end else None
        if not _tickers:
            st.warning("Enter at least one ticker.")
            st.session_state.pop("_export_ready", None)
        elif not (_ex_ohlcv or _ex_ind or _ex_fund):
            st.warning("Select at least one data type.")
            st.session_state.pop("_export_ready", None)
        else:
            _ex_prog = st.progress(0.0, text="Preparing export…")
            def _ex_pcb(frac, label):
                _ex_prog.progress(min(max(frac, 0.0), 1.0), text=label)
            if _ex_ind:
                st.caption("Indicators are computed on demand from full price history — "
                           "this can take a while for long ranges / many tickers.")
            _files = _build_export_files(_tickers, _s, _e, _ex_ohlcv, _ex_ind, _ex_fund,
                                         _ex_fmt, progress_cb=_ex_pcb)
            _ex_prog.empty()
            if not _files:
                st.warning("No matching data found for those tickers / date range.")
                st.session_state.pop("_export_ready", None)
            elif len(_files) == 1:
                st.session_state["_export_ready"] = {
                    "name": _files[0][0], "data": _files[0][1],
                    "mime": "text/csv" if _ex_fmt == "CSV" else "application/json",
                }
            else:
                import io, zipfile
                _buf = io.BytesIO()
                with zipfile.ZipFile(_buf, "w", zipfile.ZIP_DEFLATED) as _z:
                    for _name, _data in _files:
                        _z.writestr(_name, _data)
                _tag = "-".join(_tickers[:4]) + ("" if len(_tickers) <= 4 else f"-plus{len(_tickers)-4}")
                st.session_state["_export_ready"] = {
                    "name": f"export_{_tag}_{_s or 'earliest'}_{_e or 'latest'}.zip",
                    "data": _buf.getvalue(), "mime": "application/zip",
                }

    _ex_ready = st.session_state.get("_export_ready")
    if _ex_ready:
        st.download_button(f"⬇ Download {_ex_ready['name']}",
                           data=_ex_ready["data"], file_name=_ex_ready["name"],
                           mime=_ex_ready["mime"], key="export_download")
        st.caption(f"Prepared **{_ex_ready['name']}** — {len(_ex_ready['data'])/1024:.1f} KB")


# ══════════════════════════════════════════════════════════════════════════════
# TAB: Column Reference
# ══════════════════════════════════════════════════════════════════════════════

with tab_ref:
    render_column_reference_tab()
