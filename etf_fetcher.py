"""
etf_fetcher.py — fetch + compute + store the ETF screener dataset.

For each ETF ticker this:
  1. downloads OHLCV (reusing the yf.download pipeline / session used by the
     stock scan) and computes the full technical indicator set via
     technical_fetcher._compute_all_indicators;
  2. adds SPY relative-strength / beta / correlation
     (technical_fetcher.compute_benchmark_rs) — SPY is downloaded once per run;
  3. computes a 0–100 composite trend_score (scoring.compute_trend_score);
  4. stores technicals in tech_indicators with asset_type='etf', and fund
     fundamentals (expense ratio, AUM, category, yield, trailing returns,
     asset-class splits, sector weights, top holdings) in etf_profile.

Where the time goes, and what each run therefore avoids (measured Dec 2026 on
the 3,717-name liquid universe; the Nov 24 run took 2h39m = 2.57 s/ticker):
  * fund profile, 2 serial Yahoo calls, ~1.65 s/ticker (~65%). Expense ratio,
    category, holdings etc. move quarterly at most, so a profile is refetched
    only once it is older than _PROFILE_MAX_AGE_DAYS, at most
    _PROFILE_MAX_PER_RUN per run, oldest first -- a daily run refreshes a slice
    instead of every fund on the first run after the age limit.
  * price download, ~0.4-0.55 s/ticker serial (~20%). Yahoo's per-request
    latency (a fresh TLS handshake each, see yf_session FORBID_REUSE) dominates,
    not the payload: serially, 1 month of bars costs ~90% of 4 years. So the
    download is PARALLEL (_DL_WORKERS persistent pool threads, ~0.1 s/ticker)
    and INCREMENTAL on top of that: a ticker with a verified stored history
    downloads only the last _CHECK_WINDOW_DAYS (~25% less in parallel) and
    tickers whose finalized bar for the session is already stored download
    nothing at all (re-runs after Stop).
  * DuckDB writes. price_history used to be upserted row by row (~2.9 ms a
    row); storage.save_price_history now inserts the frame in one statement.
Indicator computation is NOT a target: ~40 ms per ticker.

Splits and dividends: technical_fetcher.check_window compares the fresh window
with the stored rows it overlaps. A changed raw close (split / revision) sends
the ticker to a full 4-year download and rewrite; a changed adj_close
(dividend or distribution) rescales the older stored adj_close by the same
factor Yahoo applied, so stored history always matches a fresh download.

ETF *technicals* share the tech_indicators table with stocks (an ETF is just
another ticker); ETF *fundamentals* live in the separate etf_profile table
because they share nothing with stock EPS/revenue/PE fundamentals.

Usage:
    uv run python -c "import etf_fetcher; etf_fetcher.fetch_and_store_etfs(['QQQ','SOXL','VOO'])"
"""

from __future__ import annotations

import json
import logging
import threading
import time
import traceback
from concurrent.futures import as_completed
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import yfinance as yf

import storage
from yf_session import YF_SESSION, YF_DL_LOCK, close_thread_curl, get_fund_pool
from market_calendar import (
    nyse_close_passed_today, get_last_trading_day_before_today, et_today,
    is_market_open_now, last_completed_trading_day,
)
from technical_fetcher import (
    _compute_all_indicators, compute_benchmark_rs, _safe, _extract_price_rows,
    _assemble_price_df, check_window, reanchor_before_full_rewrite,
    ADJ_BASELINE_SINCE, _CHECK_WINDOW_DAYS, _MIN_ASSEMBLED_ROWS,
    _DEEP_HISTORY_MIN_DAYS,
)
# The trend score lives in scoring.py (pure, no I/O) so app.py can compute it at
# READ time without importing this module and its yfinance/fetch stack. Re-
# exported here because the docs and column_catalog name it
# etf_fetcher.compute_trend_score.
from scoring import compute_trend_score

__all__ = ["compute_trend_score", "fetch_and_store_etfs"]

# ── Logging ───────────────────────────────────────────────────────────────────
# Shares scan_debug.log with the stock scan, under the same "scan" logger and
# the same `[etf] ...` / `[scan] ...` prefix convention, so there is ONE file to
# read when something went wrong overnight. app.py configures the handler when
# running under Streamlit; the guard below covers `python etf_fetcher.py`.
_LOG_PATH = Path(__file__).parent / "scan_debug.log"
# scan_state owns the locked check-and-add, so this and app.py can never both
# attach a handler (that doubled every line of scan_debug.log in Oct 2026).
import scan_state as _scan_state
_logger = _scan_state.ensure_scan_log_handler(_LOG_PATH)


def _fmt_secs(secs: float) -> str:
    secs = int(max(0, secs))
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m{secs % 60:02d}s"
    return f"{secs // 3600}h{(secs % 3600) // 60:02d}m"


BENCHMARK = "SPY"
_BATCH_SIZE = 100
# Heartbeat: log a progress line every N tickers. A batch of 100 spends most of
# its time in the serial per-ticker profile fetches, so without this the file
# shows nothing between batch lines and a stalled run looks identical to a slow
# one.
_LOG_EVERY = 25
# Fund fundamentals (expense ratio, category, family, AUM, trailing returns,
# asset-class splits, sector weights, holdings) move quarterly at most, but were
# re-fetched for every ticker on every run: 2 serial Yahoo calls each, ~65% of
# the Nov 2026 run. Skip any profile younger than this. Was 7 days, which never
# saved anything: runs were manual and >7 days apart, so every profile was due
# every time. AUM and average volume drift within a month, but only feed the
# $50M / 50k liquidity floor and the email's $1B "sizeable" cut, where a few
# weeks' drift moves a handful of funds.
_PROFILE_MAX_AGE_DAYS = 30
# Hard cap on profile refetches per run, oldest first (missing first of all).
# Keeps a daily run short even when a whole cohort of profiles ages out on the
# same day -- e.g. every profile fetched by one full run turns 30 days old
# together. ~250 x 1.65 s = ~7 min; the rest are picked up on later runs.
# 0 = no cap. profile_max_age_days=0 (the tab's "always refetch") ignores it too.
_PROFILE_MAX_PER_RUN = 250
# Parallel price downloads: persistent pool threads (yf_session.get_fund_pool --
# never short-lived threads, see the curl notes there), each running
# Ticker.history(). Measured on 100 ETFs: 43 s serial yf.download vs ~11 s with
# 4 workers, identical Close/Volume. Ticker.history does not touch the module
# globals that made two CONCURRENT yf.download() calls cross their results; the
# batch still holds YF_DL_LOCK so no other price download runs alongside.
_DL_WORKERS = 4
# Per-ticker retry ladder for the parallel download (rate limits only).
_DL_RETRY_DELAYS = [3, 8, 20]
# Profile fetches hit Yahoo once or twice per ticker and get rate-limited well
# before a 5,600-name universe is done. Same ladder as fundamental_fetcher.
_RETRY_DELAYS = [5, 10, 20]
_RATE_LIMIT_MARKERS = ("401", "429", "too many requests", "rate limit",
                       "unauthorized")
# ~4 years covers every indicator window (200-day MA, 252-day return, the
# 756-trading-day "3Y" high/low slice) with margin.
_HISTORY_DAYS = 4 * 365 + 15


# ── Profile extraction ──────────────────────────────────────────────────────────

class _EmptyInfo(ValueError):
    """Yahoo answered with no fund data at all."""


class _SkipProfile(Exception):
    """The stored fund profile is young enough to keep. Its own class for the
    same reason as _Stopped: it must not be counted as a profile failure."""


def _profile_is_fresh(fetch_date: "str | None", today, max_age_days: int) -> bool:
    """True if a stored profile dated `fetch_date` is younger than
    `max_age_days`. Unparseable or missing dates are NOT fresh, so a bad value
    costs one refetch rather than silently pinning stale fund data forever."""
    if max_age_days <= 0 or not fetch_date:
        return False
    try:
        return (today - date.fromisoformat(str(fetch_date)[:10])).days < max_age_days
    except Exception:
        return False


class _Stopped(Exception):
    """Stop was requested mid-profile. Its own class, not a RuntimeError with a
    magic message: Yahoo errors also surface as RuntimeError, and matching on
    the text would re-raise them into the ticker-level handler, counting a
    ticker whose technicals ARE stored as a failed fetch."""


def _sleep(secs: float, stop_event: "threading.Event | None") -> None:
    """Sleep, but return immediately once `stop_event` is set so Stop stays
    responsive through a 20s backoff."""
    if stop_event is not None:
        stop_event.wait(secs)
    else:
        time.sleep(secs)


def _is_transient(exc: Exception) -> bool:
    """Worth waiting out, vs. an answer that will not change (404 on a delisted
    name). An EMPTY .info counts as transient: we only reach the profile fetch
    after this ticker's OHLCV download succeeded, so it is live and trading --
    an empty payload is Yahoo throttling, not a delisting."""
    if isinstance(exc, _EmptyInfo):
        return True
    msg = str(exc).lower()
    return any(m in msg for m in _RATE_LIMIT_MARKERS)


def _fetch_profile_payload(ticker: str, stop_event: "threading.Event | None"):
    """Return (info, funds_data) for `ticker`, retrying on rate-limit responses.

    Raises on exhaustion so the caller can COUNT the failure. Previously a 401
    here was swallowed per-ticker: the row still counted as ok and Category /
    Expense / Yield / AUM came back silently blank, so a run that lost its
    profiles for 3,000 names reported "ok"."""
    last: Exception | None = None
    for delay in _RETRY_DELAYS + [None]:   # trailing None = last try
        if stop_event is not None and stop_event.is_set():
            raise _Stopped()
        try:
            with YF_DL_LOCK:
                tk = yf.Ticker(ticker, session=YF_SESSION)
                info = tk.info or {}
                try:
                    fd = tk.funds_data
                except Exception:
                    fd = None        # .funds_data is optional: bond/CEF funds
                                     # legitimately have no holdings module
            if not info:
                raise _EmptyInfo("empty .info")
            return info, fd
        except Exception as e:
            last = e
            # Only a rate-limit is worth waiting out; a 404 on a delisted
            # ticker will say the same thing 20s later.
            if delay is None or not _is_transient(e):
                break
            _sleep(delay, stop_event)
    raise last if last is not None else ValueError("profile fetch failed")


def _extract_profile(ticker: str,
                     stop_event: "threading.Event | None" = None) -> dict:
    """Fetch ETF fund fundamentals via yfinance (.info + .funds_data), which
    wrap the quoteSummary fundProfile/topHoldings/defaultKeyStatistics modules.
    Returns a flat dict of etf_profile columns (missing fields -> None).
    Raises if Yahoo never answers (see _fetch_profile_payload)."""
    info, fd = _fetch_profile_payload(ticker, stop_event)

    def g(*keys):
        for k in keys:
            v = info.get(k)
            if v is not None:
                return v
        return None

    def _pct(v):  # fraction -> percent (e.g. 0.0107 -> 1.07)
        return _safe(v * 100, 4) if v is not None else None

    # Yahoo's units are inconsistent across fund fields: netExpenseRatio and
    # ytdReturn are ALREADY in percent (VOO 0.03, 10.12), while yield and the
    # multi-year average returns are FRACTIONS (0.0107, 0.21). annualReport-
    # ExpenseRatio, when present, is a fraction. Normalise everything to percent
    # here so etf_profile stores display-ready percentages.
    _are = g("annualReportExpenseRatio")
    expense_pct = _pct(_are) if _are is not None else _safe(g("netExpenseRatio"), 4)

    fields: dict = {
        "long_name":   g("longName", "shortName"),
        "category":    g("category"),
        "fund_family": g("fundFamily"),
        "legal_type":  g("legalType"),
        "expense_ratio": expense_pct,                       # percent
        "aum":         _safe(g("totalAssets"), 0),
        "nav":         _safe(g("navPrice"), 2),
        "yield_pct":   _pct(g("yield")),                    # fraction -> percent
        "ytd_return":  _safe(g("ytdReturn"), 4),            # already percent
        "three_year_return": _pct(g("threeYearAverageReturn")),  # fraction -> percent
        "five_year_return":  _pct(g("fiveYearAverageReturn")),   # fraction -> percent
        "beta_3y":     _safe(g("beta3Year"), 3),
        "avg_volume":  _safe(g("averageVolume"), 0),
        "trailing_pe": _safe(g("trailingPE"), 2),
        "fifty_two_wk_high": _safe(g("fiftyTwoWeekHigh"), 2),
        "fifty_two_wk_low":  _safe(g("fiftyTwoWeekLow"), 2),
        "prev_close":  _safe(g("previousClose"), 2),
    }

    if fd is not None:
        try:
            ac = fd.asset_classes or {}
            fields["stock_pct"] = _safe(ac.get("stockPosition"), 4)
            fields["bond_pct"]  = _safe(ac.get("bondPosition"), 4)
            fields["cash_pct"]  = _safe(ac.get("cashPosition"), 4)
            fields["other_pct"] = _safe(ac.get("otherPosition"), 4)
        except Exception:
            pass
        try:
            sw = fd.sector_weightings or {}
            if sw:
                fields["sector_weightings_json"] = json.dumps(
                    {k: _safe(v, 4) for k, v in sw.items()}, default=str)
        except Exception:
            pass
        try:
            th = fd.top_holdings
            if th is not None and not th.empty:
                holdings = [
                    {"symbol": str(sym),
                     "name": str(r.get("Name", "")),
                     "pct": _safe(r.get("Holding Percent"), 4)}
                    for sym, r in th.head(10).iterrows()
                ]
                fields["top_holdings_json"] = json.dumps(holdings, default=str)
        except Exception:
            pass
        try:
            if fd.description:
                fields["description"] = str(fd.description)[:4000]
        except Exception:
            pass

    fields["raw_info_json"] = json.dumps(
        {k: info.get(k) for k in (
            "longName", "category", "fundFamily", "legalType",
            "annualReportExpenseRatio", "netExpenseRatio", "totalAssets",
            "navPrice", "yield", "ytdReturn", "threeYearAverageReturn",
            "fiveYearAverageReturn", "beta3Year", "trailingPE",
        ) if info.get(k) is not None},
        default=str,
    )
    return fields


# ── Orchestration ───────────────────────────────────────────────────────────────

def _adj_close(df: pd.DataFrame) -> pd.Series:
    """Return the return-adjusted close series from an OHLCV frame."""
    if "Adj Close" in df.columns and df["Adj Close"].notna().any():
        return df["Adj Close"].where(df["Adj Close"].notna(), df["Close"])
    return df["Close"]


def _download_batch(tickers: list[str], start: str, end: str, log) -> pd.DataFrame:
    """Serial yf.download -- the original path, kept as the fallback for any
    ticker the parallel pass could not fetch."""
    with YF_DL_LOCK:
        return yf.download(
            tickers=tickers, start=start, end=end, group_by="ticker",
            auto_adjust=False, threads=False, progress=False, session=YF_SESSION,
        )


def _normalize_history(df: "pd.DataFrame | None") -> "pd.DataFrame | None":
    """Ticker.history() frame -> the shape yf.download() produces: tz-naive
    midnight index, one row per date, ascending. None if there is no close."""
    if df is None or getattr(df, "empty", True) or "Close" not in df.columns:
        return None
    out = df.copy()
    idx = pd.DatetimeIndex(out.index)
    if idx.tz is not None:
        idx = idx.tz_localize(None)
    out.index = idx.normalize()
    out = out[~out.index.duplicated(keep="last")].sort_index()
    if out["Close"].isna().all():
        return None
    return out


def _is_transient_dl(exc: Exception) -> bool:
    name = type(exc).__name__.lower()
    msg = str(exc).lower()
    return ("ratelimit" in name
            or any(m in msg for m in _RATE_LIMIT_MARKERS)
            or any(m in msg for m in ("timed out", "timeout", "connection",
                                      "curl", "reset by peer", "502", "503")))


def _history_one(ticker: str, start: str, end: str,
                 stop_event: "threading.Event | None"):
    """(ticker, frame | None, error | None). Runs on a persistent pool thread.
    Retries rate limits / network errors; an empty answer is returned as an
    error at once (the serial fallback gets a second look at it)."""
    last: Exception | None = None
    for delay in _DL_RETRY_DELAYS + [None]:
        if stop_event is not None and stop_event.is_set():
            return ticker, None, "stopped"
        try:
            raw = yf.Ticker(ticker, session=YF_SESSION).history(
                start=start, end=end, interval="1d", auto_adjust=False,
                actions=True, raise_errors=True)
            df = _normalize_history(raw)
            if df is None:
                return ticker, None, "no price data"
            return ticker, df, None
        except Exception as e:
            last = e
            if delay is None or not _is_transient_dl(e):
                break
            _sleep(delay, stop_event)
    return ticker, None, f"{type(last).__name__}: {last}"


def _download_parallel(jobs: dict[str, str], end: str,
                       stop_event: "threading.Event | None"
                       ) -> tuple[dict[str, pd.DataFrame], dict[str, str]]:
    """jobs = {ticker: start_date}. Returns (frames, errors). Holds YF_DL_LOCK
    for the whole pass so no other price download runs alongside it; the pool
    workers themselves never take the lock (that would deadlock)."""
    frames: dict[str, pd.DataFrame] = {}
    errors: dict[str, str] = {}
    if not jobs:
        return frames, errors
    pool = get_fund_pool(_DL_WORKERS)
    with YF_DL_LOCK:
        futs = {pool.submit(_history_one, t, s, end, stop_event): t
                for t, s in jobs.items()}
        for fut in as_completed(futs):
            t = futs[fut]
            try:
                _t, df, err = fut.result()
            except Exception as e:                    # pragma: no cover
                df, err = None, f"{type(e).__name__}: {e}"
            if df is not None:
                frames[t] = df
            else:
                errors[t] = err or "no price data"
    return frames, errors


def _download_serial(jobs: dict[str, str], end: str, log
                     ) -> tuple[dict[str, pd.DataFrame], dict[str, str]]:
    """The old yf.download path for whatever the parallel pass missed."""
    frames: dict[str, pd.DataFrame] = {}
    errors: dict[str, str] = {}
    by_start: dict[str, list[str]] = {}
    for t, s in jobs.items():
        by_start.setdefault(s, []).append(t)
    for start, group in by_start.items():
        for i in range(0, len(group), _BATCH_SIZE):
            chunk = group[i: i + _BATCH_SIZE]
            try:
                raw = _download_batch(chunk, start, end, log)
            except Exception as e:
                for t in chunk:
                    errors[t] = f"download failed: {e}"
                continue
            multi = isinstance(raw.columns, pd.MultiIndex)
            for t in chunk:
                try:
                    if multi:
                        if t not in raw.columns.get_level_values(0):
                            errors[t] = "no bulk data"
                            continue
                        sub = raw[t]
                    else:
                        sub = raw
                    df = _normalize_history(sub)
                    if df is None:
                        errors[t] = "no price data"
                    else:
                        frames[t] = df
                except Exception as e:
                    errors[t] = f"{type(e).__name__}: {e}"
    return frames, errors


def _download(jobs: dict[str, str], end: str, stop_event, log,
              counters: dict) -> tuple[dict[str, pd.DataFrame], dict[str, str]]:
    """Parallel first, serial fallback for the misses. The fallback means the
    parallel pass can only make a run faster, never lose a ticker the old
    serial download would have got."""
    t0 = time.monotonic()
    frames, errors = _download_parallel(jobs, end, stop_event)
    retry = {t: jobs[t] for t, e in errors.items() if e != "stopped"}
    if retry and not (stop_event is not None and stop_event.is_set()):
        f2, e2 = _download_serial(retry, end, log)
        frames.update(f2)
        for t in f2:
            errors.pop(t, None)
        for t, e in e2.items():
            errors[t] = e
        counters["download_fallback"] = counters.get("download_fallback", 0) + len(retry)
    counters["download_secs"] = counters.get("download_secs", 0.0) + (time.monotonic() - t0)
    return frames, errors


def _session_already_stored(latest: "tuple | None", max_price_date: "str | None",
                            session: "str | None") -> bool:
    """True if this ticker's row for `session` (the last completed session) was
    computed after that session's close and its bar is in price_history -- a
    re-run would download and rewrite identical data. computed_at is compared
    as text against '<session> 16:30', which holds whether the stored wall
    time is ET or CST (CST only makes the test stricter)."""
    if not latest or not session or not max_price_date:
        return False
    as_of, computed_at = latest
    return (as_of == session and max_price_date >= session
            and bool(computed_at) and str(computed_at) >= f"{session} 16:30")


def fetch_and_store_etfs(tickers: list[str], log=print,
                         stop_event: "threading.Event | None" = None,
                         progress=None,
                         profile_max_age_days: int = _PROFILE_MAX_AGE_DAYS,
                         profile_max_per_run: int = _PROFILE_MAX_PER_RUN) -> dict:
    """Fetch, compute and store the screener dataset for `tickers`.

    `progress`, if given, is called as ``progress(done, total, info)`` after
    each ticker, where `info` carries the running counters plus the ticker just
    finished: {ok, failed, profile_failed, ticker, elapsed, eta}. Callers render
    a progress bar from it; exceptions raised by the callback are swallowed.

    Every `log` line also goes to scan_debug.log, so a run started from the UI
    leaves a readable trail after a browser reconnect, a Streamlit restart or a
    crash -- the in-memory log list does not survive any of those.

    Price data per ticker takes one of three routes (counted in the result):
      * already current -- the last completed session's bar was computed after
        its close; nothing is downloaded or written.
      * incremental ("history_tail_only") -- stored history verified by
        technical_fetcher.check_window; only the last _CHECK_WINDOW_DAYS are
        downloaded, dividends since the last run re-anchor the stored adj_close,
        and the window rows are rewritten.
      * full ("history_full") -- new ticker, one-time adj baseline, a split or
        revision, or anything unverifiable: the full ~4-year window is
        downloaded and rewritten, and older stored rows are re-anchored to it.

    Returns a summary dict {ok, failed, errors, profile_failed,
    profile_errors, ...}. `ok`/`failed` count the technicals (the screenable
    data); `profile_failed` counts tickers whose technicals stored fine but
    whose fund profile could not be fetched. Safe to run in a background
    thread; closes its thread-local curl handle on exit (see yf_session)."""
    tickers = list(dict.fromkeys(t.strip().upper() for t in tickers if t and t.strip()))
    results = {"ok": 0, "failed": 0, "errors": {},
               "profile_failed": 0, "profile_errors": {},
               # Work skipped because it was already done -- reported so a fast
               # run is visibly fast-because-cached, not fast-because-broken.
               "profile_skipped": 0, "profile_deferred": 0,
               "history_tail_only": 0, "history_full": 0, "history_rows": 0,
               "already_current": 0, "dividend_reanchored": 0,
               "full_reasons": {}, "download_secs": 0.0,
               "download_fallback": 0}

    def _emit(msg: str) -> None:
        """Send one line to the caller's log AND to scan_debug.log."""
        try:
            log(msg)
        except Exception:
            pass          # a broken UI callback must not kill the fetch
        try:
            _logger.info(str(msg))
        except Exception:
            pass

    if not tickers:
        _emit("  [etf] nothing to fetch (empty ticker list).")
        return results
    total = len(tickers)
    done = 0
    t0 = time.monotonic()

    def _tick(ticker: str = "") -> None:
        nonlocal done
        done += 1
        elapsed = time.monotonic() - t0
        eta = (elapsed / done) * (total - done) if done else 0.0
        if done % _LOG_EVERY == 0 or done == total:
            _logger.info(
                f"  [etf] progress {done}/{total} · {results['ok']} ok · "
                f"{results['failed']} failed · "
                f"{results['profile_failed']} no-profile · "
                f"{results['profile_skipped']} prof-cached · "
                f"{results['history_tail_only']} incremental · "
                f"{results['history_full']} full · "
                f"{results['already_current']} current · "
                f"{_fmt_secs(elapsed)} elapsed · ~{_fmt_secs(eta)} left")
        if progress is not None:
            try:
                progress(done, total, {
                    "ok": results["ok"], "failed": results["failed"],
                    "profile_failed": results["profile_failed"],
                    "profile_skipped": results["profile_skipped"],
                    "history_tail_only": results["history_tail_only"],
                    "already_current": results["already_current"],
                    "ticker": ticker, "elapsed": elapsed, "eta": eta,
                })
            except Exception:
                pass  # progress reporting must never break the fetch

    today_et = et_today()
    today_str = today_et.isoformat()
    is_final_session = nyse_close_passed_today()
    expected_date = today_str if is_final_session else (
        get_last_trading_day_before_today() or today_str)
    try:
        last_session = None if is_market_open_now() else last_completed_trading_day()
    except Exception:
        last_session = None
    start = (today_et - timedelta(days=_HISTORY_DAYS)).isoformat()
    check_start = (today_et - timedelta(days=_CHECK_WINDOW_DAYS)).isoformat()
    end = (today_et + timedelta(days=1)).isoformat()
    deep_cutoff = (today_et - timedelta(days=_DEEP_HISTORY_MIN_DAYS)).isoformat()

    try:
        # ── Which fund profiles to refresh this run (oldest first, capped) ──
        if profile_max_age_days > 0:
            try:
                _pdates: dict[str, str] = {}
                for j in range(0, len(tickers), 500):
                    _pdates.update(storage.get_etf_profile_max_dates(tickers[j: j + 500]))
            except Exception as e:
                _emit(f"  [etf] profile age read failed ({e}) — treating all as due.")
                _pdates = {}
            _stale = [t for t in tickers
                      if not _profile_is_fresh(_pdates.get(t), today_et, profile_max_age_days)]
            _stale.sort(key=lambda t: _pdates.get(t) or "")    # missing first
            _due = (_stale[:profile_max_per_run] if profile_max_per_run > 0 else _stale)
            results["profile_deferred"] = len(_stale) - len(_due)
        else:
            _due = list(tickers)                # 0 = refetch every profile
        due_profiles = set(_due)

        _emit(f"  [etf] RUN START {total} tickers · history {start} → {end} "
              f"(incremental window from {check_start}) · "
              f"session {'final' if is_final_session else 'intraday'} · "
              f"expect bars to {expected_date} · "
              f"{len(due_profiles)} profile(s) due"
              + (f", {results['profile_deferred']} deferred to later runs"
                 if results["profile_deferred"] else ""))

        # Benchmark (SPY) once per run — reused for every ETF's RS/beta/corr.
        spy_close = None
        try:
            _emit(f"  [etf] downloading {BENCHMARK} benchmark…")
            _f, _e = _download({BENCHMARK: start}, end, stop_event, log, results)
            spy_raw = _f.get(BENCHMARK)
            if spy_raw is not None and not spy_raw.empty:
                spy_close = _adj_close(spy_raw.dropna(subset=["Close"]))
                _emit(f"  [etf] {BENCHMARK} ok ({len(spy_close)} bars).")
            elif _e:
                _emit(f"  [etf] SPY benchmark download failed: {_e.get(BENCHMARK)}")
        except Exception as e:
            # Not fatal: every RS/beta/corr column comes back NULL, which the
            # trend score counts as 0 for the rel_strength sub-score.
            _emit(f"  [etf] SPY benchmark download failed: {e}")
            _logger.info(f"  [etf] SPY traceback: {traceback.format_exc()}")
        if spy_close is None:
            _emit("  [etf] WARNING no SPY benchmark — RS/beta/corr will be NULL "
                  "and trend scores will be depressed.")

        n_batches = (len(tickers) + _BATCH_SIZE - 1) // _BATCH_SIZE
        for i in range(0, len(tickers), _BATCH_SIZE):
            if stop_event is not None and stop_event.is_set():
                _emit("  [etf] stop requested — halting.")
                break
            batch = tickers[i: i + _BATCH_SIZE]
            batch_no = i // _BATCH_SIZE + 1
            _b0 = time.monotonic()

            # ── 1. What does each ticker need? (batched reads, never fatal) ──
            try:
                _max_dates = storage.get_price_history_max_dates(batch)
                _depth = storage.get_ticker_history_depth(batch)
                _synced = storage.get_ticker_history_synced_at(batch)
                _latest = storage.get_latest_tech_dates(batch)
            except Exception as e:
                # Lose the optimisation, not the batch: with no anchors every
                # ticker takes the full download, i.e. the old behaviour.
                _emit(f"  [etf] batch {batch_no}: history read failed ({e}) — "
                      f"full download for the whole batch.")
                _max_dates, _depth, _synced, _latest = {}, {}, {}, {}

            current: set[str] = set()
            incr: list[str] = []
            full_reason: dict[str, str] = {}
            for t in batch:
                if _session_already_stored(_latest.get(t), _max_dates.get(t), last_session):
                    current.add(t)
                elif t not in _max_dates:
                    full_reason[t] = "new"
                elif t not in _depth or (_synced.get(t) or "") < ADJ_BASELINE_SINCE:
                    # Never fully written by this path since dividend re-anchoring
                    # existed: the stored adj_close may be a patchwork, so
                    # rewrite it once. ETF downloads are cheap enough that this
                    # is not capped -- the first run after the change does all.
                    full_reason[t] = "baseline"
                else:
                    incr.append(t)

            _emit(f"  [etf] batch {batch_no}/{n_batches} ({batch[0]}…{batch[-1]}): "
                  f"{len(incr)} incremental, {len(full_reason)} full, "
                  f"{len(current)} already current")

            # ── 2. Download (parallel; serial fallback) ─────────────────────
            jobs = {t: check_start for t in incr}
            jobs.update({t: start for t in full_reason})
            frames, dl_err = _download(jobs, end, stop_event, log, results)

            # ── 3. Verify the incremental windows; re-anchor dividends ──────
            win_frames = {t: frames[t] for t in incr if t in frames}
            try:
                _stored_win = storage.get_price_history_since(list(win_frames), check_start)
            except Exception as e:
                _emit(f"  [etf] batch {batch_no}: window read failed ({e}).")
                _stored_win = {}
            ok_win: dict[str, pd.DataFrame] = {}
            anchor_items: list[tuple[str, str, float, float]] = []
            late_full: dict[str, str] = {}
            for t, small in win_frames.items():
                chk = check_window(small, _max_dates.get(t), _stored_win.get(t))
                if chk["ok"]:
                    ok_win[t] = small
                    if chk["adj_factor"] != 1.0:
                        anchor_items.append((t, chk["anchor"], 1.0, chk["adj_factor"]))
                else:
                    late_full[t] = chk["reason"]
            if anchor_items:
                try:
                    storage.reanchor_price_history_before(anchor_items)
                    results["dividend_reanchored"] += len(anchor_items)
                    _emit(f"  [etf] batch {batch_no}: dividend re-anchor for "
                          f"{len(anchor_items)} ticker(s): "
                          + ", ".join(f"{t} ×{af:.4f}" for t, _, _, af in anchor_items[:6])
                          + (" …" if len(anchor_items) > 6 else ""))
                except Exception as e:
                    _emit(f"  [etf] batch {batch_no}: dividend re-anchor FAILED ({e}) "
                          f"— full download for those.")
                    for t, _, _, _ in anchor_items:
                        ok_win.pop(t, None)
                        late_full[t] = "re-anchor failed"

            # ── 4. Assemble stored history + fresh window ───────────────────
            assembled: dict[str, pd.DataFrame] = {}
            if ok_win:
                try:
                    _older = storage.get_price_history_before(list(ok_win), check_start)
                except Exception as e:
                    _emit(f"  [etf] batch {batch_no}: history read failed ({e}).")
                    _older = None
                for t, small in ok_win.items():
                    if _older is None:
                        late_full[t] = "history read failed"
                        continue
                    a = _assemble_price_df(_older.get(t, []), small)
                    # Same safety net as the stock fast path: a deep-history
                    # ticker that assembles shallow means the read came back
                    # short -- recompute from a full download, never store a
                    # row with NULL long-window MAs.
                    _anc = _depth.get(t)
                    if len(a) < _MIN_ASSEMBLED_ROWS and _anc and _anc < deep_cutoff:
                        late_full[t] = "shallow assembly"
                        continue
                    assembled[t] = a

            if late_full and not (stop_event is not None and stop_event.is_set()):
                f2, e2 = _download({t: start for t in late_full}, end, stop_event, log, results)
                for t in late_full:
                    frames.pop(t, None)
                frames.update(f2)
                dl_err.update(e2)
                full_reason.update(late_full)

            # ── 5. Full rewrites: re-anchor rows older than the window first ─
            full_frames = {t: frames[t] for t in full_reason if t in frames}
            reanchor_before_full_rewrite(full_frames, _emit)
            for r in full_reason.values():
                results["full_reasons"][r] = results["full_reasons"].get(r, 0) + 1

            _emit(f"  [etf] batch {batch_no} data ready in "
                  f"{_fmt_secs(time.monotonic() - _b0)} — computing + storing…")

            # ── 6. Per ticker: compute, store, profile ──────────────────────
            _depth_updates: dict[str, str] = {}
            for ticker in batch:
                if stop_event is not None and stop_event.is_set():
                    break
                try:
                    if ticker in current:
                        results["already_current"] += 1
                    else:
                        if ticker in assembled:
                            df, route = assembled[ticker], "incr"
                        elif ticker in full_frames:
                            df, route = full_frames[ticker], "full"
                        else:
                            raise ValueError(dl_err.get(ticker) or "no price data")

                        fields = _compute_all_indicators(ticker, df)
                        if "error" in fields:
                            raise ValueError(fields["error"])

                        # SPY relative strength / beta / correlation.
                        fields.update(compute_benchmark_rs(_adj_close(df), spy_close))
                        # Composite trend score (needs the fields above).
                        fields["trend_score"] = compute_trend_score(fields)

                        as_of = fields.pop("_as_of_date", today_str)
                        row_is_final = is_final_session and (as_of >= expected_date)
                        storage.save_tech_indicators(
                            ticker, as_of, fields, row_is_final, asset_type="etf")

                        # Raw OHLCV → price_history (powers custom-period
                        # returns in the ETF screen). Incremental: the whole
                        # fresh window (a dividend inside it restated its
                        # earlier rows too). Full: everything downloaded. One
                        # bulk insert either way.
                        try:
                            _rows = _extract_price_rows(
                                ok_win[ticker] if route == "incr" else df)
                            if _rows:
                                storage.save_price_history(ticker, _rows)
                                results["history_rows"] += len(_rows)
                            if route == "incr":
                                results["history_tail_only"] += 1
                            else:
                                results["history_full"] += 1
                                _valid = df.dropna(subset=["Close"]).index
                                if len(_valid):
                                    _depth_updates[ticker] = _valid.min().date().isoformat()
                        except Exception as e:
                            _emit(f"  [etf] {ticker}: price_history save failed: {e}")

                    # Fund profile (per-ticker, retried on rate-limit). A
                    # failure here is NOT fatal -- the technicals and the trend
                    # score are already stored -- but it is counted and
                    # reported, because it blanks the whole Fund column group.
                    try:
                        if stop_event is not None and stop_event.is_set():
                            raise _Stopped()        # not a failure
                        if ticker not in due_profiles:
                            results["profile_skipped"] += 1
                            raise _SkipProfile()
                        prof = _extract_profile(ticker, stop_event)
                        storage.save_etf_profile(ticker, today_str, prof)
                    except _SkipProfile:
                        pass            # fresh enough / deferred; counted above
                    except _Stopped:
                        _emit(f"  [etf] {ticker}: profile skipped (stopped).")
                    except Exception as e:
                        results["profile_failed"] += 1
                        results["profile_errors"][ticker] = str(e)
                        _emit(f"  [etf] {ticker}: profile fetch failed: {e}")

                    results["ok"] += 1
                except Exception as e:
                    results["failed"] += 1
                    results["errors"][ticker] = str(e)
                    _emit(f"  [etf] {ticker}: {e}")
                    # "no bulk data"/"no price data" are the ordinary delisting
                    # cases and need no traceback; anything else is a real bug
                    # and the stack goes to the file only, to keep the UI log
                    # readable.
                    if not isinstance(e, ValueError):
                        _logger.info(f"  [etf] {ticker} traceback: "
                                     f"{traceback.format_exc()}")
                finally:
                    _tick(ticker)
            try:
                # Marks these histories as fully written AFTER re-anchoring
                # existed, which is what moves them to the incremental path.
                storage.save_ticker_history_depth(_depth_updates)
            except Exception as e:
                _emit(f"  [etf] batch {batch_no}: depth save failed ({e}) — "
                      f"those tickers take the full path again next run.")

        _emit(f"  [etf] RUN DONE {results['ok']} ok, {results['failed']} failed"
              + (f", {results['profile_failed']} without a fund profile"
                 if results["profile_failed"] else "")
              + f" · {_fmt_secs(time.monotonic() - t0)} total")
        _emit(f"  [etf] saved work: {results['already_current']} already current, "
              f"{results['history_tail_only']} incremental vs "
              f"{results['history_full']} full "
              f"({', '.join(f'{k} {v}' for k, v in sorted(results['full_reasons'].items())) or 'none'}), "
              f"{results['dividend_reanchored']} dividend re-anchors, "
              f"{results['history_rows']:,} price rows written, "
              f"downloads {_fmt_secs(results['download_secs'])}"
              + (f" ({results['download_fallback']} via serial fallback)"
                 if results["download_fallback"] else "")
              + f"; profiles: {results['profile_skipped']} kept "
              f"(<{profile_max_age_days}d or deferred), "
              f"{results['profile_deferred']} deferred to later runs")
        return results
    except Exception:
        # The caller logs the exception too, but only after the thread unwinds;
        # this lands it in the file at the point of failure, with the counters.
        _emit(f"  [etf] RUN FAILED after {done}/{total}: {traceback.format_exc()}")
        raise
    finally:
        close_thread_curl()


if __name__ == "__main__":
    import sys
    _tickers = sys.argv[1].split(",") if len(sys.argv) > 1 else ["QQQ", "SOXL", "VOO", "ARKK"]
    storage.init_db()

    def _cli_progress(done: int, total: int, info: dict | None = None) -> None:
        info = info or {}
        sys.stderr.write(
            f"\r  [etf] {done}/{total} · {info.get('ok', 0)} ok · "
            f"{info.get('failed', 0)} failed · {info.get('ticker', ''):<8} "
            f"· ~{_fmt_secs(info.get('eta', 0))} left   ")
        sys.stderr.flush()

    _res = fetch_and_store_etfs(_tickers, progress=_cli_progress)
    sys.stderr.write("\n")
    print(_res)
