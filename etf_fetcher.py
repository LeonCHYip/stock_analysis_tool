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

Two things are deliberately NOT redone every run, because measuring a 5h36m
full-universe run (5,692 tickers, 3.46 s/ticker) attributed ~78% of it to work
that had already been done:
  * price_history was re-uploaded in full -- ~1,006 rows per ticker, ~1.1s of
    DuckDB upsert -- even when not a single stored bar had changed. Now only the
    new tail is written, gated by technical_fetcher's revision check.
  * the fund profile was re-fetched per ticker (2 serial Yahoo calls, ~1.6s).
    Now skipped while the stored row is younger than _PROFILE_MAX_AGE_DAYS.
Indicator computation is NOT a target: it benchmarks at 32 ms per ticker, 1%.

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
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import yfinance as yf

import storage
from yf_session import YF_SESSION, YF_DL_LOCK, close_thread_curl
from market_calendar import (
    nyse_close_passed_today, get_last_trading_day_before_today, et_today,
)
from technical_fetcher import (
    _compute_all_indicators, compute_benchmark_rs, _safe, _extract_price_rows,
    _price_history_needs_full_reupload,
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
# re-fetched for every ticker on every run: 2 serial Yahoo calls each, ~46% of a
# measured 5h36m full-universe run. Skip any profile younger than this.
_PROFILE_MAX_AGE_DAYS = 7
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
    with YF_DL_LOCK:
        return yf.download(
            tickers=tickers, start=start, end=end, group_by="ticker",
            auto_adjust=False, threads=False, progress=False, session=YF_SESSION,
        )


def fetch_and_store_etfs(tickers: list[str], log=print,
                         stop_event: "threading.Event | None" = None,
                         progress=None,
                         profile_max_age_days: int = _PROFILE_MAX_AGE_DAYS) -> dict:
    """Fetch, compute and store the screener dataset for `tickers`.

    `progress`, if given, is called as ``progress(done, total, info)`` after
    each ticker, where `info` carries the running counters plus the ticker just
    finished: {ok, failed, profile_failed, ticker, elapsed, eta}. Callers render
    a progress bar from it; exceptions raised by the callback are swallowed.

    Every `log` line also goes to scan_debug.log, so a run started from the UI
    leaves a readable trail after a browser reconnect, a Streamlit restart or a
    crash -- the in-memory log list does not survive any of those.

    Returns a summary dict {ok, failed, errors, profile_failed,
    profile_errors}. `ok`/`failed` count the technicals (the screenable data);
    `profile_failed` counts tickers whose technicals stored fine but whose fund
    profile (Category/Expense/Yield/AUM) could not be fetched, so a rate-limited
    run no longer reports a clean success. Safe to run in a background thread;
    closes its thread-local curl handle on exit (see yf_session)."""
    tickers = [t.strip().upper() for t in tickers if t and t.strip()]
    results = {"ok": 0, "failed": 0, "errors": {},
               "profile_failed": 0, "profile_errors": {},
               # Work skipped because it was already done -- reported so a fast
               # run is visibly fast-because-cached, not fast-because-broken.
               "profile_skipped": 0, "history_tail_only": 0,
               "history_full": 0, "history_rows": 0}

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
                f"{results['history_tail_only']} tail-only · "
                f"{_fmt_secs(elapsed)} elapsed · ~{_fmt_secs(eta)} left")
        if progress is not None:
            try:
                progress(done, total, {
                    "ok": results["ok"], "failed": results["failed"],
                    "profile_failed": results["profile_failed"],
                    "profile_skipped": results["profile_skipped"],
                    "history_tail_only": results["history_tail_only"],
                    "ticker": ticker, "elapsed": elapsed, "eta": eta,
                })
            except Exception:
                pass  # progress reporting must never break the fetch

    today_et = et_today()
    today_str = today_et.isoformat()
    is_final_session = nyse_close_passed_today()
    expected_date = today_str if is_final_session else (
        get_last_trading_day_before_today() or today_str)
    start = (today_et - timedelta(days=_HISTORY_DAYS)).isoformat()
    end = (today_et + timedelta(days=1)).isoformat()

    try:
        _emit(f"  [etf] RUN START {total} tickers · history {start} → {end} · "
              f"session {'final' if is_final_session else 'intraday'} · "
              f"expect bars to {expected_date}")

        # Benchmark (SPY) once per run — reused for every ETF's RS/beta/corr.
        spy_close = None
        try:
            _emit(f"  [etf] downloading {BENCHMARK} benchmark…")
            spy_raw = _download_batch([BENCHMARK], start, end, log)
            if spy_raw is not None and not spy_raw.empty:
                if isinstance(spy_raw.columns, pd.MultiIndex):
                    spy_raw = spy_raw[BENCHMARK]
                spy_close = _adj_close(spy_raw.dropna(subset=["Close"]))
                _emit(f"  [etf] {BENCHMARK} ok ({len(spy_close)} bars).")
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
            _emit(f"  [etf] batch {batch_no}/{n_batches}: downloading "
                  f"{len(batch)} tickers ({batch[0]}…{batch[-1]})")
            _b0 = time.monotonic()
            try:
                raw = _download_batch(batch, start, end, log)
            except Exception as e:
                _emit(f"  [etf] batch {batch_no} download error: {e}")
                _logger.info(f"  [etf] batch {batch_no} traceback: "
                             f"{traceback.format_exc()}")
                for t in batch:
                    results["failed"] += 1
                    results["errors"][t] = f"download failed: {e}"
                    _tick(t)
                continue
            _emit(f"  [etf] batch {batch_no} downloaded in "
                  f"{_fmt_secs(time.monotonic() - _b0)} — computing + storing…")

            # Two batched reads per batch (not per ticker) that decide how much
            # work each ticker actually needs.
            try:
                _max_dates = storage.get_price_history_max_dates(batch)
                _stored_closes = storage.get_price_history_close_at(
                    [(t, d) for t, d in _max_dates.items() if d])
            except Exception as e:
                # Lose the optimisation, not the batch: empty anchors mean
                # _price_history_needs_full_reupload returns True for everyone,
                # i.e. exactly the old full-upload behaviour.
                _emit(f"  [etf] batch {batch_no}: history anchor read failed "
                      f"({e}) — falling back to full uploads.")
                _max_dates, _stored_closes = {}, {}
            try:
                _prof_dates = (storage.get_etf_profile_max_dates(batch)
                               if profile_max_age_days > 0 else {})
            except Exception as e:
                _emit(f"  [etf] batch {batch_no}: profile age read failed "
                      f"({e}) — refetching all profiles in this batch.")
                _prof_dates = {}

            is_multi = isinstance(raw.columns, pd.MultiIndex)
            for ticker in batch:
                if stop_event is not None and stop_event.is_set():
                    break
                try:
                    if is_multi:
                        if ticker not in raw.columns.get_level_values(0):
                            raise ValueError("no bulk data")
                        df = raw[ticker].copy()
                    else:
                        df = raw.copy()
                    if df.empty or df["Close"].isna().all():
                        raise ValueError("no price data")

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

                    # Raw OHLCV → price_history (powers custom-period returns in
                    # the ETF screen, same as the stock screener). Only the NEW
                    # tail is written when the stored series is confirmed
                    # unrevised: this used to re-upload all ~1,006 rows every
                    # run, which benchmarks at ~1.1s of DuckDB upsert per ticker
                    # (~32% of the whole run) to rewrite identical values.
                    # _price_history_needs_full_reupload (shared with
                    # technical_fetcher) compares the freshly downloaded raw
                    # Close at the last stored date against what is stored; a
                    # mismatch means the series was restated (a split restates
                    # ALL of it, not just recent rows) and every inconclusive
                    # case also returns True, so the fallback is the old
                    # slow-but-correct full upload.
                    try:
                        _rows = _extract_price_rows(df)
                        _last = _max_dates.get(ticker)
                        if _price_history_needs_full_reupload(
                                _last, _stored_closes.get((ticker, _last)), df):
                            results["history_full"] += 1
                        else:
                            _rows = [r for r in _rows if r[0] > _last]
                            results["history_tail_only"] += 1
                        if _rows:
                            results["history_rows"] += len(_rows)
                            storage.save_price_history(ticker, _rows)
                    except Exception as e:
                        _emit(f"  [etf] {ticker}: price_history save failed: {e}")

                    # Fund profile (per-ticker, retried on rate-limit). A
                    # failure here is NOT fatal -- the technicals and the trend
                    # score are already stored -- but it is counted and
                    # reported, because it blanks the whole Fund column group.
                    try:
                        if stop_event is not None and stop_event.is_set():
                            raise _Stopped()        # not a failure
                        if _profile_is_fresh(_prof_dates.get(ticker),
                                             today_et, profile_max_age_days):
                            results["profile_skipped"] += 1
                            raise _SkipProfile()
                        prof = _extract_profile(ticker, stop_event)
                        storage.save_etf_profile(ticker, today_str, prof)
                    except _SkipProfile:
                        pass            # fresh enough; counted above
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

        _emit(f"  [etf] RUN DONE {results['ok']} ok, {results['failed']} failed"
              + (f", {results['profile_failed']} without a fund profile"
                 if results["profile_failed"] else "")
              + f" · {_fmt_secs(time.monotonic() - t0)} total")
        _emit(f"  [etf] saved work: {results['profile_skipped']} profiles already "
              f"fresh (<{profile_max_age_days}d), "
              f"{results['history_tail_only']} price histories tail-only vs "
              f"{results['history_full']} full, "
              f"{results['history_rows']:,} price rows written")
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
