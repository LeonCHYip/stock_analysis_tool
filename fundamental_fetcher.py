"""
fundamental_fetcher.py — Fundamental data via 2 API calls per ticker.

Two HTTP requests (down from the original 3):

  Call 1 — quoteSummary (7 modules, replaces stock.info):
    price                           → marketCap (live, price-driven)
    defaultKeyStatistics            → forwardPE, priceToBook (live, price-driven)
    financialData                   → revenueGrowth, earningsGrowth (used as YoY fallback)
    assetProfile                    → sector, industry
    calendarEvents                  → next earningsDate
    incomeStatementHistoryQuarterly → q_end_date (revenue/EPS come from Call 2)
    earningsHistory                 → kept as last-resort Q EPS fallback only

  Call 2 — v8 timeseries (single request, replaces stock.quarterly_financials + stock.financials):
    quarterlyBasicEPS   → GAAP Q EPS; YoY = entry[0] vs entry[4] (same quarter last year)
    quarterlyTotalRevenue
    annualBasicEPS      → GAAP annual EPS; YoY = entry[0] vs entry[1]
    annualTotalRevenue
      ↳ All four fields fetched in one HTTP request to the v8 timeseries endpoint.
        This endpoint is the only reliable source for GAAP per-share EPS history.
        quoteSummary income statement modules do not carry basicEps.
"""

from __future__ import annotations
import json
import threading
import time
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np
import yfinance as yf

import storage
from yf_session import YF_SESSION, YF_DL_LOCK

CST = ZoneInfo("America/Chicago")
_RETRY_DELAYS = [5, 10, 20]

# Set this to a threading.Event to make retry sleeps interruptible.
# When the event is set, sleeps return immediately (scan stopped).
_stop_event: threading.Event | None = None


def set_stop_event(evt: threading.Event | None) -> None:
    global _stop_event
    _stop_event = evt


def _sleep(secs: float) -> None:
    """Sleep for `secs` seconds, returning early if _stop_event is set."""
    if _stop_event is not None:
        _stop_event.wait(timeout=secs)
    else:
        time.sleep(secs)

# ── Call 1: quoteSummary modules ───────────────────────────────────────────────
_MODULES = ",".join([
    "price",                            # marketCap (live, price-driven)
    "defaultKeyStatistics",             # forwardPE, priceToBook, short interest, shares (live)
    "financialData",                    # margins, ratios, analyst targets
    "summaryDetail",                    # averageVolume (3-month average daily volume)
    "assetProfile",                     # sector, industry
    "calendarEvents",                   # next earningsDate
    "incomeStatementHistoryQuarterly",  # q_end_date
    "earningsHistory",                  # Q EPS fallback only
    "netSharePurchaseActivity",         # insider buy/sell activity (6-month window)
])
_QS_URLS = [
    "https://query2.finance.yahoo.com/v10/finance/quoteSummary/{sym}",
    "https://query1.finance.yahoo.com/v10/finance/quoteSummary/{sym}",
]

# ── Call 2: v8 timeseries fields ───────────────────────────────────────────────
_TS_TYPES = [
    # Existing — revenue + EPS
    "quarterlyBasicEPS",              # GAAP Q EPS per share
    "quarterlyTotalRevenue",          # Q revenue
    "annualBasicEPS",                 # GAAP annual EPS per share
    "annualTotalRevenue",             # Annual revenue
    # Income statement
    "quarterlyGrossProfit",           "annualGrossProfit",
    "quarterlyOperatingIncome",       "annualOperatingIncome",
    "quarterlyNetIncome",             "annualNetIncome",
    "quarterlyEBITDA",                "annualEBITDA",
    "quarterlyResearchAndDevelopment","annualResearchAndDevelopment",
    # Cash flow (OCF = FCF − CapEx; CapEx is stored negative)
    "quarterlyFreeCashFlow",          "annualFreeCashFlow",
    "quarterlyCapitalExpenditure",    "annualCapitalExpenditure",
    # Balance sheet
    "quarterlyTotalDebt",             "annualTotalDebt",
    "quarterlyNetDebt",               "annualNetDebt",
    "quarterlyCashAndCashEquivalents","annualCashAndCashEquivalents",
    "quarterlyWorkingCapital",        "annualWorkingCapital",
    "quarterlyTotalAssets",           "annualTotalAssets",
    # EPS fallback inputs: Yahoo stopped serving every per-share and share-count
    # series (BasicEPS, DilutedEPS, *AverageShares) on 2026-11-30 -- the items
    # come back as a bare {"meta": ...} with no data list. These still return.
    "quarterlyNetIncomeCommonStockholders", "annualNetIncomeCommonStockholders",
    "quarterlyOrdinarySharesNumber",        "annualOrdinarySharesNumber",
    # Revenue / EBITDA fallback inputs: on 2026-12-07 Yahoo emptied
    # TotalRevenue and EBITDA the same way (see _apply_ts_fallbacks).
    "quarterlyOperatingRevenue",            "annualOperatingRevenue",
    "quarterlyEBIT",                        "annualEBIT",
    "quarterlyReconciledDepreciation",      "annualReconciledDepreciation",
]
_TS_URLS = [
    "https://query2.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{sym}",
    "https://query1.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{sym}",
]


# ── Internal helpers ──────────────────────────────────────────────────────────

def _is_auth_err(e) -> bool:
    s = str(e)
    return "401" in s or "Unauthorized" in s or "Invalid Crumb" in s


def _epoch_to_date(val) -> str | None:
    """Convert a Unix epoch (int or float) to 'YYYY-MM-DD', or None on failure."""
    try:
        return datetime.utcfromtimestamp(int(val)).strftime("%Y-%m-%d")
    except Exception:
        return None


def _safe(v, ndigits=None):
    try:
        if v is None:
            return None
        f = float(v)
        if np.isnan(f) or np.isinf(f):
            return None
        return round(f, ndigits) if ndigits is not None else f
    except Exception:
        return None


def _raw(d, *keys):
    """Navigate nested dicts and unwrap Yahoo Finance {raw, fmt} value objects."""
    for k in keys:
        if not isinstance(d, dict):
            return None
        d = d.get(k)
    if isinstance(d, dict):
        return d.get("raw")
    return d


def _stmt_value(stmt_list: list, key: str, idx: int = 0):
    """Extract a .raw value from a quoteSummary income statement entry."""
    try:
        return _raw(stmt_list[idx], key)
    except Exception:
        return None


def _stmt_end_date(stmt_list: list, idx: int = 0) -> str | None:
    """Get end date string (YYYY-MM-DD) from a quoteSummary income statement entry."""
    try:
        end = stmt_list[idx].get("endDate", {})
        fmt = end.get("fmt") if isinstance(end, dict) else None
        if fmt:
            return fmt
        raw = end.get("raw") if isinstance(end, dict) else None
        if raw:
            return datetime.fromtimestamp(float(raw), tz=timezone.utc).strftime("%Y-%m-%d")
        return None
    except Exception:
        return None


def _ts_value(entries: list, idx: int = 0) -> float | None:
    """Get reportedValue.raw from a v8 timeseries entry."""
    try:
        v = entries[idx].get("reportedValue", {}).get("raw")
        return _safe(v)
    except Exception:
        return None


def _ts_date(entries: list, idx: int = 0) -> str | None:
    """Get asOfDate string from a v8 timeseries entry."""
    try:
        return entries[idx].get("asOfDate")
    except Exception:
        return None


def _ts_yoy(entries: list, curr_idx: int = 0, prev_idx: int = 1) -> float | None:
    """
    YoY % from v8 timeseries entries (newest-first).
    For quarterly YoY use prev_idx=4 (same quarter last year).
    For annual    YoY use prev_idx=1 (previous fiscal year).
    """
    curr = _ts_value(entries, curr_idx)
    prev = _ts_value(entries, prev_idx)
    if curr is None or prev is None or float(prev) == 0:
        return None
    return round((float(curr) - float(prev)) / abs(float(prev)) * 100, 2)


def _sum_ts_by_date(a_ts: list, b_ts: list) -> list:
    """Entries (newest-first) of a + b for every asOfDate present in both."""
    b = {e.get("asOfDate"): _ts_value([e]) for e in b_ts}
    out = []
    for e in a_ts:
        d, va = e.get("asOfDate"), _ts_value([e])
        vb = b.get(d)
        if d and va is not None and vb is not None:
            out.append({"asOfDate": d, "periodType": e.get("periodType"),
                        "derived": True, "reportedValue": {"raw": va + vb}})
    return out


def _apply_ts_fallbacks(ts: dict) -> list[str]:
    """
    Yahoo has been withdrawing timeseries types one group at a time without
    an error: the item comes back as a bare {"meta": ...} with no data list.
    2026-11-30: every per-share / share-count type (handled by the derived-EPS
    path in fetch_fundamental). 2026-12-07: TotalRevenue and EBITDA.

    Fill an empty primary series in place from equivalents that still return.
    Checked against the last good stored values (2026-12-05):
      TotalRevenue <- OperatingRevenue: identical for 36/40 tickers incl. banks,
        38/40 within 5% (a few REITs/MLPs differ by a few %).
      EBITDA <- EBIT + ReconciledDepreciation: identical for 28/30, which is
        how Yahoo builds EBITDA. (NormalizedEBITDA is NOT a substitute: it
        strips unusual items, only 9/29 annual values within 1%.)
    Returns the names of the series that were filled, for raw_info_json.
    """
    used = []
    for p in ("quarterly", "annual"):
        if not ts.get(f"{p}TotalRevenue") and ts.get(f"{p}OperatingRevenue"):
            ts[f"{p}TotalRevenue"] = ts[f"{p}OperatingRevenue"]
            used.append(f"{p}TotalRevenue<-OperatingRevenue")
        if not ts.get(f"{p}EBITDA"):
            ebitda = _sum_ts_by_date(ts.get(f"{p}EBIT", []),
                                     ts.get(f"{p}ReconciledDepreciation", []))
            if ebitda:
                ts[f"{p}EBITDA"] = ebitda
                used.append(f"{p}EBITDA<-EBIT+ReconciledDepreciation")
    return used


# Derived-EPS guard: reject when derived TTM EPS and Yahoo's quoted trailingEps
# differ by more than this factor (plus a small absolute slack for near-zero EPS).
# Catches share-class unit mismatches -- BRK-B's OrdinarySharesNumber is in
# A-share units, which makes NI/shares ~1,500x too large.
_DERIVED_EPS_MAX_RATIO = 3.0
_DERIVED_EPS_SLACK     = 0.5


def _derive_eps_entries(ni_ts: list, sh_ts: list) -> list:
    """
    Build BasicEPS-shaped timeseries entries (newest-first) as
    NetIncomeCommonStockholders / OrdinarySharesNumber for each period where
    both exist. Period-end shares stand in for the weighted average Yahoo no
    longer serves: within ~1-4% for most large caps, worse where the share
    count moved a lot during the period (buybacks, issuance).
    """
    shares = {e.get("asOfDate"): _ts_value([e]) for e in sh_ts}
    out = []
    for e in ni_ts:
        d  = e.get("asOfDate")
        ni = _ts_value([e])
        sh = shares.get(d)
        if d and ni is not None and sh:
            out.append({"asOfDate": d, "periodType": e.get("periodType"),
                        "derived": True,
                        "reportedValue": {"raw": round(ni / sh, 4)}})
    return out


def _derived_eps_plausible(q_eps_ts: list, a_eps_ts: list, trailing_eps) -> bool:
    """Cross-check derived EPS against Yahoo's quoted trailingEps."""
    if trailing_eps is None:
        return True        # nothing to check against; keep
    q = [_ts_value(q_eps_ts, i) for i in range(4)]
    ttm = sum(q) if all(v is not None for v in q) else _ts_value(a_eps_ts, 0)
    if ttm is None:
        return True
    a, b = abs(ttm), abs(float(trailing_eps))
    return (a <= _DERIVED_EPS_MAX_RATIO * b + _DERIVED_EPS_SLACK and
            b <= _DERIVED_EPS_MAX_RATIO * a + _DERIVED_EPS_SLACK)


# ── API call helpers ──────────────────────────────────────────────────────────

def _fetch_quote_summary(stock) -> dict:
    """
    Call 1: single quoteSummary HTTP request using yfinance's session.
    Handles cookies and crumb automatically. Retries on empty response.
    """
    sym    = stock.ticker
    params = {"modules": _MODULES, "corsDomain": "finance.yahoo.com"}

    for attempt, delay in enumerate(_RETRY_DELAYS, 1):
        for url_tmpl in _QS_URLS:
            try:
                raw    = stock._data.get_raw_json(url_tmpl.format(sym=sym), params=params)
                result = (raw or {}).get("quoteSummary", {}).get("result") or []
                if result:
                    return result[0]
            except Exception as e:
                if _is_auth_err(e):
                    raise
        print(f"  [fund] Empty quoteSummary for {sym} (attempt {attempt}), waiting {delay}s…")
        _sleep(delay)
    return {}


def _fetch_timeseries(stock, sym: str) -> dict[str, list]:
    """
    Call 2: single v8 timeseries request for both quarterly and annual GAAP data.
    Returns {type_name: [entries sorted newest-first]}.

    Fetches 10 years of history so quarterly YoY (entry[0] vs entry[4]) has enough data.
    """
    now     = int(time.time())
    params  = {
        "symbol":      sym,
        "type":        ",".join(_TS_TYPES),
        "period1":     now - 10 * 365 * 86400,  # 10 years back
        "period2":     now + 86400,
        "merge":       "false",
        "padMissing":  "true",
    }

    for attempt, delay in enumerate(_RETRY_DELAYS, 1):
        for url_tmpl in _TS_URLS:
            try:
                raw    = stock._data.get_raw_json(url_tmpl.format(sym=sym), params=params)
                result = (raw or {}).get("timeseries", {}).get("result") or []
                if result:
                    data: dict[str, list] = {}
                    for item in result:
                        type_name = ((item.get("meta") or {}).get("type") or [""])[0]
                        entries   = [e for e in (item.get(type_name) or []) if e is not None]
                        entries.sort(key=lambda x: x.get("asOfDate", ""), reverse=True)
                        data[type_name] = entries
                    return data
            except Exception as e:
                if _is_auth_err(e):
                    raise
        print(f"  [fund] Empty timeseries for {sym} (attempt {attempt}), waiting {delay}s…")
        _sleep(delay)
    return {}


def _normalize(ticker: str) -> str:
    ticker = ticker.upper().strip()
    if "." in ticker:
        return ticker
    for suffix in ["", ".NS", ".BO"]:
        try:
            # YF_DL_LOCK: this history() call runs inside the CONCURRENT fund
            # worker pool -- unlocked, it can cross-contaminate with any other
            # in-flight price-history download (see yf_session.py).
            with YF_DL_LOCK:
                if not yf.Ticker(ticker + suffix, session=YF_SESSION).history(period="1d").empty:
                    return ticker + suffix
        except Exception:
            pass
    return ticker


def _serialize(d: dict) -> str:
    """JSON-serialize a dict, coercing numpy / nan / inf values."""
    def _clean(v):
        if isinstance(v, float) and (np.isnan(v) or np.isinf(v)):
            return None
        if isinstance(v, (np.integer, np.floating)):
            return v.item()
        if isinstance(v, np.ndarray):
            return v.tolist()
        return v
    try:
        return json.dumps({k: _clean(v) for k, v in d.items()})
    except Exception:
        return json.dumps({})


# ── Public API ────────────────────────────────────────────────────────────────

def fetch_fundamental(ticker: str,
                      skip_normalize: bool = False,
                      use_db_cache: bool = True) -> dict:
    """
    Fetch fundamental data for a ticker using 2 API calls (down from original 3).

    Call 1 — quoteSummary:
      price, defaultKeyStatistics, financialData  → live PE, PB, market cap
      assetProfile                                → sector, industry
      calendarEvents                              → next earnings date
      incomeStatementHistoryQuarterly             → q_end_date
      earningsHistory                             → Q EPS fallback

    Call 2 — v8 timeseries (one request, four fields):
      quarterlyBasicEPS    → GAAP Q EPS; YoY vs same quarter last year (entry[4])
      quarterlyTotalRevenue→ Q revenue; YoY vs same quarter last year
      annualBasicEPS       → GAAP annual EPS; YoY vs previous year (entry[1])
      annualTotalRevenue   → Annual revenue; YoY vs previous year

    On rate-limit / auth error: returns {'error': ..., 'rate_limited': True}.
    On other error:             returns {'error': ...}.
    """
    today_str = date.today().isoformat()

    try:
        sym   = ticker if skip_normalize else _normalize(ticker)
        stock = yf.Ticker(sym, session=YF_SESSION)

        # ── Call 1: quoteSummary ──────────────────────────────────────────────
        qs = _fetch_quote_summary(stock)

        price_m  = qs.get("price", {})
        stats_m  = qs.get("defaultKeyStatistics", {})
        fin_m    = qs.get("financialData", {})
        profile  = qs.get("assetProfile", {})
        cal      = qs.get("calendarEvents", {})
        q_stmts  = qs.get("incomeStatementHistoryQuarterly", {}) \
                      .get("incomeStatementHistory", [])
        eps_hist = qs.get("earningsHistory", {}).get("history", [])

        # Live fields (price-driven, always fresh)
        market_cap = _safe(_raw(price_m, "marketCap"), 0)
        if market_cap is None:
            # Fallback: summaryDetail.nonDilutedMarketCap when price.marketCap is
            # absent. Verified across a broad sample the two track within ~2% for
            # most tickers (worst observed ~10% for ADRs like TSM, where diluted
            # vs basic share counts differ) -- a close-enough estimate is far
            # better than no market cap at all (drives cap bucketing/filtering).
            market_cap = _safe(_raw(qs.get("summaryDetail", {}), "nonDilutedMarketCap"), 0)
        forward_pe = _safe(_raw(stats_m, "forwardPE"),   2)
        pb_ratio   = _safe(_raw(stats_m, "priceToBook"), 2)
        sector     = profile.get("sector")   or "N/A"
        industry   = profile.get("industry") or "N/A"

        # ── Short interest (defaultKeyStatistics) ─────────────────────────────
        shares_short    = _safe(_raw(stats_m, "sharesShort"), 0)
        shares_short_pm = _safe(_raw(stats_m, "sharesShortPriorMonth"), 0)
        float_shares    = _safe(_raw(stats_m, "floatShares"), 0)
        shares_out      = _safe(_raw(stats_m, "sharesOutstanding"), 0)
        implied_shares  = _safe(_raw(stats_m, "impliedSharesOutstanding"), 0)
        short_pct_float = _safe(_raw(stats_m, "shortPercentOfFloat"), 6)   # 0–1
        short_pct_out   = _safe(_raw(stats_m, "sharesPercentSharesOut"), 6) # 0–1
        short_ratio     = _safe(_raw(stats_m, "shortRatio"), 2)
        date_short_int  = _epoch_to_date(_raw(stats_m, "dateShortInterest"))
        summary_m       = qs.get("summaryDetail", {})
        avg_volume      = _safe(_raw(summary_m, "averageVolume"), 0)

        # ── Insider activity (netSharePurchaseActivity, 6-month window) ───────
        ins_m           = qs.get("netSharePurchaseActivity", {})
        ins_buy_count   = _safe(_raw(ins_m, "buyInfoCount"), 0)
        ins_buy_shares  = _safe(_raw(ins_m, "buyInfoShares"), 0)
        ins_sell_count  = _safe(_raw(ins_m, "sellInfoCount"), 0)
        ins_sell_shares = _safe(_raw(ins_m, "sellInfoShares"), 0)
        ins_net_shares  = _safe(_raw(ins_m, "netInfoShares"), 0)
        ins_buy_pct     = _safe(_raw(ins_m, "buyPercentInsiderShares"),  6)  # 0–1
        ins_sell_pct    = _safe(_raw(ins_m, "sellPercentInsiderShares"), 6)  # 0–1
        ins_net_pct     = _safe(_raw(ins_m, "netPercentInsiderShares"),  6)  # 0–1

        # ── Margins & ratios (financialData) ──────────────────────────────────
        gross_margin    = _safe(_raw(fin_m, "grossMargins"), 6)
        ebitda_margin   = _safe(_raw(fin_m, "ebitdaMargins"), 6)
        op_margin       = _safe(_raw(fin_m, "operatingMargins"), 6)
        net_margin      = _safe(_raw(fin_m, "profitMargins"), 6)
        current_ratio   = _safe(_raw(fin_m, "currentRatio"), 3)
        quick_ratio     = _safe(_raw(fin_m, "quickRatio"), 3)
        debt_to_equity  = _safe(_raw(fin_m, "debtToEquity"), 2)
        roe             = _safe(_raw(fin_m, "returnOnEquity"), 6)
        roa             = _safe(_raw(fin_m, "returnOnAssets"), 6)

        # ── Analyst targets (financialData) ───────────────────────────────────
        target_median   = _safe(_raw(fin_m, "targetMedianPrice"), 2)
        target_high     = _safe(_raw(fin_m, "targetHighPrice"), 2)
        target_low      = _safe(_raw(fin_m, "targetLowPrice"), 2)
        target_mean     = _safe(_raw(fin_m, "targetMeanPrice"), 2)
        current_price_fd = _safe(_raw(fin_m, "currentPrice"), 2)
        rec_mean        = _safe(_raw(fin_m, "recommendationMean"), 2)
        rec_key         = fin_m.get("recommendationKey") or None
        analyst_count   = _safe(_raw(fin_m, "numberOfAnalystOpinions"), 0)

        earnings_dates = cal.get("earnings", {}).get("earningsDate", [])
        earnings_date_epochs = [
            d.get("raw") for d in earnings_dates
            if isinstance(d, dict) and d.get("raw")
        ]

        # q_end_date from income statement (revenue/EPS will be overwritten by Call 2)
        q_end_date = _stmt_end_date(q_stmts, 0)

        # ── Call 2: v8 timeseries — GAAP EPS + revenue for Q and annual ───────
        ts = _fetch_timeseries(stock, sym)
        ts_fallbacks = _apply_ts_fallbacks(ts)

        q_eps_ts  = ts.get("quarterlyBasicEPS",    [])
        q_rev_ts  = ts.get("quarterlyTotalRevenue", [])
        a_eps_ts  = ts.get("annualBasicEPS",        [])
        a_rev_ts  = ts.get("annualTotalRevenue",    [])

        # ── New timeseries fields ──────────────────────────────────────────────
        # Income statement
        q_gp_ts   = ts.get("quarterlyGrossProfit",            [])
        a_gp_ts   = ts.get("annualGrossProfit",               [])
        q_oi_ts   = ts.get("quarterlyOperatingIncome",        [])
        a_oi_ts   = ts.get("annualOperatingIncome",           [])
        q_ni_ts   = ts.get("quarterlyNetIncome",              [])
        a_ni_ts   = ts.get("annualNetIncome",                 [])
        q_ebt_ts  = ts.get("quarterlyEBITDA",                 [])
        a_ebt_ts  = ts.get("annualEBITDA",                    [])
        q_rd_ts   = ts.get("quarterlyResearchAndDevelopment", [])
        a_rd_ts   = ts.get("annualResearchAndDevelopment",    [])
        # Cash flow
        q_fcf_ts  = ts.get("quarterlyFreeCashFlow",           [])
        a_fcf_ts  = ts.get("annualFreeCashFlow",              [])
        q_cap_ts  = ts.get("quarterlyCapitalExpenditure",     [])
        a_cap_ts  = ts.get("annualCapitalExpenditure",        [])
        # Balance sheet
        q_td_ts   = ts.get("quarterlyTotalDebt",              [])
        a_td_ts   = ts.get("annualTotalDebt",                 [])
        q_nd_ts   = ts.get("quarterlyNetDebt",                [])
        a_nd_ts   = ts.get("annualNetDebt",                   [])
        q_ca_ts   = ts.get("quarterlyCashAndCashEquivalents", [])
        a_ca_ts   = ts.get("annualCashAndCashEquivalents",    [])
        q_wc_ts   = ts.get("quarterlyWorkingCapital",         [])
        a_wc_ts   = ts.get("annualWorkingCapital",            [])
        q_ta_ts   = ts.get("quarterlyTotalAssets",            [])
        a_ta_ts   = ts.get("annualTotalAssets",               [])

        # ── EPS fallback (Yahoo removed BasicEPS on 2026-11-30) ──────────────
        # Synthesised entries have the same shape, so YoY, end dates and the
        # Finviz prior-year lookup below work unchanged.
        eps_derived = False
        if not q_eps_ts and not a_eps_ts:
            dq = _derive_eps_entries(ts.get("quarterlyNetIncomeCommonStockholders", []),
                                     ts.get("quarterlyOrdinarySharesNumber", []))
            da = _derive_eps_entries(ts.get("annualNetIncomeCommonStockholders", []),
                                     ts.get("annualOrdinarySharesNumber", []))
            # trailingEps is quoted per listed share in USD; for a non-USD
            # reporter the derived figure is local currency per ordinary share
            # (same basis BasicEPS had), so the cross-check would be meaningless.
            _fc = _raw(fin_m, "financialCurrency")
            _chk = _raw(stats_m, "trailingEps") if (not _fc or _fc == "USD") else None
            if (dq or da) and _derived_eps_plausible(dq, da, _chk):
                q_eps_ts, a_eps_ts, eps_derived = dq, da, True
            elif dq or da:
                print(f"  [fund] {sym}: derived EPS rejected (vs trailingEps "
                      f"{_raw(stats_m, 'trailingEps')}) -- leaving EPS null")

        # Quarterly fields (GAAP Basic EPS from timeseries)
        q_revenue  = _ts_value(q_rev_ts, 0)
        q_eps      = _ts_value(q_eps_ts, 0)
        # q_end_date: prefer timeseries date (more precise), fall back to quoteSummary
        q_end_date = _ts_date(q_eps_ts, 0) or q_end_date

        # Q YoY: prefer Yahoo Finance's pre-computed rate; fall back to same-Q-last-year (idx 4)
        raw_q_rev = _raw(fin_m, "revenueGrowth")
        raw_q_eps = _raw(fin_m, "earningsGrowth")
        if raw_q_rev is not None:
            q_rev_yoy    = _safe(raw_q_rev * 100, 2)
            q_rev_source = "Yahoo Finance financialData.revenueGrowth"
        else:
            q_rev_yoy    = _ts_yoy(q_rev_ts, 0, 4)   # same quarter last year
            q_rev_source = "Computed from quarterlyTotalRevenue timeseries"
        if raw_q_eps is not None:
            q_eps_yoy    = _safe(raw_q_eps * 100, 2)
            q_eps_source = "Yahoo Finance financialData.earningsGrowth"
        else:
            q_eps_yoy    = _ts_yoy(q_eps_ts, 0, 4)   # same quarter last year
            q_eps_source = ("Computed from derived EPS (NetIncomeCommon / OrdinaryShares)"
                            if eps_derived else "Computed from quarterlyBasicEPS timeseries")
            # Last resort: non-GAAP epsActual from earningsHistory
            if q_eps_yoy is None and len(eps_hist) >= 5:
                q_eps_yoy    = _ts_yoy(
                    [{"reportedValue": {"raw": _raw(e, "epsActual")}} for e in eps_hist], 0, 4
                )
                q_eps_source = "Computed from earningsHistory (non-GAAP fallback)"

        # Annual fields (GAAP Basic EPS from timeseries)
        a_revenue  = _ts_value(a_rev_ts, 0)
        a_eps      = _ts_value(a_eps_ts, 0)
        a_end_date = _ts_date(a_eps_ts, 0)
        a_rev_yoy  = _ts_yoy(a_rev_ts, 0, 1)   # previous fiscal year
        a_eps_yoy  = _ts_yoy(a_eps_ts, 0, 1)   # previous fiscal year

        # ── Income statement Q+A ──────────────────────────────────────────────
        q_gross_profit     = _ts_value(q_gp_ts, 0)
        a_gross_profit     = _ts_value(a_gp_ts, 0)
        q_gross_profit_yoy = _ts_yoy(q_gp_ts, 0, 4)
        a_gross_profit_yoy = _ts_yoy(a_gp_ts, 0, 1)

        q_op_income        = _ts_value(q_oi_ts, 0)
        a_op_income        = _ts_value(a_oi_ts, 0)
        q_op_income_yoy    = _ts_yoy(q_oi_ts, 0, 4)
        a_op_income_yoy    = _ts_yoy(a_oi_ts, 0, 1)

        q_net_income       = _ts_value(q_ni_ts, 0)
        a_net_income       = _ts_value(a_ni_ts, 0)
        q_net_income_yoy   = _ts_yoy(q_ni_ts, 0, 4)
        a_net_income_yoy   = _ts_yoy(a_ni_ts, 0, 1)

        q_ebitda           = _ts_value(q_ebt_ts, 0)
        a_ebitda           = _ts_value(a_ebt_ts, 0)
        q_ebitda_yoy       = _ts_yoy(q_ebt_ts, 0, 4)
        a_ebitda_yoy       = _ts_yoy(a_ebt_ts, 0, 1)

        q_rd               = _ts_value(q_rd_ts, 0)
        a_rd               = _ts_value(a_rd_ts, 0)
        q_rd_yoy           = _ts_yoy(q_rd_ts, 0, 4)
        a_rd_yoy           = _ts_yoy(a_rd_ts, 0, 1)

        # ── Cash flow Q+A (OCF derived: FCF − CapEx; CapEx is negative) ───────
        def _derive_ocf(fcf_ts, cap_ts, idx):
            fcf = _ts_value(fcf_ts, idx)
            cap = _ts_value(cap_ts, idx)
            if fcf is None or cap is None:
                return None
            return round(fcf - cap, 0)   # OCF = FCF + |CapEx|

        q_fcf              = _ts_value(q_fcf_ts, 0)
        a_fcf              = _ts_value(a_fcf_ts, 0)
        q_fcf_yoy          = _ts_yoy(q_fcf_ts, 0, 4)
        a_fcf_yoy          = _ts_yoy(a_fcf_ts, 0, 1)

        q_capex            = _ts_value(q_cap_ts, 0)
        a_capex            = _ts_value(a_cap_ts, 0)
        q_capex_yoy        = _ts_yoy(q_cap_ts, 0, 4)
        a_capex_yoy        = _ts_yoy(a_cap_ts, 0, 1)

        q_ocf              = _derive_ocf(q_fcf_ts, q_cap_ts, 0)
        a_ocf              = _derive_ocf(a_fcf_ts, a_cap_ts, 0)
        # OCF YoY via derived values
        def _ts_yoy_derived(fcf_ts, cap_ts, curr_idx, prev_idx):
            curr = _derive_ocf(fcf_ts, cap_ts, curr_idx)
            prev = _derive_ocf(fcf_ts, cap_ts, prev_idx)
            if curr is None or prev is None or float(prev) == 0:
                return None
            return round((float(curr) - float(prev)) / abs(float(prev)) * 100, 2)
        q_ocf_yoy          = _ts_yoy_derived(q_fcf_ts, q_cap_ts, 0, 4)
        a_ocf_yoy          = _ts_yoy_derived(a_fcf_ts, a_cap_ts, 0, 1)

        # ── Balance sheet Q+A ─────────────────────────────────────────────────
        q_total_debt       = _ts_value(q_td_ts, 0)
        a_total_debt       = _ts_value(a_td_ts, 0)
        q_total_debt_yoy   = _ts_yoy(q_td_ts, 0, 4)
        a_total_debt_yoy   = _ts_yoy(a_td_ts, 0, 1)

        q_net_debt         = _ts_value(q_nd_ts, 0)
        a_net_debt         = _ts_value(a_nd_ts, 0)
        q_net_debt_yoy     = _ts_yoy(q_nd_ts, 0, 4)
        a_net_debt_yoy     = _ts_yoy(a_nd_ts, 0, 1)

        q_cash             = _ts_value(q_ca_ts, 0)
        a_cash             = _ts_value(a_ca_ts, 0)
        q_cash_yoy         = _ts_yoy(q_ca_ts, 0, 4)
        a_cash_yoy         = _ts_yoy(a_ca_ts, 0, 1)

        q_working_cap      = _ts_value(q_wc_ts, 0)
        a_working_cap      = _ts_value(a_wc_ts, 0)
        q_working_cap_yoy  = _ts_yoy(q_wc_ts, 0, 4)
        a_working_cap_yoy  = _ts_yoy(a_wc_ts, 0, 1)

        q_total_assets     = _ts_value(q_ta_ts, 0)
        a_total_assets     = _ts_value(a_ta_ts, 0)
        q_total_assets_yoy = _ts_yoy(q_ta_ts, 0, 4)
        a_total_assets_yoy = _ts_yoy(a_ta_ts, 0, 1)

        # ── Extended valuation (all from existing Call 1 modules) ─────────────
        beta                 = _safe(_raw(stats_m, "beta"), 3)
        # trailingPE is in summaryDetail, NOT defaultKeyStatistics (reading it
        # from stats_m returned None for every ticker). trailingPegRatio no
        # longer exists in any module -- pegRatio (below, shown as "PEG Ratio")
        # is the only PEG Yahoo provides -- so the redundant "Trailing PEG" was
        # removed.
        trailing_pe          = _safe(_raw(qs.get("summaryDetail", {}), "trailingPE"), 2)
        trailing_eps         = _safe(_raw(stats_m, "trailingEps"), 4)
        forward_eps_v        = _safe(_raw(stats_m, "forwardEps"), 4)
        peg_ratio            = _safe(_raw(stats_m, "pegRatio"), 3)
        enterprise_value     = _safe(_raw(stats_m, "enterpriseValue"), 0)
        ev_to_ebitda         = _safe(_raw(stats_m, "enterpriseToEbitda"), 3)
        ev_to_revenue        = _safe(_raw(stats_m, "enterpriseToRevenue"), 3)
        book_value_per_share = _safe(_raw(stats_m, "bookValue"), 3)
        held_pct_insiders    = _safe(_raw(stats_m, "heldPercentInsiders"), 6)
        held_pct_institutions= _safe(_raw(stats_m, "heldPercentInstitutions"), 6)

        summary_det_m        = qs.get("summaryDetail", {})
        dividend_yield       = _safe(_raw(summary_det_m, "dividendYield"), 6)
        dividend_rate        = _safe(_raw(summary_det_m, "dividendRate"), 4)
        payout_ratio         = _safe(_raw(summary_det_m, "payoutRatio"), 6)

        revenue_per_share    = _safe(_raw(fin_m, "revenuePerShare"), 4)
        total_cash_per_share = _safe(_raw(fin_m, "totalCashPerShare"), 4)
        total_cash           = _safe(_raw(fin_m, "totalCash"), 0)
        total_debt_spot      = _safe(_raw(fin_m, "totalDebt"), 0)
        fcf_spot             = _safe(_raw(fin_m, "freeCashflow"), 0)
        # Currency the company's financial statements are reported in --
        # e.g. "USD", "CNY", "EUR". Every quarterly/annual $ figure fetched
        # via the v8 timeseries API (revenue, EPS, net income, etc. below)
        # and the "spot" fields above (total_cash, total_debt_spot, fcf_spot,
        # revenue_per_share) is in THIS currency, not necessarily USD --
        # app.py converts using this at display time.
        financial_currency   = _raw(fin_m, "financialCurrency")

        # ── Finviz override: use newer earnings data when Yahoo's own
        # quarterly TIMESERIES is genuinely a quarter behind Finviz. ───────────
        # Freshness is judged by q_end_date (the timeseries' latest quarter-end,
        # set above from quarterlyBasicEPS) -- NOT mostRecentQuarter (mrq).
        # mrq can advance a quarter before the EPS timeseries AND earningsGrowth
        # do: e.g. ESTC had mrq=2026-07-31 but its EPS timeseries still ended
        # 2026-04-30 and financialData.earningsGrowth was absent, so an
        # mrq-based gate wrongly skipped the override and left Q EPS YoY on the
        # stale (anomalous 4.18) quarter. Finviz announces <=~90d after a
        # quarter-end, so a >100d gap between Finviz's date and the timeseries
        # quarter-end means Finviz is a real quarter ahead.
        #
        # Per-metric rule: Yahoo's own financialData.revenueGrowth/earningsGrowth
        # (already applied in the default path above) is ALWAYS kept when
        # present -- the Finviz recompute only fills a YoY that Yahoo did not
        # provide (raw_q_* is None). This keeps MNDY/KARO on Yahoo's growth
        # fields while fixing ESTC-style tickers whose EPS growth Yahoo lacks.
        # A metric is thus either fully Yahoo or fully Finviz -- never a mix --
        # so the q_*_source "Finviz" prefix (which tells app.py the value is
        # already USD, skip FX) stays consistent with the stored figure.
        fviz = storage.get_latest_earnings(ticker)
        if fviz and fviz.get("earnings_date"):
            fviz_date = fviz["earnings_date"]
            _ts_qend  = date.fromisoformat(q_end_date) if q_end_date else None
            _finviz_ahead = (
                _ts_qend is None
                or date.fromisoformat(fviz_date) > _ts_qend + timedelta(days=100)
            )
            if _finviz_ahead:
                _eps_overridden = fviz.get("eps_gaap_act") is not None
                _rev_overridden = fviz.get("rev_act_m") is not None
                target_prior = date.fromisoformat(fviz_date) - timedelta(days=365)

                def _closest_ts_value(ts_list, target_date):
                    best, best_delta = None, float("inf")
                    for e in (ts_list or []):
                        d_str = e.get("asOfDate", "")
                        if not d_str:
                            continue
                        try:
                            d = date.fromisoformat(d_str)
                            delta = abs((d - target_date).days)
                            if delta < best_delta:
                                best_delta = delta
                                best = e.get("reportedValue", {}).get("raw")
                        except Exception:
                            pass
                    return _safe(best)

                # Currency guard: Finviz figures are USD; the Yahoo timeseries
                # denominator is in the company's reporting currency. For a
                # non-USD reporter, comparing them raw produces nonsense YoY
                # (observed: TSM ~-95% "decline" = $39B USD vs NT$889B TWD).
                _is_foreign = bool(financial_currency) and financial_currency != "USD"
                _fx_rate = storage.get_fx_rates().get(financial_currency) if _is_foreign else None
                _did_override = False

                # Revenue: only when Yahoo gave no revenueGrowth of its own.
                if raw_q_rev is None and _rev_overridden:
                    q_revenue = _safe(fviz["rev_act_m"]) * 1_000_000
                    prior_rev = _closest_ts_value(q_rev_ts, target_prior)
                    if _is_foreign and prior_rev is not None:
                        # Numerator is Finviz USD; convert the local-currency
                        # prior-year denominator to USD too (revenue is
                        # company-wide, so FX alone reconciles it).
                        prior_rev = prior_rev * _fx_rate if _fx_rate is not None else None
                    if q_revenue and prior_rev and prior_rev != 0:
                        q_rev_yoy    = round((q_revenue - prior_rev) / abs(prior_rev) * 100, 2)
                        q_rev_source = f"Finviz Revenue Act $M ({fviz_date}) + computed vs Yahoo prior-year timeseries"
                    else:
                        q_rev_yoy    = None
                        q_rev_source = f"Finviz Revenue Act $M ({fviz_date}) — YoY unavailable"
                    _did_override = True

                # EPS: only when Yahoo gave no earningsGrowth of its own.
                if raw_q_eps is None and _eps_overridden:
                    q_eps = _safe(fviz["eps_gaap_act"])
                    prior_eps = _closest_ts_value(q_eps_ts, target_prior)
                    if _is_foreign:
                        # EPS is per-share: Finviz reports USD per ADR/listed
                        # share, Yahoo timeseries reports local currency per
                        # ORDINARY share. Without the ADR conversion ratio these
                        # cannot be reconciled by FX alone -- mark unavailable
                        # rather than compute a structurally wrong number.
                        prior_eps = None
                    if q_eps is not None and prior_eps and prior_eps != 0:
                        q_eps_yoy    = round((q_eps - prior_eps) / abs(prior_eps) * 100, 2)
                        q_eps_source = f"Finviz EPS GAAP Act ({fviz_date}) + computed vs Yahoo prior-year timeseries"
                    else:
                        q_eps_yoy    = None
                        q_eps_source = f"Finviz EPS GAAP Act ({fviz_date}) — YoY unavailable"
                    _did_override = True
                elif eps_derived and _eps_overridden and not _is_foreign:
                    # Derived EPS (NetIncomeCommon series) lags the report by
                    # weeks -- NVDA reported 2026-11-19 and its NI series still
                    # ended 2026-07-31 on 12-05, whereas BasicEPS used to update
                    # within a day. Take the newer quarter's EPS LEVEL from
                    # Finviz; YoY stays on Yahoo's earningsGrowth (rule above).
                    q_eps      = _safe(fviz["eps_gaap_act"])
                    q_end_date = None

                if _did_override:
                    # Persist recomputed YoY, and clear Yahoo's now-stale
                    # (prior-quarter) q_end_date.
                    storage.save_earnings(ticker, {
                        "earnings_date": fviz_date,
                        "q_rev_yoy":     q_rev_yoy,
                        "q_eps_yoy":     q_eps_yoy,
                    })
                    q_end_date = None

        # Build flat info dict (backward-compatible with app.py raw_info_json)
        flat_info = {
            "sector":               sector,
            "industry":             industry,
            "longName":             price_m.get("longName") or None,
            "longBusinessSummary":  profile.get("longBusinessSummary") or None,
            "earningsDate":         earnings_date_epochs,
            "epsDerived":           eps_derived,   # True = NI-common / shares fallback
            "tsFallbacks":          ts_fallbacks,  # series filled by _apply_ts_fallbacks
            "marketCap":            market_cap,
            "forwardPE":            forward_pe,
            "priceToBook":          pb_ratio,
            "revenueGrowth":        raw_q_rev,
            "earningsGrowth":       raw_q_eps,
        }
        raw_info_json = _serialize(flat_info)

        # Persist to DuckDB
        storage.save_fundamental(ticker, today_str, {
            "market_cap":     market_cap,
            "forward_pe":     forward_pe,
            "pb_ratio":       pb_ratio,
            "q_revenue":      q_revenue,
            "q_eps":          q_eps,
            "a_revenue":      a_revenue,
            "a_eps":          a_eps,
            "q_rev_yoy":      q_rev_yoy,
            "q_eps_yoy":      q_eps_yoy,
            "a_rev_yoy":      a_rev_yoy,
            "a_eps_yoy":      a_eps_yoy,
            "q_end_date":     q_end_date,
            "a_end_date":     a_end_date,
            "q_rev_source":   q_rev_source,
            "q_eps_source":   q_eps_source,
            "raw_info_json":  raw_info_json,
            # Short interest
            "shares_short":     shares_short,
            "shares_short_pm":  shares_short_pm,
            "float_shares":     float_shares,
            "shares_out":       shares_out,
            "implied_shares":   implied_shares,
            "short_pct_float":  short_pct_float,
            "short_pct_out":    short_pct_out,
            "short_ratio":      short_ratio,
            "date_short_int":   date_short_int,
            "avg_volume":       avg_volume,
            # Insider activity
            "ins_buy_count":    ins_buy_count,
            "ins_buy_shares":   ins_buy_shares,
            "ins_sell_count":   ins_sell_count,
            "ins_sell_shares":  ins_sell_shares,
            "ins_net_shares":   ins_net_shares,
            "ins_buy_pct":      ins_buy_pct,
            "ins_sell_pct":     ins_sell_pct,
            "ins_net_pct":      ins_net_pct,
            # Margins & ratios
            "gross_margin":     gross_margin,
            "ebitda_margin":    ebitda_margin,
            "op_margin":        op_margin,
            "net_margin":       net_margin,
            "current_ratio":    current_ratio,
            "quick_ratio":      quick_ratio,
            "debt_to_equity":   debt_to_equity,
            "roe":              roe,
            "roa":              roa,
            # Analyst targets
            "target_median":    target_median,
            "target_high":      target_high,
            "target_low":       target_low,
            "target_mean":      target_mean,
            "current_price_fd": current_price_fd,
            "rec_mean":         rec_mean,
            "rec_key":          rec_key,
            "analyst_count":    analyst_count,
            # Extended valuation (Call 1)
            "beta":                  beta,
            "trailing_pe":           trailing_pe,
            "trailing_eps":          trailing_eps,
            "forward_eps":           forward_eps_v,
            "peg_ratio":             peg_ratio,
            "dividend_yield":        dividend_yield,
            "dividend_rate":         dividend_rate,
            "payout_ratio":          payout_ratio,
            "enterprise_value":      enterprise_value,
            "ev_to_ebitda":          ev_to_ebitda,
            "ev_to_revenue":         ev_to_revenue,
            "revenue_per_share":     revenue_per_share,
            "total_cash_per_share":  total_cash_per_share,
            "book_value_per_share":  book_value_per_share,
            "held_pct_insiders":     held_pct_insiders,
            "held_pct_institutions": held_pct_institutions,
            "total_cash":            total_cash,
            "total_debt_spot":       total_debt_spot,
            "fcf_spot":              fcf_spot,
            "financial_currency":    financial_currency,
            # Income statement Q+A
            "q_gross_profit":        q_gross_profit,
            "a_gross_profit":        a_gross_profit,
            "q_gross_profit_yoy":    q_gross_profit_yoy,
            "a_gross_profit_yoy":    a_gross_profit_yoy,
            "q_op_income":           q_op_income,
            "a_op_income":           a_op_income,
            "q_op_income_yoy":       q_op_income_yoy,
            "a_op_income_yoy":       a_op_income_yoy,
            "q_net_income":          q_net_income,
            "a_net_income":          a_net_income,
            "q_net_income_yoy":      q_net_income_yoy,
            "a_net_income_yoy":      a_net_income_yoy,
            "q_ebitda":              q_ebitda,
            "a_ebitda":              a_ebitda,
            "q_ebitda_yoy":          q_ebitda_yoy,
            "a_ebitda_yoy":          a_ebitda_yoy,
            "q_rd":                  q_rd,
            "a_rd":                  a_rd,
            "q_rd_yoy":              q_rd_yoy,
            "a_rd_yoy":              a_rd_yoy,
            # Cash flow Q+A
            "q_ocf":                 q_ocf,
            "a_ocf":                 a_ocf,
            "q_ocf_yoy":             q_ocf_yoy,
            "a_ocf_yoy":             a_ocf_yoy,
            "q_fcf":                 q_fcf,
            "a_fcf":                 a_fcf,
            "q_fcf_yoy":             q_fcf_yoy,
            "a_fcf_yoy":             a_fcf_yoy,
            "q_capex":               q_capex,
            "a_capex":               a_capex,
            "q_capex_yoy":           q_capex_yoy,
            "a_capex_yoy":           a_capex_yoy,
            # Balance sheet Q+A
            "q_total_debt":          q_total_debt,
            "a_total_debt":          a_total_debt,
            "q_total_debt_yoy":      q_total_debt_yoy,
            "a_total_debt_yoy":      a_total_debt_yoy,
            "q_net_debt":            q_net_debt,
            "a_net_debt":            a_net_debt,
            "q_net_debt_yoy":        q_net_debt_yoy,
            "a_net_debt_yoy":        a_net_debt_yoy,
            "q_cash":                q_cash,
            "a_cash":                a_cash,
            "q_cash_yoy":            q_cash_yoy,
            "a_cash_yoy":            a_cash_yoy,
            "q_working_cap":         q_working_cap,
            "a_working_cap":         a_working_cap,
            "q_working_cap_yoy":     q_working_cap_yoy,
            "a_working_cap_yoy":     a_working_cap_yoy,
            "q_total_assets":        q_total_assets,
            "a_total_assets":        a_total_assets,
            "q_total_assets_yoy":    q_total_assets_yoy,
            "a_total_assets_yoy":    a_total_assets_yoy,
        })

        return {
            "ticker":        sym,
            "q_revenue":     q_revenue,
            "q_eps":         q_eps,
            "a_revenue":     a_revenue,
            "a_eps":         a_eps,
            "q_rev_yoy":     q_rev_yoy,
            "q_eps_yoy":     q_eps_yoy,
            "a_rev_yoy":     a_rev_yoy,
            "a_eps_yoy":     a_eps_yoy,
            "q_rev_source":  q_rev_source,
            "q_eps_source":  q_eps_source,
            "a_rev_source":  "Computed from annualTotalRevenue timeseries",
            "a_eps_source":  ("Derived: annualNetIncomeCommonStockholders / annualOrdinarySharesNumber"
                              if eps_derived else "Computed from annualBasicEPS timeseries"),
            "eps_derived":   eps_derived,
            "q_end_date":    q_end_date,
            "a_end_date":    a_end_date,
            "forward_pe":    forward_pe,
            "pb_ratio":      pb_ratio,
            "market_cap":    market_cap,
            "raw_info":      flat_info,
            # Extended valuation
            "beta":                  beta,
            "trailing_pe":           trailing_pe,
            "trailing_eps":          trailing_eps,
            "forward_eps":           forward_eps_v,
            "peg_ratio":             peg_ratio,
            "dividend_yield":        dividend_yield,
            "dividend_rate":         dividend_rate,
            "payout_ratio":          payout_ratio,
            "enterprise_value":      enterprise_value,
            "ev_to_ebitda":          ev_to_ebitda,
            "ev_to_revenue":         ev_to_revenue,
            "revenue_per_share":     revenue_per_share,
            "total_cash_per_share":  total_cash_per_share,
            "book_value_per_share":  book_value_per_share,
            "held_pct_insiders":     held_pct_insiders,
            "held_pct_institutions": held_pct_institutions,
            "total_cash":            total_cash,
            "total_debt_spot":       total_debt_spot,
            "fcf_spot":              fcf_spot,
            "financial_currency":    financial_currency,
            # Income statement
            "q_gross_profit":        q_gross_profit,
            "a_gross_profit":        a_gross_profit,
            "q_gross_profit_yoy":    q_gross_profit_yoy,
            "a_gross_profit_yoy":    a_gross_profit_yoy,
            "q_op_income":           q_op_income,
            "a_op_income":           a_op_income,
            "q_op_income_yoy":       q_op_income_yoy,
            "a_op_income_yoy":       a_op_income_yoy,
            "q_net_income":          q_net_income,
            "a_net_income":          a_net_income,
            "q_net_income_yoy":      q_net_income_yoy,
            "a_net_income_yoy":      a_net_income_yoy,
            "q_ebitda":              q_ebitda,
            "a_ebitda":              a_ebitda,
            "q_ebitda_yoy":          q_ebitda_yoy,
            "a_ebitda_yoy":          a_ebitda_yoy,
            "q_rd":                  q_rd,
            "a_rd":                  a_rd,
            "q_rd_yoy":              q_rd_yoy,
            "a_rd_yoy":              a_rd_yoy,
            # Cash flow
            "q_ocf":                 q_ocf,
            "a_ocf":                 a_ocf,
            "q_ocf_yoy":             q_ocf_yoy,
            "a_ocf_yoy":             a_ocf_yoy,
            "q_fcf":                 q_fcf,
            "a_fcf":                 a_fcf,
            "q_fcf_yoy":             q_fcf_yoy,
            "a_fcf_yoy":             a_fcf_yoy,
            "q_capex":               q_capex,
            "a_capex":               a_capex,
            "q_capex_yoy":           q_capex_yoy,
            "a_capex_yoy":           a_capex_yoy,
            # Balance sheet
            "q_total_debt":          q_total_debt,
            "a_total_debt":          a_total_debt,
            "q_total_debt_yoy":      q_total_debt_yoy,
            "a_total_debt_yoy":      a_total_debt_yoy,
            "q_net_debt":            q_net_debt,
            "a_net_debt":            a_net_debt,
            "q_net_debt_yoy":        q_net_debt_yoy,
            "a_net_debt_yoy":        a_net_debt_yoy,
            "q_cash":                q_cash,
            "a_cash":                a_cash,
            "q_cash_yoy":            q_cash_yoy,
            "a_cash_yoy":            a_cash_yoy,
            "q_working_cap":         q_working_cap,
            "a_working_cap":         a_working_cap,
            "q_working_cap_yoy":     q_working_cap_yoy,
            "a_working_cap_yoy":     a_working_cap_yoy,
            "q_total_assets":        q_total_assets,
            "a_total_assets":        a_total_assets,
            "q_total_assets_yoy":    q_total_assets_yoy,
            "a_total_assets_yoy":    a_total_assets_yoy,
        }

    except Exception as e:
        err = str(e)
        if "401" in err or "Unauthorized" in err or "Invalid Crumb" in err:
            return {"error": f"Auth block for {ticker}: {e}", "rate_limited": True}
        return {"error": f"Fundamental fetch failed for {ticker}: {e}"}
