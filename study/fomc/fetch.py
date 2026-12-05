"""Download prices, macro series and earnings dates for one run into <run_dir>/data/.

- Yahoo daily bars (auto-adjusted) for the study tickers plus the comparison/backdrop set
- Yahoo 60-minute bars for the 2pm announcement window (Yahoo only serves about the last 730 days)
- FRED series: fed funds target, Treasury yields, CPI / core PCE, unemployment, HY spread
- Earnings dates with EPS surprise (yfinance; needs lxml, and ETFs have none)
"""
import io

import pandas as pd
import requests
import yfinance as yf

from common import CONTEXT, FRED, HOURLY_EXTRA, NAME

WARMUP_DAYS = 420   # a year of sessions before the first meeting for the 200/252-day features
FRED_WARMUP_YEARS = 2  # year-on-year inflation needs 13 monthly prints before the first meeting


def _frames(raw, tickers, ts_col):
    rows = []
    for t in tickers:
        if t not in raw.columns.get_level_values(0):
            print(f"  {t}: no data from Yahoo")
            continue
        df = raw[t].dropna(subset=["Close"]).reset_index()
        if df.empty:
            print(f"  {t}: no data from Yahoo")
            continue
        df.columns = [c.lower() for c in df.columns]
        df = df.rename(columns={df.columns[0]: ts_col})
        df["ticker"] = NAME.get(t, t)
        rows.append(df[["ticker", ts_col, "open", "high", "low", "close", "volume"]])
    return pd.concat(rows)


def daily(cfg):
    tickers = list(dict.fromkeys(cfg.tickers + CONTEXT))
    start = cfg.start - pd.Timedelta(days=WARMUP_DAYS)
    raw = yf.download(tickers, start=start, end=cfg.end + pd.Timedelta(days=1), auto_adjust=True,
                      group_by="ticker", progress=False, threads=True)
    px = _frames(raw, tickers, "date")
    px.to_csv(cfg.data / "prices_daily.csv", index=False)
    print(px.groupby("ticker").date.agg(["min", "max", "count"]))
    missing = [t for t in cfg.tickers if t not in set(px.ticker)]
    if missing:
        raise SystemExit(f"Yahoo returned no daily prices for {missing}; check the symbols")


def hourly(cfg):
    tickers = list(dict.fromkeys(cfg.tickers + HOURLY_EXTRA))
    raw = yf.download(tickers, period="730d", interval="60m", auto_adjust=True, group_by="ticker",
                      progress=False, threads=True)
    h = _frames(raw, tickers, "ts")
    h["ts"] = pd.to_datetime(h["ts"]).dt.tz_convert("America/New_York").dt.tz_localize(None)
    h = h[h.ts < cfg.end + pd.Timedelta(days=1)]
    h.to_csv(cfg.data / "prices_hourly.csv", index=False)
    print(h.groupby("ticker").ts.agg(["min", "max", "count"]))


def fred(cfg):
    first = str((cfg.start - pd.DateOffset(years=FRED_WARMUP_YEARS)).date())
    out = []
    for sid in FRED:
        r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}", timeout=60)
        r.raise_for_status()
        df = pd.read_csv(io.StringIO(r.text))
        df.columns = ["date", "value"]
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df["series"] = sid
        # the target range is kept in full so meetings.py can tell which way the last move went
        out.append(df if sid.startswith("DFEDTAR") else df[df.date >= first])
    f = pd.concat(out)
    f.to_csv(cfg.data / "fred.csv", index=False)
    print(f.dropna().groupby("series").date.agg(["min", "max", "count"]))


def earnings(cfg):
    rows = []
    for t in cfg.earnings:
        try:
            e = yf.Ticker(t).get_earnings_dates(limit=60)
            if e is None or e.empty:
                raise ValueError("no earnings dates (ETF?)")
            e = e.reset_index()
            e.columns = ["ts", "eps_est", "eps_act", "surprise_pct"] + list(e.columns[4:])
            e["ticker"] = t
            rows.append(e[["ticker", "ts", "eps_est", "eps_act", "surprise_pct"]])
        except Exception as exc:  # scraping endpoint is flaky and needs lxml
            print(f"  {t}: earnings fetch failed: {exc}")
    e = pd.concat(rows) if rows else pd.DataFrame(columns=["ticker", "ts", "eps_est", "eps_act", "surprise_pct"])
    e.to_csv(cfg.data / "earnings_dates.csv", index=False)
    if rows:
        print(e.groupby("ticker").ts.agg(["min", "max", "count"]))


def run(cfg):
    cfg.data.mkdir(parents=True, exist_ok=True)
    print("Fetching daily prices"); daily(cfg)
    print("Fetching hourly prices"); hourly(cfg)
    print("Fetching FRED"); fred(cfg)
    print("Fetching earnings dates"); earnings(cfg)
