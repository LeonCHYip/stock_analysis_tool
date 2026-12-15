"""Fetch data for the MU post-earnings horizon study (1d/5d/30d/90d/1y).

Run on a machine with Yahoo + SEC access:
    uv run --no-project --with yfinance,pandas,requests,lxml python fetch.py --out DIR

Writes:
  prices.csv          daily OHLCV (split/dividend adjusted) for MU and context ETFs, 1999 ->
  earnings_yf.csv     yfinance earnings dates (timestamp, EPS est/actual/surprise)
  earnings_sec.csv    SEC 8-K filings with Item 2.02 (results of operations) for Micron,
                      with acceptance timestamps, used to fill/verify pre-2011 dates
"""
import argparse
from pathlib import Path

import pandas as pd
import requests
import yfinance as yf

TICKERS = ["MU", "SOXX", "SOXL", "SMH", "QQQ", "SPY", "^VIX"]
MU_CIK = "0000723125"
UA = {"User-Agent": "stock-analysis-research script research@example.com"}


def prices(out: Path):
    df = yf.download(TICKERS, start="1999-01-01", auto_adjust=True, group_by="ticker", progress=False)
    rows = []
    for t in TICKERS:
        s = df[t].dropna(subset=["Close"]).reset_index()
        s.columns = [c.lower() for c in s.columns]
        s["ticker"] = t.replace("^", "")
        rows.append(s[["ticker", "date", "open", "high", "low", "close", "volume"]])
    p = pd.concat(rows)
    p.to_csv(out / "prices.csv", index=False, float_format="%.4f")
    print(p.groupby("ticker").date.agg(["min", "max", "count"]))


def earnings_yf(out: Path):
    e = yf.Ticker("MU").get_earnings_dates(limit=120).reset_index()
    e.columns = ["ts", "eps_est", "eps_act", "surprise_pct"] + list(e.columns[4:])
    e[["ts", "eps_est", "eps_act", "surprise_pct"]].to_csv(out / "earnings_yf.csv", index=False)
    print("yf earnings:", len(e), e.ts.min(), e.ts.max())


def earnings_sec(out: Path):
    base = f"https://data.sec.gov/submissions/CIK{MU_CIK}.json"
    j = requests.get(base, headers=UA, timeout=30).json()
    blocks = [j["filings"]["recent"]]
    for f in j["filings"].get("files", []):
        blocks.append(requests.get(f"https://data.sec.gov/submissions/{f['name']}", headers=UA, timeout=30).json())
    rows = []
    for b in blocks:
        n = len(b["form"])
        for i in range(n):
            if b["form"][i] in ("8-K", "8-K/A") and "2.02" in (b.get("items", [""] * n)[i] or ""):
                rows.append({"filing_date": b["filingDate"][i], "accepted": b["acceptanceDateTime"][i],
                             "form": b["form"][i], "items": b["items"][i]})
    s = pd.DataFrame(rows).sort_values("filing_date")
    s.to_csv(out / "earnings_sec.csv", index=False)
    print("sec 2.02 filings:", len(s), s.filing_date.min(), s.filing_date.max())


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=".")
    a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    for fn in (prices, earnings_yf, earnings_sec):
        try:
            fn(out)
        except Exception as exc:
            print(fn.__name__, "FAILED:", repr(exc))
