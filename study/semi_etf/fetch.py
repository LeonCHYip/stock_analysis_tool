"""Fetch data for the semiconductor ETF study.

- Yahoo daily bars (auto-adjusted, full history) for the ETF universe, controls and benchmarks
- Yahoo FX (KRW=X, JPY=X) so Korean / Japanese listings can be expressed in USD
- FRED: risk-free rate, recession flag, VIX, rates and the semiconductor cycle series

Writes prices.csv (long format) and fred.csv. Read-only with respect to the app DB.
"""
from pathlib import Path
import io

import pandas as pd
import requests
import yfinance as yf

HERE = Path(__file__).parent

UNIVERSE = {
    "Index":       ["^SOX"],
    "Core":        ["SMH", "SOXX", "SOXQ", "XSD", "PSI", "FTXL"],
    "Leveraged":   ["SOXL", "SOXS", "USD", "SSG"],
    "Memory":      ["DRAM", "HBMX", "RAM", "RAMZ"],
    "Country":     ["EWY", "EWT", "EWJ"],
    "Equipment":   ["ASML", "LRCX", "AMAT", "KLAC", "TER", "8035.T", "6857.T"],
    "Controls":    ["NVDA", "AMD", "AVGO", "TSM", "MU", "000660.KS", "005930.KS",
                    "INTC", "TXN", "ADI", "QCOM", "MRVL"],
    "Benchmark":   ["SPY", "QQQ", "^SPX", "^VIX"],
    "FX":          ["KRW=X", "JPY=X"],
}
TICKERS = [t for g in UNIVERSE.values() for t in g]

FRED = ["DTB3", "USREC", "VIXCLS", "DGS10", "IPG3344S", "CAPUTLG3344S", "PCU33443344",
        "A34SNO", "A34STI", "A34SVS", "DEXKOUS", "DEXJPUS"]


def prices():
    raw = yf.download(TICKERS, period="max", auto_adjust=True, group_by="ticker",
                      progress=False, threads=True)
    rows = []
    for t in TICKERS:
        df = raw[t].dropna(subset=["Close"]).reset_index()
        df.columns = [c.lower() for c in df.columns]
        df["ticker"] = t
        rows.append(df[["ticker", "date", "open", "high", "low", "close", "volume"]])
    px = pd.concat(rows)
    px.to_csv(HERE / "prices.csv", index=False)
    print(px.groupby("ticker").date.agg(["min", "max", "count"]).to_string())


def fred():
    out = []
    for sid in FRED:
        r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}", timeout=60)
        r.raise_for_status()
        df = pd.read_csv(io.StringIO(r.text))
        df.columns = ["date", "value"]
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df["series"] = sid
        out.append(df.dropna())
    f = pd.concat(out)
    f.to_csv(HERE / "fred.csv", index=False)
    print(f.groupby("series").date.agg(["min", "max", "count"]).to_string())


if __name__ == "__main__":
    prices()
    fred()
