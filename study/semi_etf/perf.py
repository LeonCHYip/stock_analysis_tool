"""Performance: CAGR / vol / Sharpe / drawdown / recovery across the universe.

Outputs
  out/perf.csv          one row per (window, ticker)
  out/dd_episodes.csv   >=20% drawdowns for the long-history series
  out/years.csv         calendar-year returns
  out/rolling3y.csv     distribution of rolling 3-year CAGRs
  out/equity.csv        weekly equity curves (log-friendly) for the report
"""
import numpy as np
import pandas as pd

from common import OUT, dd_episodes, load, perf

rets, close = load()
END = rets.index[-1]

GROUP = {
    "Index": ["SOX", "SEMI"],
    "Core": ["SMH", "SOXX", "SOXQ", "XSD", "PSI", "FTXL"],
    "Leveraged": ["SOXL", "SOXS", "USD", "SSG", "SYN3X", "SYN2X", "SYN-3X"],
    "Memory": ["DRAM", "HBMX", "RAM", "RAMZ", "MEM"],
    "Country": ["EWY", "EWT", "EWJ"],
    "Equipment": ["EQUIP", "ASML", "LRCX", "AMAT", "KLAC", "TER", "TEL", "ADVANTEST"],
    "Controls": ["NVDA", "AMD", "AVGO", "TSM", "MU", "HYNIX", "SAMSUNG", "INTC", "TXN", "ADI", "QCOM", "MRVL"],
    "Benchmark": ["SPY", "QQQ", "SPX"],
}
ALL = [t for g in GROUP.values() for t in g]
GROUP_OF = {t: g for g, ts in GROUP.items() for t in ts}

WINDOWS = {
    "Full history": None,
    "Since 2007-02 (USD/SSG, incl. 2008)": "2007-02-02",
    "Since 2010-03 (SOXL era)": "2010-03-12",
    "Since 2016-09 (FTXL era)": "2016-09-22",
    "Last 5y": END - pd.DateOffset(years=5),
    "Last 3y": END - pd.DateOffset(years=3),
    "Last 1y": END - pd.DateOffset(years=1),
}

rows = []
for wname, start in WINDOWS.items():
    for t in ALL:
        r = rets[t] if start is None else rets[t].loc[start:]
        first = rets[t].first_valid_index()
        # in a fixed window, only include tickers that existed for the whole of it
        if start is not None and (first is None or first > pd.Timestamp(start) + pd.Timedelta(days=7)):
            continue
        p = perf(r)
        if p:
            rows.append(dict(window=wname, ticker=t, group=GROUP_OF[t], **p))
pf = pd.DataFrame(rows)
pf.to_csv(OUT / "perf.csv", index=False)
show = ["ticker", "start", "years", "cagr", "vol", "sharpe", "maxdd", "recover_days", "calmar", "current_dd"]
for w in ["Full history", "Since 2010-03 (SOXL era)"]:
    print(f"\n== {w}")
    print(pf[pf.window == w][show].round(3).to_string(index=False))

# ---- drawdown episodes
LONG = ["SOX", "SEMI", "SMH", "SOXX", "XSD", "PSI", "SOXL", "USD", "SYN3X", "MEM", "EQUIP", "QQQ", "SPY"]
eps = []
for t in LONG:
    e = dd_episodes(rets[t], -0.20 if t not in ("SOXL", "USD", "SYN3X") else -0.40)
    e.insert(0, "ticker", t)
    eps.append(e)
eps = pd.concat(eps)
eps.to_csv(OUT / "dd_episodes.csv", index=False)
print("\n== ^SOX drawdowns >= 20%")
print(eps[eps.ticker == "SOX"].round(3).to_string(index=False))

# ---- calendar years
YR = ["SOX", "SMH", "SOXX", "XSD", "PSI", "FTXL", "SOXL", "SYN3X", "USD", "MEM", "EQUIP", "EWY", "EWT", "QQQ", "SPY"]
yr = {}
for t in YR:
    r = rets[t].dropna()
    g = (1 + r).groupby(r.index.year)
    y = g.prod() - 1
    y[g.size() < 120] = np.nan   # partial launch years are noise
    yr[t] = y
yr = pd.DataFrame(yr)
yr.loc[END.year] = (1 + rets[YR].loc[str(END.year)]).prod() - 1   # YTD kept
yr.index.name = "year"
yr.to_csv(OUT / "years.csv")

# ---- rolling 3y CAGR distribution
RR = ["SOX", "SMH", "SOXX", "XSD", "PSI", "SOXL", "SYN3X", "MEM", "EQUIP", "QQQ", "SPY"]
roll = []
for t in RR:
    eq = close[t].dropna()
    c3 = (eq / eq.shift(756)) ** (1 / 3) - 1
    c3 = c3.dropna()
    roll.append(dict(ticker=t, n=len(c3), p05=c3.quantile(.05), p25=c3.quantile(.25), median=c3.median(),
                     p75=c3.quantile(.75), p95=c3.quantile(.95), pct_negative=(c3 < 0).mean(),
                     pct_below_spy=None))
roll = pd.DataFrame(roll)
spy3 = (close["SPY"] / close["SPY"].shift(756)) ** (1 / 3) - 1
for i, t in enumerate(roll.ticker):
    c3 = ((close[t] / close[t].shift(756)) ** (1 / 3) - 1)
    both = pd.concat([c3, spy3], axis=1).dropna()
    roll.loc[i, "pct_below_spy"] = (both.iloc[:, 0] < both.iloc[:, 1]).mean()
roll.to_csv(OUT / "rolling3y.csv", index=False)
print("\n== rolling 3y CAGR")
print(roll.round(3).to_string(index=False))

# ---- weekly equity curves for charts
EQ = ["SOX", "SEMI", "SMH", "SOXX", "XSD", "PSI", "FTXL", "SOXL", "SYN3X", "USD", "MEM", "EQUIP", "EWY", "EWT",
      "QQQ", "SPY", "NVDA", "TSM", "MU", "HYNIX", "SAMSUNG", "ASML", "DRAM", "HBMX", "RAM", "RAMZ", "SOXS", "SSG"]
# last actual session of each week, keeping its real date (resample would label it Friday)
wk = close[EQ].groupby(close.index.to_period("W-FRI")).tail(1)
wk.to_csv(OUT / "equity.csv")
