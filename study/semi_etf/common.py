"""Shared loaders for the semiconductor ETF study (read-only; no DB writes).

Every close is converted to USD and cleaned here, so the analyses never see:
  - SK Hynix before 2003: Yahoo's adjusted closes are negative there (an artefact of the
    2003 capital reduction), so the series starts 2003-01-02.
  - Holiday filler bars on the Korean / Japanese listings (volume 0, close repeated).
  - Asian bars dated after the last US session (they trade ~14h ahead).

Synthetic series are added as extra columns:
  MEM    equal-weight daily-rebalanced MU / SK Hynix / Samsung (USD)
  EQUIP  equal-weight ASML / LRCX / AMAT / KLAC
  SEMI   ^SOX price index until SOXX launched (2001-07-13), SOXX total return after.
         SOXL and SOXX both track the same ICE index since 2021, so this is the
         underlying for the leverage reconstructions.
  SYN3X / SYN2X / SYN-3X  daily-rebalanced leverage on SEMI, net of financing at the
         3M T-bill and a fixed annual cost (fee + swap spread), calibrated in leverage.py.
"""
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).parent
OUT = HERE / "out"
OUT.mkdir(exist_ok=True)

ASIA_FX = {"000660.KS": "DEXKOUS", "005930.KS": "DEXKOUS", "8035.T": "DEXJPUS", "6857.T": "DEXJPUS"}
FIRST_GOOD = {"000660.KS": "2003-01-02"}
NAME = {"^SOX": "SOX", "^SPX": "SPX", "^VIX": "VIX", "000660.KS": "HYNIX", "005930.KS": "SAMSUNG",
        "8035.T": "TEL", "6857.T": "ADVANTEST"}
MEM = ["MU", "HYNIX", "SAMSUNG"]
EQUIP = ["ASML", "LRCX", "AMAT", "KLAC"]

# Annual cost charged to synthetic leveraged series on top of T-bill financing on the
# borrowed (L-1) leg. Calibrated in leverage.py against actual SOXL 2010-2026.
LEV_COST = 0.025


def fred():
    f = pd.read_csv(HERE / "fred.csv", parse_dates=["date"])
    return f.pivot(index="date", columns="series", values="value")


def rf_daily(index):
    """Daily risk-free return on the given dates from the 3M T-bill (DTB3, % p.a.)."""
    r = fred()["DTB3"].reindex(index, method="ffill").fillna(0) / 100
    return r / 252


def _usd_closes():
    p = pd.read_csv(HERE / "prices.csv", parse_dates=["date"])
    p = p[p.ticker.isin(["KRW=X", "JPY=X"]) == False]
    asia = p.ticker.isin(ASIA_FX.keys())
    p = p[~(asia & (p.volume <= 0))]
    for t, d in FIRST_GOOD.items():
        p = p[~((p.ticker == t) & (p.date < d))]
    close = p.pivot(index="date", columns="ticker", values="close")
    fx = fred()[["DEXKOUS", "DEXJPUS"]].reindex(close.index.union(fred().index)).ffill().reindex(close.index)
    for t, s in ASIA_FX.items():
        close[t] = close[t] / fx[s]
    last_us = close["SPY"].last_valid_index()
    return close.loc[:last_us].rename(columns=NAME)


def _eq_basket(rets, cols):
    """Equal-weight, daily-rebalanced basket, starting once every member trades.

    After the start a member with no session that day (a local holiday) is skipped
    rather than counted as a zero return.
    """
    start = max(rets[c].first_valid_index() for c in cols)
    r = rets[cols].mean(axis=1, skipna=True)
    return r.where(r.index >= start)


def leverage(base_ret, L, cost=LEV_COST):
    rf = rf_daily(base_ret.index)
    return L * base_ret - (L - 1) * rf - cost / 252


def load():
    """Returns (rets, close): daily simple returns and USD closes on the US calendar.

    Asian names are forward-filled onto US dates for prices; their returns are computed
    on their own calendar first and then summed into the US date, so nothing is lost
    and nothing is double counted.
    """
    raw = _usd_closes()
    us = raw["SPY"].dropna().index
    us = us[us >= raw["SOX"].first_valid_index()]
    rets = {}
    for t in raw.columns:
        s = raw[t].dropna()
        r = s.pct_change(fill_method=None).dropna()
        if t in NAME.values() and t in ("HYNIX", "SAMSUNG", "TEL", "ADVANTEST"):
            # map each Asian session to the next US session on or after it, compound
            pos = us.searchsorted(r.index)
            ok = pos < len(us)
            g = pd.Series(np.log1p(r.values[ok]), index=us[pos[ok]])
            r = np.expm1(g.groupby(level=0).sum())
        rets[t] = r.reindex(us)
    rets = pd.DataFrame(rets)
    rets["MEM"] = _eq_basket(rets, MEM)
    rets["EQUIP"] = _eq_basket(rets, EQUIP)
    soxx_start = rets["SOXX"].first_valid_index()
    rets["SEMI"] = rets["SOX"].where(rets.index < soxx_start, rets["SOXX"])
    for L, name in [(3, "SYN3X"), (2, "SYN2X"), (-3, "SYN-3X")]:
        rets[name] = leverage(rets["SEMI"], L)
    close = (1 + rets.fillna(0)).cumprod().where(rets.notna().cumsum() > 0)
    return rets, close


# ---------------------------------------------------------------- metrics

def drawdown(eq):
    return eq / eq.cummax() - 1


def dd_episodes(r, min_depth=-0.20):
    """Peak -> trough -> recovery episodes deeper than min_depth for a return series."""
    r = r.dropna()
    eq = (1 + r).cumprod()
    dd = drawdown(eq)
    out, i, n = [], 0, len(dd)
    vals, idx = dd.values, dd.index
    while i < n:
        if vals[i] < 0:
            start = i - 1 if i > 0 else 0
            j = i
            while j < n and vals[j] < 0:
                j += 1
            seg = vals[i:j]
            t = i + int(seg.argmin())
            if seg.min() <= min_depth:
                out.append(dict(peak=idx[start], trough=idx[t], recovered=idx[j] if j < n else pd.NaT,
                                depth=float(seg.min()),
                                days_down=(idx[t] - idx[start]).days,
                                days_recover=((idx[j] - idx[t]).days if j < n else None),
                                days_total=((idx[j] if j < n else idx[-1]) - idx[start]).days))
            i = j
        else:
            i += 1
    return pd.DataFrame(out)


def perf(r, rf=None):
    """Summary stats for a daily simple-return series (NaN = not trading yet)."""
    r = r.dropna()
    if len(r) < 20:
        return None
    if rf is None:
        rf = rf_daily(r.index)
    rf = rf.reindex(r.index).fillna(0)
    yrs = (r.index[-1] - r.index[0]).days / 365.25
    eq = (1 + r).cumprod()
    tot = eq.iloc[-1] - 1
    cagr = eq.iloc[-1] ** (1 / yrs) - 1 if yrs > 0 and eq.iloc[-1] > 0 else -1.0
    vol = r.std() * np.sqrt(252)
    ex = r - rf
    sharpe = ex.mean() / r.std() * np.sqrt(252) if r.std() > 0 else np.nan
    down = r[r < 0].std() * np.sqrt(252)
    sortino = ex.mean() * 252 / down if down > 0 else np.nan
    dd = drawdown(eq)
    mdd = dd.min()
    trough = dd.idxmin()
    peak = eq.loc[:trough].idxmax()
    after = dd.loc[trough:]
    rec = after[after >= 0].index
    ulcer = np.sqrt((dd ** 2).mean())
    underwater = (dd < 0).astype(int)
    runs = underwater.groupby((underwater == 0).cumsum()).sum()
    yr = (1 + r).groupby(r.index.year).prod() - 1
    full_years = yr[[y for y in yr.index if (r.index.year == y).sum() > 200]]
    return dict(start=r.index[0], end=r.index[-1], years=yrs, total=tot, cagr=cagr, vol=vol,
                sharpe=sharpe, sortino=sortino, maxdd=mdd, dd_peak=peak, dd_trough=trough,
                dd_recovered=rec[0] if len(rec) else pd.NaT,
                recover_days=(rec[0] - trough).days if len(rec) else None,
                longest_underwater_days=int(runs.max()) if len(runs) else 0,
                calmar=cagr / -mdd if mdd < 0 else np.nan, ulcer=ulcer, current_dd=dd.iloc[-1],
                best_year=full_years.max() if len(full_years) else np.nan,
                worst_year=full_years.min() if len(full_years) else np.nan,
                pct_pos_years=(full_years > 0).mean() if len(full_years) else np.nan,
                skew=r.skew(), worst_day=r.min(), best_day=r.max())
