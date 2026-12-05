"""Leverage: calibrate the synthetic 3x series, measure volatility decay, find break-evens.

Outputs
  out/lev_calibration.csv   cost sweep: synthetic vs actual SOXL CAGR / tracking
  out/lev_tracking.csv      actual vs synthetic by calendar year (SOXL, SOXS, USD, SSG)
  out/lev_decay.csv         rolling 1y: realised base variance vs 3x shortfall (log terms)
  out/lev_decay_fit.csv     regression of shortfall on variance (theory slope = -3)
  out/lev_breakeven.csv     base return SOXL needs just to match 1x, by vol level
"""
import numpy as np
import pandas as pd

from common import OUT, LEV_COST, leverage, load

rets, close = load()
base = rets["SEMI"]

# ---- 1. calibration: what annual cost makes 3x SEMI reproduce SOXL?
win = rets["SOXL"].dropna().index
rows = []
for c in np.arange(0.0, 0.0401, 0.0025):
    syn = leverage(base, 3, c).reindex(win)
    act = rets["SOXL"].reindex(win)
    yrs = (win[-1] - win[0]).days / 365.25
    rows.append(dict(cost=c, syn_cagr=(1 + syn).prod() ** (1 / yrs) - 1,
                     act_cagr=(1 + act).prod() ** (1 / yrs) - 1,
                     daily_corr=syn.corr(act),
                     te=(syn - act).std() * np.sqrt(252)))
cal = pd.DataFrame(rows)
cal["gap"] = cal.syn_cagr - cal.act_cagr
cal.to_csv(OUT / "lev_calibration.csv", index=False)
best = cal.loc[cal.gap.abs().idxmin()]
print(f"calibrated cost {best.cost:.4f} (LEV_COST in use {LEV_COST}); "
      f"syn {best.syn_cagr:.3%} vs SOXL {best.act_cagr:.3%}, daily corr {best.daily_corr:.4f}, TE {best.te:.2%}")

# ---- 2. tracking by year, actual vs synthetic
pairs = [("SOXL", "SYN3X"), ("SOXS", "SYN-3X"), ("USD", "SYN2X"), ("SSG", None)]
rets["SYN-2X"] = leverage(base, -2)
pairs[-1] = ("SSG", "SYN-2X")
trk = []
for a, s in pairs:
    d = rets[[a, s, "SEMI"]].dropna()
    for y, g in d.groupby(d.index.year):
        trk.append(dict(fund=a, synth=s, year=y, days=len(g),
                        actual=(1 + g[a]).prod() - 1, synthetic=(1 + g[s]).prod() - 1,
                        base=(1 + g["SEMI"]).prod() - 1,
                        base_vol=g["SEMI"].std() * np.sqrt(252)))
trk = pd.DataFrame(trk)
trk.to_csv(OUT / "lev_tracking.csv", index=False)
print(trk[trk.fund == "SOXL"].round(3).to_string(index=False))

# ---- 3. decay: rolling 252d shortfall vs variance.
# Daily-rebalanced L-x: log growth ~= L*log(base) - (L^2-L)/2 * sigma^2 * T - costs.
# For L=3 that is -3*sigma^2 per year, so plot shortfall against sigma^2.
def decay(fund, L, label):
    d = rets[[fund, "SEMI"]].dropna()
    lf, lb = np.log1p(d[fund]), np.log1p(d["SEMI"])
    w = 252
    short = lf.rolling(w).sum() - L * lb.rolling(w).sum()
    var = d["SEMI"].rolling(w).var() * 252
    bret = np.expm1(lb.rolling(w).sum())
    fret = np.expm1(lf.rolling(w).sum())
    out = pd.DataFrame(dict(series=label, var=var, vol=np.sqrt(var), shortfall=short,
                            base_1y=bret, lev_1y=fret)).dropna()
    return out

dec = pd.concat([decay("SOXL", 3, "SOXL actual"), decay("SYN3X", 3, "3x synthetic (1994+)")])
dec.index.name = "date"
dec.to_csv(OUT / "lev_decay.csv")
fits = []
for lab, g in dec.groupby("series"):
    g = g.iloc[::21]  # monthly sampling to cut overlap
    slope, icpt = np.polyfit(g["var"], g["shortfall"], 1)
    fits.append(dict(series=lab, slope=slope, intercept=icpt, theory_slope=-3, n_monthly=len(g),
                     r2=np.corrcoef(g["var"], g["shortfall"])[0, 1] ** 2))
fits = pd.DataFrame(fits)
fits.to_csv(OUT / "lev_decay_fit.csv", index=False)
print(fits.round(3).to_string(index=False))

# ---- 4. break-even: what 1y base log return makes 3x merely equal 1x?
# 3g - 3s^2 - k = g  ->  g* = (3 s^2 + k) / 2, with k = financing (2*rf) + cost.
rf = 0.04  # flat assumption for the table; DTB3 averaged ~4% over 2023-2026
rows = []
for vol in [0.20, 0.25, 0.30, 0.35, 0.40, 0.50, 0.60, 0.80]:
    k = 2 * rf + LEV_COST
    g_eq = (3 * vol ** 2 + k) / 2   # 3x == 1x:   3g - 3s^2 - k = g
    g_zero = vol ** 2 + k / 3       # 3x == 0%:   3g - 3s^2 - k = 0
    rows.append(dict(base_vol=vol, decay_per_year=3 * vol ** 2,
                     base_ret_for_3x_eq_1x=np.expm1(g_eq), base_ret_for_3x_breakeven=np.expm1(g_zero)))
be = pd.DataFrame(rows)
be.to_csv(OUT / "lev_breakeven.csv", index=False)
print(be.round(3).to_string(index=False))

# empirical check: share of rolling 1y windows where SOXL beat 1x SEMI, by vol bucket
s = dec[dec.series == "SOXL actual"].copy()
s["bucket"] = pd.cut(s.vol, [0, .25, .30, .35, .40, .50, 2])
s["beats"] = s.lev_1y > s.base_1y
emp = s.groupby("bucket", observed=True).agg(n_days=("vol", "size"), soxl_beats_1x=("beats", "mean"),
                                             median_soxl=("lev_1y", "median"), median_base=("base_1y", "median"))
emp.to_csv(OUT / "lev_by_vol.csv")
print(emp.round(3).to_string())
