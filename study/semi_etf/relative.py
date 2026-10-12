"""Relative performance between pairs over their common history.

Correlation, beta and capture use WEEKLY (W-FRI) returns: the Korean and Japanese
legs close ~14h before the US, so daily co-movement understates their link.

Outputs
  out/rel_pairs.csv     summary per pair
  out/rel_rolling.csv   weekly rolling 52w relative return per pair (A vs B), for charts
  out/rel_years.csv     calendar-year excess return A - B
  out/rel_regime.csv    pair excess return split by SEMI bull / bear (200d MA) on the base B
"""
import numpy as np
import pandas as pd

from common import OUT, load

rets, close = load()

PAIRS = [
    ("SMH", "SOXX", "Concentration: cap-weighted megacap vs capped index"),
    ("XSD", "SMH", "Breadth: equal-weight vs megacap"),
    ("PSI", "SMH", "Factor/momentum-weighted vs megacap"),
    ("FTXL", "SMH", "Nasdaq smart-beta vs megacap"),
    ("SOXQ", "SOXX", "Same-index check (PHLX vs ICE)"),
    ("MEM", "SMH", "Memory (MU/Hynix/Samsung) vs broad semis"),
    ("DRAM", "SMH", "Memory ETF vs broad semis (2026 only)"),
    ("DRAM", "MEM", "Memory ETF vs synthetic memory basket"),
    ("EQUIP", "SMH", "Equipment vs broad semis"),
    ("EWY", "SMH", "Korea vs broad semis"),
    ("EWT", "SMH", "Taiwan vs broad semis"),
    ("SMH", "QQQ", "Semis vs Nasdaq-100"),
    ("SMH", "SPY", "Semis vs S&P 500"),
    ("SOXL", "SMH", "3x vs 1x"),
    ("USD", "SMH", "2x vs 1x"),
]


def cagr(r):
    r = r.dropna()
    yrs = (r.index[-1] - r.index[0]).days / 365.25
    v = (1 + r).prod()
    return v ** (1 / yrs) - 1 if v > 0 else -1.0


semi_eq = close["SEMI"]
# state known at the PRIOR close, so a day's own return never decides its regime
bull = (semi_eq > semi_eq.rolling(200).mean()).where(semi_eq.rolling(200).count() == 200).shift(1)
bull = bull.reindex(rets.index)

summ, roll, years, regime = [], [], [], []
for a, b, label in PAIRS:
    d = rets[[a, b]].dropna()
    if len(d) < 40:
        continue
    pair = f"{a} vs {b}"
    yrs = (d.index[-1] - d.index[0]).days / 365.25
    ra, rb = cagr(d[a]), cagr(d[b])
    w = (1 + d).resample("W-FRI").prod() - 1
    w = w[(d.resample("W-FRI").size() > 0)]
    cov = np.cov(w[a], w[b])
    beta = cov[0, 1] / cov[1, 1]
    m = (1 + d).resample("ME").prod() - 1
    up, dn = m[b] > 0, m[b] < 0
    upcap = (1 + m.loc[up, a]).prod() ** (1 / up.sum()) - 1
    upcap /= (1 + m.loc[up, b]).prod() ** (1 / up.sum()) - 1
    dncap = (1 + m.loc[dn, a]).prod() ** (1 / dn.sum()) - 1
    dncap /= (1 + m.loc[dn, b]).prod() ** (1 / dn.sum()) - 1
    ratio = (1 + d[a]).cumprod() / (1 + d[b]).cumprod()
    rdd = (ratio / ratio.cummax() - 1)
    la, lb = np.log1p(d[a]), np.log1p(d[b])
    r1 = np.expm1(la.rolling(252).sum()) - np.expm1(lb.rolling(252).sum())
    r1 = r1.dropna()
    summ.append(dict(pair=pair, a=a, b=b, label=label, start=d.index[0], years=yrs,
                     cagr_a=ra, cagr_b=rb, cagr_gap=ra - rb, ratio_change=ratio.iloc[-1] - 1,
                     weekly_corr=w[a].corr(w[b]), beta_weekly=beta,
                     tracking_error=(w[a] - w[b]).std() * np.sqrt(52),
                     up_capture=upcap, down_capture=dncap,
                     pct_1y_windows_a_wins=(r1 > 0).mean() if len(r1) else np.nan,
                     ratio_maxdd=rdd.min(), ratio_vs_high=rdd.iloc[-1],
                     rel_1y_now=r1.iloc[-1] if len(r1) else np.nan))
    if len(r1):
        rw = r1.resample("W-FRI").last().dropna()
        roll.append(pd.DataFrame(dict(pair=pair, date=rw.index, rel_1y=rw.values)))
    yy = (1 + d).groupby(d.index.year).prod() - 1
    n = d.groupby(d.index.year).size()
    for y in yy.index:
        if n[y] >= 120 or y == d.index[-1].year:
            years.append(dict(pair=pair, year=y, a=yy.loc[y, a], b=yy.loc[y, b], excess=yy.loc[y, a] - yy.loc[y, b]))
    bb = bull.reindex(d.index)
    for state, mask in [("SEMI above 200d", bb == True), ("SEMI below 200d", bb == False)]:
        g = d[mask.fillna(False)]
        if len(g) > 20:
            regime.append(dict(pair=pair, regime=state, days=len(g),
                               ann_a=(1 + g[a]).prod() ** (252 / len(g)) - 1,
                               ann_b=(1 + g[b]).prod() ** (252 / len(g)) - 1))

summ = pd.DataFrame(summ)
summ.to_csv(OUT / "rel_pairs.csv", index=False)
pd.concat(roll).to_csv(OUT / "rel_rolling.csv", index=False)
pd.DataFrame(years).to_csv(OUT / "rel_years.csv", index=False)
reg = pd.DataFrame(regime)
reg["ann_excess"] = reg.ann_a - reg.ann_b
reg.to_csv(OUT / "rel_regime.csv", index=False)

print(summ.drop(columns=["label", "a", "b"]).round(3).to_string(index=False))
print(reg.round(3).to_string(index=False))

# ---- trend state by era, on SEMI itself: does "below the 200d" mean the same thing over time?
x = rets["SEMI"]
ERAS = [("1995", "1999"), ("2000", "2009"), ("2010", "2019"), ("2020", str(rets.index[-1].year))]
era = []
for a0, b0 in ERAS:
    for state, v in [("above", 1), ("below", 0)]:
        g = x.loc[a0:b0][bull.loc[a0:b0] == bool(v)]
        era.append(dict(era=f"{a0}–{b0}", state=state, days=len(g),
                        ann=(1 + g).prod() ** (252 / len(g)) - 1, vol=g.std() * np.sqrt(252)))
era = pd.DataFrame(era)
era.to_csv(OUT / "trend_by_era.csv", index=False)
print(era.round(3).to_string(index=False))
