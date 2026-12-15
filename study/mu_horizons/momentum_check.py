"""Is the 90d run-up/RSI link special to earnings, or MU momentum on any day?"""
import sys
from pathlib import Path
import numpy as np, pandas as pd
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "mu_earnings" / "ext"))
from features import indicator_frame
px = pd.read_csv(HERE / "data/prices.csv", parse_dates=["date"])
P = {t: g.sort_values("date").set_index("date") for t, g in px.groupby("ticker")}
mu = P["MU"]; f = indicator_frame(mu); c = mu.close
sox = indicator_frame(P["SOXX"]).reindex(mu.index)
fw = (c.shift(-63) / c - 1) * 100
d = pd.DataFrame({"ret21": f.ret_21d, "rsi": f.rsi14, "stack": f.ma_stack, "sox200": sox.vs_sma200, "fw": fw}).loc["2002-03":"2026-09"].dropna()
ev = pd.read_csv(HERE / "panel.csv", parse_dates=["date"])
mask = d.index.isin(ev.date)
out = []
for col in ("ret21", "rsi", "stack", "sox200"):
    out.append((col, d[col].corr(d.fw, method="spearman"), d[~mask][col].corr(d[~mask].fw, method="spearman"),
                d[mask][col].corr(d[mask].fw, method="spearman")))
print(pd.DataFrame(out, columns=["feature", "all_days", "non_earn_days", "earn_days"]).round(3).to_string(index=False))
# tercile spread on all days vs earnings days
for nm, sub in (("all days", d), ("earnings days", d[mask])):
    q = pd.qcut(sub.ret21, 3, labels=["low", "mid", "high"])
    print(nm, sub.groupby(q, observed=True).fw.agg(["mean", "median", "count"]).round(1).to_dict())
# bootstrap: random sets of 98 quarterly-spaced non-earnings days -> rho distribution
rng = np.random.default_rng(3)
idx = np.where(~mask)[0]; rhos = []
for _ in range(2000):
    s = d.iloc[np.sort(rng.choice(idx, mask.sum(), replace=False))]
    rhos.append(s.ret21.corr(s.fw, method="spearman"))
rhos = np.array(rhos)
er = d[mask].ret21.corr(d[mask].fw, method="spearman")
print(f"random-day rho(ret21, fwd63): median {np.median(rhos):.3f}, 90% band {np.percentile(rhos,5):.3f}..{np.percentile(rhos,95):.3f}; earnings {er:.3f}; share >= earnings {np.mean(rhos>=er):.3f}")
# current state
last = f.iloc[-1]; s = indicator_frame(P["SOXX"]).iloc[-1]
print("NOW", mu.index[-1].date(), {k: round(float(last[k]), 1) for k in ("rsi14", "ret_21d", "ret_63d", "vs_sma50", "vs_sma200", "ma_stack", "vs_52wh")},
      "SOXX", {k: round(float(s[k]), 1) for k in ("rsi14", "ret_21d", "vs_sma200")})
for t in ("SOXL", "QQQ", "SPY"):
    g = indicator_frame(P[t]).iloc[-1]; print(t, round(float(g.rsi14), 1), round(float(g.vs_sma200), 1), round(float(g.ret_21d), 1))
print("VIX", P["VIX"].close.iloc[-1])
