"""MU post-earnings horizons: summary stats, factor scan, interactions, plots.

Significance notes (small n, overlapping windows):
- Mean tests use Newey-West (HAC) standard errors with lags = events overlapped by the
  window (1y windows overlap ~4 later prints), so 90d/1y p-values are not overstated.
- Factor correlations are Spearman; p-values come from a circular-shift null (outcome
  series rotated against features), which keeps the overlap autocorrelation intact.
- Benjamini-Hochberg q across all features per horizon; a "stable" flag requires the
  same sign of rho in the first and second half of the sample.
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import statsmodels.api as sm
from matplotlib.colors import LinearSegmentedColormap

HERE = Path(__file__).resolve().parent
OUT = HERE / "out"
OUT.mkdir(exist_ok=True)
H = {"1d": 1, "5d": 5, "30d": 21, "90d": 63, "1y": 252}
LAGS = {"1d": 0, "5d": 0, "30d": 0, "90d": 1, "1y": 4}
BLUE, ORANGE, RED, GREY, INK, INK2 = "#257de0", "#f47230", "#ec4647", "#9c9c9c", "#191919", "#666666"
plt.rcParams.update({"font.size": 10, "axes.edgecolor": "#cccccc", "axes.labelcolor": INK2,
                     "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.color": "#eeeeee",
                     "axes.titleweight": "bold", "axes.titlesize": 11, "figure.dpi": 130})

df = pd.read_csv(HERE / "panel.csv", parse_dates=["date"])
px = pd.read_csv(HERE / "data" / "prices.csv", parse_dates=["date"])
P = {t: g.set_index("date").close.sort_index() for t, g in px.groupby("ticker")}
mu = P["MU"]
REPORT = []


def say(s=""):
    print(s); REPORT.append(s)


def hac_mean(x, lags):
    x = pd.Series(x).dropna()
    if len(x) < 5:
        return np.nan, np.nan, len(x)
    m = sm.OLS(x.values, np.ones(len(x))).fit(cov_type="HAC", cov_kwds={"maxlags": lags} if lags else None) \
        if lags else sm.OLS(x.values, np.ones(len(x))).fit()
    return m.params[0], m.pvalues[0], len(x)


# ------------------------------------------------------------------ 1. horizon summary
say(f"MU earnings events: n={len(df)}  {df.date.min().date()} -> {df.date.max().date()}")
say("Horizons from the report-day close (T). 30d=21 trading days, 90d=63, 1y=252.\n")
lr = np.log(mu)
summ = []
for k, n in H.items():
    x = df[f"r_{k}"].dropna()
    base = ((mu.shift(-n) / mu - 1) * 100).loc[df.date.min():df.date.max()].dropna()  # any day
    _, p_raw, _ = hac_mean(x, LAGS[k])
    _, p_xs, _ = hac_mean(df[f"xs_{k}"], LAGS[k])
    _, p_xspy, _ = hac_mean(df[f"xspy_{k}"], LAGS[k])
    # is the earnings-window return different from a random MU window of the same length?
    diff = x.mean() - base.mean()
    se = x.std(ddof=1) / np.sqrt(len(x) / (1 + LAGS[k]))
    summ.append({"horizon": k, "n": len(x), "mean": x.mean(), "median": x.median(), "pct_up": (x > 0).mean() * 100,
                 "stdev": x.std(), "p_mean0": p_raw, "any_day_mean": base.mean(), "any_day_median": base.median(),
                 "any_day_pct_up": (base > 0).mean() * 100, "p_vs_any_day": 2 * (1 - __import__("scipy").stats.norm.cdf(abs(diff / se))),
                 "xs_soxx_mean": df[f"xs_{k}"].mean(), "xs_soxx_median": df[f"xs_{k}"].median(),
                 "xs_soxx_pct_pos": (df[f"xs_{k}"].dropna() > 0).mean() * 100, "p_xs_soxx": p_xs,
                 "xs_spy_mean": df[f"xspy_{k}"].mean(), "xs_spy_median": df[f"xspy_{k}"].median(), "p_xs_spy": p_xspy,
                 "abs_mean": x.abs().mean()})
S = pd.DataFrame(summ).set_index("horizon")
S.to_csv(OUT / "summary.csv")
say(S.round(2).to_string())

# ------------------------------------------------------------------ 2. factor scan
FEATS = {
    "mu_rsi14": "MU RSI(14)", "mu_rsi2": "MU RSI(2)", "mu_vs_sma20": "MU % vs 20DMA", "mu_vs_sma50": "MU % vs 50DMA",
    "mu_vs_sma200": "MU % vs 200DMA", "mu_ret_5d": "MU 5d run-up", "mu_ret_21d": "MU 21d run-up",
    "mu_ret_63d": "MU 63d run-up", "mu_ret_252d": "MU 1y run-up", "mu_vs_52wh": "MU % vs 52w high",
    "mu_rvol20": "MU 20d realised vol", "mu_bb_width_rank": "MU Bollinger squeeze rank",
    "mu_ma_stack": "MU MA stack (0-4)", "mu_vol_5_50": "MU volume 5d/50d", "mu_macd_hist_p": "MU MACD hist",
    "rs_21d": "MU minus SOXX 21d", "rs_63d": "MU minus SOXX 63d",
    "soxx_rsi14": "SOXX RSI(14)", "soxx_vs_sma50": "SOXX % vs 50DMA", "soxx_vs_sma200": "SOXX % vs 200DMA",
    "soxx_ret_21d": "SOXX 21d return", "soxx_ret_63d": "SOXX 63d return",
    "soxl_rsi14": "SOXL RSI(14)", "soxl_vs_sma200": "SOXL % vs 200DMA", "soxl_ret_21d": "SOXL 21d return",
    "qqq_rsi14": "QQQ RSI(14)", "qqq_vs_sma200": "QQQ % vs 200DMA", "qqq_ret_21d": "QQQ 21d return",
    "spy_rsi14": "SPY RSI(14)", "spy_vs_sma200": "SPY % vs 200DMA", "spy_ret_21d": "SPY 21d return",
    "vix": "VIX level", "eps_surp": "EPS surprise %", "prev_r_1d": "Last print's 1d move",
}
FEATS = {k: v for k, v in FEATS.items() if k in df.columns and df[k].notna().sum() >= 20}
rng = np.random.default_rng(11)


def spearman_shift(f, y):
    m = f.notna() & y.notna()
    a, b = f[m].rank().values, y[m].rank().values
    n = len(a)
    if n < 15:
        return np.nan, np.nan, n
    a = (a - a.mean()) / a.std(); b = (b - b.mean()) / b.std()
    rho = (a * b).sum() / (n - 1)
    shifts = np.arange(3, n - 3)                       # rotate outcome vs features
    null = np.array([(a * np.roll(b, s)).sum() / (n - 1) for s in shifts])
    # add iid perms too, so tiny n still has a resolvable null
    perm = np.array([(a * rng.permutation(b)).sum() / (n - 1) for _ in range(2000)])
    p_shift = (np.sum(np.abs(null) >= abs(rho)) + 1) / (len(null) + 1)
    p_perm = (np.sum(np.abs(perm) >= abs(rho)) + 1) / 2001
    return rho, max(p_shift, p_perm), n


def bh(p):
    p = np.asarray(p, float); ok = ~np.isnan(p); q = np.full_like(p, np.nan)
    pv = p[ok]; o = np.argsort(pv); m = len(pv); r = np.empty(m); prev = 1
    for i in range(m - 1, -1, -1):
        prev = min(prev, pv[o[i]] * m / (i + 1)); r[o[i]] = prev
    q[ok] = r; return q


mid = df.date.iloc[len(df) // 2]
rows = []
for tgt_kind in ("r", "xs"):
    for k in H:
        y = df[f"{tgt_kind}_{k}"]
        res = []
        for f in FEATS:
            rho, p, n = spearman_shift(df[f], y)
            e = df.date < mid
            r1 = df.loc[e, f].corr(y[e], method="spearman"); r2 = df.loc[~e, f].corr(y[~e], method="spearman")
            res.append({"target": f"{tgt_kind}_{k}", "feature": f, "rho": rho, "p": p, "n": n,
                        "rho_early": r1, "rho_late": r2, "stable": np.sign(r1) == np.sign(r2)})
        q = bh([r["p"] for r in res])
        for r, qq in zip(res, q):
            r["q"] = qq
        rows += res
C = pd.DataFrame(rows)
C.to_csv(OUT / "factor_scan.csv", index=False)
say("\nFactor scan, strongest |rho| per target (p = circular-shift/permutation, q = BH across features):")
for t, g in C.groupby("target", sort=False):
    g = g.reindex(g.rho.abs().sort_values(ascending=False).index).head(5)
    say(f"  {t}: " + "; ".join(f"{FEATS[r.feature]} rho={r.rho:+.2f} p={r.p:.3f} q={r.q:.2f}{' stable' if r.stable else ''}"
                             for r in g.itertuples()))
nsig = C[(C.q < 0.10)]
say(f"\nCells with q<0.10: {len(nsig)} of {len(C)}")
if len(nsig):
    say(nsig.assign(f=nsig.feature.map(FEATS)).round(3).to_string(index=False))


# ------------------------------------------------------------------ 3. tercile + interaction tables
def terc(col):
    return pd.qcut(df[col].rank(method="first"), 3, labels=["low", "mid", "high"])


say("\nTercile means (raw MU return %, n per tercile ~ n/3):")
TERC = ["mu_rsi14", "mu_vs_sma200", "mu_ret_21d", "mu_ret_63d", "soxx_rsi14", "soxx_vs_sma200",
        "soxl_rsi14", "qqq_rsi14", "spy_rsi14", "vix", "mu_rvol20"]
TERC = [t for t in TERC if t in FEATS]
tt = []
for f in TERC:
    g = df.assign(t=terc(f)).groupby("t", observed=True)
    for lab, gg in g:
        tt.append({"feature": f, "tercile": lab, "range": f"{gg[f].min():.0f}..{gg[f].max():.0f}", "n": len(gg),
                   **{k: gg[f"r_{k}"].mean() for k in H}, **{f"med_{k}": gg[f"r_{k}"].median() for k in H}})
T3 = pd.DataFrame(tt)
T3.to_csv(OUT / "terciles.csv", index=False)
say(T3.round(1).to_string(index=False))

df["mu_rsi_hi"] = df.mu_rsi14 >= df.mu_rsi14.median()
df["sox_up"] = df.soxx_vs_sma200 > 0
df["qqq_up"] = df.qqq_vs_sma200 > 0
df["react_up"] = df.r_1d > 0
df["runup_hi"] = df.mu_ret_21d >= df.mu_ret_21d.median()
INTER = [("mu_rsi_hi", "sox_up", "MU RSI above median", "SOXX above 200DMA"),
         ("mu_rsi_hi", "qqq_up", "MU RSI above median", "QQQ above 200DMA"),
         ("runup_hi", "sox_up", "MU 21d run-up above median", "SOXX above 200DMA"),
         ("react_up", "sox_up", "Reaction day up", "SOXX above 200DMA")]
say("\nInteractions (mean raw return %, n):")
it_rows = []
for a, b, la, lb in INTER:
    for k in H:
        tgt = f"drift_{k}" if a == "react_up" and k != "1d" else f"r_{k}"
        if a == "react_up" and k == "1d":
            continue
        g = df.groupby([a, b])[tgt].agg(["mean", "count"])
        it_rows.append({"A": la, "B": lb, "target": tgt, **{f"{x}/{y}": f"{r['mean']:+.1f} ({int(r['count'])})"
                                                           for (x, y), r in g.iterrows()}})
        # interaction term test: OLS y ~ A + B + A:B, HAC
        d = df[[a, b, tgt]].dropna().astype(float)
        X = sm.add_constant(np.column_stack([d[a], d[b], d[a] * d[b]]))
        fit = sm.OLS(d[tgt].values, X).fit(cov_type="HAC", cov_kwds={"maxlags": max(LAGS[k], 1)})
        it_rows[-1]["p_interaction"] = round(fit.pvalues[3], 3)
IT = pd.DataFrame(it_rows)
IT.to_csv(OUT / "interactions.csv", index=False)
say(IT.to_string(index=False))

say("\nDoes the reaction day predict the drift after it? (Spearman 1d vs drift)")
for k in ("5d", "30d", "90d", "1y"):
    rho, p, n = spearman_shift(df.r_1d, df[f"drift_{k}"])
    say(f"  1d -> drift {k}: rho={rho:+.2f} p={p:.3f} n={n}")

# ================================================================== PLOTS
lab = {"1d": "1 day", "5d": "5 days", "30d": "30 days\n(21 sessions)", "90d": "90 days\n(63 sessions)", "1y": "1 year\n(252 sessions)"}

# Fig 1: distribution per horizon (strip + box), raw and vs SOXX
fig, axes = plt.subplots(1, 5, figsize=(14, 4.6))
for ax, k in zip(axes, H):
    x = df[f"r_{k}"].dropna(); xs = df[f"xs_{k}"].dropna()
    for j, (v, c, nm) in enumerate([(x, BLUE, "MU"), (xs, ORANGE, "MU − SOXX")]):
        jit = rng.uniform(-0.17, 0.17, len(v))
        ax.scatter(j + jit, v, s=14, color=c, alpha=0.55, edgecolor="white", linewidth=0.4, zorder=3)
        ax.boxplot(v, positions=[j], widths=0.5, showfliers=False, medianprops={"color": INK, "lw": 2},
                   boxprops={"color": INK2}, whiskerprops={"color": INK2}, capprops={"color": INK2})
        ax.text(j, ax.get_ylim()[1] if False else np.nanmax(v), f"avg {v.mean():+.1f}%\nmed {v.median():+.1f}%\nup {100*(v>0).mean():.0f}%",
                ha="center", va="bottom", fontsize=8, color=INK)
    base = S.loc[k, "any_day_median"]
    ax.axhline(base, color=GREY, ls="--", lw=1)
    ax.axhline(0, color=INK2, lw=0.8)
    ax.set_xticks([0, 1], ["MU", "vs SOXX"]); ax.set_title(lab[k].replace("\n", " "), fontsize=10)
    ax.margins(y=0.18)
    if k == "1y":
        hid = int((x > 300).sum() + (xs > 300).sum())
        ax.set_ylim(-110, 360)
        ax.text(0.5, -100, f"{hid} points above +300% not shown", ha="center", fontsize=7.5, color=INK2)
axes[0].set_ylabel("Return from report-day close, %")
fig.suptitle(f"MU after earnings: return distribution by horizon ({len(df)} reports, {df.date.min().year}–{df.date.max().year})",
             fontweight="bold", x=0.01, ha="left")
fig.text(0.01, 0.005, "Dashed grey = MU's median return over the same-length window starting on ANY day in the period. "
         "Boxes = middle 50%, line = median.", fontsize=8, color=INK2)
fig.tight_layout(rect=(0, 0.03, 1, 0.95)); fig.savefig(OUT / "1_distributions.png"); plt.close(fig)

# Fig 2: event-time average path T-21 .. T+252, MU vs SOXX, median + IQR
idx = mu.index
sox = P["SOXX"].reindex(idx).fillna(P["SMH"].reindex(idx)) if "SMH" in P else P["SOXX"].reindex(idx)
win = np.arange(-21, 253)
paths, spaths = [], []
for d in df.date:
    i = idx.get_loc(d)
    if i + 252 >= len(idx) or i - 21 < 0:
        continue
    paths.append(mu.iloc[i - 21:i + 253].values / mu.iloc[i] * 100 - 100)
    spaths.append(sox.iloc[i - 21:i + 253].values / sox.iloc[i] * 100 - 100)
paths, spaths = np.array(paths), np.array(spaths)
fig, ax = plt.subplots(figsize=(11, 5))
ax.fill_between(win, np.nanpercentile(paths, 25, 0), np.nanpercentile(paths, 75, 0), color=BLUE, alpha=0.13, lw=0)
ax.plot(win, np.nanmedian(paths, 0), color=BLUE, lw=2, label="MU median")
ax.plot(win, np.nanmean(paths, 0), color=BLUE, lw=1.2, ls=":", label="MU mean")
ax.plot(win, np.nanmedian(spaths, 0), color=ORANGE, lw=2, label="SOXX (SMH pre-2001) median")
ax.axvline(0, color=INK2, lw=0.8); ax.axhline(0, color=INK2, lw=0.8)
for k, n in H.items():
    ax.axvline(n, color="#dddddd", lw=0.8, zorder=0)
ax.set_xlabel("Trading days from the report-day close"); ax.set_ylabel("% change from report-day close")
ax.set_title(f"Typical MU path around earnings (median, shaded = middle 50%, {len(paths)} reports with a full year after)", loc="left")
ax.legend(frameon=False, loc="upper left")
fig.tight_layout(); fig.savefig(OUT / "2_event_path.png"); plt.close(fig)

# Fig 3: timeline of 1d and 90d returns per report
fig, axes = plt.subplots(2, 1, figsize=(13, 6.2), sharex=True)
for ax, k, t in [(axes[0], "1d", "Next-day reaction"), (axes[1], "90d", "90 days (63 sessions) after")]:
    v = df[f"r_{k}"]
    ax.bar(df.date, v, width=50, color=np.where(v >= 0, BLUE, RED))
    ax.axhline(0, color=INK2, lw=0.8); ax.set_ylabel("%"); ax.set_title(t, loc="left")
fig.suptitle("Every MU earnings report", fontweight="bold", x=0.01, ha="left")
fig.tight_layout(); fig.savefig(OUT / "3_timeline.png"); plt.close(fig)

# Fig 4: factor heatmap (raw targets), stars for significance
cm = LinearSegmentedColormap.from_list("div", [RED, "#f4f4f4", BLUE])
for kind, ttl in (("r", "MU return"), ("xs", "MU minus SOXX")):
    M = C[C.target.str.startswith(kind + "_")].pivot(index="feature", columns="target", values="rho")
    Q = C[C.target.str.startswith(kind + "_")].pivot(index="feature", columns="target", values="q")
    Pv = C[C.target.str.startswith(kind + "_")].pivot(index="feature", columns="target", values="p")
    cols = [f"{kind}_{k}" for k in H]; order = [f for f in FEATS]
    M, Q, Pv = M.loc[order, cols], Q.loc[order, cols], Pv.loc[order, cols]
    fig, ax = plt.subplots(figsize=(7.5, 0.3 * len(order) + 1.6))
    ax.imshow(M.values, cmap=cm, vmin=-0.5, vmax=0.5, aspect="auto")
    ax.grid(False)
    for i in range(M.shape[0]):
        for j in range(M.shape[1]):
            v = M.values[i, j]
            if np.isnan(v):
                continue
            star = "**" if Q.values[i, j] < 0.10 else ("*" if Pv.values[i, j] < 0.05 else "")
            ax.text(j, i, f"{v:+.2f}{star}", ha="center", va="center", fontsize=8, color=INK)
    ax.set_xticks(range(len(cols)), list(H)); ax.set_yticks(range(len(order)), [FEATS[f] for f in order], fontsize=8)
    ax.xaxis.tick_top()
    ax.set_title(f"Pre-earnings condition vs {ttl} after (Spearman rho)\n* p<0.05 unadjusted   ** survives multiple-testing (q<0.10)",
                 fontsize=9.5, loc="left", pad=22)
    fig.tight_layout(); fig.savefig(OUT / f"4_factor_heatmap_{kind}.png"); plt.close(fig)

# Fig 5: tercile bars for key factors
show = [f for f in ["mu_rsi14", "mu_ret_21d", "mu_vs_sma200", "soxx_rsi14", "soxx_vs_sma200", "qqq_rsi14", "spy_rsi14", "vix"] if f in TERC]
fig, axes = plt.subplots(2, 4, figsize=(15, 7), sharey=False)
cols3 = ["#a9c9ef", "#6aa3e6", BLUE]
for ax, f in zip(axes.flat, show):
    g = T3[T3.feature == f]
    xs = np.arange(len(H))
    for j, (lab3, c3) in enumerate(zip(["low", "mid", "high"], ["#c7c7c7", "#8fb9ec", BLUE])):
        r = g[g.tercile == lab3].iloc[0]
        ax.bar(xs + (j - 1) * 0.27, [r[f"med_{k}"] for k in H], width=0.25, color=c3, label=f"{lab3} ({r['range']})")
    ax.axhline(0, color=INK2, lw=0.8); ax.set_xticks(xs, list(H)); ax.set_title(FEATS[f], loc="left", fontsize=10)
    ax.legend(frameon=False, fontsize=7.5, loc="upper left")
for ax in axes.flat[len(show):]:
    ax.axis("off")
axes[0, 0].set_ylabel("Median MU return %"); axes[1, 0].set_ylabel("Median MU return %")
fig.suptitle("MU post-earnings MEDIAN return by tercile of the pre-earnings condition (each bar ≈ one third of reports)",
             fontweight="bold", x=0.01, ha="left")
fig.tight_layout(rect=(0, 0, 1, 0.95)); fig.savefig(OUT / "5_terciles.png"); plt.close(fig)

# Fig 6: interaction grid MU RSI x SOXX trend
fig, axes = plt.subplots(1, 2, figsize=(13, 4.6))
for ax, (a, b, la, lb) in zip(axes, [INTER[0], INTER[2]]):
    xs = np.arange(len(H)); combos = [(False, False), (False, True), (True, False), (True, True)]
    cc = ["#c7c7c7", "#8fb9ec", ORANGE, BLUE]
    for j, (ca, cb) in enumerate(combos):
        sub = df[(df[a] == ca) & (df[b] == cb)]
        nm = "MU RSI" if a == "mu_rsi_hi" else "MU 21d run-up"
        ax.bar(xs + (j - 1.5) * 0.2, [sub[f"r_{k}"].median() for k in H], width=0.18, color=cc[j],
               label=f"{'high' if ca else 'low'} {nm}, SOXX {'above' if cb else 'below'} 200DMA (n={len(sub)})")
    ax.axhline(0, color=INK2, lw=0.8); ax.set_xticks(xs, list(H)); ax.legend(frameon=False, fontsize=8, loc="upper left")
    ax.set_title(f"{la.replace(' above median', '')} × {lb} (median return)", loc="left")
axes[0].set_ylabel("Median MU return %")
fig.tight_layout(); fig.savefig(OUT / "6_interactions.png"); plt.close(fig)

# Fig 7: scatter of the two most relevant factors vs 90d / 1y
top = C[C.target.isin(["r_90d", "r_1y", "r_30d"])].assign(a=lambda d: d.rho.abs()).sort_values("a", ascending=False)
pairs = list(dict.fromkeys(zip(top.feature, top.target)))[:4]
fig, axes = plt.subplots(1, len(pairs), figsize=(4 * len(pairs), 4))
for ax, (f, t) in zip(np.atleast_1d(axes), pairs):
    d = df[[f, t]].dropna()
    ax.scatter(d[f], d[t], s=18, color=BLUE, alpha=0.7, edgecolor="white", linewidth=0.4)
    b = np.polyfit(d[f], d[t], 1); xx = np.linspace(d[f].min(), d[f].max(), 10)
    ax.plot(xx, np.polyval(b, xx), color=ORANGE, lw=1.6)
    r = C[(C.feature == f) & (C.target == t)].iloc[0]
    ax.set_title(f"{FEATS[f]} → {t.split('_')[1]}\nrho {r.rho:+.2f}, p {r.p:.3f}, q {r.q:.2f}", loc="left", fontsize=9.5)
    ax.axhline(0, color=INK2, lw=0.8); ax.set_xlabel(FEATS[f]); ax.set_ylabel("MU return %")
fig.tight_layout(); fig.savefig(OUT / "7_top_factor_scatter.png"); plt.close(fig)

(OUT / "REPORT.txt").write_text("\n".join(REPORT))
print("plots ->", OUT)
