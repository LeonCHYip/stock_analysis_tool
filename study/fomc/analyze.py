"""Event study: every FOMC decision in the run's date range.

For each decision: returns into the meeting, on the day, in the 2pm announcement window (hourly bars,
where Yahoo has them) and 1-21 sessions after; the 2-year Treasury move as the market's read of the
surprise; macro backdrop (CPI, core PCE, unemployment, real rate); technical setup on the eve (RSI,
50/200-day, prior-month return, volatility, drawdown); and earnings proximity. Every statistic is
compared with all trading days in the same window, for the full range and the focus sub-range.

Writes out/meeting_features.csv, paths.csv, drift.csv, group_stats.csv, factor_corr.csv,
intraday_summary.csv and meta.json.
"""
import json

import numpy as np
import pandas as pd

from common import BENCH, HERE, HOURLY_EXTRA, PATH_K, WINDOWS, load_close, load_fred, spear, tech

OUTC = ["pre5", "fomc_day", "post1", "post5", "post21"]
MACRO_FACT = ["vix_prev", "core_cpi_yoy", "core_pce_yoy", "real_rate", "unrate_3m_chg", "slope_10y2y", "upper_after"]


def _earnings(cfg, idx):
    """Session index of each earnings reaction day (after-close reports react the next session)."""
    E = pd.read_csv(cfg.data / "earnings_dates.csv")
    if E.empty:
        return {}
    E["ts"] = pd.to_datetime(E.ts, utc=True).dt.tz_convert("America/New_York")
    E["d"] = E.ts.dt.tz_localize(None).dt.normalize()
    E = E[(E.d >= idx[0]) & (E.d <= idx[-1])].reset_index(drop=True)
    pos = idx.searchsorted(E.d)
    pos = np.where((E.ts.dt.hour >= 12).values & (idx[np.minimum(pos, len(idx) - 1)] == E.d.values), pos + 1, pos)
    E["react_pos"] = pos
    return {t: np.sort(g.react_pos.values) for t, g in E.groupby("ticker") if len(g)}


def _intraday(cfg, fdates):
    """13:30 (pre-statement) price vs prior close and vs the 16:00 close, from 60-minute bars."""
    H = pd.read_csv(cfg.data / "prices_hourly.csv", parse_dates=["ts"])
    H = H[H.ts < cfg.end + pd.Timedelta(days=1)]
    if H.empty:
        return pd.DataFrame(), pd.DataFrame()
    H["day"] = H.ts.dt.normalize()
    H["hm"] = H.ts.dt.strftime("%H:%M")
    parts = []
    for t in dict.fromkeys(cfg.tickers + HOURLY_EXTRA):
        h = H[H.ticker == t]
        pre = h[h.hm == "12:30"].set_index("day").close  # the 12:30 bar closes at 13:30, before the 14:00 statement
        cl = h[h.hm == "15:30"].set_index("day").close   # the 15:30 bar closes at 16:00
        op = h[h.hm == "09:30"].set_index("day").open
        df = pd.DataFrame({"pre": pre, "close": cl, "open": op}).dropna()
        df["prev_close"] = df.close.shift(1)
        df["asset"] = t
        parts.append(df)
    I = pd.concat(parts).reset_index().rename(columns={"index": "day"})
    I["morning"] = (I.pre / I.prev_close - 1) * 100
    I["reaction"] = (I.close / I.pre - 1) * 100
    I["fomc"] = I.day.isin(fdates)
    wide = I.pivot_table(index="day", columns="asset", values=["morning", "reaction"])
    wide.columns = [f"{a}_{m}" for m, a in wide.columns]
    agg = dict(abs_reaction_med=("reaction", lambda x: x.abs().median()), reaction_mean=("reaction", "mean"))
    summary = pd.concat({"fomc": I[I.fomc].groupby("asset").agg(**agg, n=("reaction", "size")),
                         "other_days": I[~I.fomc].groupby("asset").agg(**agg)})
    summary.index.names = ["sample", "asset"]
    return wide, summary.reset_index()


def run(cfg, meet):
    rng = np.random.default_rng(3)
    close, opn = load_close(cfg), load_close(cfg, "open")
    for c in ["VIX", "DXY", "TNX", "IRX"]:
        close[c] = close[c].ffill()
    idx = close.index
    r = close.pct_change(fill_method=None) * 100
    fred = load_fred(cfg)
    T_ = cfg.tickers
    TECH = {t: tech(close[t], r[t]) for t in T_}
    WR = {t: {w: (close[t].shift(-b) / close[t].shift(-a) - 1) * 100 for w, (a, b) in WINDOWS.items()} for t in cfg.assets}
    GAP = {t: (opn[t] / close[t].shift(1) - 1) * 100 for t in T_}
    INTRA = {t: (close[t] / opn[t] - 1) * 100 for t in T_}
    REACT = _earnings(cfg, idx)

    def fred_change(sid, T):
        s = fred[sid].dropna()
        return (s[T] - s[s.index < T].iloc[-1]) * 100 if T in s.index else np.nan

    def fred_lag(sid, T, lag):
        s = fred[sid].dropna()
        return s[s.index <= T - pd.Timedelta(days=lag)]

    def yoy(sid, T, lag):
        s = fred_lag(sid, T, lag)
        return (s.iloc[-1] / s.iloc[-13] - 1) * 100 if len(s) >= 13 else np.nan

    rows, paths = [], []
    for m in meet.itertuples():
        T = m.trade_date
        p = idx.get_loc(T)
        d = dict(date=T, announce=m.announce, scheduled=m.scheduled, sep=m.sep, decision=m.decision,
                 move_bp=m.move_bp, upper_after=m.upper_after, phase=m.phase)
        for t in cfg.assets:
            for w in WINDOWS:
                d[f"{t}_{w}"] = WR[t][w].iloc[p]
        for t in T_:
            d[f"{t}_gap"], d[f"{t}_intraday"] = GAP[t].iloc[p], INTRA[t].iloc[p]
            for k, v in TECH[t].iloc[p - 1].items():
                d[f"{t}_{k}"] = v
        d["d2y_bp"], d["d10y_bp"], d["d3m_bp"] = fred_change("DGS2", T), fred_change("DGS10", T), fred_change("DGS3MO", T)
        d["dxy_day"] = r["DXY"].iloc[p]
        d["vix_prev"] = close["VIX"].iloc[p - 1]
        d["cpi_yoy"], d["core_cpi_yoy"] = yoy("CPIAUCSL", T, 45), yoy("CPILFESL", T, 45)
        d["core_pce_yoy"] = yoy("PCEPILFE", T, 60)
        u = fred_lag("UNRATE", T, 35)
        d["unrate"], d["unrate_3m_chg"] = u.iloc[-1], u.iloc[-1] - u.iloc[-4]
        d["real_rate"] = m.upper_before - d["core_cpi_yoy"]
        d["slope_10y2y"] = fred["T10Y2Y"].dropna()[lambda s: s.index < T].iloc[-1]
        for t, rp in REACT.items():
            d[f"{t}_earn_gap_days"] = int(rp[np.argmin(np.abs(rp - p))] - p)
        for t in dict.fromkeys(T_ + [BENCH]):
            base = close[t].iloc[p - 1]
            for k in PATH_K:
                if 0 <= p + k < len(idx):
                    paths.append(dict(date=T, asset=t, k=k, ret=(close[t].iloc[p + k] / base - 1) * 100))
        rows.append(d)

    F = pd.DataFrame(rows)
    lead = cfg.lead
    earn_t = next((t for t in cfg.earnings if t in REACT), None)
    F["tone_mkt"] = np.select([F.d2y_bp >= 4, F.d2y_bp <= -4], ["hawkish", "dovish"], "neutral")
    F.loc[F.d2y_bp.isna(), "tone_mkt"] = np.nan
    F["in_focus"] = F.date >= cfg.focus_start
    F["lead_above200"] = F[f"{lead}_vs200"] > 0
    F["lead_pre10_up"] = F[f"{lead}_pre10"] > 0
    F["vix_gt20"] = F.vix_prev > 20
    if earn_t:
        F["earn_near"] = F[f"{earn_t}_earn_gap_days"].abs() <= 5
    F[["lead_above200", "lead_pre10_up"]] = F[["lead_above200", "lead_pre10_up"]].where(F[[f"{lead}_vs200", f"{lead}_pre10"]].notna().values)
    labels = pd.read_csv(HERE / "labels.csv", parse_dates=["date"])
    F = F.merge(labels, on="date", how="left")
    wide, intraday = _intraday(cfg, set(F.date))
    if not wide.empty:
        F = F.merge(wide, left_on="date", right_index=True, how="left")
    F.to_csv(cfg.out / "meeting_features.csv", index=False)
    pd.DataFrame(paths).to_csv(cfg.out / "paths.csv", index=False)
    intraday.to_csv(cfg.out / "intraday_summary.csv", index=False)

    # --- Fed-meeting windows vs every day, with a bootstrap against random draws of ordinary days ---
    sched = F[F.scheduled]
    drift = []
    for wl, ws in cfg.windows.items():
        ev = sched[sched.date >= ws]
        days = idx[(idx >= ws) & (idx <= cfg.end)]
        for t in dict.fromkeys(T_ + [BENCH]):
            absday = r[t].loc[days].abs().median()
            for w in WINDOWS:
                x = ev[f"{t}_{w}"].dropna()
                pool = WR[t][w].loc[days].dropna().values
                sims = rng.choice(pool, size=(10000, len(x))).mean(axis=1)
                drift.append(dict(window=wl, asset=t, measure=w, n=len(x), mean=x.mean(), median=x.median(),
                                  hit=(x > 0).mean() * 100, base_mean=pool.mean(), base_median=np.median(pool),
                                  base_hit=(pool > 0).mean() * 100, boot_pct=(sims <= x.mean()).mean() * 100))
            x = ev[f"{t}_fomc_day"].dropna()
            drift.append(dict(window=wl, asset=t, measure="abs_day_vs_normal", n=len(x), mean=x.abs().median() / absday))
            y = ev[[f"{t}_fomc_day", f"{t}_post1", f"{t}_post5"]].dropna()
            drift.append(dict(window=wl, asset=t, measure="corr_day_vs_next1", n=len(y), mean=spear(y.iloc[:, 0], y.iloc[:, 1])))
            drift.append(dict(window=wl, asset=t, measure="corr_day_vs_next5", n=len(y), mean=spear(y.iloc[:, 0], y.iloc[:, 2])))
    D = pd.DataFrame(drift)
    D.to_csv(cfg.out / "drift.csv", index=False)

    # --- one condition at a time ---
    def grp(df, col, wl):
        res = []
        for k, g in ([("All meetings", df)] if col is None else df.groupby(col, dropna=True)):
            d = dict(window=wl, factor=col or "all", level=str(k), n=len(g))
            for t in T_:
                for w in OUTC:
                    x = g[f"{t}_{w}"].dropna()
                    d[f"{t}_{w}_mean"], d[f"{t}_{w}_med"] = x.mean(), x.median()
                    d[f"{t}_{w}_hit"] = (x > 0).mean() * 100 if len(x) else np.nan
            res.append(d)
        return res

    factors = [None, "decision", "phase", "sep", "tone_mkt", "lead_above200", "lead_pre10_up", "vix_gt20"]
    factors += ["earn_near"] if earn_t else []
    G = []
    for wl, ws in cfg.windows.items():
        ev = sched[sched.date >= ws]
        for col in factors:
            G += grp(ev, col, wl)
    if sched.tone_hand.notna().any():
        G += grp(sched[sched.in_focus], "tone_hand", "focus")
    if (~F.scheduled).any():
        G += grp(F[~F.scheduled], None, "emergency")
    G = pd.DataFrame(G)
    G.to_csv(cfg.out / "group_stats.csv", index=False)

    # --- factor correlations (Spearman) ---
    fact = ["d2y_bp", "d10y_bp", "dxy_day", "move_bp"]
    fact += [f"{lead}_{k}" for k in ["pre10", "rsi14", "vs200", "vol20", "dd252"]]
    fact += [f"{t}_{k}" for t in T_[1:] for k in ["pre10", "rsi14", "vs200"]]
    fact += MACRO_FACT
    C = []
    for wl, ws in cfg.windows.items():
        ev = sched[sched.date >= ws]
        for y in [f"{t}_{w}" for t in T_ for w in ["fomc_day", "post5", "post21"]]:
            for f in fact:
                z = ev[[f, y]].dropna()
                C.append(dict(window=wl, outcome=y, factor=f, n=len(z), rho=spear(z[f], z[y])))
    C = pd.DataFrame(C)
    C.to_csv(cfg.out / "factor_corr.csv", index=False)

    meta = dict(earnings_ticker=earn_t, n_full=int(len(sched)), n_focus=int(sched.in_focus.sum()),
                n_emergency=int((~F.scheduled).sum()),
                first_meeting=str(F.date.min().date()), last_meeting=str(F.date.max().date()),
                first_focus_meeting=str(sched[sched.in_focus].date.min().date()) if sched.in_focus.any() else None,
                intraday_since=str(F.loc[F[f"{lead}_reaction"].notna(), "date"].min().date())
                if f"{lead}_reaction" in F and F[f"{lead}_reaction"].notna().any() else None)
    (cfg.out / "meta.json").write_text(json.dumps(meta, indent=2))
    print(f"  {meta['n_full']} scheduled meetings {meta['first_meeting']} → {meta['last_meeting']}, "
          f"{meta['n_focus']} since {cfg.focus_start.date()}")
    return F
