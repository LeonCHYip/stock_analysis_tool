"""Build the MU earnings event panel: returns at 1d/5d/21d/63d/252d + pre-print features.

Day T = last close before the news (MU reports after the close, so T = report day).
Horizons are counted from the T close, so every horizon includes the reaction day:
  r_1d = T -> T+1, r_5d = T -> T+5, r_21d (~30 calendar days), r_63d (~90), r_252d (~1y).
Also post-reaction drift (from the T+1 close) and excess returns vs SOXX (SMH before
SOXX history exists) and SPY.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "mu_earnings" / "ext"))
from features import indicator_frame  # noqa: E402

DATA = HERE / "data"
H = {"1d": 1, "5d": 5, "30d": 21, "90d": 63, "1y": 252}


def load():
    px = pd.read_csv(DATA / "prices.csv", parse_dates=["date"])
    return {t: g.sort_values("date").set_index("date") for t, g in px.groupby("ticker")}


def earnings_dates(mu_idx):
    """Calendar dates of MU reports, from yfinance (+ hour) with SEC 8-K Item 2.02 backfill."""
    out = []
    yf = DATA / "earnings_yf.csv"
    if yf.exists():
        e = pd.read_csv(yf)
        e = e[e.eps_act.notna()]                      # drop upcoming
        ts = pd.to_datetime(e.ts.str[:19])
        for t, est, act, sp in zip(ts, e.eps_est, e.eps_act, e.surprise_pct):
            out.append({"day": t.normalize(), "hour": t.hour, "src": "yf",
                        "eps_est": est, "eps_act": act, "eps_surp": sp})
    sec = DATA / "earnings_sec.csv"
    if sec.exists():
        s = pd.read_csv(sec)
        acc = pd.to_datetime(s.accepted.str[:19])     # acceptance timestamp (ET-ish, as published)
        for a, fd in zip(acc, pd.to_datetime(s.filing_date)):
            out.append({"day": fd.normalize(), "hour": a.hour, "src": "sec"})
    ev = pd.DataFrame(out)
    if (ev.src == "yf").any():                        # SEC only backfills before Yahoo's history
        first_yf = ev.loc[ev.src == "yf", "day"].min()
        ev = ev[(ev.src == "yf") | (ev.day < first_yf - pd.Timedelta(days=20))]
    ev = ev.sort_values(["day", "src"], ascending=[True, False])
    # merge: keep yf rows, add SEC rows that are > 20 days from any yf row
    keep = []
    for _, r in ev.iterrows():
        if keep and abs((r.day - keep[-1]["day"]).days) <= 20:
            if keep[-1]["src"] == "sec" and r.src == "yf":
                keep[-1] = r.to_dict()
            continue
        keep.append(r.to_dict())
    ev = pd.DataFrame(keep)
    ev = ev[(ev.day >= mu_idx[0] + pd.Timedelta(days=400)) & (ev.day <= mu_idx[-1])]
    return ev.reset_index(drop=True)


def main():
    P = load()
    mu = P["MU"]
    idx = mu.index
    c = mu.close
    sox = P["SOXX"].close.reindex(idx)
    smh = P["SMH"].close.reindex(idx) if "SMH" in P else sox
    spy = P["SPY"].close.reindex(idx)

    F = {"mu": indicator_frame(mu)}
    for t in ("SOXX", "SOXL", "QQQ", "SPY", "SMH"):
        if t in P:
            F[t.lower()] = indicator_frame(P[t]).reindex(idx)
    vix = P["VIX"].close.reindex(idx) if "VIX" in P else pd.Series(np.nan, idx)

    def fwd(s, i0, i1):
        if i0 < 0 or i1 >= len(s):
            return np.nan
        a, b = s.iloc[i0], s.iloc[i1]
        return (b / a - 1) * 100 if pd.notna(a) and pd.notna(b) else np.nan

    def sector_fwd(i0, i1):
        r = fwd(sox, i0, i1)
        return r if pd.notna(r) else fwd(smh, i0, i1)

    ev = earnings_dates(idx)
    rows = []
    for _, e in ev.iterrows():
        i = idx.searchsorted(e.day)
        if i >= len(idx):
            continue
        on_day = idx[i] == e.day
        if e.hour < 9 and e.hour != 0:                # pre-market release: T is the prior close
            T = i - 1
        elif e.hour in (0, 12) or not on_day:          # unknown time: pick the bigger move
            a, b = abs(fwd(c, i - 1, i)), abs(fwd(c, i, i + 1))
            T = i if (on_day and b >= a) else i - 1
        else:
            T = i if on_day else i - 1
        r = {"date": idx[T], "src": e.src, "eps_est": e.get("eps_est"), "eps_act": e.get("eps_act"),
             "eps_surp": e.get("eps_surp")}
        r["gap"] = (mu.open.iloc[T + 1] / c.iloc[T] - 1) * 100 if T + 1 < len(c) else np.nan
        for k, n in H.items():
            r[f"r_{k}"] = fwd(c, T, T + n)
            r[f"sox_{k}"] = sector_fwd(T, T + n)
            r[f"spy_{k}"] = fwd(spy, T, T + n)
            r[f"xs_{k}"] = r[f"r_{k}"] - r[f"sox_{k}"]
            r[f"xspy_{k}"] = r[f"r_{k}"] - r[f"spy_{k}"]
            if n > 1:
                r[f"drift_{k}"] = fwd(c, T + 1, T + n)    # after the reaction day
        # features at T close
        m = F["mu"].iloc[T]
        for col in ("rsi14", "rsi2", "vs_sma20", "vs_sma50", "vs_sma200", "ret_5d", "ret_21d", "ret_63d",
                    "ret_252d", "vs_52wh", "rvol20", "atrp", "bb_width_rank", "ma_stack", "sma200_slope",
                    "vol_5_50", "macd_hist_p", "adx"):
            r[f"mu_{col}"] = m[col]
        for t in ("soxx", "soxl", "qqq", "spy"):
            if t not in F:
                continue
            f = F[t].iloc[T]
            if t == "soxx" and pd.isna(f.rsi14) and "smh" in F:
                f = F["smh"].iloc[T]                   # SMH stands in before SOXX data
            for col in ("rsi14", "vs_sma50", "vs_sma200", "ret_21d", "ret_63d", "vs_52wh"):
                r[f"{t}_{col}"] = f[col]
        r["vix"] = vix.iloc[T]
        r["rs_21d"] = r["mu_ret_21d"] - r["soxx_ret_21d"]
        r["rs_63d"] = r["mu_ret_63d"] - r["soxx_ret_63d"]
        r["day_T_move"] = fwd(c, T - 1, T)
        rows.append(r)
    df = pd.DataFrame(rows).drop_duplicates("date").reset_index(drop=True)
    df["prev_r_1d"] = df.r_1d.shift()
    df.to_csv(HERE / "panel.csv", index=False)
    print(f"{len(df)} events {df.date.min().date()} -> {df.date.max().date()}")
    print("reaction day bigger than day T in", f"{np.mean(df.r_1d.abs() > df.day_T_move.abs()):.0%}", "of events")
    gaps = df.date.diff().dt.days.dropna()
    print("days between events: min", gaps.min(), "max", gaps.max())
    print(df[["date", "src", "r_1d", "day_T_move"]].tail(8).to_string(index=False))


if __name__ == "__main__":
    main()
