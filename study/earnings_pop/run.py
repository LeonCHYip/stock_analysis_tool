"""Post-earnings move + volume event study.

Question: after an earnings report, does a big price move on the reaction day,
together with a big volume surge, predict the stock's forward return over
1d / 5d / 1m (21 sessions) / 3m (63) / 1y (252)?

Inputs (Parquet exported read-only from stock_analysis_v2.duckdb):
  earnings_history.parquet, price_history.parquet, etf_prices.parquet (SPY)

Usage:
  python study/earnings_pop/run.py --data DIR --out DIR
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

HORIZONS = {"1d": 1, "5d": 5, "1m": 21, "3m": 63, "1y": 252}
MOVE_BINS = [-np.inf, -0.15, -0.08, -0.03, 0.03, 0.08, 0.15, np.inf]
MOVE_LABELS = ["<-15%", "-15..-8%", "-8..-3%", "-3..+3%", "+3..+8%", "+8..+15%", ">+15%"]
VOL_BINS = [0, 1.5, 3, 5, np.inf]
VOL_LABELS = ["<1.5x", "1.5-3x", "3-5x", ">5x"]
MIN_PRICE = 3.0          # skip penny stocks
MIN_DOLLAR_VOL = 2e6     # 20d avg dollar volume before the event


def load_prices(data: Path) -> tuple[pd.DataFrame, pd.Series]:
    ph = pd.read_parquet(data / "price_history.parquet")
    ph["date"] = pd.to_datetime(ph["date"])
    ph = ph.dropna(subset=["close"]).sort_values(["ticker", "date"])
    ph["px"] = ph["adj_close"].fillna(ph["close"])
    etf_path = data / "etf_prices.parquet"
    if etf_path.exists():
        etf = pd.read_parquet(etf_path)
        etf.columns = [str(c) for c in etf.columns]
        tcol = next(c for c in etf.columns if c.lower() == "ticker")
        dcol = next(c for c in etf.columns if c.lower() == "date")
        pcol = next(c for c in etf.columns if c.lower().replace(" ", "_") == "adj_close")
        spy = etf[etf[tcol] == "SPY"].set_index(pd.to_datetime(etf.loc[etf[tcol] == "SPY", dcol]))[pcol]
    else:
        spy = ph[ph.ticker == "SPY"].set_index("date")["px"]
    spy.index = spy.index.tz_localize(None) if spy.index.tz is not None else spy.index
    spy = spy.sort_index()
    spy = spy[~spy.index.duplicated()]
    return ph, spy


def build_events(eh: pd.DataFrame, ph: pd.DataFrame, spy: pd.Series) -> pd.DataFrame:
    eh = eh.copy()
    eh["earnings_date"] = pd.to_datetime(eh["earnings_date"])
    rows = []
    spy_idx = spy.index
    for tkr, g in ph.groupby("ticker", sort=False):
        e = eh[eh.ticker == tkr]
        if e.empty or len(g) < 60:
            continue
        g = g.reset_index(drop=True)
        dates = g["date"].values
        px = g["px"].values
        op = g["open"].values * (g["px"] / g["close"]).values  # adjust open
        vol = g["volume"].values.astype(float)
        close = g["close"].values
        for _, ev in e.iterrows():
            d = np.datetime64(ev.earnings_date)
            # reaction day: BMO -> earnings day itself; AMC -> next session
            i = np.searchsorted(dates, d, side="left")
            if ev.earnings_time == "AMC":
                if i < len(dates) and dates[i] == d:
                    i += 1
            if i >= len(dates) or i < 22:
                continue
            # guard: reaction day must be within 4 calendar days of the report
            if (dates[i] - d) > np.timedelta64(4, "D"):
                continue
            prev = i - 1
            base_vol = vol[i - 21:i - 1]
            if np.isnan(base_vol).all() or np.nanmean(base_vol) <= 0:
                continue
            avg_vol = np.nanmean(base_vol)
            if close[prev] < MIN_PRICE or avg_vol * close[prev] < MIN_DOLLAR_VOL:
                continue
            r = {
                "ticker": tkr,
                "earnings_date": ev.earnings_date,
                "earnings_time": ev.earnings_time,
                "react_date": pd.Timestamp(dates[i]),
                "move": px[i] / px[prev] - 1,
                "gap": op[i] / px[prev] - 1,
                "vol_ratio": vol[i] / avg_vol,
                "eps_sur": ev.get("eps_sur"),
                "rev_sur": ev.get("rev_sur"),
                "pre_20d": px[prev] / px[i - 21] - 1,
                "dollar_vol_m": avg_vol * close[prev] / 1e6,
            }
            # forward returns from reaction-day close
            s0 = spy.asof(pd.Timestamp(dates[i]))
            for h, n in HORIZONS.items():
                j = i + n
                if j < len(dates):
                    fr = px[j] / px[i] - 1
                    s1 = spy.asof(pd.Timestamp(dates[j]))
                    r[f"r_{h}"] = fr
                    r[f"x_{h}"] = fr - (s1 / s0 - 1) if pd.notna(s0) and pd.notna(s1) else np.nan
                    # did it hold the pop/drop? max drawdown style flag not needed
                else:
                    r[f"r_{h}"] = np.nan
                    r[f"x_{h}"] = np.nan
            rows.append(r)
    ev = pd.DataFrame(rows)
    ev["move_b"] = pd.cut(ev["move"], MOVE_BINS, labels=MOVE_LABELS)
    ev["vol_b"] = pd.cut(ev["vol_ratio"], VOL_BINS, labels=VOL_LABELS)
    return ev


def winsor(s: pd.Series, q=0.01) -> pd.Series:
    lo, hi = s.quantile(q), s.quantile(1 - q)
    return s.clip(lo, hi)


def summarise(df: pd.DataFrame, by: list[str], base: pd.DataFrame) -> pd.DataFrame:
    out = []
    for key, g in df.groupby(by, observed=True):
        key = key if isinstance(key, tuple) else (key,)
        row = dict(zip(by, key))
        for h in HORIZONS:
            x = g[f"x_{h}"].dropna()
            r = g[f"r_{h}"].dropna()
            row[f"n_{h}"] = len(x)
            if len(x) < 5:
                continue
            xw = x.clip(base[f"x_{h}"].quantile(0.01), base[f"x_{h}"].quantile(0.99))
            row[f"mean_x_{h}"] = xw.mean()
            row[f"med_x_{h}"] = x.median()
            row[f"hit_x_{h}"] = (x > 0).mean()
            row[f"hit_r_{h}"] = (r > 0).mean()
            # standard error clustered by reaction month (events cluster in time)
            m = g.loc[x.index, "react_date"].dt.to_period("M")
            cm = xw.groupby(m).mean()
            row[f"t_{h}"] = cm.mean() / (cm.std(ddof=1) / np.sqrt(len(cm))) if len(cm) > 2 else np.nan
        out.append(row)
    return pd.DataFrame(out)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)

    eh = pd.read_parquet(a.data / "earnings_history.parquet")
    ph, spy = load_prices(a.data)
    ev = build_events(eh, ph, spy)
    ev.to_parquet(a.out / "events.parquet")

    tables = {
        "all": summarise(ev.assign(all="all"), ["all"], ev),
        "by_move": summarise(ev, ["move_b"], ev),
        "by_vol": summarise(ev, ["vol_b"], ev),
        "move_x_vol": summarise(ev, ["move_b", "vol_b"], ev),
    }
    for k, t in tables.items():
        t.to_csv(a.out / f"{k}.csv", index=False)
    meta = {
        "events": len(ev),
        "tickers": int(ev.ticker.nunique()),
        "first": str(ev.react_date.min().date()),
        "last": str(ev.react_date.max().date()),
    }
    (a.out / "meta.json").write_text(json.dumps(meta, indent=2))
    print(meta)
    report(ev, tables, a.out)


def fmt_table(t: pd.DataFrame, keys: list[str], hs=("1d", "5d", "1m", "3m", "1y")) -> str:
    lines = []
    hdr = " | ".join(keys) + " | " + " | ".join(f"{h} n / mean xs / med xs / hit>SPY / t" for h in hs)
    lines.append(hdr)
    for _, r in t.iterrows():
        cells = [str(r[k]) for k in keys]
        for h in hs:
            if pd.isna(r.get(f"mean_x_{h}")):
                cells.append(f"{int(r.get(f'n_{h}', 0))} / -")
            else:
                cells.append(f"{int(r[f'n_{h}'])} / {r[f'mean_x_{h}']*100:+.1f}% / {r[f'med_x_{h}']*100:+.1f}% / "
                             f"{r[f'hit_x_{h}']*100:.0f}% / {r[f't_{h}']:.1f}")
        lines.append(" | ".join(cells))
    return "\n".join(lines)


def report(ev: pd.DataFrame, tables: dict, out: Path) -> None:
    parts = []
    for k, keys in [("all", ["all"]), ("by_move", ["move_b"]), ("by_vol", ["vol_b"]), ("move_x_vol", ["move_b", "vol_b"])]:
        parts.append(f"## {k}\n" + fmt_table(tables[k], keys))
    # "big pop" definitions
    defs = {
        "pop>=10% & vol>=3x": (ev.move >= 0.10) & (ev.vol_ratio >= 3),
        "pop>=10% & vol<3x": (ev.move >= 0.10) & (ev.vol_ratio < 3),
        "pop>=20% & vol>=5x": (ev.move >= 0.20) & (ev.vol_ratio >= 5),
        "drop<=-10% & vol>=3x": (ev.move <= -0.10) & (ev.vol_ratio >= 3),
        "drop<=-20% & vol>=5x": (ev.move <= -0.20) & (ev.vol_ratio >= 5),
        "pop>=10% & vol>=3x & gap>=5% & closed>=gap": (ev.move >= 0.10) & (ev.vol_ratio >= 3) & (ev.gap >= 0.05) & (ev.move >= ev.gap),
        "pop>=10% & vol>=3x & faded (close<gap)": (ev.move >= 0.10) & (ev.vol_ratio >= 3) & (ev.move < ev.gap),
        "pop>=10% & vol>=3x & pre20d<0": (ev.move >= 0.10) & (ev.vol_ratio >= 3) & (ev.pre_20d < 0),
        "pop>=10% & vol>=3x & pre20d>=0": (ev.move >= 0.10) & (ev.vol_ratio >= 3) & (ev.pre_20d >= 0),
        "pop>=10% & vol>=3x & $vol<20M": (ev.move >= 0.10) & (ev.vol_ratio >= 3) & (ev.dollar_vol_m < 20),
        "pop>=10% & vol>=3x & $vol>=20M": (ev.move >= 0.10) & (ev.vol_ratio >= 3) & (ev.dollar_vol_m >= 20),
    }
    ev2 = ev.copy()
    rows = []
    for name, m in defs.items():
        t = summarise(ev2[m].assign(rule=name), ["rule"], ev)
        rows.append(t)
    rules = pd.concat(rows, ignore_index=True)
    rules.to_csv(out / "rules.csv", index=False)
    parts.append("## rules\n" + fmt_table(rules, ["rule"]))
    # by year for the headline rule
    m = (ev.move >= 0.10) & (ev.vol_ratio >= 3)
    by_year = summarise(ev[m].assign(yr=ev.react_date.dt.year), ["yr"], ev)
    by_year.to_csv(out / "pop_by_year.csv", index=False)
    parts.append("## pop>=10% & vol>=3x by year\n" + fmt_table(by_year, ["yr"]))
    # rank correlation of move and vol_ratio with forward excess returns
    corr = []
    for h in HORIZONS:
        d = ev[["move", "vol_ratio", f"x_{h}"]].dropna()
        corr.append(f"{h}: n={len(d)} spearman(move)={d['move'].corr(d[f'x_{h}'], method='spearman'):+.3f} "
                    f"spearman(vol)={d['vol_ratio'].corr(d[f'x_{h}'], method='spearman'):+.3f} "
                    f"spearman(move|up, vol)={d[d.move>0]['vol_ratio'].corr(d[d.move>0][f'x_{h}'], method='spearman'):+.3f}")
    parts.append("## rank correlations\n" + "\n".join(corr))
    # XERS check
    xe = ev[ev.ticker == "XERS"].sort_values("react_date").tail(6)
    cols = ["ticker", "earnings_date", "earnings_time", "react_date", "move", "gap", "vol_ratio"] + [f"r_{h}" for h in HORIZONS] + [f"x_{h}" for h in HORIZONS]
    parts.append("## XERS\n" + xe[cols].to_string(index=False, float_format=lambda v: f"{v:+.3f}"))
    # top recent big pops still running (no 1y yet)
    txt = "\n\n".join(parts)
    (out / "REPORT.txt").write_text(txt)
    print(txt)


if __name__ == "__main__":
    main()
