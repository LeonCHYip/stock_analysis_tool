"""Build <run_dir>/report.html by embedding the run's out/*.csv results into report_template.html."""
import json

import pandas as pd

from common import BENCH, HERE, PATH_K, load_close


def rec(df, digits=4):
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c] = df[c].dt.strftime("%Y-%m-%d")
    return json.loads(df.to_json(orient="records", double_precision=digits))


def _csv(cfg, name, **kw):
    p = cfg.out / f"{name}.csv"
    try:
        return pd.read_csv(p, **kw)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


def run(cfg):
    F = pd.read_csv(cfg.out / "meeting_features.csv", parse_dates=["date"])
    assets = list(dict.fromkeys(cfg.tickers + [BENCH]))

    # average / median path around the meeting, by decision type, plus an any-day baseline
    P = pd.read_csv(cfg.out / "paths.csv", parse_dates=["date"]).merge(F[["date", "decision", "scheduled"]], on="date")
    P = P[P.scheduled]
    parts = []
    for wl, ws in cfg.windows.items():
        pw = P[P.date >= ws]
        for grp in ["all", "hike", "cut", "hold"]:
            g = pw if grp == "all" else pw[pw.decision == grp]
            if g.empty:
                continue
            a = g.groupby(["asset", "k"]).ret.agg(["mean", "median", "count"]).reset_index()
            a["window"], a["group"] = wl, grp
            parts.append(a)
    close = load_close(cfg)
    for wl, ws in cfg.windows.items():
        days = (close.index >= ws) & (close.index <= cfg.end)
        for t in assets:
            for k in PATH_K:
                v = ((close[t].shift(-k) / close[t].shift(1) - 1) * 100)[days].dropna()
                parts.append(pd.DataFrame([dict(asset=t, k=k, mean=v.mean(), median=v.median(), count=len(v),
                                                window=wl, group="baseline")]))
    paths = pd.concat(parts, ignore_index=True)

    per_t = [f"{t}_{w}" for t in cfg.tickers for w in
             ["pre5", "pre10", "day_before", "morning", "reaction", "fomc_day", "post1", "post5", "post21", "vs200", "dd252"]]
    mcols = ["date", "scheduled", "decision", "move_bp", "upper_after", "sep", "phase", "d2y_bp", "d10y_bp", "tone_mkt",
             "tone_hand", "priced", "decision_surprise", "summary", "same_day_events", "vix_prev", "core_pce_yoy",
             "in_focus"] + per_t + [c for c in F.columns if c.endswith("_earn_gap_days")]
    meta = json.loads((cfg.out / "meta.json").read_text())
    data = dict(
        config=dict(tickers=cfg.tickers, lead=cfg.lead, bench=BENCH, start=str(cfg.start.date()), end=str(cfg.end.date()),
                    focus_start=str(cfg.focus_start.date()), **meta),
        meetings=rec(F[[c for c in mcols if c in F.columns]]),
        paths=rec(paths),
        drift=rec(_csv(cfg, "drift")),
        groups=rec(_csv(cfg, "group_stats")),
        corr=rec(_csv(cfg, "factor_corr")),
        hikes=rec(_csv(cfg, "analog_hikes", parse_dates=["date"])),
        buckets=rec(_csv(cfg, "scenario_buckets")),
        intraday=rec(_csv(cfg, "intraday_summary")),
        current=json.loads((cfg.out / "current_state.json").read_text()),
    )
    tpl = (HERE / "report_template.html").read_text()
    title = " and ".join([", ".join(cfg.tickers[:-1]), cfg.tickers[-1]] if len(cfg.tickers) > 1 else cfg.tickers)
    html = tpl.replace("/*__DATA__*/null", json.dumps(data, allow_nan=False)).replace("__TITLE__", f"{title} on Fed days")
    out = cfg.run_dir / "report.html"
    out.write_text(html)
    print(f"  wrote {out} ({out.stat().st_size / 1024:.0f} KB)")
    return out
