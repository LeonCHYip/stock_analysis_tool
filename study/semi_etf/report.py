"""Build semi_etf_study.html by embedding the out/*.csv results into report_template.html."""
import json

import numpy as np
import pandas as pd

from common import HERE, OUT


def rec(df, digits=4):
    return json.loads(df.to_json(orient="records", double_precision=digits, date_format="iso"))


def r4(v):
    return None if v is None or (isinstance(v, float) and not np.isfinite(v)) else round(float(v), 4)


pf = pd.read_csv(OUT / "perf.csv")
for c in ["start", "end", "dd_peak", "dd_trough", "dd_recovered"]:
    pf[c] = pf[c].astype(str).str[:10].replace("NaT", None)

eq = pd.read_csv(OUT / "equity.csv", index_col=0, parse_dates=True)
eq = eq[eq.notna().any(axis=1)]
equity = dict(dates=[d.strftime("%Y-%m-%d") for d in eq.index],
              series={c: [None if not np.isfinite(v) else float(f"{v:.5g}") for v in eq[c]] for c in eq.columns})

yrs = pd.read_csv(OUT / "years.csv")
dec = pd.read_csv(OUT / "lev_decay.csv", parse_dates=["date"])
dec = dec[dec.groupby("series").cumcount() % 21 == 0]
dec["date"] = dec.date.dt.strftime("%Y-%m-%d")
rr = pd.read_csv(OUT / "rel_rolling.csv")
rr["date"] = rr.date.str[:10]

data = dict(
    asof=str(eq.index[-1].date()),
    perf=rec(pf),
    equity=equity,
    dd=rec(pd.read_csv(OUT / "dd_episodes.csv").assign(
        peak=lambda d: d.peak.str[:10], trough=lambda d: d.trough.str[:10],
        recovered=lambda d: d.recovered.astype(str).str[:10].replace("nan", None))),
    years=json.loads(yrs.to_json(orient="split", double_precision=4)),
    rolling3y=rec(pd.read_csv(OUT / "rolling3y.csv")),
    pairs=rec(pd.read_csv(OUT / "rel_pairs.csv").assign(start=lambda d: d.start.str[:10])),
    rel_rolling={p: dict(dates=g.date.tolist(), v=[r4(x) for x in g.rel_1y]) for p, g in rr.groupby("pair")},
    rel_regime=rec(pd.read_csv(OUT / "rel_regime.csv")),
    trend_era=rec(pd.read_csv(OUT / "trend_by_era.csv")),
    lev_cal=rec(pd.read_csv(OUT / "lev_calibration.csv")),
    lev_track=rec(pd.read_csv(OUT / "lev_tracking.csv")),
    lev_decay=rec(dec[["date", "series", "vol", "shortfall", "base_1y", "lev_1y"]]),
    lev_fit=rec(pd.read_csv(OUT / "lev_decay_fit.csv")),
    lev_be=rec(pd.read_csv(OUT / "lev_breakeven.csv")),
    lev_vol=rec(pd.read_csv(OUT / "lev_by_vol.csv")),
)
tpl = (HERE / "report_template.html").read_text()
out = HERE / "semi_etf_study.html"
out.write_text(tpl.replace("/*__DATA__*/null", json.dumps(data, allow_nan=False)))
print(f"wrote {out} ({out.stat().st_size / 1024:.0f} KB)")
