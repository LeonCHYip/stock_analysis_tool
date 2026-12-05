"""Setup going into the next decision, and the closest historical analogs.

1. Today's setup (as of the run's end date) on the same factors as every past meeting, ranked against
   the eve of every scheduled meeting in the range.
2. Analog tables: every hike; meetings entered after a 10%+ slide in the lead ticker.
3. Reaction by market-read tone (2-year yield move): overall, for hikes, after a slide, and with the
   lead ticker below its 200-day average.

Writes out/current_state.json, analog_hikes.csv, analog_selloff.csv, scenario_buckets.csv.
"""
import json

import numpy as np
import pandas as pd

from common import load_close, load_fred, tech
from meetings import upcoming

TONES = ["hawkish", "neutral", "dovish"]


def run(cfg, F):
    S = F[F.scheduled].copy()
    close = load_close(cfg)
    r = close.pct_change(fill_method=None) * 100
    fred = load_fred(cfg)
    lead = cfg.lead

    # --- current setup: the last close stands in for the eve of the next meeting ---
    nxt = upcoming(cfg)
    cur = {"as_of": str(close.index[-1].date()),
           "next_meeting": str(nxt.announce.date()) if nxt is not None else None,
           "next_meeting_sep": bool(nxt.sep) if nxt is not None else None}
    for t in cfg.tickers:
        c = close[t].dropna()
        tk = tech(c, r[t]).iloc[-1]
        cur[f"{t}_close"] = c.iloc[-1]
        cur[f"{t}_pre10"] = (c.iloc[-1] / c.iloc[-11] - 1) * 100
        cur[f"{t}_pre5"] = (c.iloc[-1] / c.iloc[-6] - 1) * 100
        for k in ["rsi14", "vs50", "vs200", "dd252", "vol20"]:
            cur[f"{t}_{k}"] = tk[k]
        for k in ["pre10", "rsi14", "vs200", "dd252", "vol20"]:
            past = S[f"{t}_{k}"].dropna()
            cur[f"{t}_{k}_pctile"] = (past < cur[f"{t}_{k}"]).mean() * 100 if len(past) else np.nan
    cur["vix"] = close["VIX"].ffill().iloc[-1]
    g2 = fred["DGS2"].dropna()
    cur["dgs2"], cur["dgs2_date"] = g2.iloc[-1], str(g2.index[-1].date())
    cur["dgs2_chg_20d_bp"] = (g2.iloc[-1] - g2.iloc[-21]) * 100
    cur["dgs10"] = fred["DGS10"].dropna().iloc[-1]
    for k, sid in [("cpi_yoy", "CPIAUCSL"), ("core_cpi_yoy", "CPILFESL"), ("core_pce_yoy", "PCEPILFE")]:
        s = fred[sid].dropna()
        cur[k] = (s.iloc[-1] / s.iloc[-13] - 1) * 100
    u = fred["UNRATE"].dropna()
    cur["unrate"], cur["unrate_3m_chg"] = u.iloc[-1], u.iloc[-1] - u.iloc[-4]
    up = fred["DFEDTARU"].dropna()
    cur["upper"] = up.iloc[-1]
    cur["upper_since"] = str(up[up != up.iloc[-1]].index[-1].date()) if (up != up.iloc[-1]).any() else None
    cur["real_rate"] = cur["upper"] - cur["core_cpi_yoy"]
    cur = {k: (round(float(v), 3) if isinstance(v, (float, np.floating)) and not np.isnan(v) else
               None if isinstance(v, float) and np.isnan(v) else v) for k, v in cur.items()}
    (cfg.out / "current_state.json").write_text(json.dumps(cur, indent=2))

    cols = ["date", "decision", "move_bp", "sep", "phase", "d2y_bp", "tone_mkt", f"{lead}_pre10", f"{lead}_vs200",
            f"{lead}_dd252"] + [f"{t}_{w}" for t in cfg.tickers for w in ["fomc_day", "post1", "post5", "post21"]]
    S[S.decision == "hike"][cols].to_csv(cfg.out / "analog_hikes.csv", index=False)
    S[S[f"{lead}_pre10"] <= -10][cols].to_csv(cfg.out / "analog_selloff.csv", index=False)

    def summ(g, label):
        d = dict(bucket=label, n=len(g))
        for t in cfg.tickers:
            for w in ["fomc_day", "post1", "post5", "post21"]:
                x = g[f"{t}_{w}"].dropna()
                d[f"{t}_{w}_med"] = x.median() if len(x) else np.nan
                d[f"{t}_{w}_mean"] = x.mean() if len(x) else np.nan
                d[f"{t}_{w}_hit"] = (x > 0).mean() * 100 if len(x) else np.nan
                d[f"{t}_{w}_p10"] = x.quantile(0.1) if len(x) >= 5 else np.nan
                d[f"{t}_{w}_p90"] = x.quantile(0.9) if len(x) >= 5 else np.nan
        return d

    rows = []
    for name, short, g in [("All meetings", "All", S), ("Hikes", "Hikes", S[S.decision == "hike"]),
                           ("Cuts", "Cuts", S[S.decision == "cut"]),
                           (f"{lead} down 10%+ into meeting", "Slide", S[S[f"{lead}_pre10"] <= -10]),
                           (f"{lead} below 200-day", "Below 200", S[S[f"{lead}_vs200"] < 0])]:
        rows.append(summ(g, name))
        rows += [summ(g[g.tone_mkt == tone], f"{short} · {tone}") for tone in TONES]
    pd.DataFrame(rows).to_csv(cfg.out / "scenario_buckets.csv", index=False)
    return cur
