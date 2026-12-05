"""Run the FOMC study end to end: fetch → meetings → analyze → scenarios → report.

    cd study/fomc
    uv run --with lxml python run.py --tickers SOXL,MU
    uv run --with lxml python run.py --tickers NVDA,AMD,QQQ --start 2020-01-01 --end 2025-12-31

Each run writes to runs/<tickers>_<start>_<end>/ (data/, out/, report.html, config.json).
"""
import argparse
import re

import pandas as pd

from common import HERE, Config


def parse(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tickers", default="SOXL,MU",
                    help="comma-separated Yahoo symbols; the first gets the detailed tables (default SOXL,MU)")
    ap.add_argument("--start", default="2016-01-01", help="first Fed day to include (earliest 2016-01-01)")
    ap.add_argument("--end", default=None, help="last price date to use (default: today)")
    ap.add_argument("--focus-start", default=None,
                    help="start of the recent sub-sample shown alongside the full range (default: 3 years before --end)")
    ap.add_argument("--earnings", default=None,
                    help="comma-separated tickers whose earnings dates to track (default: the study tickers; ETFs have none)")
    ap.add_argument("--out", default=None, help="run directory (default runs/<tickers>_<start>_<end>)")
    ap.add_argument("--no-fetch", action="store_true", help="reuse the data already in the run directory")
    a = ap.parse_args(argv)

    from meetings import FIRST_MEETING
    tickers = [t.strip().upper() for t in a.tickers.split(",") if t.strip()]
    if not tickers:
        ap.error("--tickers is empty")
    end = pd.Timestamp(a.end) if a.end else pd.Timestamp.today().normalize()
    start = pd.Timestamp(a.start)
    if start < FIRST_MEETING:
        ap.error(f"--start must be on or after {FIRST_MEETING.date()}: meetings.py lists decisions from then")
    if start >= end:
        ap.error("--start must be before --end")
    focus = pd.Timestamp(a.focus_start) if a.focus_start else end - pd.DateOffset(years=3)
    focus = max(focus, start)
    earnings = [t.strip().upper() for t in a.earnings.split(",")] if a.earnings else tickers
    slug = re.sub(r"[^A-Za-z0-9]+", "-", "-".join(tickers)).strip("-")
    run_dir = HERE / (a.out or f"runs/{slug}_{start.date()}_{end.date()}")
    return Config(tickers=tickers, start=start, end=end, focus_start=focus, earnings=earnings, run_dir=run_dir), a


def main(argv=None):
    cfg, a = parse(argv)
    import analyze, fetch, meetings, report, scenarios
    from common import load_fred
    cfg.save()
    cfg.out.mkdir(parents=True, exist_ok=True)
    print(f"FOMC study: {', '.join(cfg.tickers)} · {cfg.start.date()} → {cfg.end.date()} "
          f"(focus from {cfg.focus_start.date()}) · {cfg.run_dir.relative_to(HERE)}")
    if a.no_fetch:
        if not (cfg.data / "prices_daily.csv").exists():
            raise SystemExit(f"--no-fetch: no data in {cfg.data}")
    else:
        fetch.run(cfg)
    print("Meetings"); meet = meetings.build(cfg, load_fred(cfg))
    print("Analysis"); F = analyze.run(cfg, meet)
    print("Setup and analogs"); scenarios.run(cfg, F)
    print("Report"); report.run(cfg)


if __name__ == "__main__":
    main()
