# FOMC study: how stocks trade around Fed decisions

How a set of tickers trades before, during and after FOMC decisions. For every scheduled
meeting in the date range it measures the run-up, the 2pm announcement window, the Fed day and
the 1-21 sessions after, and splits them by the decision (hike/cut/hold), the surprise (2-year
yield move, plus a hand-written news read where `labels.csv` has one), the technical setup on the
eve, the macro backdrop and earnings timing. It ends with today's setup going into the next
meeting and the base rates that match it.

Self-contained: prices and macro data come from Yahoo and FRED, and nothing in the app or its
DuckDB is touched.

## Run

```bash
cd study/fomc
uv run --with lxml python run.py                                   # SOXL and MU, 2016 → today
uv run --with lxml python run.py --tickers NVDA,AMD --start 2020-01-01 --end 2025-12-31
```

| Option | Default | Meaning |
|--------|---------|---------|
| `--tickers` | `SOXL,MU` | Yahoo symbols, comma-separated. The first is the lead and gets the detailed tables; the others get summary columns. QQQ is always added as a comparison. |
| `--start` | `2016-01-01` | First Fed day included. `meetings.py` lists decisions from 2016. |
| `--end` | today | Last price date used. Everything after it is ignored, so a past `--end` shows what the study looked like then. |
| `--focus-start` | `--end` minus 3 years | Start of the recent sub-sample shown next to the full range. |
| `--earnings` | the tickers | Tickers whose earnings dates are tracked (ETFs have none; `lxml` is needed for this step). |
| `--out` | `runs/<tickers>_<start>_<end>` | Run directory. |
| `--no-fetch` | off | Reuse the data already in the run directory instead of downloading. |

Each run writes to its own directory (ignored by git):

```
runs/SOXL-MU_2016-01-01_2026-12-05/
  config.json     the parameters
  data/           prices_daily.csv, prices_hourly.csv, fred.csv, earnings_dates.csv
  out/            meetings.csv, meeting_features.csv, paths, drift, group_stats, factor_corr,
                  intraday_summary, current_state.json, analog_*.csv, scenario_buckets.csv
  report.html     the interactive report
```

| File | Role |
|------|------|
| `run.py` | Command line; runs the steps below in order |
| `common.py` | `Config`, the comparison/backdrop tickers, FRED series, return windows, shared helpers |
| `fetch.py` | Yahoo daily + 60-minute bars, FRED, earnings dates |
| `meetings.py` | The FOMC calendar and the move at each meeting (from DFEDTARU) |
| `analyze.py` | Per-meeting features, paths, Fed-day vs any-day with bootstrap, group splits, factor correlations, intraday window |
| `scenarios.py` | Setup as of `--end` with percentiles vs past meetings, hike and slide analogs, base rates by decision and tone |
| `report.py` + `report_template.html` | Embeds the results into a single HTML page |
| `labels.csv` | Hand-written: pre-meeting pricing, news tone, summary and same-day events, Sep 2023 → Jul 2026 |

## Upkeep

- **New meetings.** Append each year's dates to `SCHEDULED` in `meetings.py` from the
  [Fed calendar](https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm) (`*` = dot-plot
  meeting). It runs through Nov 2027; the 2027 dates are tentative and the October 2027 meeting is a
  strategy review with no decision, so it is left out.
- **News labels.** Add a row to `labels.csv` after each meeting if you want the news read in the
  tables. Meetings without one simply show the 2-year yield read.

## Data notes

- Yahoo only serves about 730 days of 60-minute bars, so the announcement-window columns
  (“into 1:30pm”, “1:30 → close”) only exist for meetings in the last two years before the fetch.
  Re-fetching later drops the oldest meetings from those columns.
- Daily prices start about 14 months before `--start`, so the 200-day and 1-year features are
  defined for the first meeting. A ticker that listed later simply has blanks before its first
  year of trading.
- The 2-year yield move absorbs other same-day news (CPI on 12 Jun 2024, for example).

## Snapshot: SOXL and MU into the 16 Sep 2026 decision

`snapshots/2026-09-16_SOXL-MU.html` is the original write-up, with hand-written scenarios and
sources, built from prices through 14 Sep 2026. `run.py --tickers SOXL,MU --end 2026-09-14
--focus-start 2023-09-15 --earnings MU,NVDA` reproduces its numbers (apart from the Jan 2016
trend split, which now has enough price history). Its findings:

- **Fed days are louder, not directional.** SOXL's 1:30pm-to-close move on Fed days had a median of
  2.7%, versus 1.2% on other afternoons, and averaged about zero. Over the full day, SOXL averaged
  +1.3% on Fed days since 2016 (any day: +0.4%), but that beat only 91% of random draws, so it isn't
  conclusive.
- **Moves reverse.** Since Sep 2023, SOXL's Fed-day return had a rank correlation of −0.40 with the
  next 5 days (−0.14 since 2016).
- **Hikes are the one clear split.** After the 19 hikes, SOXL's median next 21 days was −8.5% (42%
  higher). After holds it was +7.8%, and after cuts +9.6%. MU was far less sensitive (+2.3% after hikes).
- **Market-read tone matters more than the decision label.** When the 2-year yield rose 4bp or more
  (18 meetings), SOXL's median month was −0.6% (44% up). When it fell 4bp or more, the median was +7.2%.
- **Weak factor links.** Over ten years, no technical or macro factor on the eve of a meeting (RSI,
  200-day, VIX, core inflation, real rate, unemployment trend) reached a rank correlation of ±0.25
  with the next 5 or 21 days.
- **Entering after a slide:** when SOXL fell 10%+ in the 10 days before a meeting (13 cases), the
  next 5 days had a median of +7.1% (69% up), but the next 21 days −5.7%.
