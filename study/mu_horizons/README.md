# MU post-earnings horizons (1d / 5d / 30d / 90d / 1y)

99 Micron earnings reports, Mar 2002 – Sep 2026 (Yahoo dates, checked against SEC 8-K Item 2.02 filings).
All reports are after the close except Jun 2002, so returns run from the report-day close (T).
30d = 21 trading sessions, 90d = 63, 1y = 252. "vs SOXX" uses SMH before SOXX history exists.

Reproduce: `fetch.py` (needs Yahoo/SEC access) -> `build.py` -> `analyze.py` -> `momentum_check.py`.
Raw data is on branch `claude/project-thread-gn13s7` under `data/` (CSV is gitignored here).

## Returns by horizon

| Horizon | Mean | Median | % up | Mean vs SOXX | Median vs SOXX | Any-day MU median, same window |
|---|---|---|---|---|---|---|
| 1d | −0.4% | −1.6% | 41% | −0.5% | −0.9% | 0.0% |
| 5d | −0.7% | −2.3% | 42% | −1.0% | −1.8% | +0.3% |
| 30d | +1.5% | −0.3% | 49% | +0.4% | −0.4% | +1.4% |
| 90d | +7.0% | +3.8% | 60% | +2.3% | −0.5% | +4.6% |
| 1y | +42.1% | +11.7% | 57% | +21.8% | −5.4% | +10.1% |

None of the horizons differs significantly from a random MU window of the same length
(p 0.19–0.95, HAC standard errors for the overlapping 90d/1y windows). The 1-day move is large
(average absolute move 6.3%) but has no direction on average. The 1y mean is pulled up by a few
few huge runs (reports from late 2024 to late 2025 gained 167–792% over the next year; Dec 2008 +323%; late 2012 +193–227%); the median is close to MU's normal yearly drift.

## Pre-earnings conditions

Spearman rho of 34 conditions against each horizon, with p-values from a circular-shift null
(keeps the overlap autocorrelation) and Benjamini–Hochberg correction across the 34 per horizon.

- **Only the 90-day horizon has effects that survive multiple testing (q ≈ 0.05):** MU momentum
  going into the print. 21d run-up (rho +0.39), MA stack (+0.34), RSI(14) (+0.32), % vs 50DMA (+0.32),
  MU minus SOXX over 21d (+0.30), SOXX above its 200DMA (+0.29). All keep their sign in both halves
  of the sample, and they hold against SOXX too (excess return), so it is not just sector beta.
- **This is stronger than MU's normal momentum.** On any day, the 21d run-up vs the next 63 days
  has rho ≈ +0.15. Random sets of 98 non-earnings days reached the earnings-day +0.37 only 0.6% of the
  time. Median 90d return: top run-up tercile +22%, bottom tercile −9%.
- **1d / 5d / 30d: nothing survives correction.** The best is a reversal from the last print: a big
  move last quarter leans the opposite way this quarter (rho −0.33 at 1d, p 0.01, q 0.37).
  SOXX/SOXL/SPY 21d returns lean positive for 30d excess return (rho ≈ +0.3, q 0.24). EPS surprise,
  VIX, QQQ/SPY RSI: no meaningful link at any horizon.
- **1y: no condition is significant** (best rho +0.28, q 0.96). Only ~24 independent years.
- **Interactions are not significant.** MU RSI × SOXX trend, MU run-up × SOXX trend, reaction
  direction × SOXX trend: interaction-term p-values 0.03–0.91 across 15 tests, i.e. what you'd expect
  by chance. The effects add up; they don't multiply. Some cells have n = 2–9.
- **The reaction day does not predict the drift after it** (rho −0.03 to +0.06 at every horizon).

## Into the 17 Dec 2026 report (data to 14 Dec)

MU RSI 50 (middle tercile), 21d −7.4% (bottom tercile), 7% under its 200DMA; SOXX 20% under its
200DMA (bottom tercile); SPY RSI 34, VIX 24.6. Historically that is the weak bucket for the
90-day window (bottom 21d run-up tercile: median −9%, mean −3.5%, n = 33). That is a tilt with
a lot of spread, not a forecast.

Plots: `out/1_distributions.png` … `out/7_top_factor_scatter.png`; tables in `out/*.csv` (gitignored)
and `out/REPORT.txt`.
