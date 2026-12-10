# Post-earnings pop + volume follow-through (Dec 2026)

Does a big earnings-reaction move plus a volume surge predict forward returns?

- Events: 35,086 earnings reports, 2,474 tickers (scan universe), 2023-01 to 2026-12.
- Reaction day: BMO = report day, AMC = next session. Move = close vs prior close;
  volume ratio = reaction-day volume / prior 20-day average. Price >= $3, $2M+ daily $ volume.
- Forward returns from the reaction-day close: 1d, 5d, 1m (21 sessions), 3m (63), 1y (252),
  minus SPY over the same window. Means winsorised 1/99%; t-stats on monthly cluster means.
- Survivorship bias: delisted names are absent, which flatters long-horizon small-cap results.

## Run

Export earnings_history, price_history and SPY prices to Parquet (read-only), then:

    uv run --no-project --with pandas,pyarrow,numpy python study/earnings_pop/run.py --data DIR --out DIR/out

## Findings (excess vs SPY: mean / median / % beating SPY)

| Group | n (1m) | 1m | 3m | 1y |
|---|---|---|---|---|
| All earnings events (baseline) | 34,639 | -0.2 / -0.8 / 46% | -1.2 / -2.9 / 42% | -0.3 / -8.5 / 40% |
| Pop >= 10% & vol >= 3x | 2,380 | +0.3 / -0.3 / 49% | -0.3 / -3.2 / 43% | +2.6 / -10.7 / 42% |
| Pop >= 20% & vol >= 5x | 487 | +1.5 / +0.6 / 51% | +1.1 / -2.6 / 45% | +8.8 / -8.7 / 44% |
| Pop >= 10% & vol >= 3x, $vol < 20M | 766 | +0.7 / 0.0 / 50% | +1.5 / -3.0 / 44% | +11.6 / -3.4 / 47% |
| Pop >= 10% & vol >= 3x, $vol >= 20M | 1,614 | +0.1 / -0.5 / 48% | -1.3 / -3.5 / 42% | -2.3 / -14.5 / 39% |
| Drop <= -10% & vol >= 3x | 2,399 | +0.3 / -0.7 / 47% | -0.1 / -2.5 / 45% | +3.2 / -10.2 / 43% |

Rank correlation of move size or volume ratio with any forward horizon: |rho| < 0.035.

Conclusion: in this universe and period, a big earnings move with a volume surge is not a
reliable signal. The only hint is in extreme pops (>= 20% on >= 5x volume): about +1.5%
excess over the next month (t ~2.4), with a coin-flip hit rate. Long-horizon means are
driven by a few huge winners; medians lag SPY like every other bucket.
