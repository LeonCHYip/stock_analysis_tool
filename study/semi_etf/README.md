# Semiconductor ETF study

Semiconductor cycle research in five parts. **Part 1 (this folder so far): universe,
performance, drawdowns, relative performance, leverage decay.** Parts 3–5 (regimes,
cycle indicators, signals) will build on `common.load()`.

Read-only with respect to the app: all prices from Yahoo, macro from FRED.

## Run order

```bash
cd study/semi_etf
uv run python fetch.py      # prices.csv (Yahoo, full history), fred.csv
uv run python leverage.py   # out/lev_*.csv  — calibrates LEV_COST (set it in common.py)
uv run python perf.py       # out/perf.csv, dd_episodes, years, rolling3y, equity
uv run python relative.py   # out/rel_*.csv, trend_by_era.csv
uv run python report.py     # semi_etf_study.html
```

| File | Role |
|------|------|
| `common.py` | USD conversion, data fixes, baskets (MEM, EQUIP), SEMI splice, synthetic leverage, `perf()` / `dd_episodes()` |
| `perf.py` | Stats per ticker across 7 windows, drawdown episodes, calendar years, rolling 3y CAGR |
| `relative.py` | 15 pairs: CAGR gap, weekly corr/beta, capture, rolling 1y relative; 200d split (lagged) |
| `leverage.py` | Synthetic-vs-SOXL calibration, decay vs σ², break-even table |

## Data notes

- Yahoo's adjusted SK Hynix closes are **negative before 2003** (capital-reduction artefact) → Hynix starts 2003-01-02.
- Korean/Japanese holiday filler bars (volume 0) dropped; converted to USD with FRED DEXKOUS/DEXJPUS (KRW=X only starts Dec 2003).
- `SEMI` = ^SOX (price) until SOXX launched 2001-07, SOXX total return after. ^SOX alone understates by ~1%/yr of dividends.
- Synthetic L× = L·SEMI − (L−1)·T-bill − 2.5%/yr. The 2.5% is calibrated so 3× matches SOXL's 2010–2026 CAGR (40.30% vs 40.31%, daily corr 0.997).
- `SEMI` 200d state is lagged one session. The un-lagged version is badly biased (crossing days average ±2.6%).

## Findings (data through 6 Oct 2026)

- SEMI 16.7% CAGR since 1994 vs SPY 11.1%; max DD −86%. ^SOX took 17.7 years (Mar 2000 → Nov 2017) to regain its peak.
- Synthetic 3× since 1994: −99.9994% by Nov 2008, $1 → $0.35 today (1×: $148). Real SOXL (2010+) 40% CAGR, −90% max DD in 2022.
- Decay fits theory: shortfall ≈ −3σ²/yr (synthetic slope −3.07, R² 0.99; SOXL −3.67). Once index vol tops 30%, SOXL beat 1× in under half of rolling years (49% at 30–35%, ~40% above 35%).
- Megacaps won: XSD/SMH ratio −41% since 2006 (−55% below its high); FTXL −33%, PSI −19% vs SMH.
- Memory basket +474% vs SMH since 2003 but purely high-beta: +29 pp/yr vs SMH when semis are above the 200d, −29 pp/yr below. Equipment beat SMH in both states (+389% since 2000).
- **Regime change:** below-200d days returned −10% / −17% annualised in 1995–99 / 2000–09, but +43% / +46% in 2010–19 / 2020–26.
- EWY/EWT are poor semis proxies (weekly corr 0.62–0.63, beta 0.5–0.6).
