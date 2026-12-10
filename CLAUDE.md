# CLAUDE.md — Stock Analysis Tool

## Project Purpose

Personal stock screening and analysis tool. Fetches price, technical, and fundamental data for a large watchlist of US equities, scores each stock across 10 standardised indicators, and presents the results in a Streamlit dashboard with multiple views and drill-down tabs.

---

## How to Run

```bash
# Start the Streamlit UI (primary interface)
uv run streamlit run app.py

# CLI scan (legacy — runs a single batch and prints to terminal)
uv run python main.py --tickers AAPL,MSFT,NVDA

# Fetch daily earnings from Finviz (run manually or on a schedule)
uv run python earnings_fetcher.py --daily --lookback 30

# Daily market close newsletter (archives HTML; --email sends it)
uv run python daily_email/daily_close.py --email
```

Environment: Python 3.12+, managed by **uv**. Run `uv sync` if dependencies are missing.

---

## Architecture Overview

```
app.py  (Streamlit UI)
   ├── storage.py         ← DuckDB (primary data store)
   ├── technical_fetcher.py   ← Extended tech indicators → DuckDB
   ├── fundamental_fetcher.py ← Yahoo Finance HTTP APIs → DuckDB
   ├── earnings_fetcher.py    ← Finviz scraper → DuckDB
   ├── indicators.py          ← 10-indicator scoring engine
   ├── trigger_engine.py      ← Custom trigger-based column computation
   ├── peers_fetcher.py       ← Yahoo peer/competitor valuations
   ├── ai_analyzer.py         ← Google Gemini AI deep-dive analysis
   ├── column_catalog.py      ← Authoritative UI column reference
   └── market_calendar.py     ← NYSE trading calendar utilities

daily_email/    ← Daily market-close newsletter (standalone CLI, not a UI tab)
   ├── daily_close.py     ← Entry point: builds, archives and emails the report
   ├── news_fetcher.py    ← Google News RSS headlines (48h window)
   ├── mailer.py          ← Gmail SMTP sender
   ├── soxx_holdings.txt  ← SOXX constituents, auto-refreshed from iShares
   ├── com.leon.dailyclose.plist ← launchd job (weekdays 16:45 ET)
   └── reports/           ← Archived HTML + logs + universe cache (gitignored)

main.py         ← Legacy CLI entry point (uses data_fetcher.py + db.py)
data_fetcher.py ← Original yfinance technical+fundamental fetch (legacy)
db.py           ← Legacy SQLite schema (migrated to DuckDB, Feb 2026)
migrate.py      ← DISABLED (migration already done)
reporter.py     ← CLI console table renderer (used by main.py)
vpn_switcher.py ← Mullvad VPN rotation helper for bulk scan batches
config.py       ← Loads .env; exposes FMP_API_KEY (currently unused)
```

---

## Key Files

| File | Role |
|------|------|
| `app.py` | Streamlit UI — very large; contains all tab rendering, column group definitions (`VALUE_COL_GROUPS`), and user preference persistence (`user_prefs.json`) |
| `storage.py` | DuckDB persistence layer. All active tables live here. Public API intentionally mirrors `db.py` to ease the migration. |
| `technical_fetcher.py` | Downloads 3 years of OHLCV via `yf.download`, computes the full extended indicator set (RSI, MACD, BBands, ATR, ADX, Stochastic, EMA, Donchian, CMF, A/D, realised vol, max drawdown, gaps, rolling streaks), and stores to `tech_indicators`. Sets `is_finalized` based on whether NYSE has closed today. Incremental: verified tickers download a 60-day window and are assembled with stored `price_history`; splits and dividends are reconciled first (`check_window`, see *Price history: splits and dividends*). |
| `fundamental_fetcher.py` | Two HTTP calls per ticker: (1) Yahoo `quoteSummary` for market cap, forward PE, P/B, margins, sector, next earnings date, insider activity; (2) Yahoo `fundamentals-timeseries` for quarterly/annual EPS, revenue and statement history. Yahoo has been emptying timeseries types without an error since Nov 2026; EPS, revenue and EBITDA are now filled from equivalents (see *Yahoo removes timeseries fields silently*). Stores to `fundamentals`. |
| `earnings_fetcher.py` | Scrapes Finviz `/calendar/earnings` per trading day (page 1 via the JSON API since the HTML stopped embedding it, Oct 2026). Stores EPS estimates/actuals/surprises and 1D price reactions to `earnings_history`. Also computes extended post-earnings metrics (5D px/vol, rolling averages) from `price_history`. |
| `indicators.py` | Pure scoring logic — no I/O. Takes `tech` + `fund` + `peer_data` dicts, returns `{T1..F6: {pass: "PASS/PARTIAL/FAIL/NA", detail: {...}}}`. |
| `trigger_engine.py` | User-defined trigger conditions (e.g., "Daily Px% > 5") applied against `price_history`. Returns per-ticker price/volume returns between trigger start and end dates. |
| `peers_fetcher.py` | Yahoo Finance `recommendationsbysymbol` endpoint → peer forward PE and P/B. In-memory cache per process. |
| `ai_analyzer.py` | Calls Gemini 2.5 Flash with a structured prompt. Requires `GEMINI_API_KEY` or `GOOGLE_API_KEY` in `.env`. |
| `column_catalog.py` | Authoritative column reference used to render the "Column Reference" tab in the UI. **Must be kept in sync** whenever columns are added/renamed in `app.py`. |
| `scoring.py` | Both composite scores. Pure functions, no I/O. (1) The stock 0–100 score over an `analysis_runs` row, shared by `app.py` and the Daily Scan email so the two can never disagree on a number. (2) `compute_trend_score()` — the ETF screener's 0–100 trend score over a `tech_indicators` row, here so `app.py` can score at read time without importing `etf_fetcher`'s yfinance stack. |
| `status_log.py` | Appends every watchlist Status change to `exports/status_log.jsonl` for `~/Code/trade_journal`. Called from `storage.save_status_for_ticker`; never raises. See *Status-change log* under Known Quirks before changing it. |
| `market_calendar.py` | NYSE calendar via `pandas_market_calendars`. `et_today()` always returns Eastern-timezone date regardless of user's local clock. |
| `vpn_switcher.py` | Mullvad CLI wrapper. Used in bulk scan batches to rotate IP between yfinance request groups to reduce rate-limiting. Optional — gracefully skips if `mullvad` not in PATH. |
| `daily_email/daily_close.py` | Daily post-close email newsletter: index board (incl. gold/crypto), sector ETFs, SOXL/SOXX (close, move, RSI, 5d/3m/1y) + constituent movers, and top-10/bottom-10 $10B+ movers with sector, industry, AI reason and 48h news. Fetches **all prices live from yfinance** and opens DuckDB **read-only** for market cap/sector/industry only. Reads shared `config.py` / `market_calendar.py` from the repo root via a `sys.path` append. Scheduled by `daily_email/com.leon.dailyclose.plist`. |
| `daily_email/news_fetcher.py` | Headlines from Yahoo's search API (`yf.Search`), Finviz's quote-page news table and Google News RSS (`when:<N>h`), plus article text from the Yahoo/Finviz links. Never raises — a failed fetch returns `[]`. |
| `daily_email/mailer.py` | Gmail SMTP (`smtp.gmail.com:465`) multipart HTML+text sender. Needs a Google **App Password**, not the account password. `recipients()` reads `recipients.json`, falling back to `NEWSLETTER_TO`. |
| `daily_email/newsletter_control.py` | Start/stop the launchd schedule, report its health, edit recipients, and launch detached manual runs. Drives the sidebar panel; no Streamlit import. |
| `db.py` | Legacy SQLite schema and query helpers. **Not actively used** — kept as historical reference and because `main.py` still imports it. |
| `data_fetcher.py` | Original combined tech+fundamental fetcher using `yfinance`. Still used by `main.py` CLI and as a fallback in `app.py` for single-ticker technical fetches. |

---

## Database

**Primary: `stock_analysis_v2.duckdb`** (local, untracked)

Key tables:

| Table | Key | Contents |
|-------|-----|----------|
| `tech_indicators` | `(ticker, as_of_date)` | Full extended technical indicator set per trading day |
| `price_history` | `(ticker, date)` | Raw OHLCV rows extracted during technical fetch |
| `fundamentals` | `(ticker, fetch_date)` | Raw fundamental data + full `raw_info_json` |
| `analysis_runs` | `(run_dt, ticker)` | Pass/fail summary for each 10-indicator scan run |
| `analysis_details` | `(run_dt, ticker, indicator_id)` | Detail JSON per indicator per run |
| `peer_cache` | `ticker` | Cached peer valuations (forward PE, P/B) |
| `earnings_history` | `(ticker, earnings_date)` | Finviz earnings data + extended price/vol metrics |
| `earnings_fetch_log` | `date` | Which trading days have been scraped |

**Legacy: `stock_analysis.db`** (SQLite — migration to DuckDB completed Feb 2026; this file may still exist locally but is no longer written to)

---

## The 10 Indicators

All scored as `PASS / PARTIAL / FAIL / NA`. Sub-indicators individually scored as `PASS / FAIL / NA`.

| ID | Name | Logic |
|----|------|-------|
| T1 | Daily Price & Volume | Latest 63D avg vs prior 63D ending 3M and 12M ago |
| T2 | Weekly Price & Volume | Same as T1 but on weekly bars (W-FRI resample) |
| T3 | MA Alignment | SMA10 > SMA20 > SMA50 > SMA150 > SMA200 |
| T4 | Big Moves (90D) | ≥1 day up ≥10%; zero days down ≥10% |
| F1 | Q Profitability | Latest quarter: positive revenue AND positive EPS |
| F2 | Annual Profitability | Latest fiscal year: positive revenue AND positive EPS |
| F3 | Q YoY Growth | Revenue YoY > +10%; EPS YoY > +30% |
| F4 | Annual YoY Growth | Same thresholds on annual figures |
| F5 | Forward PE vs Peers | Ticker's forward PE ≤ peer median (binary) |
| F6 | P/B vs Peers | Ticker's P/B ≤ peer median (binary) |

**Scoring is 0–100, in `scoring.py`** — `compute_score()`, plus `compute_tech_score()` and
`compute_fund_score()` (0–50 each, summing to the total). It reads **only** the `*_sub_*`
columns of `analysis_runs` plus the `F5`/`F6` parents; the `T1`–`T4`/`F1`–`F4` parents are
ignored because they only summarise their sub-checks. A T1/T2 pair scores 2.5 when price passes
alone and 5 when price *and* volume pass. Anything that is not the literal string `"PASS"`
scores zero, so a missing column degrades to 0 rather than raising.

The module sits outside `app.py` so the UI and the Daily Scan email score from the same code —
`app.py` can never be imported (it renders at module scope), and a copy in the newsletter would
drift. `indicators.score_indicators()` is a **different, dead** 0–10 formula with no callers;
this file used to document it as the scan score, which was wrong.

---

## Tech Stack & Dependencies

| Package | Purpose |
|---------|---------|
| `streamlit` | Web UI |
| `duckdb` | Primary database |
| `yfinance` | Stock price/fundamental data |
| `pandas`, `numpy` | Data manipulation |
| `ta` | Technical indicator calculations (RSI, MACD, BBands, etc.) |
| `pandas-market-calendars` | NYSE trading calendar |
| `google-genai` | Gemini AI analysis |
| `requests` | Finviz HTTP scraping |
| `python-dotenv` | `.env` loading |
| `rich`, `tabulate` | CLI output formatting |
| `altair` | Charts in Streamlit |

---

## Environment Variables

Create a `.env` file in the project root:

```
GEMINI_API_KEY=your_key_here   # AI analysis tab; also the newsletter's "why it moved" lines
# GOOGLE_API_KEY=...           # alternative to GEMINI_API_KEY
# FMP_API_KEY=...              # Financial Modeling Prep — currently unused

# Daily close newsletter (daily_close.py)
GMAIL_USER=you@gmail.com
GMAIL_APP_PASSWORD=xxxxxxxxxxxxxxxx   # 16-char Google App Password, requires 2FA
NEWSLETTER_TO=you@gmail.com
```

See `.env.example` for a copy-paste template.

---

## Coding Conventions & Patterns

- **Timestamps in CST** (`ZoneInfo("America/Chicago")`). All stored timestamps are CST. NYSE calendar logic uses ET (`ZoneInfo("America/New_York")`).
- **`_safe()` helpers** normalise floats to `None` for NaN/Inf — always use these before storing computed values.
- **Indicator result shape**: `{"pass": "PASS"|"PARTIAL"|"FAIL"|"NA", "detail": {..., "sub_checks": {...}}}`. Sub-checks are `bool | None`.
- **DuckDB concurrency**: DuckDB allows one writer at a time. Don't run multiple Streamlit instances or heavy write scripts simultaneously.
- **Bulk yfinance downloads**: `yf.download(tickers, group_by="ticker")` returns a MultiIndex DataFrame. Single-ticker downloads return flat columns. Both shapes must be handled.
- **`is_finalized`** in `tech_indicators`: `False` during the trading day, set to `True` after NYSE 4pm ET close. `technical_fetcher.refetch_unfinalized()` re-fetches rows where this is False.
- **Column catalog**: `column_catalog.py` is the single source of truth for UI column documentation. Update it whenever columns are added or removed in `app.py`'s `VALUE_COL_GROUPS`.
- **Status emojis**: `{"PASS": "✅", "PARTIAL": "⭕", "FAIL": "❌", "NA": "⚪️"}`. User watch-list statuses: `["", "必買", "買", "等", "研究", "X"]`.
- **User preferences** persisted to `user_prefs.json` (gitignored). Loaded at startup, saved on change.

---

## Known Quirks & Constraints

### File Location
**Always work in `~/Code/stock_analysis_tool`**, never in iCloud-synced folders. iCloud's "Optimize Mac Storage" offloads source files to cloud-only placeholders causing `ImportError`.

### Git Safety
- `*.duckdb`, `*.duckdb.wal`, `*.duckdb.tmp` are gitignored. **Never force-add them.**
- **Never run `git clean -fdx`** — it will delete `stock_analysis_v2.duckdb` (the entire database).
- If git crashes with "Bus Error" and leaves `index.lock` behind: `rm .git/index.lock && git reset --mixed HEAD`.

### FMP API Key
`config.py` loads `FMP_API_KEY` from `.env` but it is **not actively used** anywhere in the current codebase. Financial Modeling Prep was an earlier data source that has been replaced by yfinance + Yahoo HTTP APIs.

### `db.py` / SQLite (Legacy)
`db.py` defines the old SQLite schema and is still imported by `main.py`. The database `stock_analysis.db` is no longer written to. All new data goes to `stock_analysis_v2.duckdb` via `storage.py`.

### `migrate.py`
Disabled with an early `sys.exit(0)`. The SQLite→DuckDB migration ran in February 2026 (9 486 runs, 94 860 detail rows migrated). Do not re-enable.

### `data_fetcher.py` vs `technical_fetcher.py` / `fundamental_fetcher.py`
`data_fetcher.py` is the original combined fetcher (still used by `main.py` CLI and for single-ticker lookups in `app.py`). `technical_fetcher.py` and `fundamental_fetcher.py` are the newer, richer replacements that write to DuckDB and are used by the Streamlit scan flow.

### Stale bars and the auto-scan
"Done" in `_auto_scan_poll` means *scanned*, not *got the latest bar*. Yahoo sometimes serves the
previous session as the newest bar (2026-10-01: batches 10–17 of the VPN-rotating auto scan, ~1,130
tickers stored with 30 Sep). `fetch_and_store_bulk` correctly stores those with
`is_finalized=FALSE`, but `storage.mark_old_tech_finalized()` (app.py `_finalize_loop`) flips every
pre-today row to TRUE, so `is_finalized` **cannot** be used to find stale tickers —
`get_tickers_with_stale_tech()` / `get_tickers_latest_tech_on()` compare `as_of_date` instead.
`_auto_stale_retry()` re-scans tickers whose newest row is the *previous* session (delistings age
out by themselves), max 3 attempts per session, 30 min apart, without VPN rotation. VPN switches
are now logged to `scan_debug.log` as `[scan] VPN SWITCH`. The scheduler thread keeps the code it
started with, so changes to the poll need a Streamlit **restart**, not a rerun.
`get_tickers_with_stale_tech()` excludes ETFs (`asset_type='etf'`, ~5,600 rows from the ETF
screener) and callers intersect it with `tickers.txt`; before that the banner read ~6,900.

**Startup is concurrent.** Each browser session runs `app.py` on its own thread, so two tabs
loading at once execute the startup code simultaneously. Any "start once" step must go through
`scan_state.start_thread_once()` / `ensure_scan_log_handler()`, which hold `STARTUP_LOCK` — a bare
`if not any(t.name == ...)` or `if not logger.handlers` races. On 2026-10-11 it started two
auto-scan schedulers (the 10-14 scan launched twice, the stale retry burned two attempts in one
second) and attached two handlers, doubling every `scan_debug.log` line.

**Restart Streamlit after editing `storage.py` or `scan_state.py`.** On the next rerun Streamlit
re-imports changed local modules, so the page gets a *new* `storage` (fresh `_global_conn`,
`_db_lock`) and a *new* `scan_state` (empty `PROC_SCAN`, reset locks) while every background thread
still holds the old ones. On 2026-10-01 a click on "Refresh Stale Data" right after such an edit
hung the script run with no scan launched.

### Yahoo removes timeseries fields silently (Nov–Dec 2026)
Yahoo's `ws/fundamentals-timeseries` endpoint has been withdrawing data types in waves. A withdrawn
type still comes back as an item, but as a bare `{"meta": {...}}` with **no data list, no error and
no 401/429**, on both query1 and query2. `_fetch_timeseries` reads that as "no data", so the column
is stored NULL and nothing fails. yfinance's own `quarterly_income_stmt` loses the same rows.

* **2026-11-30 ~17:00 CST**: every per-share and share-count type (Basic/Diluted EPS, Basic/Diluted
  AverageShares, trailingBasicEPS). `q_eps`/`a_eps`/`a_eps_yoy` went ~95–100% NULL. Fix:
  `_derive_eps_entries` builds BasicEPS-shaped entries as `NetIncomeCommonStockholders /
  OrdinarySharesNumber` **only when Yahoo's EPS lists are empty**, so a restored field wins again
  automatically. Matches the old stored values within ~1–4% for most names (period-end vs weighted
  shares). `_derived_eps_plausible` rejects it against `trailingEps` for USD reporters only (BRK-B:
  A-share units make it ~1,500× too large -> NULL). Non-USD reporters now get EPS per **ordinary**
  share in local currency (TSM ~5× lower than the old per-ADR figure; YoY unchanged). The NI series
  lags a new report by weeks, so for USD reporters a newer Finviz `eps_gaap_act` supplies the
  quarterly EPS **level** (YoY stays on `earningsGrowth`). `raw_info_json.epsDerived` marks it.
* **2026-12-07 ~17:00 CST**: TotalRevenue and EBITDA (quarterly + annual). Broke F1/F2 (positive
  revenue) and F4 (annual revenue growth); F3 survived on `financialData.revenueGrowth`. Fix:
  `_apply_ts_fallbacks` fills TotalRevenue <- OperatingRevenue (identical for 36/40 incl. banks;
  some REITs/MLPs a few % off) and EBITDA <- EBIT + ReconciledDepreciation (exact; that is how
  Yahoo builds it). **NormalizedEBITDA is not a substitute** — it strips unusual items.
  `raw_info_json.tsFallbacks` lists what was filled.

**Spotting the next one:** the null share of each column per `fetched_at` hour in `fundamentals`
(the break shows up mid-scan as a step from ~3% to ~100%), then request the type for AAPL live and
look for an item with no data list. After a fix, a full rescan from the app is needed (fundamentals
are re-fetched by the scan; restart Streamlit first so the scan thread loads the new code).

### Finviz earnings calendar (`earnings_fetcher.py`)
Since **2026-10-29** the `/calendar/earnings` HTML no longer embeds the `route-init-data` JSON, so
every day logged `ticker_count=0` in `earnings_fetch_log` — mid earnings season — and was then
treated as done. Page 1 now comes from `/api/calendar/earnings?dateFrom=…&page=1` (the endpoint
that already served pages 2+; `totalPages` is top-level). A run of `ticker_count=0` on trading days
means the format changed again. To backfill: delete those 0-count log rows, then
`earnings_fetcher.py --daily --lookback N` (Oct 29–Dec 4 restored 3,637 rows on 2026-12-05).
Finviz's EPS feeds the quarterly-EPS override in `fundamental_fetcher.py`, so a dead scraper also
leaves recent reporters' EPS a quarter stale.

### Price history: splits and dividends (`technical_fetcher.py`)
`yf.download(auto_adjust=False)` returns two closes that Yahoo restates
differently: a **split** restates Close/OHLC/Volume for every earlier day, a
**dividend** (or ETF distribution) restates only Adj Close for every earlier
day, by one factor (1 − D/prior close). Indicators are computed on Adj Close,
and both the stock scan and the ETF fetch assemble stored rows with a fresh
60-day window. The old revision check compared Close only, so it caught splits
but never dividends, and tail-only writes then left stored adj_close one factor
high per missed dividend (Dec 2026: T, VZ, PFE, O 1.1–1.6% high for every row
older than ~2 months; JEPI/AGG/HYG with two steps) — a fake price step at the
window boundary that leaked into SMA150/200, 52w highs, 6–12m returns and T1.

`check_window()` now compares the fresh window with the stored rows it
overlaps: a Close mismatch at the last stored date (split/revision) or anything
inconclusive -> full download and rewrite, after `reanchor_before_full_rewrite`
rescales the stored rows OLDER than the download window (price × the close
factor, volume ÷ it, adj × the adj factor) so the whole history stays on one
basis; an Adj Close-only change -> `storage.reanchor_price_history_before`
multiplies the stored adj_close older than the anchor by fresh/stored, then the
fast path writes the whole fresh window (a dividend inside it restated its
earlier rows too). Tolerances: `_ADJ_ABS_TOL`/`_ADJ_REL_TOL` (stored prices are
rounded to 4 dp; Yahoo's adj wobbles ~1e-7 between downloads); factors outside
`_FACTOR_SANE` take the full download. Re-anchoring is exact only if the older
rows are consistent with each other, which histories written by the old code
are not — hence **`ADJ_BASELINE_SINCE`** (2026-12-09): a ticker whose
`ticker_history_depth.updated_at` predates it gets one full rewrite, capped at
`_BASELINE_PER_BATCH` (30) per 100-ticker batch in the stock scan (~0.85 s
each, ~10 min a scan for ~3 scans; the ETF fetch does all of them on its first
run). Verified on a DB copy: after re-anchor or baseline, stored close/adj_close
match a fresh 10-year download to ~1e-5 and volume exactly, including a
simulated 2:1 split. Tests: `tests/test_price_sync.py`.
`save_price_history` inserts a ticker's rows as one registered DataFrame
(`INSERT OR REPLACE … SELECT`), ~5–10 ms instead of ~2.9 ms a row.

### yfinance Rate Limiting
The fundamental fetcher retries with delays `[5, 10, 20]` seconds on 401/rate-limit responses. The VPN switcher (`vpn_switcher.py`) can rotate the Mullvad exit node between batch groups to avoid IP-level blocks. It is optional and silently skips if `mullvad` is not in PATH.

### Earnings Fetcher Timing
BMO (before market open) earnings: 1D change = close(earnings_day) vs close(prior_day).
AMC (after market close) earnings: 1D change = close(next_day) vs close(earnings_day).
The fetcher re-processes dates where `one_day_change IS NULL` on subsequent runs to catch AMC next-day prices.

### Daily Close Newsletter
`daily_close.py` deliberately does **not** read prices from DuckDB: `price_history` contains no
ETFs, the `asset_type='etf'` rows in `tech_indicators` lag the stock rows by days, and
`GC=F`/`BTC-USD`/`ETH-USD` are absent entirely. All quotes come from yfinance at run time.

**DuckDB locking:** `read_only=True` does *not* bypass DuckDB's file lock — a running Streamlit app
holds a writable connection for its whole lifetime and every other connection is refused. The
newsletter therefore caches the $10B+ universe (ticker → market cap/sector/industry) to
`daily_email/reports/universe_cache.json` whenever the DB is readable, and falls back to that cache when it is
locked. It never calls `storage._conn()`, which would stall 60 s behind a lock that is never
released.

`daily_email/soxx_holdings.txt` is **auto-refreshed from iShares** (since Oct 2026).
`refresh_holdings_file()` runs after the send gates on every real build: one ~6 KB GET to
`ISHARES_HOLDINGS_URL` (BlackRock's `varnish-api … get-fund-document … component=holdings`,
portfolioId 239705 = SOXX), which returns plain `text/csv` — unlike the iShares *product page*,
which serves HTML. **Omit `asOfDate`**: without it the endpoint serves the latest file; a date with no
file returns an as-of of `"-"`. Equity rows only, ordered by weight, mapped through
`ISHARES_TO_YAHOO` (NXP → NXPI: Yahoo's "NXP" is an unrelated ~$13 entity). The file is rewritten
**only when membership changes** (iShares republishes daily; rewriting on a new as-of would churn
this git-tracked file), and the change is logged as `HOLDINGS: … added … removed …`. Under
`HOLDINGS_MIN_NAMES` (20) or any download/parse error, the existing file is kept. New names with no
`SOXX_SEGMENTS` label render as "other" and are logged. `--refresh-holdings` runs it on demand;
`--check-holdings` still audits. Caveat: SOXX and SOXL track ICE/NYSE semiconductor indices that
have matched so far; if Direxion's "All Index Holdings" ever diverges, SOXX is what this follows.

**Only pre-close news may explain a move.** `news_fetcher._public()` keeps `published` (ISO UTC); it
used to drop it, so the prompt carried only a run-relative "2h ago" and Gemini credited MRVL's up
day to its LITE bid, announced after the close (Oct 2026). `tag_news_timing()` stamps every article
`after_close` / `timing` ("3h before close") against `session_close_utc()` (handles early closes);
`generate_reasons()` and the SOXL narrative see **only** `pre_close_news()`, and both prompts say so.
After-close stories still render, labelled in red. The fetch window is `news_hours` before the
**close**, not before now, so a next-morning catch-up run is not flooded with the next day's news
(a 01:18 run saw 203 of 538 articles post-close); `NEWS_EXTRA_ARTICLES` gives headroom so post-close
stories, which sort first, cannot crowd out the pre-close ones.

**The NYSE calendar and Yahoo's data disagree.** `last_completed_trading_day()` can report a
session closed hours before Yahoo publishes its bars (2026-09-22: still a day stale at 21:00 ET).
Sending on the calendar alone mails the PREVIOUS session under today's heading. Three guards:
a staleness check (refuses to send when the newest bar predates the last completed session), a
duplicate check (`reports/sent_sessions.txt` records every emailed session), and a no-clobber
check (never overwrite an archived report with a smaller one). `--force` bypasses all three.
The duplicate check runs *before* the ~5 s `probe_session()` board fetch, so the four attempts
per day that have nothing to do cost no HTTP at all — which is why the launchd job fires
**five times per weekday** (16:45, 17:30, 18:30, 20:00, plus 08:00 next morning as catch-up)
rather than once. Exactly one newsletter goes out per session regardless.

**A hung run blocks every later slot.** launchd never starts a second copy of a job that is still
running, so one stuck network call cost all of 2026-09-30's retries (the Mac slept mid-Gemini-call
during a dark-wake run; the SDK's default timeout is infinite; it sat 7 h). Three layers now:
the plist wraps the job in `caffeinate -i`; Gemini calls have `GEMINI_TIMEOUT_MS`; and a
whole-run watchdog (`RUN_WATCHDOG_S`, 45 min) `os._exit`s and records `run_state` `error`. The
watchdog counts *awake* time — `time.monotonic()` stops during sleep on macOS — so dozing is not
mistaken for hanging. After editing the plist, re-arm via the sidebar Start (or
`newsletter_control.start_schedule()`) since the installed copy is not a symlink.

**A sleeping Mac cannot send on time — the code only makes sure it sends soon after waking.**
On battery with the lid closed, macOS only dark-wakes for seconds at a time and `caffeinate`
cannot hold it (2026-10-02: asleep 15:00–23:02 ET; the run that launchd fired in a dark wake crawled
for 5 h). The watchdog therefore also aborts a run once the Mac has **slept** > `SLEEP_ABORT_S`
(5 min) during it — wall-clock minus monotonic drift — freeing the slot. Slots now run hourly to
23:00 ET (plus 08:00 catch-up; `newsletter_control.SLOTS` mirrors the plist), and launchd fires one
missed slot on wake. Gemini timeouts count as transient (retried), not as a rejection.

**Quality gate (added 2026-09-29).** `build_report()` returns `ctx["problems"]`: under 90% of the
$10B+ universe priced, under half the 5d/3m/1y rows resolved, Gemini *failed* (not "explained
nothing" — `generate_reasons()` returns `None` on failure vs `{}` for nothing to do), or news failed
for most movers. While ET today is still the session day, `main()` defers the send to the next slot;
from the next morning's catch-up on it sends anyway with an amber "Incomplete data" banner, so a bad
night delays a session but never loses it. `--force` sends regardless (banner still shown).
Motivated by 2026-09-29: a DNS outage for Yahoo produced 407/931 ranked, every horizon blank and
Gemini 503s, and it was emailed as if normal.

**Catch-up is by session, not by date (changed Sep 2026).** There used to be a fourth gate that
refused to send unless the last completed session was *today* (ET). It silently destroyed any
session the Mac slept through: the run that fires on wake sees yesterday's session and bailed,
and the 08:00 "catch-up" slot could never work, because at 08:00 the last completed session is
always the previous day. 2026-09-25 was lost exactly this way (hibernated Friday 04:47 at 1%
battery, woke Saturday 11:25). The gate is gone — any completed session not in
`sent_sessions.txt` is sent whenever a run next fires, and running before today's close is still
a no-op because `last_completed_trading_day()` returns yesterday until 16:00 ET and yesterday is
already in the sent log. **A missed session therefore needs no `--force`**; reserve that flag for
deliberately re-sending one that *was* already emailed.

**`reports/run_state.json`** records how the last run ended (`sent` / `skipped` / `error`, plus
session, detail and exit code), written on every exit path and from the `__main__` guard when
`main()` raises. It exists because the exit code cannot carry this — a gate skip and a successful
send both return 0 — and because an unhandled exception never reaches `_flush_log()`, leaving the
log showing the *previous* run. The Streamlit sidebar reads it to decide whether to report that
the newsletter died. Log stamps are `MM-DD HH:MM:SS` in **CST** while the plist schedules in ET.

**Recipients: `daily_email/recipients.json` wins over `NEWSLETTER_TO`.** `mailer.recipients()`
reads the JSON file when it holds any addresses and falls back to `.env` otherwise, so a fresh
clone behaves as it always did. The file is gitignored (personal addresses), written atomically
(temp + replace, since a launchd run may read it mid-write) and edited from the sidebar. All
recipients go on one `To` header — one message, one SMTP transaction; `sent_sessions.txt` stays
per-session, not per-address.

**Start/stop and manual sends live in the Streamlit sidebar** ("📧 Daily Newsletter"), backed by
`daily_email/newsletter_control.py`. Stop does `launchctl bootout` **and** `disable` — `bootout`
alone is undone at the next login, since `~/Library/LaunchAgents` is bootstrapped again. Note the
installed plist is a *copy*; the panel shows 🟠 when it drifts from the repo's. A manual run is a
detached `Popen` (`start_new_session=True`, wrapped in `caffeinate -i`) whose pid is recorded in
`reports/manual_run.json`, so an in-flight run survives a Streamlit rerun, reconnect or restart.
Because the app holds the only writable DuckDB connection, it refreshes `universe_cache.json`
through its own connection before spawning the subprocess.

**Gmail clips an HTML body at ~102 KB**, showing "[Message clipped]" and hiding the rest.
The report used to be 119–122 KB — already clipped — because every element carried its own
`style=""`, with the font stack repeated 362 times (69 KB of 119 KB). Those styles now live in
one `<style>` block in `<head>`: Gmail has supported that since 2016, and the older comment in
`daily_close.py` claiming it strips them was wrong. Only the red/green on a percentage
(`_pct_html`) stays inline — an unstyled table is readable, one where losses aren't red is
misleading. The "At a Glance" recap was deleted too; it restated the same 20 movers for 20 KB.
Article links are ~75% of the remaining bytes and their count swings with the news day, so
`render_html_within_budget()` re-renders with fewer articles per mover until the document fits
`HTML_BUDGET_BYTES` (95 KB). Check the `render:` log line to see whether a day was trimmed.

**News covers the union of the large-cap movers and all 30 SOXX constituents in ONE
subprocess.** Not two: `news_fetcher.fill_bodies()` shares a single body-fetch pool across every
ticker under one wall-clock deadline, which is the only reason it finishes in time, and a second
subprocess would also pay another yfinance import. The spec's `bodies_for` list narrows the
expensive phase — bodies are fetched only for the ~30 tickers that get written up (20 large caps
+ the SOXX top/bottom 5); the rest contribute headlines to the sector narrative only. The SOXX
top-5/bottom-5 now render through `_mover_rows` like the large caps, so they carry reasons and
links. `load_soxx_meta()` fetches name/sector/industry for constituents with **no market-cap
screen** — `load_large_cap_universe()` only covers $10B+ names, so NVMI, ASX, UMC and MTSI used
to come back nameless, which degraded their news query to a bare ticker.

**The SOXL "Sector read" is day-over-day stateful.** `reports/soxl_narrative.json` keeps the last
10 sessions and the previous 3 are fed into the prompt, so it can say "a third session of…"
instead of restarting each day. Writes are atomic and **refuse to overwrite a stored narrative
with an empty one**, so a later `--no-news` or Gemini-failed rerun of the same session cannot wipe
a good entry; same session re-runs upsert rather than append. The model-fallback/backoff loop is
shared with the reasons call via `_gemini_json()`.

**The SOXL and large-cap sections (3 and 4) open with a numbers-only overview table**
(`_metrics_table`), then the narrative/heading, then the written-up blocks: scan first, read
second. Section 3 lists the top-5/bottom-5 constituents with the daily move plus the 5d/3m/1y
price and volume trios, sub-labelled by `SOXX_SEGMENTS` (memory / foundry / GPU-accelerator / …)
rather than by sector, which is "Technology > Semiconductors" for nearly all of them and so says
nothing. Section 4 lists the top/bottom 10 with sector > industry, market cap and the same trios.
The horizons are deliberately **not** repeated in the per-mover blocks below — that duplicated
~4 KB in a message Gmail clips.

Section 3 starts with SOXL's RSI(14) against its buy/sell bands, then `_soxl_panel_table`: SOXL
and SOXX side by side (`SOXL_PANEL`) with close, daily move, RSI(14) and the 5d/3m/1y trios
(added Dec 2026). SOXX's RSI comes from `fetch_rsi("SOXX", …)`, the same calculation as SOXL's,
and is never coloured: the bands are SOXL's. Both ride the one `fetch_multi_horizon` download.

**`fundamentals.raw_info_json` stores `longName`, never `shortName`** (`fundamental_fetcher.py:698`).
`load_large_cap_universe()` asked for `$.shortName` and so returned an empty `name` for all 936
rows, which silently degraded **every** newsletter news query to a bare-ticker Google search
instead of the company name. Both queries now `COALESCE(longName, shortName)`. `load_soxx_meta()`
re-reads the constituents with no market-cap screen; that is a safety net for a constituent
dropping below $10B, not the fix for the missing names.

**5d/3m/1y price and volume come from one `yf.download(..., period="3y")`, not the DB.**
`tech_indicators.ret_5d/ret_60d/ret_252d` and `storage.compute_returns_for_tickers()` already
exist but are unusable here: both need DuckDB, and the lock is the *common* case, so the columns
would render blank most days — and `compute_returns_for_tickers`' volume figures are spot (today
vs one day 3 months ago), which is noise. Price is a spot change at N+1 bars back; **volume
compares the window average against the preceding window** (`avg(vol[-63:]) / avg(vol[-126:-63])`).
`period="3y"` not `"2y"`: the 1-year volume comparison needs 504 bars and two calendar years
returns ~501, which silently nulled every `vol_1y`. `group_by="ticker"` is required — the default
groups by field, so `df[ticker]` raises and every horizon comes back `None`.

### Daily Scan email (second newsletter)

`daily_close.py` sends **two** emails from **one** run: the market-close report and a "Daily
Scan" report of the top scorers. One run, not two processes — `news_fetcher.fill_bodies()`
shares a single body-fetch pool across every ticker under one wall-clock deadline, which is the
only reason the news phase finishes in time, and a second process would also duplicate the
`fetch_multi_horizon` download and the Gemini calls. The scan tickers therefore ride the close
report's news union, horizon download and quote sweep; `build_report(scan_blob=...)` enriches
them in place and returns them as `ctx["scan_top"]` / `ctx["scan_liquid"]`.

The two lists are top-`SCAN_N` by score, and top-`SCAN_N` by score among names whose
`dvol_cap_pct` exceeds `SCAN_DVOL_CAP_MIN_PCT` (2% of market cap traded per day — the same
figure as the UI's `Avg $Vol 20D / Mkt Cap%`, mirrored down to its `round(..., 4)` and its
falsy guard). Ties break ticker-alphabetically, matching the UI's `rank(method="min")` over
rows ordered `run_dt DESC, ticker ASC`. Because the score is a coarse lattice over ~2,500
tickers, a top-10 routinely slices through a tie — `scan_tie_note()` says so in the email
rather than implying a ranking that does not exist.

**Nothing is re-scanned.** The email reads `analysis_runs`, the table the 16:30 auto-scan
writes, via a JSON snapshot.

**`reports/scan_cache.json`** is that snapshot, written by `refresh_scan_cache(con)` — called
from `app.py`, never from the newsletter, because DuckDB refuses every other connection while
Streamlit holds its writable one, which is exactly when a scan exists. Two call sites:
immediately after the scan finishes (`_export_scan_cache("after scan")`, the primary path —
the sidebar hook alone would never fire for the five launchd slots) and in the Send-now handler.
Rows are latest-`run_dt`-per-ticker with `run_dt >= <session> 15:30:00 CST`, since one session
legitimately spans several `run_dt` values; tickers whose `tech_indicators.as_of_date` trails
the cohort are dropped, matching the UI's default "Latest close date only".

**`scan_gate()` refuses to send** when no snapshot exists, when its `session` is not the session
being reported (a *complete* scan of the wrong day is the dangerous case — it passes a count
check while being entirely stale), or when fewer than `SCAN_MIN_TICKERS = 2000` tickers have
results. The scan typically finishes ~17:15 ET, so the 16:45 slot skips it and 17:30 sends;
a scan still running at 17:30 fails the gate, `_auto_scan_poll` resumes the remainder, and
18:30 or 20:00 sends. `--force` bypasses the count but never the session mismatch.

**`sent_sessions.txt` is keyed per report** — `"<session> <report>"`. This is load-bearing: with
a single bare-date ledger, the close email's mark made the next four slots skip *everything*, so
a scan email that was not ready at 16:45 could never go out. A bare date is a pre-October-2026
line and still counts as `close`. Archives are `{session}_{report}.html`, so the no-clobber size
check compares like with like. `run_state.json` keeps its original top-level shape (so the
sidebar is unaffected) and adds a `reports` breakdown. A run where the close email sends and the
scan email throws leaves the scan unsent-but-retryable, which is the entire point of the
per-report key.

`--no-scan` / `--scan-only` exist for testing. The plist is unchanged: both reports are
idempotent per session, so the existing five slots handle them.

**The scan email also carries two ETF lists** (sections 3 and 4), from
`reports/etf_cache.json`, which app.py writes after every ETF fetch and before a
manual send (`refresh_etf_cache`, same reason as `scan_cache.json`). The export
is ONE date's cohort — the newest `as_of_date` not after the session that holds
at least half as many funds as the most populous date, every fund read AT that
date — so a 30-ticker manual fetch cannot rank today's bars against
yesterday's for the other 3,700. The Trend Score is recomputed with
`scoring.compute_trend_score()`, as the ETF tab does. The 7 names in both
`tickers.txt` and `etfs.txt` (BDCs/CEFs) are left out. List 1: top
`ETF_N` (10) by trend score among funds passing the tab's liquidity floor
(≥ $50M AUM or ≥ 50k shares/day; unknown passes). List 2, "sizeable": ≥ $1B AUM
**and** ≥ $10M/day 20-day average dollar volume (~800 funds); AUM alone admits
sleepy bond ladders, dollar volume alone every month-old single-stock leveraged
fund. Leveraged/inverse funds are **labelled, not dropped** (`is_leveraged`:
the Morningstar category "Trading--Leveraged/Inverse …" first, a stated "2X" in
the name overriding a mis-filed category, the name alone only when there is no
category — names lie both ways: "Long/Short Equity", "Ultra-Short Income").

**The scan email waits for the session's ETF data until 19:00 ET**
(`etf_wait_reason`, `ETF_WAIT_UNTIL_ET`) — only while the app's auto-scan and
after-scan ETF refresh are both on, only on the session's own evening, never
with `--force`, and never for the close email. The refresh lands ~20 min after
the stock scan, so in practice the scan email moves from the 17:30 slot to
18:30; past 19:00 it goes with the older ETF data under an amber "ETF data is
from …" note. Manual sends from the sidebar pass `--no-etf-wait`.

**Daily % change comes from the quote endpoint, never the daily bars.**
`v7/finance/quote`'s `regularMarketChangePercent` carries the exchange's own previous close.
yfinance's historical array publishes a session's bar with a NULL close for hours and has been
seen to regress a real close back to null; `dropna()` then compares today against the session
*before* yesterday. Observed live on 2026-09-23: XLK reported +0.25% (measured vs 09-21) when the
true move was -0.47%, and QQQ showed the previous day's price outright. The endpoint needs Yahoo's
cookie/crumb handshake, so it is called through `yfinance.data.YfData` (a bare request returns
401). It also batches ~100 symbols per call, making the large-cap sweep ~5 s instead of ~90 s.
Order of preference: quote endpoint -> `price_history` -> daily bars.

**Article text comes from Yahoo's search API, not `Ticker.news` (Dec 2026).** `yf.Ticker(t).news`
posts to `finance.yahoo.com/xhr/ncp`, which has returned **HTTP 404 since 2026-10-01**; yfinance
swallows it and returns `[]`. Google News links are unfollowable redirects, so from Oct 1 to Dec 8
every run logged `bodies: 0/N` and Gemini worked from headlines alone — for ten weeks, unnoticed.
`fetch_yahoo_news` now uses `yf.Search(ticker, news_count=…)` (same Yahoo stories, filtered on
`relatedTickers` so "AES" does not pull in epilepsy-conference news). Its links are mostly
Yahoo-hosted copies, whose text extracts reliably (~90%); paywalled publishers (Barron's, WSJ,
MarketWatch) never do. `fetch_finviz_news` (quote-page news table, plain urllib, times in ET) fills
in when Yahoo returns fewer than 3 fetchable links and also serves the crash-proof `"yahoo": false`
retry pass. Finviz's relative `/news/…` links have no extractable body and are kept as headlines.
A normal run now gets ~50% of all articles with text (Google-only items count in the denominator);
September, when the old endpoint worked, was ~40–45%. Gemini explaining roughly a third to half of
movers is normal — it may only use pre-close news, and many large-cap moves have none.
**Guards so it cannot go silent again:** `attach_news` logs `WARNING news:` when under
`NEWS_MIN_BODY_SHARE` (10%) of articles have text, and the close email's footer always states
"article text retrieved for X/Y winner/loser articles".

**The news phase runs as a subprocess.** Yahoo's feed needs yfinance's `curl_cffi` transport
(plain urllib gets 429), and `libcurl-impersonate` has aborted the interpreter outright — SIGABRT
inside `SSL_write`, exit 134 — when Yahoo throttles, which it does hardest right after the close.
A native abort is uncatchable in Python, so `news_fetcher.py` is invoked via `subprocess` and a
crash costs only the reasons, not the newsletter. The child streams one flushed JSON line per
ticker (then a final line with bodies), so a crash keeps every ticker already written; the
missing ones are retried **Google-only** (`"yahoo": false` — plain urllib, cannot abort). Tickers
that still get nothing are flagged `news_failed` and render "news fetch failed", never "no news".
(2026-09-28 went out with zero news because the child used to write one blob at the very end.) Article bodies are fetched in ONE shared pool
across all tickers with a wall-clock deadline; per-ticker pools ran serially at ~40 s each and
overran the timeout.

**Gemini 503s are common.** Retries are bounded by a total deadline (`REASON_DEADLINE_S`) with
growing backoff across a model list, not a fixed per-model count — a 3-attempt budget burned out
in 90 s during a real run. Non-transient errors (400s) drop that model immediately.

Roughly 15–20 of the ~930 screened tickers return no Yahoo data on a given day (delistings, buyouts
and renames the local `fundamentals` table has not caught up with). They are dropped and the count
is printed in the newsletter footer.

### ETF Screen

**The ETF fetch runs after the daily stock scan (and on the Fetch button).**
`_auto_etf_refresh` (app.py) is reached only from `_auto_scan_poll`'s "already
done" branch, after `_auto_stale_retry`, so it starts once the session's stock
scan is complete and nothing else is running. It fetches the liquid universe
(`_etf_liquid_universe`, ~3,700 of `etfs.txt`'s ~5,700) under the
`_ETF_FETCH_STATE` key `"auto"`, at most `_AUTO_ETF_MAX_ATTEMPTS` (2) times per
session 30 min apart (`scan_state.AUTO_ETF`), and counts as done once 90% of
that universe has a row for the session (~20–30 funds a day return nothing).
The scan worker runs the poll the moment a scan ends
(`_auto_scan_poll_serialised("post-scan")`) instead of waiting for the next
5-minute tick; `scan_state.AUTO_POLL_LOCK` keeps that and the scheduler from
launching twice. Sidebar toggle "Refresh ETFs after the daily scan" (pref
`etf_auto_refresh`, default on). The ETF tab shows the auto run's progress and
a "Stop auto refresh" button. **Every** ETF fetch ends by exporting
`daily_email/reports/etf_cache.json` for the Daily Scan email's ETF lists.

**Speed (Dec 2026).** The Nov 24 fetch of the liquid universe took 2h39m
(3,717 names, 2.57 s/ticker): ~65% fund profiles (2 serial Yahoo calls,
~1.65 s), ~20% the price download, most of the rest row-by-row `price_history`
upserts (~2.9 ms a row). Now ~15 min a day plus ~7 min on days when 250
profiles are due:

* **Downloads are parallel**: `_DL_WORKERS` (4) `Ticker.history()` calls on the
  persistent `yf_session.get_fund_pool` threads, the batch holding
  `YF_DL_LOCK`; any failure falls back to the old serial `yf.download`
  (`download_fallback` in the results). Only `yf.download` crosses results
  between concurrent calls (its `multi.py` module globals); `Ticker.history`
  does not. Parallelism is the lever because Yahoo's per-request latency (a
  fresh TLS handshake each, `FORBID_REUSE`) dominates the payload — serially
  one month of bars costs ~90% of four years.
* **Downloads are incremental**: a ticker with a verified stored history
  (`ticker_history_depth`, synced since `ADJ_BASELINE_SINCE`) downloads only
  the last `_CHECK_WINDOW_DAYS` (60) and is assembled with the stored rows; a
  ticker whose bar for the session was already computed after the close
  downloads nothing (`already_current` — a re-run after Stop). Splits and
  dividends are handled exactly as in the stock scan (see *Price history:
  splits and dividends*); `full_reasons` says why each full download happened.
* **Profiles are refetched only when older than `_PROFILE_MAX_AGE_DAYS` (30)**,
  at most `_PROFILE_MAX_PER_RUN` (250) per run, missing first then oldest, so a
  cohort that ages out together spreads over ~15 runs (`profile_deferred`).
  The tab's "Refetch fund profile after" defaults to 30; 0 = all, no cap.
  `NAV` and `Avg Volume` are profile columns and so can be up to 30 days old.
* `save_price_history` writes a ticker's rows in one statement.

Measured on a copy of the DB: 216 ETFs incremental in 49 s (0.23 s/ticker),
stored history then identical to a fresh download (max adj_close error 1.6e-5).
**Do not optimise the indicator math** — ~40 ms a ticker. The run log, the
heartbeat and the UI report `already_current`, `history_tail_only`,
`history_full` (+ `full_reasons`), `dividend_reanchored`, `profile_skipped`
and `profile_deferred`, so a fast run is legible as fast-because-cached rather
than fast-because-broken.

**The fetch queue has a liquidity floor** (`ETF_MIN_AUM` $50M / 
`ETF_MIN_AVG_VOLUME` 50k shares, either one suffices), applied by
`_etf_liquid_universe` via `storage.get_etf_liquidity_screen` and toggled by the
tab's "Liquid only" checkbox. `etfs.txt` is the raw NASDAQ directory
classification — ETFs + ETNs + CEFs + BDCs, ~5,700 names — with a long tail
trading a few hundred shares a day, for which a trend screen means nothing.
Three rules keep it safe: a ticker with **no** stored profile row is always
kept (a new listing must be fetched once before anything can screen it), a row
whose `aum` and `avg_volume` are both NULL passes (unknown is not a reason to
drop), and an explicitly typed ticker list is never screened. If the screen
cannot be read, everything is fetched.

**An ETF fetch and a stock scan must never overlap** —
`scan_state.ETF_FETCH_RUNNING`, checked by `_auto_scan_poll`, `_auto_stale_retry`
and `_start_etf_fetch`, so whichever starts first wins. They share the single
`YF_DL_LOCK` and the single DuckDB writer, so running both turns two slow jobs
into two much slower ones and what actually breaks is the 17:30 ET newsletter
scan gate (`SCAN_MIN_TICKERS`). A full ETF run used to take hours, so one
started mid-afternoon was still going when the 16:30 ET auto-scan fired; the
after-scan refresh is ordered behind the scan for the same reason.
It is a dedicated flag rather than reusing `PROC_SCAN` because ~10 sites read
`PROC_SCAN` expecting a stock-scan shape (`progress`, `pause_event`,
`stop_event`, `analysis_dt`, `thread`). `_auto_stale_retry` needs its own copy
of the check: it is reached from `_auto_scan_poll`'s "already done" branch,
which returns before the main guard. The flag is cleared in `_run`'s `finally`
**and** on a failed `th.start()`, or a crashed fetch would block the auto-scan
until Streamlit restarts.

**`_ETF_FETCH_STATE` must live in `scan_state.py`, not `app.py`.** This was the
primary reason the ETF progress bar never appeared: as an `app.py` module global
it was wiped by the very rerun `_start_etf_fetch` triggers (it calls `st.rerun()`
immediately after starting the thread), so every later read got an empty dict.
All the consequences were silent — no progress bar, `running` always False so the
Fetch button never disabled and a second click launched a *concurrent* fetch, and
Stop never rendered, leaving no way to halt a run short of restarting Streamlit.
The thread itself keeps going (it holds its own references), so a fetch could be
hammering Yahoo for hours with nothing in the UI to show it. `app.py` now aliases
`_scan_state.ETF_FETCH`; do not rebind that name to a fresh dict.

**The progress panel must stay OUTSIDE the "Fetch / refresh" expander.** It used
to be rendered inside it, so clicking Fetch showed nothing at all: the handler
calls `st.rerun()`, the rerun re-renders the expander with its hard-coded
`expanded=False`, and the bar, counters and log collapsed out of sight for the
whole run. The expander now takes `expanded=running` (so Stop stays reachable)
and `_render_etf_fetch_progress` is called after it — and before the
`if not etf_tickers: return`, so a first-ever fetch with nothing yet to screen
still shows progress. The panel reports done/total, %, elapsed, ETA, live
ok/failed/no-profile counters and the current ticker; `done` stays 0 until the
first 100-ticker batch lands, so the bar's caption says so explicitly rather
than looking hung. `run_every=2` reruns only the fragment, so on the
running→finished transition it fires one `st.rerun(scope="app")` (guarded by a
`_finish_announced` flag) to refresh the table and re-enable the button.

**Every `log` line also goes to `scan_debug.log`**, under the same `"scan"`
logger and the same `[etf] ...` prefix convention as `[scan] ...` — one file for
both. `etf_fetcher` attaches a handler only if none exists, so the Streamlit and
CLI paths each configure it exactly once in either import order. The in-memory
log list the UI shows is capped at 500 lines and dies with the process; the file
is the record that survives a reconnect, a restart or a crash
(`grep -F '[etf]' scan_debug.log | tail -40`). The run logs a `RUN START`
banner, a per-batch download line with timing, a heartbeat every `_LOG_EVERY`
(25) tickers with counters and ETA, `RUN DONE` with totals, and `RUN FAILED`
with a traceback. Unexpected per-ticker exceptions get a traceback in the file
only; `ValueError` ("no bulk data"/"no price data") is the ordinary delisting
case and gets none. Errors are shown in the UI **grouped by message with
counts** — a rate-limited run otherwise rendered 50 identical
"429 Too Many Requests" lines, burying the one message that differed.

**The Trend Score is recomputed on every read**, by `app.py`'s
`_build_etf_record` calling `scoring.compute_trend_score(tech_row)`.
`tech_indicators.trend_score` is written at fetch time but is only a cache for
SQL-side sorting, used as a fallback for rows too thin to score. Do not "simplify"
the UI to read the column: a weight or band change in `scoring.py` would then need
a full ~5,700-ticker refetch before it showed up. The score's drawdown sub-score
is **distance below the 52w high** (`pct_from_52w_high`, band 25%); it falls back
to `max_drawdown_63d` only when there is under a year of history. Until Oct 2026
it read a `current_drawdown` key that exists nowhere in the codebase, so the
fallback fired 100% of the time and an ETF that dipped and fully recovered was
penalised as hard as one sitting at its lows.

**Profile fetches are the slow half and get rate-limited.** `_extract_profile`
makes 1–2 per-ticker HTTP calls (`.info`, `.funds_data`), all serialised behind the
global `YF_DL_LOCK` (shared with the stock scan), with no VPN rotation. They retry
`[5, 10, 20]`s on 401/429/empty-`.info` — empty counts as transient because the
ticker's OHLCV download already succeeded, so it is live and Yahoo is throttling —
and a ticker that still fails is counted in `results["profile_failed"]` rather than
reported as `ok`. Before that a 401 was swallowed per-ticker: the run claimed
success while Category/Expense/Yield/AUM came back blank for an unknown slice of
the universe.

Known gaps, not yet addressed: 7 tickers (`ARCC, CSQ, GBDC, MFIC, OCSL, PHYS,
PSEC`) sit in **both** `tickers.txt` and `etfs.txt`, and `tech_indicators` is PK
`(ticker, as_of_date)` with `INSERT OR REPLACE`, so whichever fetcher ran last owns
the row and flips `asset_type` — dropping them from `get_etf_tickers()` after a
stock scan and from `get_tickers_with_stale_tech()` after an ETF fetch. The score
also has no leverage/inverse awareness, so leveraged single-stock and inverse
funds structurally dominate the momentum and RS sub-scores (8 of the top 10
liquid ETFs on 2026-11-24). The Daily Scan email labels them but does not
drop them; its second list's $1B/$10M-a-day floor is what keeps it clean.


### Status-change log (read by ~/Code/trade_journal)
`storage.save_status_for_ticker()` appends one JSON line per Status change to
`exports/status_log.jsonl` via `status_log.py`. A separate app, `~/Code/trade_journal`
(Leon's trading journal), reads this file; it never opens this repo's DuckDB.

- **Contract** (the journal depends on it): append-only UTF-8 JSONL; fields `ts` (UTC,
  ISO 8601 with offset), `ticker`, `status`, `prev_status` (or null), `close` (latest
  `price_history` close, or null). Add fields freely; don't rename or remove these.
- **Must never affect the scanner**: the import in `storage.py` is wrapped in try/except,
  `status_log.context()` only reads (on the caller's already-locked cursor, before the
  UPDATE), and `status_log.append()` swallows every error. Keep it that way.
- `exports/` is git-ignored. Deleting the file is safe; the journal treats it as optional.
- If you add another place that changes Status, route it through
  `save_status_for_ticker()` so the change is logged.

### Research studies (`study/`)
Standalone research scripts; read-only with respect to the app (no DuckDB writes). Each study has its own
README with run order and findings. `study/semi_etf/` is the semiconductor ETF study (parts 1-4: performance,
leverage decay, regimes, FRED cycle) and `study/semi_etf/turns/` is part 5 (peak/bottom detection, SOXL entry
policies, unit tests in `turns/tests/`, run `uv run --with pytest pytest turns/tests -q` from `study/semi_etf`).
Part 5b (`turns/strategies.py`, `turns/strat_run.py`, `turns/strat_report.py` -> `turns/strategies_report.html`)
backtests Leon's two-step SOXL entry/exit rules (S1/S2) and an entry×exit combination search; it reads
`turns/out/features*.csv.gz`, so run `turns.run` first. Part 5c (`turns/fed.py` -> `turns/fed_report.html`)
tests Fed hiking/cutting cycles and the 2-year yield against SOX turns and those signals; `fed.FED_CHANGES`
is the hand-kept list of every target change since 1994 (append each new FOMC move), checked against
FRED DFEDTAR/DFEDTARU when `turns.fetch` has pulled them. Part 5d (`turns/scaling.py`) compares scaling in
(ladders, monthly buys, SOXX/SOXL splits) with waiting for S1/S2 from every past -35/-30/-25% point. Part 5e
(`turns/volfilters.py`) tests volatility/technical add-ons to S1/S2.
Data fetches (`fetch.py`, `turns/fetch.py`) need Yahoo/FRED and run on the Mac; outputs (`*.csv`, `*.csv.gz`)
are gitignored, code + READMEs + HTML reports are committed.

### tickers.txt
Large comma-separated file of ~2 500 US tickers used for bulk scan mode. `all_tickers.txt` is a similar list. Neither is actively managed — they are reference lists for the scan queue.
