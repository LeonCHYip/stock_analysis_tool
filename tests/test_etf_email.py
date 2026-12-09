"""ETF lists in the Daily Scan email (daily_email/daily_close.py).

Run from the repo root:  uv run --with pytest pytest tests/test_etf_email.py -q

Uses an in-memory DuckDB with a handful of synthetic funds -- never the real
database -- and writes the cache to a temp dir.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "daily_email"))

import daily_close as dc  # noqa: E402

ET = dc.ET


@pytest.mark.parametrize("name,category,expected", [
    ("ProShares UltraPro QQQ", "", True),
    ("ProShares Ultra S&P500", "", True),
    ("ProShares Short S&P500", "", True),
    ("Tradr 2X Long CBRS Daily", "", True),
    ("YieldMax MSTR Short Option Income Strategy ETF", "", True),
    ("Franklin Ultra Short Bond ETF", "", False),
    ("JPMorgan Ultra-Short Income ETF", "", False),
    ("Vanguard Short-Term Bond Index Fund ETF Shares", "", False),
    ("YieldMax Ultra Option Income Strategy ETF", "", False),
    ("Calamos Long/Short Equity & Dynamic Income Term Trust", "", False),
    # category is trusted first; a stated multiple beats a mis-filed category
    ("ProShares Short High Yield", "Trading--Inverse Debt", True),
    ("Leverage Shares 2X Long UNH Daily ETF", "Industrials", True),
    ("State Street SPDR S&P Leveraged Ln ETF", "Bank Loan", False),
    ("Innovator U.S. Equity Ultra Buffer ETF - April", "Defined Outcome", False),
    ("SPDR S&P 500 ETF Trust", "Large Blend", False),
    (None, None, False),
])
def test_is_leveraged(name, category, expected):
    assert dc.is_leveraged(name, category) is expected


def _row(score, aum=None, avg_volume=None, dvol=None, **kw):
    return {"trend_score": score, "aum": aum, "avg_volume": avg_volume,
            "dvol_20d": dvol, **kw}


def test_select_etf_lists_thresholds_and_ties():
    blob = {"rows": {
        "BIG":   _row(70.0, aum=5e9, avg_volume=1e6, dvol=50e6),
        "THIN":  _row(90.0, aum=10e6, avg_volume=10e3, dvol=1e5),   # below both floors
        "NEW":   _row(85.0),                                         # no profile: passes list 1
        "VOLY":  _row(80.0, aum=20e6, avg_volume=80e3, dvol=2e6),   # volume floor alone
        "AAA":   _row(60.0, aum=2e9, avg_volume=1e6, dvol=20e6),
        "ZZZ":   _row(60.0, aum=2e9, avg_volume=1e6, dvol=20e6),
        "LOWDV": _row(95.0, aum=3e9, avg_volume=1e5, dvol=5e6),     # $1B+ but thin $vol
        "NOSC":  _row(None, aum=9e9, dvol=9e9),                      # unscorable: dropped
    }}
    top, sizeable, n_liquid, n_sizeable = dc.select_etf_lists(blob)
    assert [r["ticker"] for r in top] == ["LOWDV", "NEW", "VOLY", "BIG", "AAA", "ZZZ"]
    assert [r["ticker"] for r in sizeable] == ["BIG", "AAA", "ZZZ"]
    assert (n_liquid, n_sizeable) == (6, 3)


def _prefs(auto=True, etf=True):
    return {"auto_scan_enabled": auto, "etf_auto_refresh": etf}


def test_etf_wait_reason():
    s = "2026-12-08"
    evening = datetime(2026, 12, 8, 17, 30, tzinfo=ET)
    late = datetime(2026, 12, 8, 19, 0, tzinfo=ET)
    next_morning = datetime(2026, 12, 9, 8, 0, tzinfo=ET)
    stale = {"close_date": "2026-12-05"}
    fresh = {"close_date": "2026-12-08"}
    assert dc.etf_wait_reason(stale, s, evening, _prefs())          # waits
    assert dc.etf_wait_reason({}, s, evening, _prefs())             # nothing exported yet
    assert dc.etf_wait_reason(fresh, s, evening, _prefs()) is None  # data is current
    assert dc.etf_wait_reason(stale, s, late, _prefs()) is None     # past the cut-off
    assert dc.etf_wait_reason(stale, s, next_morning, _prefs()) is None  # catch-up run
    assert dc.etf_wait_reason(stale, s, evening, _prefs(etf=False)) is None
    assert dc.etf_wait_reason(stale, s, evening, _prefs(auto=False)) is None


def _db():
    con = duckdb.connect(":memory:")
    con.execute("""CREATE TABLE tech_indicators (ticker TEXT, as_of_date DATE,
        asset_type TEXT, daily_pct_change DOUBLE, ret_5d DOUBLE, ret_60d DOUBLE,
        ret_252d DOUBLE, pct_from_52w_high DOUBLE, avg_dollar_vol_20d DOUBLE,
        pct_from_sma20 DOUBLE, pct_from_sma50 DOUBLE, rsi14 DOUBLE,
        trend_score DOUBLE)""")
    con.execute("""CREATE TABLE etf_profile (ticker TEXT, fetch_date DATE,
        long_name TEXT, category TEXT, fund_family TEXT, expense_ratio DOUBLE,
        aum DOUBLE, avg_volume DOUBLE)""")
    rows = []
    # 6 funds with a 12-05 row; 4 of them also have 12-08; one has only 12-09
    # (an intraday fetch after the session being reported).
    for t in ["A", "B", "C", "D", "E", "F"]:
        rows.append((t, "2026-12-05", "etf", 1.0, 1, 5, 10, -3, 2e7, 2, 3, 55, 50))
    for t in ["A", "B", "C", "D"]:
        rows.append((t, "2026-12-08", "etf", 2.0, 2, 6, 11, -2, 2e7, 2, 3, 55, 50))
    rows.append(("G", "2026-12-09", "etf", 9.0, 9, 9, 9, 0, 2e7, 2, 3, 55, 50))
    rows.append(("ARCC", "2026-12-08", "etf", 1.0, 1, 1, 1, 0, 2e7, 2, 3, 55, 50))
    con.executemany("INSERT INTO tech_indicators VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    con.execute("INSERT INTO etf_profile VALUES ('A','2026-11-01','Old name','Large Blend','X',0.1,1e9,1e6),"
                "('A','2026-12-01','Fund A','Large Blend','X',0.1,2e9,1e6),"
                "('B','2026-12-01','ProShares UltraPro B','','P',0.9,1e8,1e6)")
    return con


def test_refresh_etf_cache_reads_one_cohort(tmp_path, monkeypatch):
    monkeypatch.setattr(dc, "REPORTS_DIR", tmp_path)
    monkeypatch.setattr(dc, "ETF_CACHE", tmp_path / "etf_cache.json")
    monkeypatch.setattr(dc, "_stock_universe", lambda: {"ARCC"})
    meta = dc.refresh_etf_cache(_db(), session="2026-12-08")
    # 12-08 holds 4 of 6 newest rows (>= half of the biggest date) -> cohort.
    # G's only row is after the session and must not leak in; ARCC is a stock.
    assert meta["close_date"] == "2026-12-08"
    assert sorted(meta["rows"]) == ["A", "B", "C", "D"]
    assert meta["rows"]["A"]["name"] == "Fund A"          # latest profile wins
    assert meta["rows"]["A"]["aum"] == 2e9
    assert meta["rows"]["A"]["pct_change"] == 2.0          # read AT the cohort date
    assert meta["rows"]["B"]["leveraged"] is True
    assert meta["rows"]["A"]["trend_score"] is not None
    assert dc.read_etf_cache()["close_date"] == "2026-12-08"


def test_refresh_etf_cache_small_manual_fetch_does_not_win(tmp_path, monkeypatch):
    monkeypatch.setattr(dc, "REPORTS_DIR", tmp_path)
    monkeypatch.setattr(dc, "ETF_CACHE", tmp_path / "etf_cache.json")
    monkeypatch.setattr(dc, "_stock_universe", lambda: set())
    con = _db()
    # Only one fund refreshed on 12-08 now: 12-05 (5 funds) is the cohort, and
    # the refreshed fund is read at 12-05 too, so every row is comparable.
    con.execute("DELETE FROM tech_indicators WHERE as_of_date = DATE '2026-12-08' "
                "AND ticker IN ('B','C','D','ARCC')")
    meta = dc.refresh_etf_cache(con, session="2026-12-08")
    assert meta["close_date"] == "2026-12-05"
    assert sorted(meta["rows"]) == ["A", "B", "C", "D", "E", "F"]
    assert meta["rows"]["A"]["pct_change"] == 1.0


def test_scan_email_renders_etf_sections():
    blob = {"close_date": "2026-12-05", "exported_at": "x", "rows": {
        "BIG": _row(70.0, aum=5e9, avg_volume=1e6, dvol=50e6, name="Big Fund",
                    category="Large Blend", pct_change=1.2, px_5d=1, px_3m=2,
                    px_1y=3, from_high=-4, leveraged=False),
        "LEV": _row(80.0, aum=1e8, avg_volume=1e6, dvol=5e6, name="Lev 3X",
                    category="Trading--Leveraged Equity", pct_change=-3.0,
                    leveraged=True),
    }}
    ctx = dc.build_scan_ctx({"n_scanned_session": 0, "rows": {}}, "2026-12-08",
                            [], [], {}, etf_blob=blob)
    assert ctx["etf_behind"] == 1
    html, text = dc.render_scan_html(ctx), dc.render_scan_text(ctx)
    for out in (html, text):
        assert "BIG" in out and "LEV" in out
        assert "2026-12-05" in out                      # stale note names the date
    assert "leveraged/inverse" in html
    assert "TOP 10 SIZEABLE ETFS" in text
    empty = dc.build_scan_ctx({"rows": {}}, "2026-12-08", [], [], {}, etf_blob={})
    assert "No ETF data has been exported yet" in dc.render_scan_text(empty)
