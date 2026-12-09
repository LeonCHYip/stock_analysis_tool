"""Split / dividend consistency of stored price_history.

Run from the repo root:  uv run --with pytest pytest tests/test_price_sync.py -q

Covers the pure decision logic in technical_fetcher (check_window,
full_rewrite_anchor_items) and the storage writes it drives
(save_price_history's bulk insert, reanchor_price_history_before) against a
throwaway DuckDB file -- never the real database.
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import technical_fetcher as tf  # noqa: E402


def _frame(dates, close, adj=None, vol=None) -> pd.DataFrame:
    close = np.asarray(close, dtype=float)
    adj = close if adj is None else np.asarray(adj, dtype=float)
    vol = np.full(len(close), 1000) if vol is None else np.asarray(vol)
    return pd.DataFrame({
        "Open": close, "High": close * 1.01, "Low": close * 0.99,
        "Close": close, "Adj Close": adj, "Volume": vol,
    }, index=pd.DatetimeIndex(pd.to_datetime(dates)))


DATES = pd.bdate_range("2026-10-01", periods=10).strftime("%Y-%m-%d").tolist()


def _stored(dates, close, adj):
    return {d: (round(c, 4), None if a is None else round(a, 4))
            for d, c, a in zip(dates, close, adj)}


# ── check_window ─────────────────────────────────────────────────────────────

def test_unchanged_window_is_incremental_with_factor_one():
    close = np.linspace(100, 109, 10)
    df = _frame(DATES, close)
    stored = _stored(DATES[:8], close[:8], close[:8])
    r = tf.check_window(df, DATES[7], stored)
    assert r["ok"] and r["adj_factor"] == 1.0 and r["anchor"] == DATES[0]


def test_dividend_since_last_fetch_rescales_by_yahoos_factor():
    # Stored before the ex-date; Yahoo now scales every earlier adj close by f.
    close = np.linspace(100, 109, 10)
    f = 1 - 0.80 / close[7]                      # $0.80 dividend, ex-date DATES[8]
    fresh_adj = close.copy()
    fresh_adj[:8] *= f
    df = _frame(DATES, close, fresh_adj)
    stored = _stored(DATES[:8], close[:8], close[:8])
    r = tf.check_window(df, DATES[7], stored)
    assert r["ok"] and r["reason"] == "dividend re-anchor"
    assert r["adj_factor"] == pytest.approx(f, rel=1e-6)


def test_late_posted_dividend_inside_overlap_is_caught_at_the_earliest_anchor():
    # Ex-date DATES[3] fell inside what we had already stored (Yahoo posted it
    # late). The last stored date is unaffected; only the earliest anchor sees it.
    close = np.linspace(100, 109, 10)
    f = 0.99
    fresh_adj = close.copy()
    fresh_adj[:3] *= f
    df = _frame(DATES, close, fresh_adj)
    stored = _stored(DATES[:8], close[:8], close[:8])
    r = tf.check_window(df, DATES[7], stored)
    assert r["ok"] and r["anchor"] == DATES[0]
    assert r["adj_factor"] == pytest.approx(f, rel=1e-6)


def test_split_restates_close_and_forces_full_download():
    close = np.linspace(100, 109, 10)
    df = _frame(DATES, close / 2)                 # 2:1 split restates everything
    stored = _stored(DATES[:8], close[:8], close[:8])
    r = tf.check_window(df, DATES[7], stored)
    assert not r["ok"] and "split" in r["reason"]


def test_rounding_noise_is_not_a_dividend():
    close = np.linspace(100, 109, 10)
    df = _frame(DATES, close, close * (1 + 3e-7))   # Yahoo's float32 wobble
    stored = _stored(DATES[:8], close[:8], close[:8])
    r = tf.check_window(df, DATES[7], stored)
    assert r["ok"] and r["adj_factor"] == 1.0


@pytest.mark.parametrize("case", ["no_rows", "last_missing", "null_adj", "no_adj_col"])
def test_inconclusive_cases_take_the_full_download(case):
    close = np.linspace(100, 109, 10)
    df = _frame(DATES, close)
    stored = _stored(DATES[:8], close[:8], close[:8])
    last = DATES[7]
    if case == "no_rows":
        stored = {}
    elif case == "last_missing":
        df = df.drop(pd.Timestamp(last))
    elif case == "null_adj":
        stored[DATES[0]] = (stored[DATES[0]][0], None)
    elif case == "no_adj_col":
        df = df.drop(columns=["Adj Close"])
    assert not tf.check_window(df, last, stored)["ok"]


def test_intraday_bar_stored_last_time_forces_full_download():
    close = np.linspace(100, 109, 10)
    df = _frame(DATES, close)
    stored = _stored(DATES[:8], close[:8], close[:8])
    stored[DATES[7]] = (round(close[7] - 0.37, 4), round(close[7] - 0.37, 4))
    assert not tf.check_window(df, DATES[7], stored)["ok"]


# ── full_rewrite_anchor_items ────────────────────────────────────────────────

def test_full_rewrite_anchor_split_and_dividend():
    close = np.linspace(100, 109, 10)
    adj = close * 0.98
    df = _frame(DATES, close / 4, adj / 4)        # 4:1 split + dividends
    stored = {"X": _stored(DATES[:3], close[:3], close[:3])}
    items, unanchored = tf.full_rewrite_anchor_items({"X": df}, stored)
    assert not unanchored
    (t, d, cf, af), = items
    assert (t, d) == ("X", DATES[0])
    assert cf == pytest.approx(0.25, rel=1e-6)
    assert af == pytest.approx(0.98 / 4, rel=1e-5)


def test_full_rewrite_anchor_nothing_to_do_or_nothing_stored():
    close = np.linspace(100, 109, 10)
    df = _frame(DATES, close)
    same = {"X": _stored(DATES, close, close)}
    assert tf.full_rewrite_anchor_items({"X": df}, same) == ([], [])
    assert tf.full_rewrite_anchor_items({"X": df}, {}) == ([], [])


# ── storage: bulk insert + re-anchor SQL against a temp DuckDB ───────────────

@pytest.fixture()
def tmp_storage(tmp_path, monkeypatch):
    import storage
    monkeypatch.setattr(storage, "DB_PATH", tmp_path / "t.duckdb")
    monkeypatch.setattr(storage, "_global_conn", None)
    storage.init_db()
    yield storage
    try:
        storage._global_conn.close()
    except Exception:
        pass
    monkeypatch.setattr(storage, "_global_conn", None)


def test_bulk_save_roundtrip_and_nulls(tmp_storage):
    s = tmp_storage
    rows = [("2026-10-01", 1.0, 1.1, 0.9, 1.05, 1.0, 100),
            ("2026-10-02", None, None, None, 1.06, None, None)]
    s.save_price_history("ABC", rows)
    s.save_price_history("ABC", [("2026-10-02", 1.0, 1.2, 0.95, 1.07, 1.02, 200)])  # replace
    got = s.get_price_history_since(["ABC"], "2026-10-01")["ABC"]
    assert got == {"2026-10-01": (1.05, 1.0), "2026-10-02": (1.07, 1.02)}
    con = s._conn()
    assert con.execute("SELECT COUNT(*) FROM price_history WHERE ticker='ABC'").fetchone()[0] == 2
    assert con.execute("SELECT COUNT(*) FROM price_history WHERE isnan(close)").fetchone()[0] == 0


def test_reanchor_only_touches_rows_before_the_anchor(tmp_storage):
    s = tmp_storage
    s.save_price_history("ABC", [(d, 10.0, 10.0, 10.0, 10.0, 10.0, 1000) for d in DATES])
    s.save_price_history("XYZ", [(d, 10.0, 10.0, 10.0, 10.0, 10.0, 1000) for d in DATES])
    n = s.reanchor_price_history_before([("ABC", DATES[5], 0.5, 0.49),
                                         ("XYZ", DATES[5], 1.0, 1.0)])  # no-op dropped
    assert n == 1
    con = s._conn()
    rows = con.execute("SELECT CAST(date AS TEXT), close, adj_close, volume FROM price_history "
                       "WHERE ticker='ABC' ORDER BY date").fetchall()
    for d, c, a, v in rows:
        if d < DATES[5]:
            assert (c, a, v) == (5.0, 4.9, 2000)
        else:
            assert (c, a, v) == (10.0, 10.0, 1000)
    assert con.execute("SELECT MIN(close) FROM price_history WHERE ticker='XYZ'").fetchone()[0] == 10.0
