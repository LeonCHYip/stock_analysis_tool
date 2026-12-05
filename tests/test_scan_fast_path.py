"""Offline checks for the incremental (fast-path) technical scan.

No network: synthetic OHLCV is written to a throwaway DuckDB, then the
fast path (DB history + small fresh window) is compared against a full
download of the same series. Run with:  uv run --with pytest pytest tests/
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import storage  # noqa: E402
import technical_fetcher as tf  # noqa: E402


def _synthetic(n_days: int = 2520, seed: int = 0, div_on: str | None = None,
               div_pct: float = 0.01) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range(end="2026-12-04", periods=n_days)
    close = 50 * np.exp(np.cumsum(rng.normal(0.0004, 0.02, n_days)))
    df = pd.DataFrame({
        "Open": close * (1 + rng.normal(0, 0.003, n_days)),
        "High": close * 1.01,
        "Low": close * 0.99,
        "Close": close,
        "Volume": rng.integers(1_000_000, 5_000_000, n_days).astype(float),
    }, index=idx)
    adj = df["Close"].copy()
    if div_on is not None:
        adj[adj.index < pd.Timestamp(div_on)] *= (1 - div_pct)
    df["Adj Close"] = adj
    return df.round(4)


@pytest.fixture()
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", tmp_path / "test.duckdb")
    monkeypatch.setattr(storage, "_global_conn", None)
    storage.init_db()
    yield
    if storage._global_conn is not None:
        storage._global_conn.close()
    storage._global_conn = None


def _stored(ticker: str, date: str):
    pair = [(ticker, date)]
    return (storage.get_price_history_close_at(pair).get(pair[0]),
            storage.get_price_history_adj_close_at(pair).get(pair[0]))


def test_unchanged_history_takes_fast_path(db):
    full = _synthetic()
    storage.save_price_history("AAA", tf._extract_price_rows(full.iloc[:-1]))
    last = full.index[-2].date().isoformat()
    close, adj = _stored("AAA", last)
    assert not tf._price_history_needs_full_reupload(last, close, full.iloc[-60:], adj)


def test_split_forces_full_reupload(db):
    full = _synthetic()
    storage.save_price_history("AAA", tf._extract_price_rows(full.iloc[:-1]))
    last = full.index[-2].date().isoformat()
    close, adj = _stored("AAA", last)
    split = full.copy()
    split[["Open", "High", "Low", "Close", "Adj Close"]] /= 2
    assert tf._price_history_needs_full_reupload(last, close, split.iloc[-60:], adj)


def test_new_dividend_forces_full_reupload(db):
    before = _synthetic()
    storage.save_price_history("AAA", tf._extract_price_rows(before.iloc[:-1]))
    last = before.index[-2].date().isoformat()
    close, adj = _stored("AAA", last)
    # Ex-dividend today: raw Close unchanged, all earlier Adj Close restated.
    after = _synthetic(div_on=before.index[-1].date().isoformat())
    assert tf._price_history_needs_full_reupload(last, close, after.iloc[-60:], adj)
    # Old two-arg call (no adj compare) would have missed it.
    assert not tf._price_history_needs_full_reupload(last, close, after.iloc[-60:])


def test_fast_path_indicators_match_full_download(db):
    full = _synthetic(div_on="2024-06-03")
    storage.save_price_history("AAA", tf._extract_price_rows(full.iloc[:-1]))
    check_start = full.index[-60].date().isoformat()
    older = storage.get_price_history_before(["AAA"], check_start)["AAA"]
    assembled = tf._assemble_price_df(older, full.iloc[-60:])
    assert len(assembled) == len(full)

    fast = tf._compute_all_indicators("AAA", assembled)
    slow = tf._compute_all_indicators("AAA", full)
    assert "error" not in fast and "error" not in slow
    mismatched = []
    for k, v in slow.items():
        w = fast.get(k)
        if isinstance(v, float) and isinstance(w, float):
            if not np.isclose(v, w, rtol=1e-6, atol=1e-6):
                mismatched.append((k, v, w))
        elif v != w:
            mismatched.append((k, v, w))
    assert not mismatched, mismatched
