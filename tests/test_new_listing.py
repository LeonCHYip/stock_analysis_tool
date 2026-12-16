"""Fresh IPOs: short price history must still compute and Cust Px% must fill."""

import duckdb
import numpy as np
import pandas as pd
import pytest

import storage


def _short_df(n: int) -> pd.DataFrame:
    idx = pd.bdate_range("2026-11-19", periods=n)
    c = pd.Series(np.linspace(100, 120, n), index=idx)
    return pd.DataFrame({"Open": c, "High": c * 1.02, "Low": c * 0.98,
                         "Close": c, "Adj Close": c, "Volume": 1e6}, index=idx)


@pytest.mark.parametrize("n", [1, 5, 13, 18, 27, 28])
def test_compute_all_indicators_short_history(n):
    import technical_fetcher as tf
    fields = tf._compute_all_indicators("NEW", _short_df(n))
    assert "error" not in fields
    if n < 28:
        assert fields["adx14"] is None


@pytest.fixture
def mem_db(monkeypatch):
    con = duckdb.connect()
    con.execute("CREATE TABLE price_history(ticker VARCHAR, date DATE, close DOUBLE, volume BIGINT)")
    con.execute("""INSERT INTO price_history VALUES
        ('NEW','2026-12-03',100,10), ('NEW','2026-12-04',110,20), ('NEW','2026-12-15',150,30),
        ('OLD','2026-11-28',50,5),   ('OLD','2026-12-15',60,6)""")
    monkeypatch.setattr(storage, "_conn", lambda: con)
    return con


def test_custom_returns_start_before_listing_uses_first_close(mem_db):
    r = storage.get_custom_period_returns(["NEW", "OLD", "NONE"], "2026-12-01", "2026-12-15")
    assert r["NEW"]["Cust Px%"] == pytest.approx(50.0)   # 100 -> 150
    assert r["OLD"]["Cust Px%"] == pytest.approx(20.0)   # snaps back to 11-28
    assert r["NONE"]["Cust Px%"] is None


def test_custom_returns_end_before_listing_is_empty(mem_db):
    r = storage.get_custom_period_returns(["NEW"], "2026-12-01", "2026-12-02")
    assert r["NEW"]["Cust Px%"] is None
