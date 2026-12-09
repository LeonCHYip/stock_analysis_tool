"""Offline checks for the SOXX constituent map in the close newsletter.

No network: synthetic prices stand in for Yahoo. Run with:
    uv run --with pytest pytest tests/
"""
from __future__ import annotations

import email
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "daily_email"))

import soxx_map  # noqa: E402


def _series(values, end="2026-12-04"):
    idx = pd.bdate_range(end=end, periods=len(values))
    return pd.Series(np.asarray(values, dtype=float), index=idx)


def _frame(**cols):
    return pd.DataFrame(cols)


def test_distance_and_ath_counts():
    # Rises to 200 (all-time high) 40 sessions before the end, then fades to 150.
    up = np.linspace(100, 200, 300)
    down = np.linspace(199, 150, 40)
    c = _series(np.concatenate([up, down]))
    pts = soxx_map.compute_points(_frame(X=c), _frame(X=c))
    p = pts["X"]
    assert p["pct_from_high"] == pytest.approx(-25.0)
    assert p["sessions_since_ath"] == 40
    assert p["pct_from_ath"] == pytest.approx(-25.0)
    assert soxx_map.ath_bucket(p["sessions_since_ath"]) == 3     # <= 90 sessions
    assert p["rsi"] < 30                                         # steady decline
    assert p["rsi_prev"] is not None and p["pct_prev"] > p["pct_from_high"]


def test_52w_window_differs_from_all_time():
    # ATH of 300 long ago (> 252 sessions), then a lower plateau with a 52w high of 120.
    old = np.concatenate([np.linspace(100, 300, 100), np.linspace(300, 100, 200)])
    recent = np.concatenate([np.linspace(100, 120, 200), np.linspace(120, 108, 100)])
    c = _series(np.concatenate([old, recent]))
    p = soxx_map.compute_points(_frame(X=c), _frame(X=c))["X"]
    assert p["pct_from_high"] == pytest.approx(-10.0)
    assert p["pct_from_ath"] == pytest.approx(-64.0)
    assert p["sessions_since_ath"] > 252
    assert soxx_map.ath_bucket(p["sessions_since_ath"]) == 4


def test_new_high_today_is_zero_and_never_positive():
    c = _series(np.linspace(50, 100, 120))
    h = c * 0.99          # stale highs below the close: distance must clamp to 0
    p = soxx_map.compute_points(_frame(X=c), _frame(X=h))["X"]
    assert p["pct_from_high"] == pytest.approx(0.0)
    assert p["sessions_since_ath"] == 0
    assert soxx_map.ath_bucket(0) == 0


@pytest.mark.parametrize("n,bucket", [(0, 0), (1, 1), (5, 1), (6, 2), (30, 2),
                                      (31, 3), (90, 3), (91, 4), (None, 4)])
def test_ath_bucket_edges(n, bucket):
    assert soxx_map.ath_bucket(n) == bucket


def test_short_history_skipped():
    c = _series(np.linspace(10, 11, 20))
    assert soxx_map.compute_points(_frame(X=c), _frame(X=c)) == {}


def test_breadth_excludes_index():
    pts = {
        "A": {"rsi": 75, "pct_from_high": 0.0, "sessions_since_ath": 0},
        "B": {"rsi": 25, "pct_from_high": -30.0, "sessions_since_ath": 200},
        "C": {"rsi": 50, "pct_from_high": -5.0, "sessions_since_ath": 10},
        "SOXX": {"rsi": 60, "pct_from_high": -2.0, "sessions_since_ath": 3},
    }
    b = soxx_map.breadth(pts)
    assert (b["n"], b["near_high"], b["at_high"], b["overbought"], b["oversold"],
            b["new_ath"]) == (3, 2, 1, 1, 1, 1)
    assert "2/3 within 10%" in soxx_map.breadth_line(b)


def _random_universe(n=12, seed=1):
    rng = np.random.default_rng(seed)
    closes = {}
    for i in range(n):
        closes[f"T{i}"] = _series(50 * np.exp(np.cumsum(rng.normal(0.0005, 0.025, 600))))
    closes["SOXX"] = _series(200 * np.exp(np.cumsum(rng.normal(0.0004, 0.015, 600))))
    df = pd.DataFrame(closes)
    return df, df * 1.01


def test_render_png():
    close, high = _random_universe()
    pts = soxx_map.compute_points(close, high)
    meta = {t: {"segment": seg, "market_cap": cap} for t, seg, cap in
            zip(close.columns, ["memory", "equipment", "RF", "foundry"] * 4,
                [5e12, 1e10, 2e11, None] * 4)}
    png = soxx_map.render_png(pts, meta, "2026-12-04")
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert 10_000 < len(png) < 600_000


def test_mailer_attaches_inline_png():
    import mailer
    msg = mailer.build_message("s", '<img src="cid:soxx_map">', "t", ["a@example.com"],
                               inline_images={"soxx_map": b"\x89PNGfake"})
    parsed = email.message_from_bytes(msg.as_bytes())
    parts = list(parsed.walk())
    types = [p.get_content_type() for p in parts]
    assert "multipart/related" in types and "text/plain" in types
    img = next(p for p in parts if p.get_content_type() == "image/png")
    assert img["Content-ID"] == "<soxx_map>"
    assert img.get_payload(decode=True) == b"\x89PNGfake"


def test_fetch_appends_session_and_archive_inlines(monkeypatch):
    import daily_close as dc
    close, high = _random_universe(n=6)
    close = close.iloc[:-1]            # history lags: session bar not published yet
    high = high.iloc[:-1]
    frames = {t: pd.DataFrame({"Close": close[t], "High": high[t]}) for t in close.columns}
    df = pd.concat(frames, axis=1)
    monkeypatch.setattr(dc.yf, "download", lambda *a, **k: df)
    session = "2026-12-04"
    last = float(close["T0"].iloc[-1])
    latest = {"T0": {"close": last * 10, "bar_date": session}}
    pts = dc.fetch_soxx_map(list(close.columns), latest, session)
    assert set(pts) == set(close.columns)
    assert pts["T0"]["sessions_since_ath"] == 0      # 10x on the appended day

    png = soxx_map.render_png(pts, {}, session)
    ctx = {"soxx_map_png": png, "soxx_map_points": pts}
    html = dc._soxx_map_html(ctx)
    assert f'src="cid:{dc.SOXX_MAP_CID}"' in html
    archived = dc.inline_images_for_archive(html, dc.inline_images(ctx))
    assert "cid:" not in archived and "data:image/png;base64," in archived
