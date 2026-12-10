"""Section 3 of the Market Close email: the SOXL / SOXX overview table.

Run from the repo root:  uv run --with pytest pytest tests/test_soxl_panel.py -q

Pure rendering -- no network, no database.
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "daily_email"))

import daily_close as dc  # noqa: E402


def _row(t, close, chg, rsi, px=(1.0, -2.0, 30.0), vol=(5.0, 10.0, -20.0)):
    desc = dict(dc.SOXL_PANEL)[t]
    return {"ticker": t, "desc": desc, "close": close, "pct_change": chg,
            "rsi": rsi, "rsi_date": "2026-12-10",
            "px_5d": px[0], "px_3m": px[1], "px_1y": px[2],
            "vol_5d": vol[0], "vol_3m": vol[1], "vol_1y": vol[2]}


def _ctx(panel):
    return {"soxl_panel": panel}


def test_panel_lists_soxl_then_soxx_with_all_columns():
    html = dc._soxl_panel_table(_ctx([_row("SOXL", 30.56, -15.23, 37.1),
                                      _row("SOXX", 128.74, -5.02, 41.0)]))
    for h in ("Close", "Chg", "RSI(14)", "Px 5d/3m/1y", "Vol 5d/3m/1y"):
        assert h in html
    assert html.index("SOXL") < html.index("SOXX")
    assert "30.56" in html and "128.74" in html
    assert "-15.23%" in html and "-5.02%" in html
    assert "37.1" in html and "41.0" in html
    assert "+1% / -2% / +30%" in html and "+5% / +10% / -20%" in html


def test_soxl_rsi_coloured_by_its_bands_soxx_never():
    lo = dc.SOXL_RSI_BUY_THRESHOLD - 1
    hi = dc.SOXL_RSI_SELL_THRESHOLD + 1
    assert dc._rsi_tone("SOXL", lo) == dc.GREEN
    assert dc._rsi_tone("SOXL", hi) == dc.RED
    assert dc._rsi_tone("SOXL", 50.0) == dc.INK
    # SOXL's bands mean nothing for the 1x fund.
    assert dc._rsi_tone("SOXX", lo) == dc.INK
    assert dc._rsi_tone("SOXX", hi) == dc.INK


def test_missing_values_render_as_dashes_not_errors():
    r = _row("SOXX", None, None, None, px=(None, None, None), vol=(None, None, None))
    html = dc._soxl_panel_table(_ctx([r]))
    assert "n/a" in html and "&mdash;" in html
    text = dc._soxl_panel_text(_ctx([r]))
    assert text and "RSI(14) n/a" in text[0]
    assert len(text) == 1            # no horizon line when nothing resolved


def test_text_twin_has_both_rows_and_horizons():
    lines = dc._soxl_panel_text(_ctx([_row("SOXL", 30.56, -15.23, 37.1),
                                      _row("SOXX", 128.74, -5.02, 41.0)]))
    joined = "\n".join(lines)
    assert "SOXL" in joined and "SOXX" in joined
    assert "RSI(14) 37.1" in joined and "RSI(14) 41.0" in joined
    assert joined.count("Px 5d/3m/1y") == 2


def test_empty_panel_renders_nothing():
    assert dc._soxl_panel_table({}) == ""
    assert dc._soxl_panel_text({}) == []
