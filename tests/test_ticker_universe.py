"""Offline checks for the ticker list refresh. Run with:
uv run --with pytest pytest tests/test_ticker_universe.py
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import ticker_fetcher as tf  # noqa: E402

ET = ZoneInfo("America/New_York")
NQ_HEAD = "Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares"
OT_HEAD = "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol"
FOOTER = "File Creation Time: 1223202611:01|||||||"

NASDAQ = {"AAPL": ("Apple Inc. - Common Stock", "N"),
          "OLDX": ("Old Co - Common Stock", "N"),
          "QQQ": ("Invesco QQQ Trust, Series 1", "Y"),
          "SHLL": ("Shell Acquisition Corp - Class A Ordinary Shares", "N"),
          "HIDE": ("Hidden Capital Corp X - Class A Ordinary Shares", "N"),
          "HIDEU": ("Hidden Capital Corp X - Units", "N"),
          "ZTST": ("Test - Common Stock", "N")}
OTHER = {"BRK.B": ("Berkshire Hathaway Inc. New Common Stock", "N", "N"),
         "BAC$L": ("Bank of America Preferred Stock Series L", "N", "N"),
         "SPY": ("State Street SPDR S&P 500 ETF Trust", "P", "Y")}


@pytest.fixture
def env(tmp_path, monkeypatch):
    class Env:
        nasdaq, other, footer = dict(NASDAQ), dict(OTHER), FOOTER
        paths = {"common_file": tmp_path / "c.txt", "etf_file": tmp_path / "e.txt",
                 "scan_file": tmp_path / "t.txt", "state_file": tmp_path / "s.json",
                 "changes_file": tmp_path / "log.csv"}

        def refresh(self, day=1, **kw):
            return tf.refresh_ticker_universe(
                **self.paths, now=datetime(2026, 12, day, 8, 0, tzinfo=ET), **kw)

        def scan(self):
            return self.paths["scan_file"].read_text().split(",")

        def log(self):
            return [(c["date"], c["list"], c["action"], c["ticker"], c["scanned"])
                    for c in tf.load_changes(self.paths["changes_file"])]

    e = Env()

    class Resp:
        def __init__(self, text): self.text = text
        def raise_for_status(self): pass

    def get(url, **_):
        if "nasdaqlisted" in url:
            rows = [NQ_HEAD] + [f"{s}|{n}|Q|{'Y' if s == 'ZTST' else 'N'}|N|100|{f}|N"
                                for s, (n, f) in e.nasdaq.items()]
        else:
            rows = [OT_HEAD] + [f"{s}|{n}|{x}|{s}|{f}|100|N|{s}"
                                for s, (n, x, f) in e.other.items()]
        return Resp("\r\n".join(rows + [e.footer]))

    monkeypatch.setattr(tf.requests, "get", get)
    monkeypatch.setattr(tf, "_MIN_SIZE_RATIO", 0.3)
    e.paths["scan_file"].write_text("OLDX,AAPL,FNMA,BAC-PL")
    e.paths["common_file"].write_text("AAPL,OLDX,BRK-B,SHLL,HIDE")
    e.paths["etf_file"].write_text("QQQ,SPY")
    return e


def test_first_run_catches_up_from_the_list_files(env):
    env.nasdaq["ANT"] = ("Anthropic, PBC - Class A Common Stock", "N")
    env.refresh()
    assert env.scan() == ["OLDX", "AAPL", "FNMA", "BAC-PL", "ANT"]
    assert env.log() == [("2026-12-01", "Stock", "Added", "ANT", "Yes")]
    assert "First check" in tf.load_changes(env.paths["changes_file"])[0]["note"]


def test_new_stock_and_etf_are_added_the_same_day_and_logged(env):
    env.refresh(1)
    assert env.log() == []
    env.nasdaq["ANT"] = ("Anthropic, PBC - Class A Common Stock", "N")
    env.other["NEWE"] = ("New Thing ETF", "Z", "Y")
    env.refresh(2)
    assert env.scan()[-1] == "ANT"
    assert "NEWE" in env.paths["etf_file"].read_text().split(",")
    assert env.log() == [("2026-12-02", "ETF", "Added", "NEWE", "Yes"),
                         ("2026-12-02", "Stock", "Added", "ANT", "Yes")]
    env.refresh(3)
    assert len(env.log()) == 2


def test_delisting_leaves_scan_but_otc_and_preferred_stay(env):
    env.refresh(1)
    del env.nasdaq["OLDX"]
    env.refresh(2)
    assert env.scan() == ["AAPL", "FNMA", "BAC-PL"]
    assert env.log() == [("2026-12-02", "Stock", "Removed", "OLDX", "Yes")]
    assert tf.unlisted_in_scan(env.paths["scan_file"], env.paths["state_file"]) == ["FNMA"]


def test_symbol_missing_for_a_day_comes_back(env):
    env.refresh(1)
    pref = env.other.pop("BAC$L")
    old = env.nasdaq.pop("OLDX")
    env.refresh(2)
    assert env.scan() == ["AAPL", "FNMA"]
    env.other["BAC$L"], env.nasdaq["OLDX"] = pref, old
    env.refresh(3)
    assert set(env.scan()) == {"AAPL", "FNMA", "OLDX", "BAC-PL"}


def test_ticker_change_is_paired(env):
    env.refresh(1)
    env.nasdaq["NEWX"] = env.nasdaq.pop("OLDX")
    env.refresh(2)
    assert env.scan() == ["AAPL", "FNMA", "BAC-PL", "NEWX"]
    notes = {c["ticker"]: c["note"] for c in tf.load_changes(env.paths["changes_file"])}
    assert notes == {"OLDX": "Ticker change to NEWX", "NEWX": "Ticker change from OLDX"}


def test_spac_waits_for_its_merger(env):
    env.refresh(1)
    env.nasdaq["ZSPC"] = ("Zed Acquisition Corp. II - Class A Ordinary Shares", "N")
    env.refresh(2)
    assert "ZSPC" not in env.scan() and env.log()[0][-1] == "No"
    env.nasdaq["ZSPC"] = ("Zed Robotics Inc. - Common Stock", "N")
    del env.nasdaq["HIDEU"]                 # its only sign of being a shell
    env.refresh(3)
    assert env.scan()[-2:] == ["HIDE", "ZSPC"] or env.scan()[-2:] == ["ZSPC", "HIDE"]


def test_hand_removed_ticker_is_not_put_back(env):
    env.refresh(1)
    env.paths["scan_file"].write_text("AAPL")
    env.refresh(2)
    assert env.scan() == ["AAPL"]


@pytest.mark.parametrize("fault", ["truncated", "shrunk"])
def test_bad_download_changes_nothing(env, fault, monkeypatch):
    env.refresh(1)
    before = {k: p.read_text() for k, p in env.paths.items() if p.exists()}
    if fault == "truncated":
        env.footer = "MSFT|Micro"
    else:
        monkeypatch.setattr(tf, "_MIN_SIZE_RATIO", 0.9)
        for s in ("OLDX", "SHLL", "HIDE"):
            del env.nasdaq[s]
    with pytest.raises(ValueError):
        env.refresh(2)
    assert before == {k: p.read_text() for k, p in env.paths.items() if p.exists()}


def test_dry_run_writes_nothing(env):
    env.nasdaq["ANT"] = ("Anthropic, PBC - Class A Common Stock", "N")
    res = env.refresh(1, write=False)
    assert res["scan"]["added"] == ["ANT"]
    assert "ANT" not in env.scan() and not env.paths["state_file"].exists()


def test_refresh_due(env):
    state = env.paths["state_file"]
    assert tf.refresh_due(datetime(2026, 12, 1, 3, tzinfo=ET), state)
    env.refresh(1)                                         # Tue 08:00
    at = lambda d, h, m=0: tf.refresh_due(datetime(2026, 12, d, h, m, tzinfo=ET), state)
    assert not at(1, 16, 14)
    assert at(1, 16, 15)
    env.refresh(4)                                         # Fri 08:00
    assert at(5, 9)                                        # Friday's 16:15 was missed
    tf.refresh_ticker_universe(**env.paths, now=datetime(2026, 12, 4, 17, tzinfo=ET))
    assert not at(5, 9) and not at(6, 23) and not at(7, 7, 59)
    assert at(7, 8)
