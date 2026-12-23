"""
ticker_fetcher.py — Fetch the current US-listed symbol universe from the
official NASDAQ Trader symbol directory and split it into two lists:

  * tickers_common.txt  — common stocks / ADRs (the scan-universe superset)
  * etfs.txt            — ETFs, ETNs, and closed-end funds / BDCs

Source files (Nasdaq regenerates them several times each trading day):
  https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt
  https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt

Each refresh is compared with the previous one, and the difference drives three
things:
  * tickers_common.txt and etfs.txt are rewritten;
  * tickers.txt, the curated list the stock scan uses, is PATCHED: newly listed
    stocks are appended and names that left the exchanges are taken out.
    Nothing else in it is touched, so hand edits survive, and a stock Leon
    removed by hand is not put back;
  * every addition and removal is appended to ticker_changes.csv with its date.

Blank-check shells (SPACs) are logged but not added to tickers.txt. They have
no business to score. When the shell completes its merger it stops looking like
one, and is added then.

Classification (case-insensitive on the security name; symbol shape as backup):
  drop   — warrants / units / rights, preferred ($ symbol or "Preferred"),
           exchange-traded debt (senior/subordinated notes, debentures)
  fund   — ETF flag = Y, or ETN, or "Closed End Fund" (CEFs / BDCs)
  common — everything else (common stock, ordinary shares, ADRs, class shares)

Symbols are normalised to yfinance form: class-share dots become dashes
(BRK.B -> BRK-B), matching the existing tickers.txt convention (e.g. AKO-B).

CLI:
  uv run python ticker_fetcher.py            # fetch + update lists + log changes
  uv run python ticker_fetcher.py --dry-run  # fetch + print counts/diff only
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
import threading
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

# ── Source URLs ──────────────────────────────────────────────────────────────
NASDAQ_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
OTHER_LISTED_URL  = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"

# ── Files ────────────────────────────────────────────────────────────────────
_DIR             = Path(__file__).parent
COMMON_FILE      = _DIR / "tickers_common.txt"
ETF_FILE         = _DIR / "etfs.txt"
SCAN_FILE        = _DIR / "tickers.txt"            # what the stock scan reads
STATE_FILE       = _DIR / "ticker_universe.json"   # last directory snapshot
CHANGES_FILE     = _DIR / "ticker_changes.csv"     # append-only change log

_ET = ZoneInfo("America/New_York")
# Weekday refresh times, ET. The first picks up that day's listings before the
# open; the second runs just ahead of the 16:30 stock scan.
REFRESH_SLOTS = ((8, 0), (16, 15))

CHANGE_FIELDS = ["date", "time_et", "list", "action", "ticker", "name",
                 "exchange", "scanned", "note"]
_EXCHANGES = {"A": "NYSE American", "N": "NYSE", "P": "NYSE Arca",
              "Z": "Cboe BZX", "V": "IEX"}
# A directory this much smaller than the last one is a bad file, not mass
# delistings. Refuse it rather than empty the scan list.
_MIN_SIZE_RATIO = 0.9
_refresh_lock = threading.Lock()

_HTTP_TIMEOUT = 30
_HEADERS = {"User-Agent": "Mozilla/5.0 (stock_analysis_tool ticker_fetcher)"}

# ── Classification patterns ──────────────────────────────────────────────────
# Warrants and rights are always derivatives. "Units" is ambiguous — a SPAC
# unit (a bundle) is a derivative to drop, but an MLP/LP "Common Unit" is the
# actual tradable >=$2B security to KEEP (BEP, ET, MPLX, PAA, IEP, ...), so it
# is handled separately via _LP_UNIT below.
_WARR_RIGHT = re.compile(r"\b(warrants?|rights?)\b", re.I)
_UNIT       = re.compile(r"\bunits?\b", re.I)
# LP/MLP tradable units (keep as common): distinguished from SPAC "- Units".
# The decisive signal is the L.P./LP legal entity — SPAC units are always
# "Corp/Inc/Co", never "L.P." — so an "...L.P. ... Units" name (e.g. AB,
# AllianceBernstein Holding L.P. Units) is kept while "Acquisition Corp. -
# Units" is dropped. \bl\.?p\.?\b matches "L.P."/"LP" as a word, not the "lp"
# inside "Alpex".
_LP_UNIT = re.compile(
    r"common units|limited partnership units|limited partner|depositary units"
    r"|\bl\.?p\.?\b",
    re.I,
)
# Foreign-equity ADR/ADS lines. These trade like common stock, so they are
# kept as common regardless of the underlying-share wording — e.g. AMX ("...the
# RIGHT to receive twenty Series B Shares"), CIB/AVAL ("...representing N
# PREFERRED shares") — which would otherwise trip the right/preferred filters.
# Note "American Depositary" specifically: a US preferred line says only
# "Depositary Shares ... Preferred" (no "American"), so it still drops.
_ADR = re.compile(
    r"american deposit[ao]ry|\bADRs?\b|\bADSs?\b|new york registry",
    re.I,
)
_PFD = re.compile(r"\bpreferred\b", re.I)
_ETN = re.compile(r"\b(etn|exchange[- ]traded note)\b", re.I)
_CEF = re.compile(r"closed[- ]end fund", re.I)
# Exchange-traded debt (baby bonds): "... Notes due 20xx", senior/subordinated
# notes, debentures. These are debt instruments, not scannable common stock.
_DEBT = re.compile(
    r"\bnotes?\s+due\b"
    r"|\b(senior|subordinated|junior)\b.*\b(notes?|debentures?)\b"
    r"|\bdebentures?\b",
    re.I,
)
# Blank-check shells. The other tell is a listed unit (see _is_shell).
_SHELL = re.compile(r"\bacquisitions? (corp|co|inc|ltd|limited|company|holdings|group)\b"
                    r"|\bmerger corp\b|\bblank check\b|\bSPAC\b", re.I)
# Dotted symbol suffixes that denote a warrant/right (e.g. ACHR.W). ".U"/".UN"
# units are handled in classify() so LP common units aren't wrongly dropped.
_DOT_WARR_RIGHT = {"W", "R", "WS", "RT", "WD", "RW"}
_DOT_UNIT       = {"U", "UN"}


def classify(symbol: str, name: str, is_etf: str) -> str:
    """Return 'common', 'fund', or 'drop' for one directory row.

    is_etf is the raw ETF-column value ('Y'/'N'). Order matters:
      1. symbol-suffix derivatives (unambiguous) are dropped first;
      2. fund-like (ETF flag / ETN / CEF) wins over the ADR heuristic, so an
         ETF merely named "...ADR ETF" (e.g. AADR) is a fund, not common;
      3. foreign ADR/ADS lines are then treated as common, bypassing the
         underlying-share wording that would trip the preferred/right filters;
      4. remaining name-based derivatives / preferred / debt are dropped.
    """
    dot_suffix = symbol.rsplit(".", 1)[-1].upper() if "." in symbol else ""
    # 1. Symbol-suffix derivatives (dotted warrant/right/unit). LP common units
    #    never use these suffixes, so an "".U"" unit here is a SPAC bundle.
    if dot_suffix in _DOT_WARR_RIGHT:
        return "drop"
    if dot_suffix in _DOT_UNIT and not _LP_UNIT.search(name):
        return "drop"
    # 2. Fund-like takes precedence over the ADR heuristic below.
    if is_etf.strip().upper() == "Y" or _ETN.search(name) or _CEF.search(name):
        return "fund"
    # 3. Foreign-equity ADR/ADS: common regardless of underlying-share wording.
    if _ADR.search(name):
        return "common"
    # 4. Name-based derivatives / preferred / debt.
    if _WARR_RIGHT.search(name):
        return "drop"
    if _UNIT.search(name) and not _LP_UNIT.search(name):
        return "drop"
    if "$" in symbol or _PFD.search(name):
        return "drop"
    if _DEBT.search(name):
        return "drop"
    return "common"


def _to_yf(symbol: str) -> str:
    """Normalise a directory symbol to yfinance form (class-share dot -> dash)."""
    return symbol.strip().replace(".", "-")


def _download(url: str) -> list[str]:
    """Download a pipe-delimited directory file and return its data lines.

    The last line must be the 'File Creation Time' footer. Without it the file
    was cut short, and every missing symbol would look like a delisting."""
    resp = requests.get(url, headers=_HEADERS, timeout=_HTTP_TIMEOUT)
    resp.raise_for_status()
    lines = [ln for ln in resp.text.splitlines() if ln.strip()]
    if len(lines) < 2 or not lines[-1].startswith("File Creation Time"):
        raise ValueError(f"Incomplete file from {url}")
    return lines[1:-1]


def _parse(lines: list[str], sym_i: int, name_i: int, etf_i: int, test_i: int,
           exch_i: int | None = None):
    """Yield (symbol, name, etf_flag, exchange) for non-test directory rows."""
    need = max(sym_i, name_i, etf_i, test_i, exch_i or 0)
    for ln in lines:
        parts = [p.strip() for p in ln.split("|")]
        if len(parts) <= need or not parts[sym_i]:
            continue
        if parts[test_i].upper() == "Y":   # skip test issues
            continue
        exch = "Nasdaq" if exch_i is None else _EXCHANGES.get(parts[exch_i], parts[exch_i])
        yield parts[sym_i], parts[name_i], parts[etf_i], exch


def _is_shell(symbol: str, name: str, unit_symbols: set[str]) -> bool:
    """Blank-check company: named like one, or its IPO units still trade
    (CCCX alongside CCCXU). The units go away once the merger closes."""
    return bool(_SHELL.search(name)) or f"{symbol}U" in unit_symbols \
        or f"{symbol}.U" in unit_symbols


def fetch_directory() -> dict[str, dict]:
    """Every listed symbol: {yf_symbol: {"kind", "name", "exchange"}}.

    kind is 'common', 'shell' (a common stock that is a blank-check company),
    'fund' or 'drop'. Dropped rows are kept so that a preferred share someone
    put in tickers.txt by hand can still be recognised as listed.
    Raises on any download or parse failure.
    """
    # Column layouts differ between the two files:
    #  nasdaqlisted: Symbol|Name|MktCat|Test|FinStatus|RoundLot|ETF|NextShares
    #  otherlisted:  ACTSym|Name|Exch|CQSSym|ETF|RoundLot|Test|NASDAQSym
    rows = list(_parse(_download(NASDAQ_LISTED_URL), sym_i=0, name_i=1, etf_i=6, test_i=3))
    rows += _parse(_download(OTHER_LISTED_URL), sym_i=0, name_i=1, etf_i=4,
                   test_i=6, exch_i=2)

    units = {sym for sym, name, _, _ in rows
             if _UNIT.search(name) and not _LP_UNIT.search(name)}
    # If a symbol ever lands in two buckets, common wins (a genuine equity
    # mislabelled as a fund is the safer error for a screener).
    rank = {"drop": 0, "fund": 1, "shell": 2, "common": 2}
    out: dict[str, dict] = {}
    for symbol, name, etf, exch in rows:
        kind = classify(symbol, name, etf)
        if kind == "common" and _is_shell(symbol, name, units):
            kind = "shell"
        key = _to_yf(symbol)
        if kind == "drop":                  # Yahoo's preferred / warrant forms
            key = re.sub(r"-WS?$", "-WT", key.replace("$", "-P"))
        if key not in out or rank[kind] > rank[out[key]["kind"]]:
            out[key] = {"kind": kind, "name": name, "exchange": exch}
    return out


def _list_of(kind: str | None) -> str | None:
    """Which published list a kind belongs to."""
    return {"common": "Stock", "shell": "Stock", "fund": "ETF"}.get(kind)


def fetch_symbol_directory() -> tuple[list[str], list[str], dict]:
    """(common_symbols, fund_symbols, counts), both sorted, in yfinance form."""
    return _split(fetch_directory())


def _split(directory: dict[str, dict]) -> tuple[list[str], list[str], dict]:
    common = sorted(s for s, d in directory.items() if _list_of(d["kind"]) == "Stock")
    funds = sorted(s for s, d in directory.items() if d["kind"] == "fund")
    return common, funds, {
        "n_common": len(common), "n_funds": len(funds),
        "n_dropped": len(directory) - len(common) - len(funds),
        "n_raw": len(directory),
    }


# ── File helpers ─────────────────────────────────────────────────────────────

def _read_list(path: Path) -> list[str]:
    if not path.exists():
        return []
    return [t.strip() for t in path.read_text().split(",") if t.strip()]


def _write_text(path: Path, text: str) -> None:
    """Replace the file in one step; the app may be reading it."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _write(symbols: list[str], path: Path) -> None:
    """Write symbols as a single comma-separated line."""
    _write_text(path, ",".join(symbols))


def _load_state(path: Path) -> dict | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def load_changes(path: Path = CHANGES_FILE) -> list[dict]:
    """The change log, newest first."""
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))[::-1]


def _append_changes(events: list[dict], path: Path) -> None:
    if not events:
        return
    fresh = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, CHANGE_FIELDS)
        if fresh:
            w.writeheader()
        w.writerows(events)


# ── Comparing two directories ────────────────────────────────────────────────

def _company(name: str) -> str:
    """Company part of a security name, for matching a ticker change."""
    return re.split(r" - | common stock| ordinary share| american deposit", name,
                    maxsplit=1, flags=re.I)[0].strip().lower()


def _renames(added: list[str], removed: list[str], new: dict, old: dict) -> dict[str, str]:
    """{new_symbol: old_symbol} where exactly one symbol of a company went and
    exactly one came in the same refresh."""
    def by_company(symbols, src):
        groups: dict[str, list[str]] = {}
        for s in symbols:
            c = _company(src[s]["name"])
            if c:
                groups.setdefault(c, []).append(s)
        return groups
    gone, came = by_company(removed, old), by_company(added, new)
    return {came[c][0]: gone[c][0] for c in came
            if len(came[c]) == 1 and len(gone.get(c, [])) == 1}


def compare(old: dict[str, dict], new: dict[str, dict], scan: list[str],
            restorable: set[str] = frozenset()) -> tuple[list[dict], list[str]]:
    """Return (events, new_scan_list) for a move from directory `old` to `new`.

    `scan` is the current tickers.txt; its order is kept. `restorable` holds
    symbols an earlier refresh took out of it: if one is listed again it goes
    back whatever its kind, so a symbol that drops out of the directory for a
    day is not lost for good.
    """
    in_scan = set(scan)
    add_scan: list[str] = []
    drop_scan: set[str] = set()
    events: list[dict] = []

    def kind(src, s):
        return src[s]["kind"] if s in src else None

    came, went = {}, {}
    for lst in ("Stock", "ETF"):
        came[lst] = sorted(s for s in new if _list_of(kind(new, s)) == lst
                           and _list_of(kind(old, s)) != lst)
        went[lst] = sorted(s for s in old if _list_of(kind(old, s)) == lst
                           and _list_of(kind(new, s)) != lst)
    renamed = {}
    for lst in came:
        renamed.update(_renames([s for s in came[lst] if s not in old],
                                [s for s in went[lst] if s not in new], new, old))
    successor = {o: n for n, o in renamed.items()}

    def log(lst, action, s, src, scanned, note=""):
        events.append({"list": lst, "action": action, "ticker": s,
                       "name": src[s]["name"], "exchange": src[s]["exchange"],
                       "scanned": "Yes" if scanned else "No", "note": note})

    for lst in ("Stock", "ETF"):
        for s in came[lst]:
            note = f"Ticker change from {renamed[s]}" if s in renamed else ""
            if lst == "ETF":
                log(lst, "Added", s, new, True, note)
                continue
            take = (kind(new, s) == "common" or s in restorable
                    or renamed.get(s) in in_scan)
            if take and s not in in_scan:
                add_scan.append(s)
            if not take and not note:
                note = "Blank-check company (SPAC), not scanned"
            log(lst, "Added", s, new, take or s in in_scan, note)
        for s in went[lst]:
            if s in successor:
                note = f"Ticker change to {successor[s]}"
            elif s in new:
                note = "Reclassified, still listed"
            else:
                note = ""
            was = s in in_scan if lst == "Stock" else True
            if s not in new and s in in_scan:
                drop_scan.add(s)
            log(lst, "Removed", s, old, was, note)

    # Already listed as a shell, now an operating company.
    for s, d in new.items():
        if d["kind"] == "common" and kind(old, s) == "shell" and s not in in_scan:
            add_scan.append(s)
            log("Stock", "Added", s, new, True, "SPAC merger completed, now scanned")

    # Preferreds and the like that were put in tickers.txt by hand.
    for s in scan:
        if kind(old, s) == "drop" and s not in new:
            drop_scan.add(s)
            log("Stock", "Removed", s, old, True)
    for s in sorted(restorable - in_scan):
        if kind(new, s) == "drop" and s not in old:
            add_scan.append(s)
            log("Stock", "Added", s, new, True, "Listed again")

    return events, [s for s in scan if s not in drop_scan] + add_scan


def _bootstrap(common_file: Path, etf_file: Path, new: dict) -> dict[str, dict]:
    """Stand-in for the previous snapshot on the very first run: the symbols
    already in the two list files. They carry no names, so a ticker change
    across this one refresh is logged as a removal plus an addition."""
    old = {}
    for path, kind in ((etf_file, "fund"), (common_file, "common")):
        for s in _read_list(path):
            same = new.get(s)
            if same and _list_of(same["kind"]) == _list_of(kind):
                old[s] = same
            else:
                old[s] = {"kind": kind, "name": "", "exchange": ""}
    return old


def refresh_ticker_universe(
    common_file: Path = COMMON_FILE,
    etf_file: Path = ETF_FILE,
    scan_file: Path = SCAN_FILE,
    state_file: Path = STATE_FILE,
    changes_file: Path = CHANGES_FILE,
    write: bool = True,
    now: datetime | None = None,
) -> dict:
    """Fetch the directory, compare it with the last one, update every list.

    Returns {"meta", "events", "scan": {added, removed, n_old, n_new},
    "written"}. With write=False nothing on disk changes. Raises, leaving all
    files alone, when the download fails or looks incomplete.
    """
    with _refresh_lock:
        now = now or datetime.now(_ET)
        new = fetch_directory()
        common, funds, meta = _split(new)

        state = _load_state(state_file)
        first_run = state is None
        old = _bootstrap(common_file, etf_file, new) if first_run else state["symbols"]
        old_common, old_funds, _ = _split(old)
        for label, n_new, n_old in (("stocks", len(common), len(old_common)),
                                    ("ETFs", len(funds), len(old_funds))):
            if n_new < _MIN_SIZE_RATIO * n_old:
                raise ValueError(f"Directory has only {n_new} {label}, last time "
                                 f"{n_old}. Lists left unchanged.")

        latest: dict[str, dict] = {}
        for e in load_changes(changes_file):
            if e["list"] == "Stock":
                latest.setdefault(e["ticker"], e)
        restorable = {t for t, e in latest.items()
                      if e["action"] == "Removed" and e["scanned"] == "Yes"}

        scan = _read_list(scan_file)
        events, new_scan = compare(old, new, scan, restorable)
        since = ""
        if first_run and common_file.exists():
            since = datetime.fromtimestamp(common_file.stat().st_mtime, _ET).date().isoformat()
        for e in events:
            e["date"] = now.date().isoformat()
            e["time_et"] = now.strftime("%H:%M")
            if since:
                e["note"] = "; ".join(filter(None, [
                    e["note"], f"First check: changed some time since {since}"]))

        if write:
            _write(common, common_file)
            _write(funds, etf_file)
            if new_scan != scan:
                _write(new_scan, scan_file)
            _append_changes(events, changes_file)
            # Last, so an interrupted run is repeated rather than skipped.
            _write_text(state_file, json.dumps(
                {"refreshed_at": now.isoformat(timespec="seconds"), "symbols": new}))
        return {
            "meta": meta, "events": events, "written": write,
            "scan": {"added": [s for s in new_scan if s not in set(scan)],
                     "removed": [s for s in scan if s not in set(new_scan)],
                     "n_old": len(scan), "n_new": len(new_scan)},
        }


def last_refresh(state_file: Path = STATE_FILE) -> datetime | None:
    """When the lists were last refreshed successfully (ET), or None."""
    state = _load_state(state_file)
    return datetime.fromisoformat(state["refreshed_at"]) if state else None


def refresh_due(now: datetime | None = None, state_file: Path = STATE_FILE) -> bool:
    """True when a weekday REFRESH_SLOTS time has passed since the last
    successful refresh. A failed refresh therefore stays due."""
    now = now or datetime.now(_ET)
    last = last_refresh(state_file)
    if last is None:
        return True
    for back in range(8):
        day = now - timedelta(days=back)
        if day.weekday() >= 5:
            continue
        for h, m in reversed(REFRESH_SLOTS):
            slot = day.replace(hour=h, minute=m, second=0, microsecond=0)
            if slot <= now:
                return last < slot
    return False


def unlisted_in_scan(scan_file: Path = SCAN_FILE, state_file: Path = STATE_FILE) -> list[str]:
    """Symbols in tickers.txt that are on no US exchange: OTC names, and
    delistings or ticker changes from before the change log began. Never
    removed automatically, because OTC names are there on purpose."""
    state = _load_state(state_file)
    if state is None:
        return []
    return [s for s in _read_list(scan_file) if s not in state["symbols"]]


def _print_report(result: dict) -> None:
    m = result["meta"]
    print(f"{m['n_common']} common stocks, {m['n_funds']} funds, {m['n_dropped']} dropped")
    for lst in ("Stock", "ETF"):
        for action in ("Added", "Removed"):
            hits = [e["ticker"] for e in result["events"]
                    if e["list"] == lst and e["action"] == action]
            print(f"  {lst} {action.lower()}: {len(hits)}  {', '.join(hits[:20])}"
                  f"{' …' if len(hits) > 20 else ''}")
    d = result["scan"]
    print(f"  tickers.txt {d['n_old']} -> {d['n_new']}  "
          f"(+{len(d['added'])} / -{len(d['removed'])})")
    if d["added"]:
        print(f"  scan added:   {', '.join(d['added'])}")
    if d["removed"]:
        print(f"  scan removed: {', '.join(d['removed'])}")
    print("Wrote files." if result["written"] else "Dry run, no files written.")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true",
                    help="Fetch and print the changes without writing files.")
    args = ap.parse_args(argv)

    try:
        result = refresh_ticker_universe(write=not args.dry_run)
    except Exception as e:  # network / parse failure
        print(f"ERROR: ticker fetch failed: {e}", file=sys.stderr)
        return 1
    _print_report(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
