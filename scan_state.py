"""scan_state.py — Process-level scan state that survives Streamlit reruns.

Streamlit re-executes app.py in a BRAND-NEW module namespace on every rerun
(any widget click, tab reconnect), so module-level globals defined in app.py
reset constantly -- empirically confirmed: the old _PROC_STARTUP dict-flag
guard "fired once per process" actually fired ~990 times (once per rerun),
and app.py's old module-level _PROC_SCAN could never actually be seen by a
different execution, which meant (a) the progress bar never appeared for
scans a session didn't start itself (auto-scans, other tabs), and (b) the
stop-previous-scan / already-running / overlap-join guards silently never
worked across executions.

IMPORTED modules, by contrast, are cached in sys.modules and NOT re-executed
per rerun -- the same trick yf_session.py already relies on for its
persistent worker pool and YF_DL_LOCK. State that must be shared across
reruns/sessions/threads therefore lives HERE, and app.py imports it.

Access convention: read/write via attribute access (scan_state.PROC_SCAN),
holding PROC_SCAN_LOCK for any check-then-act sequence.
"""
import threading

PROC_SCAN_LOCK = threading.Lock()

# The currently running scan, or None. Shape (set by app.py's
# _start_scan_thread): {"progress": dict, "pause_event": Event,
# "stop_event": Event, "analysis_dt": str, "thread": Thread}
PROC_SCAN: dict | None = None

# Stale-ticker banner state, written by the hourly background check and
# after every scan (app.py's _refresh_stale_count), read into
# st.session_state on every rerun for the sidebar warning banner.
STARTUP: dict = {"stale": {"count": 0, "target": ""}}

# Monotonic data-version counter. app.py's @st.cache_data load wrappers key on
# this (combined with storage.get_latest_run_datetime()) so filter/sort reruns
# hit the cache instead of re-querying the DB. Bumped by app.py at every
# user-facing write path (edits, scan finalize) so a change invalidates the
# cache on the next rerun. Lives here (not app.py) because app.py's module
# globals reset on every Streamlit rerun -- see this module's docstring.
DATA_VERSION: int = 0

# Auto stale-retry bookkeeping for app.py's _auto_scan_poll: {"date": ISO session
# the attempts belong to, "attempts": int, "last": time.monotonic() of the last
# launch}. Process-level for the same reason as PROC_SCAN -- a rerun must not
# reset the attempt cap and relaunch every 5-minute poll.
AUTO_STALE: dict = {"date": None, "attempts": 0, "last": 0.0}

# Same bookkeeping for app.py's _auto_etf_refresh (the liquid-ETF fetch that
# follows the day's stock scan). Capped separately: a stale retry must not use
# up the ETF refresh's attempts or the other way round.
AUTO_ETF: dict = {"date": None, "attempts": 0, "last": 0.0}

# Serialises _auto_scan_poll. It has two callers -- the 5-minute scheduler
# thread and the end of every scan (so the stale retry / ETF refresh follow a
# finished scan at once instead of up to 5 min later) -- and the poll's
# check-then-launch is not atomic: two overlapping polls could both see "no
# scan running" and launch twice. A poll that finds the lock taken just skips;
# the other one is doing the same work.
AUTO_POLL_LOCK = threading.Lock()

# ETF screener fetch state, keyed by tab id:
#   {tab_id: {"thread", "stop", "log", "result", "n", "done", "total",
#             "ok", "failed", "profile_failed", "ticker", "elapsed", "eta",
#             "started", "_finish_announced"}}
# Set by app.py's _start_etf_fetch, read by _render_etf_fetch_progress.
#
# Here for exactly the reason in this module's docstring: as a module global in
# app.py this dict was wiped by the very rerun that _start_etf_fetch triggers
# (it calls st.rerun() immediately after starting the thread), so the handle to
# the running fetch was lost one rerun after it began. The consequences were
# all silent: no progress bar ever appeared, `running` was always False so the
# Fetch button never disabled and a second click launched a CONCURRENT fetch,
# and Stop never rendered -- leaving no way to halt a run but restarting
# Streamlit. The thread itself survives (it holds its own references), which is
# why a fetch could be hammering Yahoo with nothing in the UI to show it.
ETF_FETCH: dict[str, dict] = {}


# Is an ETF screener fetch in flight? Set/cleared by app.py's _start_etf_fetch
# around the whole run, read under PROC_SCAN_LOCK.
#
# A DEDICATED flag rather than reusing PROC_SCAN: ~10 sites read PROC_SCAN and
# expect a stock-scan shape ("progress", "pause_event", "stop_event",
# "analysis_dt", "thread") -- the scan progress pane and the stop-previous-scan
# handler would both break on an ETF-shaped dict.
#
# It exists because the two jobs cannot share Yahoo or DuckDB productively. A
# full-universe ETF fetch takes ~5.5h, so one started mid-afternoon is still
# running when _auto_scan_poll fires at 16:30 ET; nothing stopped them
# overlapping, and both then serialise behind the single YF_DL_LOCK while
# fighting for the one DuckDB writer -- turning two slow jobs into two much
# slower ones, with the 17:30 ET newsletter scan gate (SCAN_MIN_TICKERS) the
# thing that actually fails. Checked by _auto_scan_poll, _auto_stale_retry and
# _start_etf_fetch, so whichever starts first wins and the other defers.
ETF_FETCH_RUNNING: bool = False


# ── Once-per-process startup ─────────────────────────────────────────────────
# Each browser session runs app.py on its own thread, so two sessions loading at
# the same moment (a restart with two tabs open) execute the startup code
# CONCURRENTLY. A bare "if none exists: create" is then a race both can win:
# on 2026-10-11 it started two auto-scan schedulers -- the 10-14 auto scan was
# launched twice (the second stopping the first 3 s in and restarting it) and the
# stale retry burned attempts 1 and 2 in the same second -- and attached two
# file handlers, so every scan_debug.log line was written twice. Every such
# check-then-act goes through STARTUP_LOCK, via the two helpers below.
STARTUP_LOCK = threading.Lock()


def ensure_scan_log_handler(path) -> "logging.Logger":
    """The "scan" logger with exactly one FileHandler on `path`. Shared by
    app.py and etf_fetcher.py, whichever is imported first."""
    import logging
    import os
    logger = logging.getLogger("scan")
    target = os.path.abspath(str(path))
    with STARTUP_LOCK:
        if not any(isinstance(h, logging.FileHandler) and h.baseFilename == target
                   for h in logger.handlers):
            h = logging.FileHandler(target, encoding="utf-8")
            h.setFormatter(logging.Formatter("%(asctime)s %(message)s",
                                             datefmt="%Y-%m-%d %H:%M:%S"))
            logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
    return logger


def start_thread_once(name: str, target) -> bool:
    """Start a daemon thread called `name` unless one is already alive.
    Returns True if this call started it."""
    with STARTUP_LOCK:
        if any(t.name == name and t.is_alive() for t in threading.enumerate()):
            return False
        threading.Thread(target=target, daemon=True, name=name).start()
        return True
