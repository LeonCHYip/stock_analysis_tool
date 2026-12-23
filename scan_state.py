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

# New-ETF fetch bookkeeping for app.py's _auto_new_etf_fetch: the ET date and
# the tickers already tried on it, so an ETF Yahoo has no data for yet is tried
# once a day rather than on every 5-minute poll.
NEW_ETFS: dict = {"date": None, "tried": set()}
