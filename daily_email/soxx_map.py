"""
soxx_map.py -- the "constituent map" in the SOXL section of the close email.

One dot per SOXX constituent:
    x = RSI(14)                     (oversold left, overbought right)
    y = % below the 52-week high    (0% at the top, deeper pullbacks lower)
    colour = sessions since the ALL-TIME high (dark green = new ATH today,
             light green <= 5, black <= 30, light red <= 90, red older)
    shape  = segment group (circle / triangle / square)

Read it by quadrant: upper-right is near highs with strong momentum, lower-left
is beaten down and oversold. The off-diagonal names are the interesting ones --
upper-left (near highs, RSI cooling: a pullback inside an uptrend) and
lower-right (far from highs but RSI recovering: a turnaround). The two axes
are correlated, so most names sit on a diagonal; the chart exists to make the
exceptions jump out.

Each dot carries a short grey trail from where it stood TRAIL_SESSIONS sessions
ago, so direction is visible, not just position. SOXX itself is drawn as a
diamond: SOXL's own distance from its high is distorted by 3x daily leverage
(volatility decay), so the unlevered index is the honest reference point.

Pure computation + rendering; no network, no DuckDB. daily_close.py does the
fetching. Kept separate so it can be tested offline and so a matplotlib
problem can never take down the rest of the newsletter.
"""

from __future__ import annotations

import io
import math

import pandas as pd
import ta

RSI_WINDOW = 14
HIGH_WINDOW = 252            # sessions in "52 weeks"
TRAIL_SESSIONS = 5
RSI_LOW, RSI_HIGH = 30.0, 70.0
NEAR_HIGH_PCT = -10.0        # "within 10% of the 52w high" in the breadth line

# Segment is shown by marker SHAPE and recency of the all-time high by COLOUR
# (Leon's spec, 2026-12-06). Three segment groups, because three shapes are
# about as many as a reader can tell apart at dot size. Every dot is also
# labelled, so neither channel is the only cue.
GROUPS = (
    ("Compute & memory", "o"),
    ("Equipment & foundry", "^"),
    ("Analog, power & RF", "s"),
)
_GROUP_OF_SEGMENT = {
    "GPU/accelerator": 0, "AI interconnect": 0, "CPU": 0, "CPU IP": 0,
    "mobile SoC": 0, "memory": 0,
    "equipment": 1, "materials": 1, "foundry": 1, "foundry/packaging": 1,
    "analog/MCU": 2, "analog/power": 2, "RF": 2,
}
# Sessions since the ALL-TIME high (highest daily High in Yahoo's full
# history), bucketed. Upper bound inclusive; first match wins.
#   0      -> new all-time high today
#   1-5    -> set within the past 5 sessions
#   6-30   -> within the past 30 sessions
#   31-90  -> within the past 90 sessions
#   91+    -> older
ATH_BUCKETS = (
    (0, "#166534", "new ATH today"),
    (5, "#4ade80", "ATH ≤ 5 sessions ago"),
    (30, "#111827", "≤ 30 sessions"),
    (90, "#f87171", "≤ 90 sessions"),
    (None, "#b91c1c", "> 90 sessions"),
)
INDEX_TICKER = "SOXX"

INK = "#111827"
MUTED = "#6b7280"
GRID = "#e5e7eb"


def group_of(segment: str | None) -> int:
    """Index into GROUPS. A name missing from SOXX_SEGMENTS (a new entrant not
    yet classified) lands in equipment & foundry; its label still names it."""
    return _GROUP_OF_SEGMENT.get(segment or "", 1)


def _point_at(close: pd.Series, high: pd.Series, rsi: pd.Series, i: int) -> tuple[float, float] | None:
    """(rsi, pct_from_high) at positional index i (negative = from the end)."""
    n = len(close)
    j = n + i if i < 0 else i
    if j < 0 or j >= n:
        return None
    r = rsi.iloc[j]
    c = close.iloc[j]
    hi = high.iloc[max(0, j - HIGH_WINDOW + 1): j + 1].max()
    # The day's close can exceed a stale/missing intraday high; never report
    # a positive distance.
    hi = max(hi, c) if pd.notna(hi) else c
    if pd.isna(r) or pd.isna(c) or not hi:
        return None
    return float(r), float((c / hi - 1.0) * 100.0)


def compute_points(close: pd.DataFrame, high: pd.DataFrame,
                   trail: int = TRAIL_SESSIONS) -> dict[str, dict]:
    """Per ticker: rsi, pct_from_high, and the same pair `trail` sessions ago.

    `close` / `high`: DataFrames indexed by date, one column per ticker,
    already aligned to the session being reported. Tickers with less than
    RSI_WINDOW*2 bars are skipped (RSI would be meaningless); fewer than 252
    bars is allowed and simply uses the history there is (a recent IPO's
    "52-week high" is its high since listing).
    """
    out: dict[str, dict] = {}
    for t in close.columns:
        c = close[t].dropna()
        if len(c) < RSI_WINDOW * 2:
            continue
        h = high[t].reindex(c.index) if t in high.columns else c
        h = h.fillna(c)
        rsi = ta.momentum.RSIIndicator(c, window=RSI_WINDOW).rsi()
        now = _point_at(c, h, rsi, -1)
        if now is None:
            continue
        prev = _point_at(c, h, rsi, -1 - trail) if trail else None
        hi_window = h.iloc[-HIGH_WINDOW:]
        # All-time high over the full history supplied (fetch with period="max").
        # Positional, so the count is in sessions, not calendar days.
        ath_pos = int(h.reset_index(drop=True).idxmax())
        ath = float(h.iloc[ath_pos])
        if c.iloc[-1] >= ath:              # close above a stale intraday high
            ath_pos, ath = len(c) - 1, float(c.iloc[-1])
        out[t] = {
            "ath": ath,
            "sessions_since_ath": len(c) - 1 - ath_pos,
            "pct_from_ath": float((c.iloc[-1] / ath - 1.0) * 100.0),
            "rsi": now[0], "pct_from_high": now[1],
            "rsi_prev": prev[0] if prev else None,
            "pct_prev": prev[1] if prev else None,
            "high_52w": float(max(hi_window.max(), c.iloc[-1])),
            "high_date": hi_window.idxmax().date().isoformat() if len(hi_window) else None,
        }
    return out


def ath_bucket(sessions: int | None) -> int:
    """Index into ATH_BUCKETS; None (unknown) falls in the oldest bucket."""
    if sessions is None:
        return len(ATH_BUCKETS) - 1
    for i, (hi, _, _) in enumerate(ATH_BUCKETS):
        if hi is None or sessions <= hi:
            return i
    return len(ATH_BUCKETS) - 1


def breadth(points: dict[str, dict], exclude: tuple[str, ...] = (INDEX_TICKER,)) -> dict:
    pts = [p for t, p in points.items() if t not in exclude]
    return {
        "n": len(pts),
        "near_high": sum(p["pct_from_high"] >= NEAR_HIGH_PCT for p in pts),
        "at_high": sum(p["pct_from_high"] >= -1.0 for p in pts),
        "overbought": sum(p["rsi"] >= RSI_HIGH for p in pts),
        "oversold": sum(p["rsi"] <= RSI_LOW for p in pts),
        "new_ath": sum(p.get("sessions_since_ath") == 0 for p in pts),
        "median_rsi": (sorted(p["rsi"] for p in pts)[len(pts) // 2] if pts else None),
        "median_dd": (sorted(p["pct_from_high"] for p in pts)[len(pts) // 2] if pts else None),
    }


def breadth_line(b: dict) -> str:
    if not b.get("n"):
        return ""
    return (f'{b["near_high"]}/{b["n"]} within {abs(NEAR_HIGH_PCT):g}% of their 52w high '
            f'({b["at_high"]} at it) · {b["new_ath"]} new all-time high · {b["overbought"]} RSI ≥ {RSI_HIGH:g} · '
            f'{b["oversold"]} RSI ≤ {RSI_LOW:g} · median RSI {b["median_rsi"]:.0f}, '
            f'median {b["median_dd"]:+.1f}% from high')


# ─────────────────────────────────────────────────────────────────────────────
# Rendering
# ─────────────────────────────────────────────────────────────────────────────

def _dot_size(cap: float | None, max_cap: float) -> float:
    """Marker area (pt^2). sqrt-scaled so a $5T name does not swallow the
    chart while a $10B name stays visible."""
    if not cap or not max_cap:
        return 36.0
    return 28.0 + 420.0 * math.sqrt(cap / max_cap)


def _place_labels(ax, fig, items: list[tuple[str, float, float, float]]) -> None:
    """Greedy label placement: try 8 spots hugging each dot (largest dot
    first) and keep the first one that overlaps no placed label, no other dot
    and stays inside the axes; otherwise the least-bad one. Good enough for
    ~30 points with no extra dependency."""
    renderer = fig.canvas.get_renderer()
    axbb = ax.get_window_extent(renderer)
    px_per_pt = fig.dpi / 72.0
    # (display-space centre, radius in px) of every dot
    dots = [(ax.transData.transform((x, y)), math.sqrt(s) / 2.0 * px_per_pt)
            for _, x, y, s in items]
    placed: list = []

    def badness(bb, own: int) -> float:
        score = 0.0
        for o in placed:
            w = min(bb.x1, o.x1) - max(bb.x0, o.x0)
            h = min(bb.y1, o.y1) - max(bb.y0, o.y0)
            if w > 0 and h > 0:
                score += w * h
        for k, ((dx, dy), rad) in enumerate(dots):
            if k == own:
                continue
            nx, ny = min(max(dx, bb.x0), bb.x1), min(max(dy, bb.y0), bb.y1)
            d = math.hypot(nx - dx, ny - dy)
            if d < rad:
                score += (rad - d) * 20.0
        if bb.x0 < axbb.x0 or bb.x1 > axbb.x1 or bb.y0 < axbb.y0 or bb.y1 > axbb.y1:
            score += 1e6
        return score

    order = sorted(range(len(items)), key=lambda i: -items[i][3])
    for i in order:
        label, x, y, s = items[i]
        g = math.sqrt(s) / 2.0 + 1.5            # gap from centre, in points
        d = g * 0.72
        spots = [(g, 0, "left", "center"), (-g, 0, "right", "center"),
                 (0, g, "center", "bottom"), (0, -g, "center", "top"),
                 (d, d, "left", "bottom"), (d, -d, "left", "top"),
                 (-d, d, "right", "bottom"), (-d, -d, "right", "top")]
        best = None
        for ox, oy, ha, va in spots:
            t = ax.annotate(label, (x, y), xytext=(ox, oy), textcoords="offset points",
                            fontsize=7, color=INK, ha=ha, va=va, zorder=6)
            bb = t.get_window_extent(renderer)
            score = badness(bb, i)
            if best is None or score < best[0]:
                if best is not None:
                    best[1].remove()
                best = (score, t, bb)
            else:
                t.remove()
            if score == 0:
                break
        placed.append(best[2])


def render_png(points: dict[str, dict], meta: dict[str, dict], session: str,
               width_px: int = 1280) -> bytes:
    """PNG bytes of the constituent map. `meta[t]` may carry 'segment' and
    'market_cap'. Raises on matplotlib failure -- the caller decides what an
    absent chart means."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.ticker import FuncFormatter

    dpi = 200
    fig, ax = plt.subplots(figsize=(width_px / dpi, width_px / dpi * 0.78), dpi=dpi)
    try:
        stocks = {t: p for t, p in points.items() if t != INDEX_TICKER}
        allp = list(points.values())
        xs = [p["rsi"] for p in allp] + [p["rsi_prev"] for p in allp if p["rsi_prev"] is not None]
        ys = [p["pct_from_high"] for p in allp] + [p["pct_prev"] for p in allp if p["pct_prev"] is not None]
        x0 = min(25.0, math.floor(min(xs) / 5) * 5 - 2)
        x1 = max(80.0, math.ceil(max(xs) / 5) * 5 + 2)
        y0 = min(-25.0, math.floor(min(ys) / 5) * 5 - 3)
        ax.set_xlim(x0, x1)
        ax.set_ylim(y0, 3.0)

        # Zones: RSI bands and drawdown guides. Recessive -- the dots are the data.
        ax.axvspan(x0, RSI_LOW, color="#ecfdf5", zorder=0, lw=0)
        ax.axvspan(RSI_HIGH, x1, color="#fef2f2", zorder=0, lw=0)
        for v in (RSI_LOW, 50.0, RSI_HIGH):
            ax.axvline(v, color=GRID if v == 50 else "#d1d5db", lw=0.8,
                       ls="--" if v == 50 else "-", zorder=1)
        for v in (-10.0, -20.0):
            if v > y0:
                ax.axhline(v, color=GRID, lw=0.8, ls="--", zorder=1)
        ax.axhline(0, color="#9ca3af", lw=0.8, zorder=1)
        ax.text(x0 + 0.6, y0 + 0.6, "oversold", fontsize=7, color=MUTED, va="bottom")
        ax.text(x1 - 0.6, y0 + 0.6, "overbought", fontsize=7, color=MUTED, va="bottom", ha="right")

        max_cap = max((meta.get(t, {}).get("market_cap") or 0) for t in stocks) if stocks else 0

        # Trails first so dots sit on top.
        for t, p in points.items():
            if p["rsi_prev"] is None:
                continue
            ax.annotate("", xy=(p["rsi"], p["pct_from_high"]),
                        xytext=(p["rsi_prev"], p["pct_prev"]),
                        arrowprops=dict(arrowstyle="-", color="#9ca3af", lw=0.9,
                                        shrinkA=0, shrinkB=0), zorder=2)
            ax.scatter([p["rsi_prev"]], [p["pct_prev"]], s=6, color="#9ca3af", zorder=2, lw=0)

        label_items = []
        for t, p in stocks.items():
            m = meta.get(t, {})
            g = group_of(m.get("segment"))
            s = _dot_size(m.get("market_cap"), max_cap)
            col = ATH_BUCKETS[ath_bucket(p.get("sessions_since_ath"))][1]
            ax.scatter([p["rsi"]], [p["pct_from_high"]], s=s, color=col, marker=GROUPS[g][1],
                       alpha=0.9, edgecolors="white", linewidths=1.0, zorder=4)
            label_items.append((t, p["rsi"], p["pct_from_high"], s))

        idx = points.get(INDEX_TICKER)
        if idx:
            col = ATH_BUCKETS[ath_bucket(idx.get("sessions_since_ath"))][1]
            ax.scatter([idx["rsi"]], [idx["pct_from_high"]], s=120, marker="D", color=col,
                       edgecolors=INK, linewidths=1.4, zorder=5)
            label_items.append((INDEX_TICKER, idx["rsi"], idx["pct_from_high"], 110))

        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}"))
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
        ax.set_xlabel("RSI(14)  →  stronger momentum", fontsize=8, color=MUTED)
        ax.set_ylabel("% below 52-week high", fontsize=8, color=MUTED)
        ax.tick_params(labelsize=7.5, colors=MUTED, length=0)
        for sp in ax.spines.values():
            sp.set_visible(False)
        ax.set_title("SOXX constituents · RSI vs distance from 52w high"
                     + (f" · {session}" if session else ""),
                     fontsize=9, color=INK, loc="left", pad=8)

        shape_h = [Line2D([], [], marker=mk, ls="", color=MUTED, markersize=5.5, label=n)
                   for n, mk in GROUPS]
        shape_h.append(Line2D([], [], marker="D", ls="", color="white", markeredgecolor=INK,
                              markersize=5, label="SOXX (index)"))
        shape_h.append(Line2D([], [], color="#9ca3af", lw=0.9,
                              label=f"{TRAIL_SESSIONS}-session trail"))
        color_h = [Line2D([], [], marker="o", ls="", color=c, markersize=5.5, label=n)
                   for _, c, n in ATH_BUCKETS]
        leg1 = ax.legend(handles=shape_h, fontsize=6.6, frameon=False, ncol=5,
                         loc="upper left", bbox_to_anchor=(-0.01, -0.10),
                         handletextpad=0.3, columnspacing=1.0)
        ax.add_artist(leg1)
        ax.legend(handles=color_h, fontsize=6.6, frameon=False, ncol=5,
                  loc="upper left", bbox_to_anchor=(-0.01, -0.165),
                  handletextpad=0.3, columnspacing=1.0,
                  title="Colour: sessions since all-time high", title_fontsize=6.6,
                  alignment="left")

        fig.tight_layout()
        fig.canvas.draw()
        _place_labels(ax, fig, label_items)

        buf = io.BytesIO()
        fig.savefig(buf, format="png", dpi=dpi, facecolor="white")
        return buf.getvalue()
    finally:
        plt.close(fig)


def table_rows(points: dict[str, dict]) -> list[tuple[str, float, float]]:
    """(ticker, rsi, pct_from_high) sorted by RSI -- the plain-text view."""
    return sorted(((t, p["rsi"], p["pct_from_high"]) for t, p in points.items()),
                  key=lambda r: r[1])
