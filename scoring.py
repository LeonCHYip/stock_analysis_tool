"""
scoring.py -- the tool's composite scores. Two unrelated formulas:

  * compute_score() / compute_tech_score() / compute_fund_score() -- the stock
    0-100 10-indicator score, over an `analysis_runs` row.
  * compute_trend_score() -- the ETF screener's 0-100 trend score, over a
    `tech_indicators` row.

Lives outside app.py so the Streamlit UI and the daily scan email compute the
score from the SAME code. app.py cannot be imported (it renders at module
scope), and a copy of these rules in the newsletter would drift the moment
either side changed -- producing an email whose numbers appear nowhere in the UI.
The ETF score sits here for a second reason: app.py can now compute it at READ
time without importing etf_fetcher (and with it yfinance and the whole fetch
stack) just to rank rows it already has.

Pure functions: no I/O, no pandas.

TWO RULES THAT ARE EASY TO GET WRONG, both load-bearing:
  * Only the `*_sub_*` columns count, plus the F5/F6 parents. The T1-T4 and
    F1-F4 parent columns are deliberately ignored -- they are summaries of the
    sub-checks and counting them would double-count.
  * A T1/T2 pair scores 2.5 when price passes alone and 5 only when price AND
    volume pass. It is not a flat 5 per pair.

Anything that is not the literal string "PASS" (case-insensitively) scores zero,
so a missing column degrades to 0 rather than raising.

NOTE: indicators.score_indicators() is a DIFFERENT, unused 0-10 formula. It is
dead code; this 0-100 score is the one the tool actually ranks by.
"""

from __future__ import annotations


def compute_score(row: dict) -> float:
    """Compute 0–100 composite score from analysis_runs sub-indicator columns.

    Scoring rules (max 100):
      T1/T2 pairs — price PASS → 2.5; price+vol both PASS → 5  (4 pairs × 5 = 20)
      T3.1–T3.4   — each 5 pts                                  (4 × 5 = 20)
      T4.1–T4.2   — each 5 pts                                  (2 × 5 = 10)
      F1.1–F4.2   — each 5 pts                                  (8 × 5 = 40)
      F5, F6      — each 5 pts                                  (2 × 5 = 10)
    """
    def p(col: str) -> bool:
        return str(row.get(col, "NA")).upper() == "PASS"

    s = 0.0
    # T1 pairs: price only → 2.5; price + vol → 5
    if p("T1_sub_3m_price"):  s += 2.5 + (2.5 if p("T1_sub_3m_vol") else 0)
    if p("T1_sub_12m_price"): s += 2.5 + (2.5 if p("T1_sub_12m_vol") else 0)
    # T2 pairs
    if p("T2_sub_3m_price"):  s += 2.5 + (2.5 if p("T2_sub_3m_vol") else 0)
    if p("T2_sub_12m_price"): s += 2.5 + (2.5 if p("T2_sub_12m_vol") else 0)
    # T3 (each 5)
    for c in ("T3_sub_ma10_20", "T3_sub_ma20_50", "T3_sub_ma50_150", "T3_sub_ma150_200"):
        if p(c): s += 5
    # T4 (each 5)
    for c in ("T4_sub_has_big_up", "T4_sub_no_big_down"):
        if p(c): s += 5
    # F1–F4 sub-indicators (each 5)
    for c in ("F1_sub_q_rev", "F1_sub_q_eps", "F2_sub_a_rev", "F2_sub_a_eps",
              "F3_sub_q_rev_yoy", "F3_sub_q_eps_yoy", "F4_sub_a_rev_yoy", "F4_sub_a_eps_yoy"):
        if p(c): s += 5
    # F5, F6 main indicators (each 5)
    for c in ("F5", "F6"):
        if p(c): s += 5
    return s


def compute_tech_score(row: dict) -> float:
    """Compute 0–50 technical score (T1–T4 only)."""
    def p(col): return str(row.get(col, "NA")).upper() == "PASS"
    s = 0.0
    if p("T1_sub_3m_price"):  s += 2.5 + (2.5 if p("T1_sub_3m_vol") else 0)
    if p("T1_sub_12m_price"): s += 2.5 + (2.5 if p("T1_sub_12m_vol") else 0)
    if p("T2_sub_3m_price"):  s += 2.5 + (2.5 if p("T2_sub_3m_vol") else 0)
    if p("T2_sub_12m_price"): s += 2.5 + (2.5 if p("T2_sub_12m_vol") else 0)
    for c in ("T3_sub_ma10_20", "T3_sub_ma20_50", "T3_sub_ma50_150", "T3_sub_ma150_200"):
        if p(c): s += 5
    for c in ("T4_sub_has_big_up", "T4_sub_no_big_down"):
        if p(c): s += 5
    return s


def compute_fund_score(row: dict) -> float:
    """Compute 0–50 fundamental score (F1–F6 only)."""
    def p(col): return str(row.get(col, "NA")).upper() == "PASS"
    s = 0.0
    for c in ("F1_sub_q_rev", "F1_sub_q_eps", "F2_sub_a_rev", "F2_sub_a_eps",
              "F3_sub_q_rev_yoy", "F3_sub_q_eps_yoy", "F4_sub_a_rev_yoy", "F4_sub_a_eps_yoy"):
        if p(c): s += 5
    for c in ("F5", "F6"):
        if p(c): s += 5
    return s


# ══════════════════════════════════════════════════════════════════════════════
# ETF trend score (0-100) -- over a tech_indicators row
# ══════════════════════════════════════════════════════════════════════════════
# Weighted composite of six sub-scores, each normalised to [0,1] with a
# documented clip band; trend_score = 100 * sum(w_i * s_i), divided by the FULL
# weight total (1.0). A sub-score whose inputs are entirely missing contributes
# 0 (it is NOT renormalised away) -- so incomplete data drags the score down
# rather than getting a free pass. Only a row with no computable sub-score at
# all (i.e. no technicals -- a fetch failure) returns None / unranked.
#
# Computed at READ time by app.py's _build_etf_record, so changing a weight or
# a band takes effect on the next rerun. etf_fetcher ALSO stores the value in
# tech_indicators.trend_score, but that column is only a cache for SQL-side
# sorting: after a weight change it is stale until the next fetch, and the
# value the UI shows and sorts by is the one computed here.
_TREND_WEIGHTS = {
    "ma_alignment": 0.25,
    "momentum":     0.25,
    "rel_strength": 0.20,
    "rsi_health":   0.10,
    "drawdown":     0.10,
    "volume":       0.10,
}
# Return clip bands (%) per horizon for the momentum sub-score.
_RET_BANDS = {"ret_20d": 20.0, "ret_60d": 40.0, "ret_126d": 60.0, "ret_252d": 80.0}
# Drawdown sub-score: % below the 52w high at which the sub-score hits 0.
_DD_BAND = 25.0


def _clip01(x: float) -> float:
    return 0.0 if x < 0 else 1.0 if x > 1 else x


def _round1(x: float) -> float | None:
    """Round to 1dp, mapping NaN/Inf/non-numeric to None (cf. technical_fetcher
    ._safe, duplicated here to keep this module import-free)."""
    try:
        f = float(x)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return round(f, 1)


def compute_trend_score(t: dict) -> float | None:
    """Return a 0-100 composite trend score for a tech_indicators row dict.

    Missing components count as 0 against the full weight total, so incomplete
    data lowers the score. Returns None only when NO sub-score is computable
    (no technicals at all)."""
    subs: dict[str, float] = {}

    # 1. MA alignment -- fraction of trend conditions satisfied.
    ma_flags = []
    for col in ("pct_from_sma20", "pct_from_sma50",
                "pct_from_sma100", "pct_from_sma200"):
        v = t.get(col)
        if v is not None:
            ma_flags.append(1.0 if v > 0 else 0.0)
    for col in ("ma20_gt_ma50", "ma50_gt_ma150", "ma150_gt_ma200"):
        v = t.get(col)
        if v is not None:
            ma_flags.append(1.0 if v else 0.0)
    if ma_flags:
        subs["ma_alignment"] = sum(ma_flags) / len(ma_flags)

    # 2. Momentum -- mean of clipped horizon returns, rescaled [-1,1] -> [0,1].
    mom = []
    for col, band in _RET_BANDS.items():
        v = t.get(col)
        if v is not None and band:
            mom.append(max(-1.0, min(1.0, v / band)))
    if mom:
        subs["momentum"] = _clip01((sum(mom) / len(mom) + 1.0) / 2.0)

    # 3. Relative strength vs SPY -- out-performance capped at +30%.
    rs = []
    for col in ("rs_spy_60d", "rs_spy_126d"):
        v = t.get(col)
        if v is not None:
            rs.append(_clip01((v - 1.0) / 0.30))
    if rs:
        subs["rel_strength"] = sum(rs) / len(rs)

    # 4. RSI health -- triangular, peak at 60, ->0 at <=40 or >=85.
    rsi = t.get("rsi14")
    if rsi is not None:
        if rsi <= 40 or rsi >= 85:
            subs["rsi_health"] = 0.0
        elif rsi <= 60:
            subs["rsi_health"] = (rsi - 40) / 20.0
        else:
            subs["rsi_health"] = _clip01(1.0 - (rsi - 60) / 25.0)

    # 5. Drawdown -- shallower CURRENT drawdown is better: distance below the
    #    52w high, 0% -> 1.0, -_DD_BAND% or worse -> 0.
    #    This used to read a "current_drawdown" key that exists nowhere in the
    #    codebase, so it always fell through to max_drawdown_63d -- the worst
    #    peak-to-trough of the last 63 sessions, which penalises an ETF that
    #    dipped and fully recovered exactly as hard as one sitting at its lows.
    #    max_drawdown_63d is kept only as a fallback for rows with under a
    #    year of history, where pct_from_52w_high is NULL.
    dd = t.get("pct_from_52w_high")
    if dd is None:
        dd = t.get("max_drawdown_63d")
    if dd is not None:
        subs["drawdown"] = 1.0 - _clip01(abs(dd) / _DD_BAND)

    # 6. Volume trend -- accumulation via up/down-vol ratio + relative volume.
    vol_parts = []
    udr = t.get("up_down_vol_ratio_20d")
    if udr is not None:
        vol_parts.append(_clip01(udr / 2.0))
    rv = t.get("rel_vol_20d")
    if rv is not None:
        vol_parts.append(_clip01(rv / 2.0))
    if vol_parts:
        subs["volume"] = sum(vol_parts) / len(vol_parts)

    if not subs:
        return None
    # Divide by the FULL weight total: any missing sub-score contributes 0, so
    # incomplete data drags the score down rather than being renormalised away.
    total_w = sum(_TREND_WEIGHTS.values())
    score = sum(_TREND_WEIGHTS[k] * v for k, v in subs.items()) / total_w
    return _round1(score * 100.0)
