"""
scoring.py -- the 10-indicator composite score.

Lives outside app.py so the Streamlit UI and the daily scan email compute the
score from the SAME code. app.py cannot be imported (it renders at module
scope), and a copy of these rules in the newsletter would drift the moment
either side changed -- producing an email whose numbers appear nowhere in the UI.

Pure functions over an `analysis_runs` row: no I/O, no pandas.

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
