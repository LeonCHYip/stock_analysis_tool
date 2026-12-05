"""FOMC decision calendar and the policy move at each meeting.

Scheduled dates come from the Fed's FOMC calendar (decision = second day of the meeting; '*' marks a
Summary of Economic Projections / dot plot). Append new dates as the Fed publishes them:
https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm
The rate change is read from FRED DFEDTARU (upper bound), which moves on the effective date, the day
after the decision.
"""
import pandas as pd

SCHEDULED = """
2016-01-27 2016-03-16* 2016-04-27 2016-06-15* 2016-07-27 2016-09-21* 2016-11-02 2016-12-14*
2017-02-01 2017-03-15* 2017-05-03 2017-06-14* 2017-07-26 2017-09-20* 2017-11-01 2017-12-13*
2018-01-31 2018-03-21* 2018-05-02 2018-06-13* 2018-08-01 2018-09-26* 2018-11-08 2018-12-19*
2019-01-30 2019-03-20* 2019-05-01 2019-06-19* 2019-07-31 2019-09-18* 2019-10-30 2019-12-11*
2020-01-29 2020-04-29 2020-06-10* 2020-07-29 2020-09-16* 2020-11-05 2020-12-16*
2021-01-27 2021-03-17* 2021-04-28 2021-06-16* 2021-07-28 2021-09-22* 2021-11-03 2021-12-15*
2022-01-26 2022-03-16* 2022-05-04 2022-06-15* 2022-07-27 2022-09-21* 2022-11-02 2022-12-14*
2023-02-01 2023-03-22* 2023-05-03 2023-06-14* 2023-07-26 2023-09-20* 2023-11-01 2023-12-13*
2024-01-31 2024-03-20* 2024-05-01 2024-06-12* 2024-07-31 2024-09-18* 2024-11-07 2024-12-18*
2025-01-29 2025-03-19* 2025-05-07 2025-06-18* 2025-07-30 2025-09-17* 2025-10-29 2025-12-10*
2026-01-28 2026-03-18* 2026-04-29 2026-06-17* 2026-07-29 2026-09-16* 2026-10-28 2026-12-09*
2027-01-27 2027-03-17* 2027-04-28 2027-06-09* 2027-07-28 2027-09-15* 2027-11-17
"""
# 2027 is the tentative calendar from the Fed's 12 Nov 2026 release. SEP meetings are marked on the usual
# pattern (Mar/Jun/Sep/Dec, here the last of the year is Nov); check them once the Fed confirms. The Oct 2027
# meeting is a strategy review with no policy decision, so it is left out.
FIRST_MEETING = pd.Timestamp("2016-01-01")

# Intermeeting emergency moves: announce date -> first session that traded on it.
# The Sunday 15 Mar 2020 cut is first traded on Monday 16 Mar.
UNSCHEDULED = {"2020-03-03": "2020-03-03", "2020-03-15": "2020-03-16"}


def calendar():
    rows = [dict(announce=tok.rstrip("*"), trade_date=tok.rstrip("*"), sep=tok.endswith("*"), scheduled=True)
            for tok in SCHEDULED.split()]
    rows += [dict(announce=a, trade_date=t, sep=False, scheduled=False) for a, t in UNSCHEDULED.items()]
    m = pd.DataFrame(rows)
    m["announce"] = pd.to_datetime(m.announce)
    m["trade_date"] = pd.to_datetime(m.trade_date)
    return m.sort_values("announce").reset_index(drop=True)


def upcoming(cfg):
    """First scheduled decision after the run's end date, or None if the calendar runs out."""
    m = calendar()
    nxt = m[m.scheduled & (m.announce > cfg.end)]
    return None if nxt.empty else nxt.iloc[0]


def build(cfg, fred):
    """Meetings between cfg.start and cfg.end with the move, decision and rate-cycle phase."""
    m = calendar()
    m = m[(m.trade_date >= cfg.start) & (m.trade_date <= cfg.end)].reset_index(drop=True)
    up = fred["DFEDTARU"].dropna().sort_index()
    m["upper_before"] = up.asof(m.announce - pd.Timedelta(days=1)).values
    m["upper_after"] = up.asof(m.announce + pd.Timedelta(days=3)).values
    if up.index[-1] < m.announce.max() + pd.Timedelta(days=1):
        print(f"  warning: FRED DFEDTARU ends {up.index[-1].date()}; the last decision may read as a hold")
    m["move_bp"] = ((m.upper_after - m.upper_before) * 100).round().astype(int)
    m["decision"] = m.move_bp.map(lambda b: "hike" if b > 0 else "cut" if b < 0 else "hold")
    # The phase needs the last move before the window, so walk the full calendar from 2016.
    last = 0
    hist = calendar()
    hist = hist[hist.announce <= m.announce.max()]
    before = up.asof(hist.announce - pd.Timedelta(days=1)).values
    after = up.asof(hist.announce + pd.Timedelta(days=3)).values
    ph = {}
    for a, u, v in zip(hist.announce, before, after):
        if pd.isna(u) or pd.isna(v):
            continue
        b = round((v - u) * 100)
        ph[a] = ("Hiking" if b > 0 else "Cutting" if b < 0 else "Zero rates" if u <= 0.25
                 else "Hold after hikes" if last > 0 else "Hold after cuts")
        if b != 0:
            last = b
    m["phase"] = m.announce.map(ph)
    m.to_csv(cfg.out / "meetings.csv", index=False)
    return m
