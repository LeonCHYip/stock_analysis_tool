"""Shared settings for the FOMC study: run parameters, file locations and small helpers."""
import json
from dataclasses import asdict, dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).parent

# Always fetched alongside the study tickers. QQQ is the comparison asset in the report; SPY sets the
# trading calendar; TLT/SHY, ^VIX, ^TNX, ^IRX and the dollar index describe the backdrop.
BENCH = "QQQ"
CONTEXT = ["QQQ", "SPY", "TLT", "SHY", "^VIX", "^TNX", "^IRX", "DX-Y.NYB"]
NAME = {"^VIX": "VIX", "^TNX": "TNX", "^IRX": "IRX", "DX-Y.NYB": "DXY"}
FRED = ["DFEDTARU", "DFEDTARL", "DGS2", "DGS10", "DGS3MO", "T10Y2Y", "CPIAUCSL", "CPILFESL",
        "PCEPILFE", "UNRATE", "BAMLH0A0HYM2"]
HOURLY_EXTRA = ["QQQ", "SHY"]  # the 2-year proxy shows how the rates market read the 2pm statement

# Return windows, as (from, to) offsets in sessions relative to the Fed day T: close(T+to) / close(T+from) - 1.
WINDOWS = {"pre10": (-11, -1), "pre5": (-6, -1), "day_before": (-2, -1), "fomc_day": (-1, 0),
           "post1": (0, 1), "post5": (0, 5), "post10": (0, 10), "post21": (0, 21)}
PATH_K = range(-10, 22)  # sessions around the Fed day for the cumulative-path chart


@dataclass
class Config:
    tickers: list[str]                  # first one is the lead: it gets the detailed tables
    start: pd.Timestamp                 # first Fed day included
    end: pd.Timestamp                   # last price date used (the "as of" date)
    focus_start: pd.Timestamp           # start of the recent sub-sample shown next to the full one
    earnings: list[str] = field(default_factory=list)  # tickers whose earnings dates are tracked
    run_dir: Path = HERE / "runs" / "default"

    @property
    def lead(self):
        return self.tickers[0]

    @property
    def assets(self):
        """Tickers with return windows computed: the study tickers plus the comparison set."""
        return list(dict.fromkeys(self.tickers + [BENCH, "TLT"]))

    @property
    def data(self):
        return self.run_dir / "data"

    @property
    def out(self):
        return self.run_dir / "out"

    @property
    def windows(self):
        return {"full": self.start, "focus": self.focus_start}

    def save(self):
        self.run_dir.mkdir(parents=True, exist_ok=True)
        d = asdict(self)
        d.update(start=str(self.start.date()), end=str(self.end.date()), focus_start=str(self.focus_start.date()),
                 run_dir=str(self.run_dir))
        (self.run_dir / "config.json").write_text(json.dumps(d, indent=2))


def spear(a, b):
    """Spearman rho without scipy: Pearson on ranks."""
    return a.rank().corr(b.rank())


def rsi(c, n=14):
    d = c.diff()
    up = d.clip(lower=0).ewm(alpha=1 / n, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / n, adjust=False).mean()
    return 100 - 100 / (1 + up / dn)


def load_close(cfg, field_="close"):
    """Wide daily frame (date x ticker) cut to the run's end date and to days SPY traded."""
    px = pd.read_csv(cfg.data / "prices_daily.csv", parse_dates=["date"])
    px = px[px.date <= cfg.end]
    w = px.pivot(index="date", columns="ticker", values=field_)
    return w[w["SPY"].notna()]  # VIX/DXY print on some exchange holidays


def load_fred(cfg):
    f = pd.read_csv(cfg.data / "fred.csv", parse_dates=["date"])
    return f[f.date <= cfg.end].pivot(index="date", columns="series", values="value")


def tech(c, r):
    """Technical setup for one close series (r = daily % returns)."""
    return pd.DataFrame({
        "rsi14": rsi(c), "vs50": (c / c.rolling(50).mean() - 1) * 100, "vs200": (c / c.rolling(200).mean() - 1) * 100,
        "ret20": (c / c.shift(20) - 1) * 100, "vol20": r.rolling(20).std() * np.sqrt(252),
        "dd252": (c / c.rolling(252).max() - 1) * 100})
