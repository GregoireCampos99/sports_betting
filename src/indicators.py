"""Report diagnostics for M3 selections at frozen 1X2 prices."""
from dataclasses import dataclass
from statistics import mean
from typing import Optional

import numpy as np

SIDES = ("home", "draw", "away")


@dataclass(frozen=True)
class Indicator:
    ev: float
    clv: Optional[float]
    agreement: Optional[bool]

    def describe(self):
        clv = "N/A" if self.clv is None else f"{self.clv:+.2%}"
        match = {True: "yes", False: "no", None: "N/A"}[self.agreement]
        return f"M3 EV {self.ev:+.2%} | CLV {clv} | M5 agrees {match}"


def choose(probs, odds):
    ev = np.multiply(probs, odds) - 1
    return int(ev.argmax()) if ev.max() > 0 else None


def measure(pick, p, odds, closing, challenger):
    clv = None
    if closing is not None and np.isfinite(closing) and closing > 1:
        clv = odds[pick] / closing - 1
    agrees = None if challenger is None else choose(challenger, odds) == pick
    return Indicator(p[pick] * odds[pick] - 1, clv, agrees)


def summary(items):
    def average(values):
        return f"{mean(values):+.2%}" if values else "N/A"

    closes = [i.clv for i in items if i.clv is not None]
    matches = [i.agreement for i in items if i.agreement is not None]
    agreement = f"{sum(matches)}/{len(matches)} ({mean(matches):.1%})" if matches else "N/A"
    return (f"Mean M3 EV {average([i.ev for i in items])} | "
            f"Mean CLV {average(closes)} ({len(closes)} of {len(items)} priced) | "
            f"M3/M5 agreement {agreement}")
