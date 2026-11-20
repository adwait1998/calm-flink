"""Golden cases (plan §6, acceptance). The first is the paper's §3.5 worked example: CPU usage
around 30% spikes to 95% and then settles around 60% (mean before 30.15, mean after 60.88; the
paper's judge answered KEEP, confidence 0.95). The second is its mirror: the same spike, but
the usage returns to 30%, which should be REMOVE."""
from __future__ import annotations

import random


def _series(start: list[float], end: float, n: int, mean: float, spread: float, seed: int) -> list[float]:
    """n values beginning with `start`, ending with `end`, noise within ±spread, and an exact mean."""
    rng = random.Random(seed)
    mid = [round(mean + rng.uniform(-spread, spread), 1) for _ in range(n - len(start) - 1)]
    vals = start + mid + [end]
    fix = round(mean * n - sum(vals), 1)        # put the rounding residue on a middle value
    vals[len(start)] = round(vals[len(start)] + fix, 1)
    return vals


BEFORE = _series([31.2, 29.8], 30.5, 25, 30.15, 1.2, seed=1)
AFTER_SHIFT = _series([62.1, 59.8, 61.5], 60.7, 25, 60.88, 1.5, seed=2)
AFTER_RETURN = _series([30.9, 29.6, 30.3], 30.1, 25, 30.2, 1.2, seed=3)


def cases() -> list[tuple[str, dict, str]]:
    common = {"run_id": "golden", "series_id": "cpu-example", "ts": 1000, "actual": 95.0,
              "predicted": 30.3, "lo": 26.8, "hi": 33.7, "score": 18.0, "before": BEFORE}
    return [("paper §3.5 CPU example: 30% -> spike 95% -> settles at 60%",
             {**common, "after": AFTER_SHIFT}, "KEEP"),
            ("mirror: 30% -> spike 95% -> back to 30%",
             {**common, "after": AFTER_RETURN}, "REMOVE")]


def _noisy(mean: float, sd: float, n: int, seed: int) -> list[float]:
    rng = random.Random(seed)
    return [round(rng.gauss(mean, sd), 2) for _ in range(n)]


def _case(name, before, actual, after, expected, ts=2000):
    m = sum(before) / len(before)
    sd = (sum((x - m) ** 2 for x in before) / len(before)) ** 0.5
    return (name, {"run_id": "bakeoff", "series_id": "synthetic", "ts": ts, "actual": actual,
                   "predicted": round(m, 2), "lo": round(m - 3 * sd, 2), "hi": round(m + 3 * sd, 2),
                   "score": 5.0, "before": before, "after": after}, expected)


def extra_cases() -> list[tuple[str, dict, str]]:
    """Harder synthetic cases for choosing a local judge model (not acceptance criteria)."""
    import math
    sine = [round(50 + 10 * math.sin(2 * math.pi * t / 12), 2) for t in range(51)]
    burst_after = [22.0, 20.1, 17.8, 14.9] + _noisy(10, 0.5, 21, seed=14)
    ramp_after = [round(112 + 1.0 * (i + 1) + random.Random(15 + i).uniform(-0.6, 0.6), 2) for i in range(25)]
    return [
        _case("noisy level, spike to 90, back to ~50", _noisy(50, 4, 25, 11), 90.0, _noisy(50, 4, 25, 12), "REMOVE"),
        _case("level ~80, drop to 20, settles at ~45", _noisy(80, 1.5, 25, 13), 20.0, _noisy(45, 1.5, 25, 16), "KEEP"),
        _case("12-step seasonal cycle, one point at 95, cycle continues", sine[:25], 95.0, sine[26:51], "REMOVE"),
        _case("flat ~10, burst to 25 that decays back within 5 points", _noisy(10, 0.5, 25, 17), 25.0, burst_after, "REMOVE"),
        _case("flat ~100, then a steady upward ramp starts", _noisy(100, 1.0, 25, 18), 112.0, ramp_after, "KEEP"),
    ]
