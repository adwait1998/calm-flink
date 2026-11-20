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
