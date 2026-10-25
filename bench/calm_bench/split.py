"""80/20 temporal split (paper §4.2)."""
from __future__ import annotations

import math

from .paper import SPLIT_FRAC
from .series import Series


def split_index(n: int, frac: float = SPLIT_FRAC) -> int:
    """Index of the first hold-out point: floor(n * frac)."""
    if not 0.0 < frac < 1.0:
        raise ValueError(f"frac must be in (0, 1), got {frac}")
    if n < 0:
        raise ValueError("n must be >= 0")
    return int(math.floor(n * frac))


def temporal_split(series: Series, frac: float = SPLIT_FRAC,
                   require_test_anomaly: bool = True) -> tuple[Series, Series, int]:
    """Return (train, test, split_idx). Train is the live stream; test is the hold-out."""
    k = split_index(len(series), frac)
    train, test = series.slice(0, k), series.slice(k)
    if require_test_anomaly and int(test.labels.sum()) == 0:
        raise ValueError(f"{series.name}: no anomalies in the final {1 - frac:.0%}")
    return train, test, k
