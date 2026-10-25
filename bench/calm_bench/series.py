"""The in-memory form of one univariate labeled series."""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class Series:
    name: str
    values: np.ndarray        # float64, NaN-free after loading (D-09)
    labels: np.ndarray        # int8, 1 = anomalous point
    interval: int = 1         # TSB-UAD has no timestamps: ts = index (D-17)
    source: str = ""
    nan_filled: int = 0

    def __post_init__(self) -> None:
        if len(self.values) != len(self.labels):
            raise ValueError(f"{self.name}: {len(self.values)} values vs {len(self.labels)} labels")

    def __len__(self) -> int:
        return len(self.values)

    @property
    def ts(self) -> np.ndarray:
        return np.arange(len(self.values), dtype=np.int64) * self.interval

    def slice(self, start: int, stop: int | None = None) -> "Series":
        return Series(self.name, self.values[start:stop], self.labels[start:stop],
                      self.interval, self.source, 0)
