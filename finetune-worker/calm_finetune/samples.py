"""Training windows from one fine-tune batch (D-27).

A batch is N consecutive points of a series. The TimesFM training routine learns from sliding
windows: a context of ``context_len`` points and the ``horizon_len`` points after it. The batch is
split 80/20 by position: a window's targets lie entirely in the first 80% (train) or entirely in
the last 20% (validation). Its context is the ``context_len`` points before the targets and may
reach back into the train part, as it does at forecast time, so validation windows keep the same
context length as inference.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class Split:
    train: np.ndarray       # target start index of each training window
    val: np.ndarray         # ... of each validation window
    cut: int                # first index of the validation part


def min_batch_points(context_len: int = 512, horizon_len: int = 128, train_frac: float = 0.8) -> int:
    """Smallest N giving at least one train and one validation window."""
    n = context_len + horizon_len
    while not (len(split(n, context_len, horizon_len, train_frac).train)
               and len(split(n, context_len, horizon_len, train_frac).val)):
        n += 1
    return n


def split(n: int, context_len: int = 512, horizon_len: int = 128, train_frac: float = 0.8,
          stride: int = 1) -> Split:
    cut = int(n * train_frac)
    train = np.arange(context_len, cut - horizon_len + 1, stride, dtype=np.int64)
    val = np.arange(max(cut, context_len), n - horizon_len + 1, stride, dtype=np.int64)
    return Split(train=train, val=val, cut=cut)


def windows(values: np.ndarray, starts: np.ndarray, context_len: int,
            horizon_len: int) -> tuple[np.ndarray, np.ndarray]:
    """(contexts [W, context_len], targets [W, horizon_len]) as float32."""
    v = np.asarray(values, dtype=np.float64)
    if len(starts) == 0:
        return (np.zeros((0, context_len), np.float32), np.zeros((0, horizon_len), np.float32))
    x = np.stack([v[s - context_len:s] for s in starts]).astype(np.float32)
    y = np.stack([v[s:s + horizon_len] for s in starts]).astype(np.float32)
    return x, y
