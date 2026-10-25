"""IQR band, anomaly score and ROC AUC. The only place scoring math lives.

Paper §3.3: quantiles q20, q30, q70, q80 give an IQR; a point is anomalous if it lies
outside [Q1 - 1.5*IQR, Q3 + 1.5*IQR]. How Q1/Q3 come from those deciles (D-13) and how a
per-point score was built for ROC AUC (D-03, D-14) are not stated, so several variants
are computed and compared against the paper's published baseline numbers.
"""
from __future__ import annotations

from collections.abc import Mapping

import numpy as np

from .paper import IQR_K

BAND_MODES = ("interp", "outer", "inner")   # D-13
SCORE_TYPES = ("continuous", "binary")      # D-03 / D-14
DEFAULT_BAND = "interp"
DEFAULT_SCORE = "continuous"
DEFAULT_VARIANT = f"{DEFAULT_BAND}_{DEFAULT_SCORE}"
VARIANTS = tuple(f"{b}_{s}" for b in BAND_MODES for s in SCORE_TYPES)
IQR_FLOOR = 1e-6


def quartiles(q20, q30, q70, q80, mode: str = DEFAULT_BAND) -> tuple[np.ndarray, np.ndarray]:
    """Q1, Q3 from the four deciles the paper names.

    interp: Q1 = (q20+q30)/2, Q3 = (q70+q80)/2  (linear interpolation to q25 / q75)
    outer:  Q1 = q20, Q3 = q80
    inner:  Q1 = q30, Q3 = q70
    """
    q20, q30, q70, q80 = (np.asarray(a, dtype=np.float64) for a in (q20, q30, q70, q80))
    if mode == "interp":
        return (q20 + q30) / 2.0, (q70 + q80) / 2.0
    if mode == "outer":
        return q20, q80
    if mode == "inner":
        return q30, q70
    raise ValueError(f"unknown band mode {mode!r}; expected one of {BAND_MODES}")


def iqr_band(q20, q30, q70, q80, mode: str = DEFAULT_BAND,
             k: float = IQR_K) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(lo, hi, iqr) with lo = Q1 - k*IQR, hi = Q3 + k*IQR."""
    q1, q3 = quartiles(q20, q30, q70, q80, mode)
    iqr = np.maximum(q3 - q1, 0.0)
    return q1 - k * iqr, q3 + k * iqr, iqr


def is_anomaly(x, lo, hi) -> np.ndarray:
    x = np.asarray(x, dtype=np.float64)
    return (x < lo) | (x > hi)


def anomaly_score(x, lo, hi, iqr, floor: float = IQR_FLOOR) -> np.ndarray:
    """D-03: distance outside the band in IQR units; 0 inside the band."""
    x = np.asarray(x, dtype=np.float64)
    lo = np.asarray(lo, dtype=np.float64)
    hi = np.asarray(hi, dtype=np.float64)
    dist = np.maximum(np.maximum(lo - x, x - hi), 0.0)
    return dist / np.maximum(np.asarray(iqr, dtype=np.float64), floor)


def roc_auc(scores, labels) -> float:
    """ROC AUC; NaN when the labels have a single class."""
    from sklearn.metrics import roc_auc_score

    y = (np.asarray(labels) > 0).astype(int)
    s = np.asarray(scores, dtype=np.float64)
    if len(y) != len(s):
        raise ValueError(f"{len(s)} scores vs {len(y)} labels")
    if not np.isfinite(s).all():
        raise ValueError("scores contain NaN or inf")
    if y.min() == y.max():
        return float("nan")
    return float(roc_auc_score(y, s))


def point_scores(actual, q: Mapping[str, np.ndarray], band: str = DEFAULT_BAND,
                 score: str = DEFAULT_SCORE) -> np.ndarray:
    lo, hi, iqr = iqr_band(q["q20"], q["q30"], q["q70"], q["q80"], band)
    if score == "continuous":
        return anomaly_score(actual, lo, hi, iqr)
    if score == "binary":
        return is_anomaly(actual, lo, hi).astype(np.float64)
    raise ValueError(f"unknown score type {score!r}; expected one of {SCORE_TYPES}")


def score_variants(actual, q: Mapping[str, np.ndarray], labels) -> dict[str, float]:
    """AUC for every band mode x score type, plus the flag rate per band mode."""
    out: dict[str, float] = {}
    for band in BAND_MODES:
        lo, hi, _ = iqr_band(q["q20"], q["q30"], q["q70"], q["q80"], band)
        out[f"{band}_flag_rate"] = float(is_anomaly(actual, lo, hi).mean()) if len(actual) else float("nan")
        for score in SCORE_TYPES:
            out[f"{band}_{score}"] = roc_auc(point_scores(actual, q, band, score), labels)
    return out
