"""TimesFM 1.0 (PyTorch) quantile forecaster.

Shared by the Phase 0 baseline and, from Phase 1, the model server. Every forecaster
here returns the same dict: ``point`` (median), ``mean``, and ``q10`` ... ``q90``, each of
shape (n_contexts, horizon).
"""
from __future__ import annotations

import os
import platform
from collections.abc import Sequence

import numpy as np

DEFAULT_REPO = "google/timesfm-1.0-200m-pytorch"   # D-01
MODEL_QUANTILES = (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)
QUANTILE_KEYS = tuple(f"q{int(round(q * 100))}" for q in MODEL_QUANTILES)
# Standard-normal z-scores for MODEL_QUANTILES (used by the naive forecaster only).
_Z = (-1.2815516, -0.8416212, -0.5244005, -0.2533471, 0.0,
      0.2533471, 0.5244005, 0.8416212, 1.2815516)


def postprocess(full: np.ndarray, horizon: int) -> tuple[dict[str, np.ndarray], int]:
    """Turn TimesFM's full forecast into named arrays.

    ``full`` has shape (B, H_model, 1 + 9): index 0 is the mean, 1..9 are q10..q90.
    Quantile crossings (possible with TimesFM 1.0's experimental quantile head) are repaired
    by sorting across the quantile axis; the number of crossings is returned (D-16).
    """
    full = np.asarray(full, dtype=np.float64)
    if full.ndim != 3 or full.shape[2] != 1 + len(MODEL_QUANTILES):
        raise ValueError(f"expected (B, H, {1 + len(MODEL_QUANTILES)}), got {full.shape}")
    if horizon > full.shape[1]:
        raise ValueError(f"horizon {horizon} > model output length {full.shape[1]}")
    full = full[:, :horizon, :]
    q = full[:, :, 1:]
    crossings = int((np.diff(q, axis=2) < 0).sum())
    q = np.sort(q, axis=2)
    out = {"mean": full[:, :, 0]}
    for i, key in enumerate(QUANTILE_KEYS):
        out[key] = q[:, :, i]
    out["point"] = out["q50"]
    return out, crossings


def _resolve_device(device: str | None) -> str:
    device = (device or os.environ.get("CALM_DEVICE") or "").strip().lower()
    if device:
        return device
    try:
        import torch
        return "cuda" if torch.cuda.is_available() else "cpu"
    except ImportError:
        return "cpu"


class TimesFMForecaster:
    """TimesFM 1.0-200m via timesfm==1.3.0's PyTorch backend."""

    name = "timesfm"

    def __init__(self, repo_id: str = DEFAULT_REPO, checkpoint_path: str | None = None,
                 device: str | None = None, context_len: int = 512, horizon_len: int = 128,
                 batch_size: int = 32, seed: int = 0) -> None:
        import torch

        self.device = _resolve_device(device)
        if self.device == "cuda" and not torch.cuda.is_available():
            raise RuntimeError(
                "CALM_DEVICE=cuda but torch.cuda.is_available() is False. Install a CUDA build "
                "of PyTorch (see README) or set CALM_DEVICE=cpu.")
        torch.manual_seed(seed)
        # Import the torch backend directly: timesfm/__init__ tries JAX first.
        from timesfm.timesfm_base import TimesFmCheckpoint, TimesFmHparams
        from timesfm.timesfm_torch import TimesFmTorch

        hparams = TimesFmHparams(
            context_len=context_len, horizon_len=horizon_len, per_core_batch_size=batch_size,
            backend="gpu" if self.device == "cuda" else "cpu")
        ckpt = TimesFmCheckpoint(version="torch", huggingface_repo_id=repo_id,
                                 path=checkpoint_path)
        self._tfm = TimesFmTorch(hparams=hparams, checkpoint=ckpt)
        self.repo_id, self.checkpoint_path = repo_id, checkpoint_path
        self.context_len, self.horizon_len, self.batch_size = context_len, horizon_len, batch_size
        self.quantile_crossings = 0

    def forecast(self, contexts: Sequence[np.ndarray], horizon: int | None = None,
                 freq: int = 0) -> dict[str, np.ndarray]:
        horizon = horizon or self.horizon_len
        ctx = [np.asarray(c, dtype=np.float32)[-self.context_len:] for c in contexts]
        _, full = self._tfm.forecast(ctx, freq=[freq] * len(ctx))
        out, crossings = postprocess(full, horizon)
        self.quantile_crossings += crossings
        return out

    def describe(self) -> dict:
        from importlib.metadata import version

        import torch

        return {
            "forecaster": self.name,
            "repo_id": self.repo_id,
            "checkpoint_path": self.checkpoint_path,
            "device": self.device,
            "gpu": torch.cuda.get_device_name(0) if self.device == "cuda" else None,
            "timesfm_version": version("timesfm"),
            "torch_version": torch.__version__,
            "context_len": self.context_len,
            "horizon_len": self.horizon_len,
            "batch_size": self.batch_size,
            "quantile_crossings": self.quantile_crossings,
            "python": platform.python_version(),
        }


class NaiveForecaster:
    """Deterministic stand-in for tests and smoke runs: last value, Gaussian quantiles
    from the context's standard deviation. Never used for reported numbers."""

    name = "naive"

    def __init__(self, context_len: int = 512, horizon_len: int = 128) -> None:
        self.context_len, self.horizon_len = context_len, horizon_len
        self.quantile_crossings = 0

    def forecast(self, contexts: Sequence[np.ndarray], horizon: int | None = None,
                 freq: int = 0) -> dict[str, np.ndarray]:
        horizon = horizon or self.horizon_len
        ctx = [np.asarray(c, dtype=np.float64)[-self.context_len:] for c in contexts]
        last = np.array([c[-1] if len(c) else 0.0 for c in ctx])[:, None]
        sd = np.array([c.std() if len(c) > 1 else 1.0 for c in ctx])[:, None]
        ones = np.ones((1, horizon))
        out = {"mean": last * ones}
        for key, z in zip(QUANTILE_KEYS, _Z):
            out[key] = (last + z * sd) * ones
        out["point"] = out["q50"]
        return out

    def describe(self) -> dict:
        return {"forecaster": self.name, "context_len": self.context_len,
                "horizon_len": self.horizon_len, "python": platform.python_version()}


def make_forecaster(kind: str = "timesfm", **kw):
    if kind == "timesfm":
        return TimesFMForecaster(**kw)
    if kind == "naive":
        return NaiveForecaster(context_len=kw.get("context_len", 512),
                               horizon_len=kw.get("horizon_len", 128))
    raise ValueError(f"unknown forecaster {kind!r}")
