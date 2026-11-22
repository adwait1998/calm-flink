"""One fine-tune cycle with the TimesFM training routine (``TimesFMFinetuner`` from
timesfm==1.3.0, the routine the paper names in §3.6). D-06, D-27, D-28."""
from __future__ import annotations

import ctypes
import gc
import os
import sys
import time
import types
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np

from . import samples


@dataclass
class TrainConfig:
    context_len: int = 512          # = inference context (D-02)
    horizon_len: int = 128          # TimesFM 1.0's output patch; the routine's loss needs it
    train_frac: float = 0.8         # paper §3.6
    epochs: int = 1                 # D-06 (paper §4.4: the first epoch gives most of the gain)
    batch_size: int = 8             # D-06
    learning_rate: float = 1e-5     # D-06
    weight_decay: float = 0.01      # the routine's default (it uses torch.optim.Adam)
    quantile_loss: bool = True      # D-28: as in the routine's own example; the band uses quantiles
    device: str = "cpu"             # D-29
    trainable: str = "all"          # all | last:<k> (top k transformer layers + output head)
    seed: int = 0
    threads: int = 0                # torch CPU threads, 0 = torch's default

    def to_dict(self) -> dict:
        return asdict(self)


def _finetuner_classes():
    try:
        import wandb  # noqa: F401  (finetuning_torch imports it; only used with use_wandb=True)
    except ImportError:
        sys.modules.setdefault("wandb", types.ModuleType("wandb"))
    from finetuning.finetuning_torch import FinetuningConfig, TimesFMFinetuner
    return FinetuningConfig, TimesFMFinetuner


def _dataset(x: np.ndarray, y: np.ndarray):
    import torch
    from torch.utils.data import Dataset

    class WindowDataset(Dataset):
        """Same items as the routine's example TimeSeriesDataset: context, padding, freq, future."""

        def __len__(self):
            return len(x)

        def __getitem__(self, i):
            c = torch.from_numpy(x[i])
            return c, torch.zeros_like(c), torch.tensor([0], dtype=torch.long), torch.from_numpy(y[i])

    return WindowDataset()


def load_model(checkpoint: str | None, device: str, context_len: int = 512, horizon_len: int = 128):
    """The PatchedTimeSeriesDecoder, built exactly as the forecaster builds it (base weights from
    the Hugging Face cache, or a saved state dict)."""
    from calm_bench.timesfm_wrapper import TimesFMForecaster

    fc = TimesFMForecaster(checkpoint_path=checkpoint, device=device, context_len=context_len,
                           horizon_len=horizon_len)
    return fc._tfm._model


def apply_trainable(model, spec: str) -> int:
    """Freeze per spec; return the number of trainable parameters."""
    if spec != "all":
        if not spec.startswith("last:"):
            raise ValueError(f"trainable must be 'all' or 'last:<k>', got {spec!r}")
        k = int(spec.split(":", 1)[1])
        for p in model.parameters():
            p.requires_grad_(False)
        for module in list(model.stacked_transformer.layers[-k:]) + [model.horizon_ff_layer]:
            for p in module.parameters():
                p.requires_grad_(True)
    return sum(p.numel() for p in model.parameters() if p.requires_grad)


def peak_memory_gb(device: str) -> float:
    if device.startswith("cuda"):
        import torch
        return torch.cuda.max_memory_allocated() / 2**30
    if os.name == "nt":
        from ctypes import wintypes

        class PMC(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                        ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                        ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t)]
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.GetCurrentProcess.restype = wintypes.HANDLE
        k32.K32GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(PMC), wintypes.DWORD]
        k32.K32GetProcessMemoryInfo.restype = wintypes.BOOL
        c = PMC()
        c.cb = ctypes.sizeof(PMC)
        if not k32.K32GetProcessMemoryInfo(k32.GetCurrentProcess(), ctypes.byref(c), c.cb):
            return float("nan")
        # peak physical memory and peak private (committed) memory
        return max(c.PeakWorkingSetSize, c.PeakPagefileUsage) / 2**30
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20


def finetune_batch(values: np.ndarray, out_path: str | Path, parent_checkpoint: str | None = None,
                   cfg: TrainConfig | None = None) -> dict:
    """Train on one batch, save the state dict to ``out_path`` (atomically), return metrics."""
    import torch

    cfg = cfg or TrainConfig()
    values = np.asarray(values, dtype=np.float64)
    if not np.isfinite(values).all():
        raise ValueError("batch contains NaN or inf")
    sp = samples.split(len(values), cfg.context_len, cfg.horizon_len, cfg.train_frac)
    if not len(sp.train) or not len(sp.val):
        raise ValueError(f"batch of {len(values)} points gives {len(sp.train)} train / {len(sp.val)} "
                         f"val windows; need at least "
                         f"{samples.min_batch_points(cfg.context_len, cfg.horizon_len, cfg.train_frac)}")
    x_tr, y_tr = samples.windows(values, sp.train, cfg.context_len, cfg.horizon_len)
    x_va, y_va = samples.windows(values, sp.val, cfg.context_len, cfg.horizon_len)
    if cfg.threads:
        torch.set_num_threads(cfg.threads)
    device = "cuda:0" if cfg.device == "cuda" else cfg.device
    if device.startswith("cuda"):
        torch.cuda.reset_peak_memory_stats()

    t0 = time.perf_counter()
    model = load_model(parent_checkpoint, "cuda" if device.startswith("cuda") else "cpu",
                       cfg.context_len, cfg.horizon_len)
    n_trainable = apply_trainable(model, cfg.trainable)
    FinetuningConfig, TimesFMFinetuner = _finetuner_classes()
    fcfg = FinetuningConfig(batch_size=cfg.batch_size, num_epochs=cfg.epochs,
                            learning_rate=cfg.learning_rate, weight_decay=cfg.weight_decay,
                            freq_type=0, use_quantile_loss=cfg.quantile_loss, device=device,
                            use_wandb=False)
    ft = TimesFMFinetuner(model, fcfg)
    ft.device = torch.device(device)     # the routine picks CUDA whenever it exists
    model.to(ft.device)
    train_ds, val_ds = _dataset(x_tr, y_tr), _dataset(x_va, y_va)
    val_before = ft._validate(ft._create_dataloader(val_ds, is_train=False))
    t1 = time.perf_counter()
    torch.manual_seed(cfg.seed)          # the routine shuffles with torch's global RNG
    history = ft.finetune(train_dataset=train_ds, val_dataset=val_ds)["history"]
    t2 = time.perf_counter()

    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".tmp")
    torch.save({k: v.detach().to("cpu") for k, v in model.state_dict().items()}, tmp)
    os.replace(tmp, out_path)
    t3 = time.perf_counter()
    peak = peak_memory_gb(device)
    del ft, model
    gc.collect()
    if device.startswith("cuda"):
        torch.cuda.empty_cache()
    return {
        "points": int(len(values)), "train_windows": int(len(sp.train)), "val_windows": int(len(sp.val)),
        "steps": int(-(-len(sp.train) // cfg.batch_size) * cfg.epochs),
        "trainable_params": int(n_trainable),
        "val_loss_before": float(val_before), "val_loss_after": float(history["val_loss"][-1]),
        "train_loss": [float(v) for v in history["train_loss"]],
        "val_loss": [float(v) for v in history["val_loss"]],
        "load_s": round(t1 - t0, 2), "train_s": round(t2 - t1, 2), "save_s": round(t3 - t2, 2),
        "duration_s": round(t3 - t0, 2), "peak_memory_gb": round(peak, 2),
        "artifact": str(out_path), "artifact_bytes": out_path.stat().st_size,
        "config": cfg.to_dict(), "torch_threads": torch.get_num_threads(),
    }
