"""Phase 0: static TimesFM over the 20% hold-out of each series (no streaming, no judge).

Produces the "Orig." column of the paper's Table 2. For every series it writes
``<name>.json`` (AUC under each scoring variant) and ``<name>.npz`` (actual, labels and the
forecast quantiles per test point), so scoring variants can be recomputed without
re-running the model.
"""
from __future__ import annotations

import csv
import json
import platform
import re
import subprocess
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from . import paper
from .datasets import load_index, load_series
from .scoring import DEFAULT_VARIANT, VARIANTS, score_variants
from .series import Series
from .split import split_index


ALIGNMENTS = ("split", "grid")


@dataclass
class BaselineConfig:
    context_len: int = 512          # D-02
    horizon: int = paper.DEFAULT_HORIZON
    stride: int | None = None       # None -> horizon (D-02)
    frac: float = paper.SPLIT_FRAC
    freq: int = 0                   # D-16
    align: str = "grid"             # D-18: "grid" (stream-style windows) | "split"
    chunk: int = 1024               # contexts per forecast call

    def __post_init__(self) -> None:
        if self.stride is None:
            self.stride = self.horizon
        if not 0 < self.stride <= self.horizon:
            raise ValueError("need 0 < stride <= horizon")
        if self.align not in ALIGNMENTS:
            raise ValueError(f"align must be one of {ALIGNMENTS}")


def scoring_windows(n: int, split: int, stride: int, align: str = "grid") -> list[tuple[int, int]]:
    """Windows (start, end) covering the hold-out [split, n). Each forecasts from the context
    ending at its start and keeps its first `stride` points, so every test index is scored
    exactly once.

    split: the first window starts at the split point.
    grid:  windows sit on a fixed grid of `stride` from t = 0, as a stream processor emitting a
           window every `stride` points would place them (D-18). The first window may start
           before the split; only its points at or after the split are scored.
    """
    if split >= n:
        return []
    start = split if align == "split" else (split // stride) * stride
    return [(s, min(s + stride, n)) for s in range(start, n, stride)]


def forecast_test_portion(values: np.ndarray, split: int, forecaster,
                          cfg: BaselineConfig) -> dict[str, np.ndarray]:
    n = len(values)
    wins = scoring_windows(n, split, cfg.stride, cfg.align)
    if wins and wins[0][0] == 0:
        raise ValueError("first scoring window starts at t=0 and has no context")
    out: dict[str, np.ndarray] = {}
    for c0 in range(0, len(wins), cfg.chunk):
        batch = wins[c0:c0 + cfg.chunk]
        contexts = [values[max(0, s - cfg.context_len):s] for s, _ in batch]
        fc = forecaster.forecast(contexts, horizon=cfg.horizon, freq=cfg.freq)
        for key, arr in fc.items():
            dst = out.setdefault(key, np.full(n - split, np.nan))
            for i, (s, e) in enumerate(batch):
                lo = max(s, split)            # grid: the first window may start before the split
                dst[lo - split:e - split] = arr[i, lo - s:e - s]
    for key, arr in out.items():
        if np.isnan(arr).any():
            raise RuntimeError(f"forecast {key} left {int(np.isnan(arr).sum())} test points unscored")
    return out


def run_series(series: Series, forecaster, cfg: BaselineConfig) -> tuple[dict, dict[str, np.ndarray]]:
    k = split_index(len(series), cfg.frac)
    if k == 0:
        raise ValueError(f"{series.name}: series too short to split")
    t0 = time.perf_counter()
    fc = forecast_test_portion(series.values, k, forecaster, cfg)
    actual, labels = series.values[k:], series.labels[k:]
    variants = score_variants(actual, fc, labels)
    result = {
        "dataset": series.name,
        "status": "ok",
        "length": len(series),
        "split": k,
        "n_test": len(actual),
        "test_anomaly_points": int(labels.sum()),
        "n_windows": len(scoring_windows(len(series), k, cfg.stride, cfg.align)),
        "align": cfg.align,
        "nan_filled": series.nan_filled,
        "orig_auc": variants[DEFAULT_VARIANT],
        "paper_name": paper.paper_name(series.name),
        "ambiguous": paper.is_ambiguous(series.name),
        "paper_orig": paper.orig_auc(series.name),
        "variants": variants,
        "seconds": round(time.perf_counter() - t0, 3),
    }
    return result, {"actual": actual, "labels": labels, **fc}


def _safe(name: str) -> str:
    return re.sub(r'[<>:"/\\|?*]', "_", name)


def _git_sha() -> str | None:
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                              timeout=5, check=True).stdout.strip()
    except Exception:
        return None


def _write_summary(rows: list[dict], path: Path) -> None:
    flag_cols = [c for c in (rows[0]["variants"] if rows and "variants" in rows[0] else {})
                 if c.endswith("flag_rate")]
    cols = ["dataset", "paper_name", "ambiguous", "status", "length", "n_test",
            "test_anomaly_points", "orig_auc", "paper_orig", *VARIANTS, *flag_cols, "seconds"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({**r, **r.get("variants", {})})


def run(names: list[str], forecaster, cfg: BaselineConfig, out_dir: Path,
        resume: bool = False) -> list[dict]:
    out_dir.mkdir(parents=True, exist_ok=True)
    index = load_index()
    manifest = {
        "run": out_dir.name,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "paper": paper.PAPER_ID,
        "config": asdict(cfg),
        "default_variant": DEFAULT_VARIANT,
        "git_sha": _git_sha(),
        "platform": platform.platform(),
        "datasets": names,
    }
    rows: list[dict] = []
    for i, name in enumerate(names, 1):
        jpath = out_dir / f"{_safe(name)}.json"
        if resume and jpath.exists():
            prev = json.loads(jpath.read_text(encoding="utf-8"))
            if prev.get("status") == "ok":
                rows.append(prev)
                continue
        try:
            series = load_series(name, index)
        except KeyError:
            print(f"[{i}/{len(names)}] {name}: MISSING from the dataset index")
            row = {"dataset": name, "status": "missing", "paper_orig": paper.orig_auc(name)}
            jpath.write_text(json.dumps(row, indent=1), encoding="utf-8")
            rows.append(row)
            continue
        try:
            result, arrays = run_series(series, forecaster, cfg)
        except ValueError as e:
            print(f"[{i}/{len(names)}] {name}: SKIPPED ({e})")
            row = {"dataset": name, "status": f"skipped: {e}", "paper_orig": paper.orig_auc(name)}
            jpath.write_text(json.dumps(row, indent=1), encoding="utf-8")
            rows.append(row)
            continue
        np.savez_compressed(out_dir / f"{_safe(name)}.npz", **arrays)
        jpath.write_text(json.dumps(result, indent=1), encoding="utf-8")
        ref = result["paper_orig"]
        ref_s = f"  paper {ref:.4g}" if ref is not None else ""
        print(f"[{i}/{len(names)}] {name}: AUC {result['orig_auc']:.4f}{ref_s}  "
              f"(n_test={result['n_test']}, {result['seconds']:.1f}s)")
        rows.append(result)
    manifest["forecaster"] = forecaster.describe()
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    _write_summary(rows, out_dir / "summary.csv")
    return rows
