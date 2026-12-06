"""Phase 4 pre-run budget (plan §8.2): how many points the static model flags on each series'
training portion. That sets the judge's calls and cost, and bounds the fine-tune batches, the
worker's time and the model files. Same grid windows as the stream (D-18), so a series' count
equals what a Phase 2 run flags (WSD_94: 1,237)."""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from . import paper
from .baseline import BaselineConfig, forecast_test_portion, run_series
from .scoring import iqr_band, is_anomaly
from .split import split_index

USD_PER_CALL = 0.00021      # Haiku 5.5, prompt v1: $0.1491 / 715 calls (Phase 2), $0.845 / 3,999 (Phase 3)
CYCLE_S = 55                # one CPU fine-tune cycle in the Phase 3 run (43-62 s)
MODEL_GB = 0.814            # one saved TimesFM 1.0 state dict
STREAM_PTS_S = 4500         # Phase 1 throughput, model server bound
JUDGE_PER_MIN = 600         # 32 calls in flight at ~3 s each (D-32)


def estimate_batches(flag_ts: np.ndarray, first_ts: int, n: int = 1024) -> int:
    """Upper bound on window batches (D-26): greedy over flagged points in ts order, as if every
    flagged point were KEEP. A batch ends at t when t - n + 1 >= first_ts and it does not overlap
    the previous one."""
    count, last_end = 0, None
    for t in np.sort(flag_ts):
        start = t - n + 1
        if start >= first_ts and (last_end is None or start > last_end):
            count, last_end = count + 1, t
    return count


def longest_run(flag_ts: np.ndarray) -> int:
    if len(flag_ts) == 0:
        return 0
    t = np.sort(flag_ts)
    best = cur = 1
    for a, b in zip(t[:-1], t[1:]):
        cur = cur + 1 if b == a + 1 else 1
        best = max(best, cur)
    return best


def train_flags(series, forecaster, cfg: BaselineConfig | None = None) -> dict:
    cfg = cfg or BaselineConfig()
    k = split_index(len(series))
    first = cfg.stride                      # the stream scores from the first grid window on
    v = series.values[:k]
    fc = forecast_test_portion(v, first, forecaster, cfg)
    lo, hi, _ = iqr_band(fc["q20"], fc["q30"], fc["q70"], fc["q80"])
    flags = is_anomaly(v[first:], lo, hi)
    flag_ts = np.nonzero(flags)[0] + first
    return {"dataset": series.name, "length": len(series), "train": k, "scored": int(len(flags)),
            "flagged": int(flags.sum()), "flagged_frac": float(flags.mean()) if len(flags) else 0.0,
            "longest_flagged_run": longest_run(flag_ts),
            "batches_max": estimate_batches(flag_ts, first),
            "paper_named": paper.paper_name(series.name) is not None}


def estimate(row: dict, flag_multiplier: float = 1.0) -> dict:
    calls = row["flagged"] * flag_multiplier
    b = row["batches_max"]
    return {"judge_calls": calls, "usd": calls * USD_PER_CALL, "finetune_min": b * CYCLE_S / 60,
            "models_gb": b * MODEL_GB,
            "stream_min": max(row["train"] / STREAM_PTS_S / 60, calls / JUDGE_PER_MIN)}


def ensure_baseline(series, forecaster, out_dir: Path) -> bool:
    """Write runs/baseline/<name>.json + .npz as Phase 0 does, if missing (manifest untouched)."""
    j = out_dir / f"{series.name}.json"
    if j.exists():
        return False
    result, arrays = run_series(series, forecaster, BaselineConfig())
    np.savez_compressed(out_dir / f"{series.name}.npz", **arrays)
    j.write_text(json.dumps(result, indent=1), encoding="utf-8")
    return True


def report(rows: list[dict], paced_multiplier: float) -> str:
    L = ["# Phase 4 budget: what the static model flags on each training portion", "",
         f"Judge cost at ${USD_PER_CALL} a call; fine-tune {CYCLE_S} s a cycle on the CPU; "
         f"{MODEL_GB} GB per saved model. Batches are an upper bound (every flagged point taken as KEEP).", "",
         "| Series | Paper | Length | Train | Flagged | % | Longest run | Batches ≤ | Judge $ | Fine-tune min | Models GB |",
         "|---|---|---|---|---|---|---|---|---|---|---|"]
    tot = {"flagged": 0, "batches": 0, "usd": 0.0, "ft": 0.0, "gb": 0.0, "stream": 0.0, "train": 0}
    for r in rows:
        e = estimate(r)
        tot["flagged"] += r["flagged"]; tot["batches"] += r["batches_max"]; tot["usd"] += e["usd"]
        tot["ft"] += e["finetune_min"]; tot["gb"] += e["models_gb"]; tot["stream"] += e["stream_min"]
        tot["train"] += r["train"]
        L.append(f"| {r['dataset']} | {'yes' if r['paper_named'] else ''} | {r['length']:,} | {r['train']:,} | "
                 f"{r['flagged']:,} | {r['flagged_frac']:.1%} | {r['longest_flagged_run']} | {r['batches_max']} | "
                 f"{e['usd']:.2f} | {e['finetune_min']:.0f} | {e['models_gb']:.1f} |")
    L.append(f"| **Total ({len(rows)})** | | | {tot['train']:,} | {tot['flagged']:,} | | | {tot['batches']} | "
             f"**{tot['usd']:.2f}** | {tot['ft']:.0f} | {tot['gb']:.0f} |")
    L += ["", f"Static flags only (replay at full speed, so the base model scores almost every point): "
              f"about ${tot['usd']:.2f} of judge calls.",
          f"Paced replay as in Phase 3 (fine-tuned models score most points and flagged {paced_multiplier:.1f}x "
          f"as many on WSD_94): about ${tot['usd'] * paced_multiplier:.2f}.",
          f"Fine-tuning: at most {tot['batches']} cycles, about {tot['ft'] / 60:.1f} hours of CPU, "
          f"{tot['gb']:.0f} GB of model files if every version is kept."]
    return "\n".join(L) + "\n"


def run(names: list[str], forecaster, out_dir: Path, baseline_dir: Path, load) -> list[dict]:
    rows = []
    for i, name in enumerate(names, 1):
        s = load(name)
        made = ensure_baseline(s, forecaster, baseline_dir)
        r = train_flags(s, forecaster)
        rows.append(r)
        print(f"[{i}/{len(names)}] {name}: train {r['train']:,}, flagged {r['flagged']:,} ({r['flagged_frac']:.1%}), "
              f"batches <= {r['batches_max']}{', baseline written' if made else ''}", flush=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "budget.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
    text = report(rows, paced_multiplier=4705 / 1237)
    (out_dir / "budget.md").write_text(text, encoding="utf-8")
    print(text)
    return rows
