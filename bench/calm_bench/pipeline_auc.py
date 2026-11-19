"""Phase 1 acceptance: read a run's `anomaly.scores` back from Kafka, recompute the AUC on
each series' 20% hold-out with the same scorer as Phase 0, and compare.

The pipeline must reproduce Phase 0 when the model never changes (same grid windows, same
model, same math). The scorer also checks that the pipeline's `actual` values equal the
dataset (catches ordering and gap-fill bugs) and that the Java-computed score equals the
Python one (catches drift between the two scoring implementations).
"""
from __future__ import annotations

import json
import math
import time
from pathlib import Path

import numpy as np

from .scoring import DEFAULT_VARIANT, anomaly_score, iqr_band, score_variants
from .series import Series
from .split import split_index

QKEYS = ("q20", "q30", "q70", "q80")
EXACT_TOL = 1e-6
NEAR_TOL = 1e-3


def first_scored_index(stride: int = 128) -> int:
    """The grid window starting at t=0 has no context, so scoring starts at `stride` (D-18)."""
    return stride


def expected_count(n: int, stride: int = 128) -> int:
    return max(0, n - first_scored_index(stride))


def collect(bootstrap: str, run_id: str, expected: dict[str, int], topic: str = "anomaly.scores",
            timeout_s: float = 900, idle_s: float = 120) -> dict[str, dict[int, dict]]:
    """Consume until every series has its expected number of distinct timestamps, or until
    nothing new arrives for `idle_s`, or `timeout_s` passes. Duplicates (at-least-once
    replays) collapse onto (series, ts), keeping the last record."""
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"calm-scorer-{run_id}-{time.time_ns()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    got: dict[str, dict[int, dict]] = {s: {} for s in expected}
    t0 = last_new = time.monotonic()
    try:
        while True:
            msg = c.poll(1.0)
            now = time.monotonic()
            if msg is not None and not msg.error():
                r = json.loads(msg.value())
                if r.get("run_id") == run_id and r.get("series_id") in got:
                    if int(r["ts"]) not in got[r["series_id"]]:
                        last_new = now
                    got[r["series_id"]][int(r["ts"])] = r
            done = all(len(got[s]) >= n for s, n in expected.items())
            if done or now - t0 > timeout_s or now - last_new > idle_s:
                break
            if int(now - t0) % 30 == 0 and msg is None:
                have = sum(len(v) for v in got.values())
                print(f"  {have:,} / {sum(expected.values()):,} scored points received")
    finally:
        c.close()
    return got


def score_series(series: Series, recs: dict[int, dict], baseline: dict | None,
                 frac: float = 0.8) -> dict:
    n = len(series)
    k = split_index(n, frac)
    test_ts = series.ts[k:]
    missing = [int(t) for t in test_ts if int(t) not in recs]
    row = {"dataset": series.name, "n_test": n - k, "missing": len(missing),
           "received": len(recs)}
    if missing:
        row.update(status="incomplete", first_missing=missing[:5])
        return row
    rs = [recs[int(t)] for t in test_ts]
    actual = np.array([r["actual"] for r in rs], dtype=np.float64)
    q = {key: np.array([r[key] for r in rs], dtype=np.float64) for key in QKEYS}
    labels = series.labels[k:]
    variants = score_variants(actual, q, labels)
    lo, hi, iqr = iqr_band(q["q20"], q["q30"], q["q70"], q["q80"])
    py_score = anomaly_score(actual, lo, hi, iqr)
    java_score = np.array([r["score"] for r in rs], dtype=np.float64)
    row.update(
        status="ok",
        actual_max_abs_diff=float(np.abs(actual - series.values[k:]).max()),
        java_vs_python_score_max_abs_diff=float(np.abs(java_score - py_score).max()),
        model_versions=sorted({r.get("model_version", "?") for r in rs}),
        auc=variants[DEFAULT_VARIANT], variants=variants)
    if baseline is not None:
        b = baseline["variants"][DEFAULT_VARIANT]
        d = row["auc"] - b
        row.update(baseline_auc=b, delta=d,
                   verdict="exact" if abs(d) <= EXACT_TOL else "near" if abs(d) <= NEAR_TOL else "mismatch")
    return row


def report(rows: list[dict], run_id: str) -> str:
    L = [f"# Phase 1: pipeline vs. Phase 0 (run `{run_id}`)", "",
         f"Pipeline AUC (`{DEFAULT_VARIANT}`) on each 20% hold-out, recomputed from `anomaly.scores`, "
         f"vs. the static baseline in `runs/baseline`. Exact = |Δ| ≤ {EXACT_TOL:g}; near = ≤ {NEAR_TOL:g}.", "",
         "| Series | Pipeline AUC | Phase 0 AUC | Δ | Verdict | Missing | max|actual − data| | max|Java − Python score| |",
         "|---|---|---|---|---|---|---|---|"]
    for r in rows:
        if r.get("status") != "ok":
            L.append(f"| {r['dataset']} | — | — | — | {r.get('status')} | {r.get('missing')} | | |")
            continue
        L.append(f"| {r['dataset']} | {r['auc']:.6f} | {r.get('baseline_auc', float('nan')):.6f} | "
                 f"{r.get('delta', float('nan')):+.2e} | {r.get('verdict', '—')} | {r['missing']} | "
                 f"{r['actual_max_abs_diff']:.2e} | {r['java_vs_python_score_max_abs_diff']:.2e} |")
    ok = [r for r in rows if r.get("status") == "ok" and "delta" in r]
    if ok:
        worst = max(abs(r["delta"]) for r in ok)
        L += ["", f"Worst |Δ| over {len(ok)} series: {worst:.2e}. "
              f"{sum(r['verdict'] == 'exact' for r in ok)} exact, "
              f"{sum(r['verdict'] == 'near' for r in ok)} near, "
              f"{sum(r['verdict'] == 'mismatch' for r in ok)} mismatched."]
    return "\n".join(L) + "\n"


def run_check(series: list[Series], run_id: str, bootstrap: str, baseline_dir: Path,
              out_dir: Path, timeout_s: float = 900, idle_s: float = 120, stride: int = 128) -> list[dict]:
    expected = {s.name: expected_count(len(s), stride) for s in series}
    print(f"waiting for {sum(expected.values()):,} scored points from {len(series)} series")
    got = collect(bootstrap, run_id, expected, timeout_s=timeout_s, idle_s=idle_s)
    rows = []
    for s in series:
        bpath = baseline_dir / f"{s.name}.json"
        base = json.loads(bpath.read_text(encoding="utf-8")) if bpath.exists() else None
        rows.append(score_series(s, got[s.name], base))
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "result.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
    text = report(rows, run_id)
    (out_dir / "compare.md").write_text(text, encoding="utf-8")
    print(text)
    return rows
