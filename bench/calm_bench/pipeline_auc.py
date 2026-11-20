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


DUP_FIELDS = ("actual", "score") + QKEYS


def absorb(got: dict[str, dict[int, dict]], stats: dict[str, dict], r: dict) -> bool:
    """Add one score record; return True if its (series, ts) is new.

    At-least-once sinks re-emit whatever was produced between the last checkpoint and a
    failure, so a restored job sends some (series, ts) twice. Those collapse onto one entry
    (last write wins); `stats` counts them and records the largest disagreement between
    a duplicate and the earlier copy, which must be 0 for a deterministic job."""
    sid, ts = r["series_id"], int(r["ts"])
    st = stats.setdefault(sid, {"records": 0, "duplicates": 0, "dup_max_abs_diff": 0.0})
    st["records"] += 1
    prev = got[sid].get(ts)
    got[sid][ts] = r
    if prev is None:
        return True
    st["duplicates"] += 1
    for f in DUP_FIELDS:
        a, b = prev.get(f), r.get(f)
        if a is None or b is None:
            continue
        a, b = float(a), float(b)
        if math.isnan(a) and math.isnan(b):
            continue
        st["dup_max_abs_diff"] = max(st["dup_max_abs_diff"], abs(a - b))
    return False


def collect(bootstrap: str, run_id: str, expected: dict[str, int], topic: str = "anomaly.scores",
            timeout_s: float = 900, idle_s: float = 120, drain_s: float = 5,
            stats: dict[str, dict] | None = None) -> dict[str, dict[int, dict]]:
    """Consume until every series has its expected number of distinct timestamps (then keep
    reading for `drain_s` to catch stragglers on other partitions), or until nothing new
    arrives for `idle_s`, or `timeout_s` passes. Duplicates collapse onto (series, ts); see
    `absorb`. The duplicate count is a lower bound if any arrive after the drain."""
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"calm-scorer-{run_id}-{time.time_ns()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    got: dict[str, dict[int, dict]] = {s: {} for s in expected}
    stats = {} if stats is None else stats
    t0 = last_new = time.monotonic()
    done_at = None
    try:
        while True:
            msg = c.poll(1.0)
            now = time.monotonic()
            if msg is not None and not msg.error():
                r = json.loads(msg.value())
                if r.get("run_id") == run_id and r.get("series_id") in got:
                    if absorb(got, stats, r):
                        last_new = now
            if done_at is None and all(len(got[s]) >= n for s, n in expected.items()):
                done_at = now
            if (done_at is not None and now - done_at >= drain_s) or now - t0 > timeout_s \
                    or now - last_new > idle_s:
                break
            if int(now - t0) % 30 == 0 and msg is None:
                have = sum(len(v) for v in got.values())
                print(f"  {have:,} / {sum(expected.values()):,} scored points received")
    finally:
        c.close()
    return got


def collect_late(bootstrap: str, run_id: str, topic: str = "ts.late",
                 idle_s: float = 10) -> dict[str, set[int]]:
    """Points Flink routed to the late side output for this run."""
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"calm-late-{run_id}-{time.time_ns()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    late: dict[str, set[int]] = {}
    last = time.monotonic()
    try:
        while time.monotonic() - last < idle_s:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            last = time.monotonic()
            r = json.loads(msg.value())
            if r.get("run_id") == run_id:
                late.setdefault(r["series_id"], set()).add(int(r["ts"]))
    finally:
        c.close()
    return late


def _ontime_delta(series: Series, k: int, rs: list[dict], late_ts: set[int],
                  baseline_npz: Path | None) -> dict:
    """AUC on hold-out points that were not late, pipeline vs. Phase 0 on the same points."""
    test_ts = series.ts[k:]
    mask = np.array([int(t) not in late_ts for t in test_ts])
    out = {"late_in_test": int((~mask).sum())}
    if baseline_npz is None or not baseline_npz.exists() or mask.all():
        return out
    z = np.load(baseline_npz)
    labels = series.labels[k:][mask]
    pipe_q = {key: np.array([r[key] for r in rs], dtype=np.float64)[mask] for key in QKEYS}
    pipe_actual = np.array([r["actual"] for r in rs], dtype=np.float64)[mask]
    base_q = {key: z[key][mask] for key in QKEYS}
    p = score_variants(pipe_actual, pipe_q, labels)[DEFAULT_VARIANT]
    b = score_variants(z["actual"][mask], base_q, labels)[DEFAULT_VARIANT]
    out.update(ontime_auc=p, ontime_baseline_auc=b, ontime_delta=p - b)
    return out


def score_series(series: Series, recs: dict[int, dict], baseline: dict | None,
                 frac: float = 0.8, late_ts: set[int] | None = None,
                 baseline_npz: Path | None = None) -> dict:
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
    if late_ts is not None:
        row.update(late_total=len(late_ts), **_ontime_delta(series, k, rs, late_ts, baseline_npz))
    if baseline is not None:
        b = baseline["variants"][DEFAULT_VARIANT]
        d = row["auc"] - b
        row.update(baseline_auc=b, delta=d,
                   verdict="exact" if abs(d) <= EXACT_TOL else "near" if abs(d) <= NEAR_TOL else "mismatch")
    return row


SOURCES = {"kafka": ("`anomaly.scores` (Kafka)", "at-least-once"),
           "iceberg": ("`calm.scores` (Iceberg)", "exactly-once")}


def report(rows: list[dict], run_id: str, source: str = "kafka") -> str:
    where, guarantee = SOURCES[source]
    L = [f"# Phase 1: pipeline vs. Phase 0 (run `{run_id}`, {where})", "",
         f"Pipeline AUC (`{DEFAULT_VARIANT}`) on each 20% hold-out, recomputed from {where}, "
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
    if any("records" in r for r in rows):
        L += ["", f"### Delivery ({where}, {guarantee})", "",
              "Records read for the run, how many repeated an earlier (series, ts), and the largest "
              "difference between a repeat and the first copy (0 = the restored job recomputed the same values).", "",
              "| Series | Records read | Duplicates | max|duplicate − first| |", "|---|---|---|---|"]
        for r in rows:
            if "records" in r:
                L.append(f"| {r['dataset']} | {r['records']:,} | {r['duplicates']:,} | {r['dup_max_abs_diff']:.2e} |")
    late_rows = [r for r in rows if r.get("late_total")]
    if late_rows:
        L += ["", "### Late data", "",
              "Late = arrived after the window that scores it had fired (routed to `ts.late`, "
              "gap-filled in that window, kept as context for later windows). On-time AUC compares "
              "pipeline and Phase 0 on the hold-out points that were not late.", "",
              "| Series | Late (all) | Late (hold-out) | On-time AUC | Phase 0 (same points) | Δ on-time |",
              "|---|---|---|---|---|---|"]
        for r in late_rows:
            L.append(f"| {r['dataset']} | {r['late_total']} | {r.get('late_in_test', 0)} | "
                     f"{r.get('ontime_auc', float('nan')):.6f} | {r.get('ontime_baseline_auc', float('nan')):.6f} | "
                     f"{r.get('ontime_delta', float('nan')):+.2e} |")
    ok = [r for r in rows if r.get("status") == "ok" and "delta" in r]
    if ok:
        worst = max(abs(r["delta"]) for r in ok)
        L += ["", f"Worst |Δ| over {len(ok)} series: {worst:.2e}. "
              f"{sum(r['verdict'] == 'exact' for r in ok)} exact, "
              f"{sum(r['verdict'] == 'near' for r in ok)} near, "
              f"{sum(r['verdict'] == 'mismatch' for r in ok)} mismatched."]
    return "\n".join(L) + "\n"


def run_check(series: list[Series], run_id: str, bootstrap: str, baseline_dir: Path,
              out_dir: Path, timeout_s: float = 900, idle_s: float = 120, stride: int = 128,
              check_late: bool = False, source: str = "kafka", warehouse: str = "/warehouse") -> list[dict]:
    expected = {s.name: expected_count(len(s), stride) for s in series}
    print(f"waiting for {sum(expected.values()):,} scored points from {len(series)} series ({source})")
    stats: dict[str, dict] = {}
    if source == "iceberg":
        from . import iceberg_scores
        table = iceberg_scores.table_dir(warehouse)
        got = iceberg_scores.collect(table, run_id, expected, timeout_s=min(timeout_s, 300), stats=stats)
        print("calm.scores current snapshot:", iceberg_scores.snapshot_summary(table))
    else:
        got = collect(bootstrap, run_id, expected, timeout_s=timeout_s, idle_s=idle_s, stats=stats)
    late = collect_late(bootstrap, run_id) if check_late else {}
    rows = []
    for s in series:
        bpath = baseline_dir / f"{s.name}.json"
        base = json.loads(bpath.read_text(encoding="utf-8")) if bpath.exists() else None
        row = score_series(s, got[s.name], base,
                           late_ts=late.get(s.name, set()) if check_late else None,
                           baseline_npz=baseline_dir / f"{s.name}.npz")
        row.update(stats.get(s.name, {"records": 0, "duplicates": 0, "dup_max_abs_diff": 0.0}))
        rows.append(row)
    out_dir.mkdir(parents=True, exist_ok=True)
    suffix = "" if source == "kafka" else f"-{source}"
    (out_dir / f"result{suffix}.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
    text = report(rows, run_id, source)
    (out_dir / f"compare{suffix}.md").write_text(text, encoding="utf-8")
    print(text)
    return rows
