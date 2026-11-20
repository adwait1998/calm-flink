"""Replay TSB-UAD series into Kafka as an out-of-order stream (Phase 1, D-08).

Several series are replayed together, interleaved by timestamp, so the Flink watermark
advances on one timeline (every series starts at ts = 0, D-17). After the data, an
end-of-stream record with a far-future timestamp goes to *every* partition so all
watermarks reach "infinity" and every pending window fires (D-12).

Labels never enter the stream; the scorer joins them offline.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass

import numpy as np

from .series import Series

EOS_TS = 1 << 60            # far-future event time carried by end-of-stream records


@dataclass(frozen=True)
class ReplayConfig:
    max_lateness: int = 10        # bounded shuffle, in intervals (D-08)
    late_fraction: float = 0.0    # share of points delayed past the window that needs them
    horizon: int = 128            # used to size the delay that makes a point truly late
    seed: int = 42
    late_pause_s: float = 3.0     # pause before the late tail, so watermarks pass their windows


def arrival_times(n: int, cfg: ReplayConfig, seed_offset: int = 0) -> tuple[np.ndarray, np.ndarray]:
    """Arrival time (index + delay) of each point of one series, plus a mask of late points.

    Each point is delayed by U{0..max_lateness} intervals. A `late_fraction` of points
    instead get a delay larger than max_lateness + horizon, which guarantees the window that
    scores them has fired before they arrive.
    """
    rng = np.random.default_rng(cfg.seed + seed_offset)
    delay = rng.integers(0, cfg.max_lateness + 1, size=n).astype(np.int64)
    late = np.zeros(n, dtype=bool)
    if cfg.late_fraction > 0 and n:
        k = int(round(n * cfg.late_fraction))
        idx = rng.choice(n, size=k, replace=False)
        late[idx] = True
        delay[idx] = cfg.max_lateness + cfg.horizon + 1 + rng.integers(0, 64, size=k)
    return np.arange(n, dtype=np.int64) + delay, late


def interleave(series: list[Series], cfg: ReplayConfig) -> list[tuple[int, int, bool]]:
    """(series position, point index, is_late) for all series, merged by arrival time.
    Ties break by series position, then point index, so the order is deterministic."""
    arr, sid, pid, lat = [], [], [], []
    for j, s in enumerate(series):
        a, late = arrival_times(len(s), cfg, j)
        arr.append(a)
        lat.append(late)
        sid.append(np.full(len(s), j, dtype=np.int64))
        pid.append(np.arange(len(s), dtype=np.int64))
    if not arr:
        return []
    arr, sid, pid, lat = (np.concatenate(x) for x in (arr, sid, pid, lat))
    order = np.lexsort((pid, sid, arr))
    return list(zip(sid[order].tolist(), pid[order].tolist(), lat[order].tolist()))


def record(run_id: str, s: Series, idx: int, seq: int) -> dict:
    return {"run_id": run_id, "series_id": s.name, "ts": int(s.ts[idx]),
            "value": float(s.values[idx]), "seq": seq}


def eos_record(run_id: str, partition: int) -> dict:
    return {"run_id": run_id, "series_id": f"__eos__{partition}", "ts": EOS_TS,
            "value": 0.0, "seq": -1, "eos": True}


def replay(series: list[Series], run_id: str, bootstrap: str, topic: str = "ts.raw",
           cfg: ReplayConfig = ReplayConfig(), speed: float = 0.0,
           control_topic: str = "run.control") -> dict:
    """Produce the interleaved stream, then end-of-stream to every partition."""
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20,
                  "batch.num.messages": 10000, "enable.idempotence": True})
    meta = p.list_topics(topic, timeout=10)
    if topic not in meta.topics or meta.topics[topic].error is not None:
        raise RuntimeError(f"topic {topic!r} not found on {bootstrap}")
    partitions = sorted(meta.topics[topic].partitions)
    late_counts = {s.name: int(arrival_times(len(s), cfg, j)[1].sum())
                   for j, s in enumerate(series)}
    p.produce(control_topic, json.dumps({"run_id": run_id, "event": "start",
                                         "series": [s.name for s in series]}).encode())
    t0, n = time.perf_counter(), 0
    events = interleave(series, cfg)
    # Late points go in a tail after the on-time stream and a pause. Watermarks advance only
    # periodically (200 ms), so at full replay speed an in-stream delay of a few hundred
    # intervals is not late at all; the tail makes lateness independent of replay speed (D-08).
    ontime = [(j, i) for j, i, late in events if not late]
    tail = sorted(((j, i) for j, i, late in events if late), key=lambda e: (e[1], e[0]))
    for k, (j, idx) in enumerate(ontime + tail):
        if k == len(ontime) and tail:
            p.flush(60)
            print(f"  pausing {cfg.late_pause_s:.0f}s, then sending {len(tail):,} late points")
            time.sleep(cfg.late_pause_s)
        s = series[j]
        p.produce(topic, key=s.name.encode(), value=json.dumps(record(run_id, s, idx, n)).encode())
        n += 1
        if n % 50000 == 0:
            p.poll(0)
            print(f"  produced {n:,}")
        if speed > 0 and n % 500 == 0:
            # pace in blocks: Windows sleep granularity (~15 ms) breaks per-message sleeps
            ahead = n / speed - (time.perf_counter() - t0)
            if ahead > 0:
                time.sleep(ahead)
        while len(p) > 500_000:
            p.poll(0.1)
    for part in partitions:
        p.produce(topic, value=json.dumps(eos_record(run_id, part)).encode(), partition=part)
    p.produce(control_topic, json.dumps({"run_id": run_id, "event": "end_of_stream"}).encode())
    p.flush(60)
    secs = time.perf_counter() - t0
    print(f"produced {n:,} records + {len(partitions)} end-of-stream markers in {secs:.1f}s")
    return {"records": n, "partitions": len(partitions), "seconds": secs, "late": late_counts}
