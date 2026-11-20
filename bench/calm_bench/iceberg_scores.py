"""Read the `calm.scores` Iceberg table the Flink job writes (path-based Hadoop table, D-22).

The table records absolute paths (`file:/warehouse/calm/scores/...`), so read it where the
warehouse is mounted at that path: the `scorer` container (`docker compose run --rm scorer ...`).
Everything goes through Iceberg metadata, so data files a failed attempt wrote but never
committed are not read, which is the point of the exactly-once check.
"""
from __future__ import annotations

import re
import time
from pathlib import Path

COLUMNS = ("run_id", "series_id", "ts", "actual", "q20", "q30", "q70", "q80", "score", "model_version")


def table_dir(warehouse: str | Path, name: str = "calm/scores") -> Path:
    w = str(warehouse)
    if w.startswith("file:"):
        w = re.sub(r"^file:/*", "/", w)
    return Path(w) / name


def metadata_location(table: Path) -> Path:
    """Current metadata file of a Hadoop table: metadata/version-hint.text names vN.metadata.json.
    Falls back to the highest vN if the hint is missing (it is written after the metadata file)."""
    meta = table / "metadata"
    hint = meta / "version-hint.text"
    if hint.exists():
        v = int(hint.read_text(encoding="utf-8").strip())
        for cand in (meta / f"v{v}.metadata.json", meta / f"v{v}.gz.metadata.json"):
            if cand.exists():
                return cand
    versions = []
    for p in meta.glob("v*.metadata.json"):
        m = re.match(r"v(\d+)\.(gz\.)?metadata\.json$", p.name)
        if m:
            versions.append((int(m.group(1)), p))
    if not versions:
        raise FileNotFoundError(f"no Iceberg metadata under {meta}")
    return max(versions)[1]


def load(table: Path):
    from pyiceberg.table import StaticTable
    return StaticTable.from_metadata(str(metadata_location(table)))


def read_run(table: Path, run_id: str, columns=COLUMNS) -> list[dict]:
    from pyiceberg.expressions import EqualTo
    t = load(table)
    if t.current_snapshot() is None:
        return []
    return t.scan(row_filter=EqualTo("run_id", run_id), selected_fields=tuple(columns)).to_arrow().to_pylist()


def snapshot_summary(table: Path) -> dict:
    """Snapshots in the table and what the current one says (Flink records its job id and the
    last committed checkpoint id here)."""
    t = load(table)
    snap = t.current_snapshot()
    if snap is None:
        return {"snapshots": 0}
    s = snap.summary
    props = dict(s.additional_properties) if hasattr(s, "additional_properties") else {}
    return {"snapshots": len(t.metadata.snapshots), "operation": str(s.operation.value),
            "total_records": props.get("total-records"), "flink_job_id": props.get("flink.job-id"),
            "flink_max_committed_checkpoint_id": props.get("flink.max-committed-checkpoint-id")}


def collect(table: Path, run_id: str, expected: dict[str, int], timeout_s: float = 180,
            poll_s: float = 5, stats: dict | None = None) -> dict[str, dict[int, dict]]:
    """Re-read the run until every series has its expected number of distinct timestamps: the
    last points arrive with the first checkpoint after end of stream (interval 10 s)."""
    from .pipeline_auc import absorb
    t0 = time.monotonic()
    while True:
        got: dict[str, dict[int, dict]] = {s: {} for s in expected}
        st: dict[str, dict] = {}
        if (table / "metadata").exists():
            for r in read_run(table, run_id):
                if r["series_id"] in got:
                    absorb(got, st, r)
        have = sum(len(v) for v in got.values())
        if all(len(got[s]) >= n for s, n in expected.items()) or time.monotonic() - t0 > timeout_s:
            if stats is not None:
                stats.clear()
                stats.update(st)
            return got
        print(f"  calm.scores: {have:,} / {sum(expected.values()):,} rows committed for {run_id}")
        time.sleep(poll_s)


def anomaly_stats(rows: list[dict], split_ts: int) -> dict:
    """How much judge work a run's scores imply: flagged points before/after the split, and how
    they cluster into events (runs of consecutive flagged timestamps)."""
    rows = sorted(rows, key=lambda r: r["ts"])
    flagged = [r["ts"] for r in rows if r.get("score", 0) > 0]
    events, longest, prev, cur = 0, 0, None, 0
    for t in flagged:
        if prev is not None and t == prev + 1:
            cur += 1
        else:
            events += 1
            cur = 1
        longest = max(longest, cur)
        prev = t
    train = sum(1 for t in flagged if t < split_ts)
    return {"scored": len(rows), "flagged": len(flagged), "flagged_train": train,
            "flagged_test": len(flagged) - train, "events": events, "longest_event": longest}
