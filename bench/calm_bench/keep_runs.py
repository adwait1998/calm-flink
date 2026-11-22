"""Phase 3 evidence for the batching reading (D-26): how long do runs of consecutive KEEP verdicts
get? The paper's literal rule needs N consecutive KEEP points."""
from __future__ import annotations

from collections import Counter


def _runs(ts: list[int]) -> list[int]:
    out, n, prev = [], 0, None
    for t in sorted(ts):
        n = n + 1 if prev is not None and t == prev + 1 else 1
        if prev is not None and t != prev + 1:
            out.append(m)
        m, prev = n, t
    if prev is not None:
        out.append(m)
    return out


def runs(verdicts: list[dict]) -> dict[str, dict]:
    by: dict[str, dict[str, list[int]]] = {}
    for v in verdicts:
        d = by.setdefault(v["series_id"], {"flagged": [], "keep": []})
        d["flagged"].append(int(v["ts"]))
        if v["decision"] == "KEEP":
            d["keep"].append(int(v["ts"]))
    out = {}
    for s, d in by.items():
        k, f = _runs(d["keep"]), _runs(d["flagged"])
        out[s] = {"keep_points": len(d["keep"]), "keep_runs": len(k), "longest_keep_run": max(k, default=0),
                  "flagged_points": len(d["flagged"]), "longest_flagged_run": max(f, default=0),
                  "keep_run_lengths": dict(sorted(Counter(k).items()))}
    return out


def report(run_id: str, r: dict[str, dict]) -> str:
    L = [f"Runs of consecutive KEEP verdicts, run {run_id}:",
         "| Series | KEEP points | KEEP runs | Longest KEEP run | Flagged | Longest flagged run |",
         "|---|---|---|---|---|---|"]
    for s, x in r.items():
        L.append(f"| {s} | {x['keep_points']:,} | {x['keep_runs']:,} | {x['longest_keep_run']} | "
                 f"{x['flagged_points']:,} | {x['longest_flagged_run']} |")
    return "\n".join(L)
