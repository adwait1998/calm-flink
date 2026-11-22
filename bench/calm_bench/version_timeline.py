"""Phase 3: which model version scored which points (from calm.scores), to show the swaps."""
from __future__ import annotations

import json
from itertools import groupby
from pathlib import Path


def segments(rows: list[dict]) -> dict[str, list[dict]]:
    """series -> runs of consecutive points (in ts order) scored by the same version."""
    out: dict[str, list[dict]] = {}
    by_series: dict[str, list[dict]] = {}
    for r in rows:
        by_series.setdefault(r["series_id"], []).append(r)
    for s, rs in by_series.items():
        rs.sort(key=lambda r: r["ts"])
        segs = []
        for v, grp in groupby(rs, key=lambda r: r.get("model_version") or "?"):
            g = list(grp)
            segs.append({"model_version": v, "first_ts": g[0]["ts"], "last_ts": g[-1]["ts"], "points": len(g),
                         "flagged": sum(bool(x.get("is_anomaly")) for x in g)})
        out[s] = segs
    return out


def report(run_id: str, segs: dict[str, list[dict]]) -> str:
    L = [f"# Model versions over the stream, run `{run_id}`", "",
         "From `calm.scores`: each row is a stretch of consecutive points scored by one model version.", ""]
    for s, ss in segs.items():
        versions = [x["model_version"] for x in ss]
        L += [f"## {s}: {len(set(versions))} versions, {len(ss) - 1} changes", "",
              "| Version | From ts | To ts | Points | Flagged |", "|---|---|---|---|---|"]
        L += [f"| {x['model_version']} | {x['first_ts']} | {x['last_ts']} | {x['points']:,} | {x['flagged']} |"
              for x in ss]
        L.append("")
    return "\n".join(L)


def run(run_id: str, warehouse: str, out_dir: Path) -> dict:
    from . import iceberg_scores as ice

    rows = ice.read_run(ice.table_dir(warehouse), run_id, columns=("series_id", "ts", "model_version", "is_anomaly"))
    segs = segments(rows)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "version-timeline.json").write_text(json.dumps(segs, indent=1), encoding="utf-8")
    text = report(run_id, segs)
    (out_dir / "version-timeline.md").write_text(text, encoding="utf-8")
    print(text)
    return segs
