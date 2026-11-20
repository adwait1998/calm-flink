"""Check a provisioned Grafana dashboard against Prometheus: every panel query must return data
for a time range that covered a pipeline run. Catches renamed metrics and label typos (Flink's
Prometheus reporter rewrites operator names, e.g. "Source: ts.raw" -> "Source:_ts_raw"), which
otherwise show up only as an empty panel."""
from __future__ import annotations

import json
import math
import urllib.parse
import urllib.request
from pathlib import Path


def iter_targets(dashboard: dict):
    """(panel title, refId, expr) for every query, including panels nested in collapsed rows."""
    def walk(panels):
        for p in panels:
            if p.get("type") == "row":
                yield from walk(p.get("panels", []))
                continue
            for t in p.get("targets", []):
                if t.get("expr"):
                    yield p.get("title", "?"), t.get("refId", "?"), t["expr"]
    yield from walk(dashboard.get("panels", []))


def structure_errors(dashboard: dict) -> list[str]:
    """Offline checks: unique panel ids, a grid position and a Prometheus datasource per panel,
    at least one query per non-row panel, and no overlapping grid cells."""
    errs, ids, cells = [], set(), {}
    for p in dashboard.get("panels", []):
        title = p.get("title", "?")
        if p.get("id") in ids:
            errs.append(f"duplicate panel id {p.get('id')} ({title})")
        ids.add(p.get("id"))
        g = p.get("gridPos")
        if not g or not all(k in g for k in ("x", "y", "w", "h")):
            errs.append(f"{title}: missing gridPos")
            continue
        if g["x"] + g["w"] > 24:
            errs.append(f"{title}: wider than the 24-column grid")
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                if (x, y) in cells:
                    errs.append(f"{title}: overlaps {cells[(x, y)]}")
                    break
                cells[(x, y)] = title
            else:
                continue
            break
        if p.get("type") == "row":
            continue
        if (p.get("datasource") or {}).get("uid") != "prometheus":
            errs.append(f"{title}: datasource is not the provisioned Prometheus (uid 'prometheus')")
        if not p.get("targets"):
            errs.append(f"{title}: no queries")
    return errs


def render(expr: str, range_s: int, rate_interval: str = "30s", job: str = ".*") -> str:
    """Substitute the Grafana variables the dashboard uses."""
    return (expr.replace("$__rate_interval", rate_interval).replace("$__range", f"{range_s}s")
                .replace("$__interval", "15s").replace("$job", job))


def query_range(prom: str, expr: str, start: float, end: float, step: float = 5) -> list[dict]:
    q = urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": step})
    with urllib.request.urlopen(f"{prom.rstrip('/')}/api/v1/query_range?{q}", timeout=30) as r:
        body = json.load(r)
    if body.get("status") != "success":
        raise RuntimeError(body.get("error", body))
    return body["data"]["result"]


def check(dashboard_path: Path, prom: str, start: float, end: float) -> list[dict]:
    dash = json.loads(dashboard_path.read_text(encoding="utf-8"))
    rows = [{"panel": "(structure)", "ref": "", "series": 0, "points": 0, "error": e}
            for e in structure_errors(dash)]
    range_s = max(60, int(end - start))
    for title, ref, expr in iter_targets(dash):
        row = {"panel": title, "ref": ref, "series": 0, "points": 0, "error": ""}
        try:
            res = query_range(prom, render(expr, range_s), start, end)
            row["series"] = len(res)
            row["points"] = sum(1 for s in res for _, v in s["values"] if not math.isnan(float(v)))
        except Exception as e:  # noqa: BLE001 - report and keep checking the other panels
            row["error"] = str(e)[:200]
        rows.append(row)
    return rows


def report(rows: list[dict]) -> str:
    L = ["| Panel | Query | Series | Points | Problem |", "|---|---|---|---|---|"]
    for r in rows:
        problem = r["error"] or ("no data" if r["points"] == 0 and r["panel"] != "(structure)" else "")
        L.append(f"| {r['panel']} | {r['ref']} | {r['series']} | {r['points']} | {problem} |")
    bad = [r for r in rows if r["error"] or (r["points"] == 0 and r["panel"] != "(structure)")]
    L.append("")
    L.append(f"{len(rows) - len(bad)} of {len(rows)} queries OK." if bad else f"All {len(rows)} queries return data.")
    return "\n".join(L)
