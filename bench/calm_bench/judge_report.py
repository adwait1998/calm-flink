"""Phase 2 acceptance: read a run's verdicts from calm.verdicts (Iceberg), check that every
flagged point of the replayed portion got exactly one verdict, and summarise the judge's work:
KEEP/REMOVE mix, cache hits, spend, failures, context sizes. Runs in the scorer container."""
from __future__ import annotations

import json
import time
import urllib.request
from collections import Counter
from pathlib import Path

from . import iceberg_scores as ice

VERDICT_COLUMNS = ("run_id", "series_id", "ts", "actual", "predicted", "lo", "hi", "score", "decision",
                   "confidence", "reasoning", "cache_hit", "parse_failed", "budget_exhausted", "judge_failed",
                   "refused", "before_count", "after_count", "judge_model", "prompt_version", "input_tokens",
                   "output_tokens", "usd", "latency_ms")


def read_verdicts(warehouse: str, run_id: str) -> list[dict]:
    table = ice.table_dir(warehouse, "calm/verdicts")
    if not (table / "metadata").exists():
        return []
    return ice.read_run(table, run_id, columns=VERDICT_COLUMNS)


def flagged_points(warehouse: str, run_id: str) -> dict[str, set[int]]:
    rows = ice.read_run(ice.table_dir(warehouse), run_id, columns=("series_id", "ts", "score"))
    out: dict[str, set[int]] = {}
    for r in rows:
        if r["score"] > 0:
            out.setdefault(r["series_id"], set()).add(int(r["ts"]))
    return out


def wait_for_verdicts(warehouse: str, run_id: str, timeout_s: float = 3600, poll_s: float = 15,
                      idle_s: float = 600) -> tuple[list[dict], dict[str, set[int]]]:
    """Poll until every flagged point has a verdict, nothing new arrives for idle_s, or timeout."""
    t0 = last_change = time.monotonic()
    seen = -1
    while True:
        flagged = flagged_points(warehouse, run_id)
        verdicts = read_verdicts(warehouse, run_id)
        want = sum(len(v) for v in flagged.values())
        have = len({(v["series_id"], v["ts"]) for v in verdicts})
        now = time.monotonic()
        if have != seen:
            seen, last_change = have, now
        # Rows become visible only when a checkpoint commits, so before the first commit there is
        # nothing to wait on but the overall timeout.
        if (want and have >= want) or now - t0 > timeout_s or (want and now - last_change > idle_s):
            return verdicts, flagged
        print(f"  calm.verdicts: {have:,} / {want:,} flagged points judged for {run_id} "
              f"({int(now - t0)} s)", flush=True)
        time.sleep(poll_s)


def judge_accounting(judge_url: str, run_id: str) -> dict | None:
    try:
        with urllib.request.urlopen(f"{judge_url.rstrip('/')}/runs/{run_id}", timeout=10) as r:
            return json.load(r)
    except Exception as e:  # noqa: BLE001 - the report works without it
        return {"error": str(e)}


def summarise(verdicts: list[dict], flagged: dict[str, set[int]]) -> dict:
    keys = Counter((v["series_id"], int(v["ts"])) for v in verdicts)
    judged = {k for k in keys}
    want = {(s, t) for s, ts in flagged.items() for t in ts}
    n = len(verdicts)
    dec = Counter(v["decision"] for v in verdicts)
    return {
        "verdicts": n, "flagged": len(want), "missing": len(want - judged), "unexpected": len(judged - want),
        "duplicates": sum(c - 1 for c in keys.values() if c > 1),
        "keep": dec.get("KEEP", 0), "remove": dec.get("REMOVE", 0),
        "with_reasoning": sum(bool((v.get("reasoning") or "").strip()) for v in verdicts),
        "cache_hits": sum(bool(v["cache_hit"]) for v in verdicts),
        "parse_failed": sum(bool(v["parse_failed"]) for v in verdicts),
        "budget_exhausted": sum(bool(v["budget_exhausted"]) for v in verdicts),
        "judge_failed": sum(bool(v["judge_failed"]) for v in verdicts),
        "refused": sum(bool(v["refused"]) for v in verdicts),
        "full_context": sum(v["after_count"] >= 25 for v in verdicts),
        "partial_context": sum(v["after_count"] < 25 for v in verdicts),
        "usd": sum(v["usd"] for v in verdicts),
        "input_tokens": sum(v["input_tokens"] for v in verdicts),
        "output_tokens": sum(v["output_tokens"] for v in verdicts),
        "mean_confidence_keep": _mean([v["confidence"] for v in verdicts if v["decision"] == "KEEP"]),
        "mean_confidence_remove": _mean([v["confidence"] for v in verdicts if v["decision"] == "REMOVE"]),
        "median_latency_ms": _median([v["latency_ms"] for v in verdicts if not v["cache_hit"]]),
        "models": sorted({v["judge_model"] or "?" for v in verdicts}),
        "prompt_versions": sorted({v["prompt_version"] or "?" for v in verdicts}),
    }


def _mean(xs):
    return sum(xs) / len(xs) if xs else float("nan")


def _median(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2] if xs else 0


def report(run_id: str, s: dict, acct: dict | None) -> str:
    rate = s["cache_hits"] / s["verdicts"] if s["verdicts"] else float("nan")
    L = [f"# Phase 2: judge verdicts for run `{run_id}`", "",
         f"Judge: {', '.join(s['models'])}, prompt {', '.join(s['prompt_versions'])}. "
         f"Source: `calm.verdicts` (Iceberg) and `calm.scores` for the flagged points.", "",
         "| | |", "|---|---|",
         f"| Flagged points in the replayed portion | {s['flagged']:,} |",
         f"| Verdicts | {s['verdicts']:,} (missing {s['missing']}, duplicates {s['duplicates']}, unexpected {s['unexpected']}) |",
         f"| KEEP / REMOVE | {s['keep']:,} / {s['remove']:,} |",
         f"| Verdicts with reasoning text | {s['with_reasoning']:,} of {s['verdicts']:,} |",
         f"| Mean confidence, KEEP / REMOVE | {s['mean_confidence_keep']:.2f} / {s['mean_confidence_remove']:.2f} |",
         f"| Full context (25 after) / partial | {s['full_context']:,} / {s['partial_context']:,} |",
         f"| Cache hits | {s['cache_hits']:,} ({rate:.1%}) |",
         f"| Parse failures / refusals / judge failures / budget exhausted | "
         f"{s['parse_failed']} / {s['refused']} / {s['judge_failed']} / {s['budget_exhausted']} |",
         f"| Tokens in / out | {s['input_tokens']:,} / {s['output_tokens']:,} |",
         f"| Spend (sum over verdicts) | ${s['usd']:.4f} |",
         f"| Median judge latency, uncached | {s['median_latency_ms']:,} ms |"]
    if acct and "error" not in acct:
        L += [f"| Judge service accounting | {acct['llm_calls']:,} LLM calls, ${acct['usd']:.4f} of "
              f"${acct['cap_usd']:.2f} cap, {acct['cache_hits']:,} cache hits of {acct['requests']:,} requests |"]
    elif acct:
        L += [f"| Judge service accounting | unavailable: {acct['error']} |"]
    return "\n".join(L) + "\n"


def run_report(run_id: str, warehouse: str, judge_url: str, out_dir: Path, timeout_s: float = 3600) -> dict:
    verdicts, flagged = wait_for_verdicts(warehouse, run_id, timeout_s=timeout_s)
    s = summarise(verdicts, flagged)
    acct = judge_accounting(judge_url, run_id)
    text = report(run_id, s, acct)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "judge-report.md").write_text(text, encoding="utf-8")
    (out_dir / "judge-summary.json").write_text(json.dumps({"summary": s, "judge": acct}, indent=1), encoding="utf-8")
    print(text)
    return s
