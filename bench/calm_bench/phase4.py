"""Phase 4 (plan section 8): the benchmark, one series per run, smallest first.

scripts/phase4.ps1 asks `phase4-next` which series to run and with which timeouts, runs the
Phase 3 pipeline on it (scripts/phase1.ps1 -Finetune at full replay speed), then calls
`phase4-result`. That writes runs/phase4/<run_id>/result.json and deletes the run's model files
except the final one. A series with an ok result is done, so a stopped benchmark resumes where it
left off. Every run's judge spend counts towards the cap, failed runs included."""
from __future__ import annotations

import json
import urllib.request
from datetime import datetime
from pathlib import Path

from . import paper
from .budget import CYCLE_S, JUDGE_PER_MIN, USD_PER_CALL

CAP_USD = 25.0
ATTEMPTS = 2            # a series that failed twice is left for a look by hand
OVERHEAD_S = 300        # per run: stack checks, model server and worker start, final AUC


def load_budget(root: Path) -> dict[str, dict]:
    rows = json.loads((root / "budget.json").read_text(encoding="utf-8"))
    return {r["dataset"]: r for r in rows}


def _read(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def load_results(root: Path) -> list[dict]:
    return [r for r in (_read(f) for f in sorted(root.glob("*/result.json"))) if r]


def set_aside_spend(root: Path) -> float:
    """Judge spend of runs whose result was set aside by hand (result.invalid.json,
    result.truncated.json): their calls were paid, so they count towards the cap."""
    return sum(float((_read(f) or {}).get("judge_usd") or 0.0) for f in root.glob("*/result.*.json"))


def completed(results: list[dict]) -> dict[str, dict]:
    """series -> its newest ok result."""
    best: dict[str, dict] = {}
    for r in results:
        if r.get("status") == "ok" and r.get("finished", "") >= best.get(r["series"], {}).get("finished", ""):
            best[r["series"]] = r
    return best


def spent_usd(results: list[dict]) -> float:
    return sum(float(r.get("judge_usd") or 0.0) for r in results)


def est_usd(b: dict) -> float:
    return b["flagged"] * USD_PER_CALL


def ordered(series: list[str], budget: dict[str, dict]) -> list[str]:
    """Smallest first: a problem shows up on a cheap series, and a budget stop drops big ones."""
    return sorted(series, key=lambda s: (budget[s]["batches_max"], budget[s]["flagged"], s))


def timeouts(b: dict) -> dict[str, int]:
    """wait: every batch trained once the judge is done, at 1.5x the measured cycle each, plus
    30 min. judge-report: every verdict at a quarter of the measured judge rate, at least 1 h."""
    return {"wait_timeout": int(b["batches_max"] * CYCLE_S * 1.5 + 1800),
            "judge_timeout": int(max(3600, b["flagged"] * 0.4 + 900))}


def est_run_s(b: dict) -> float:
    """Rough wall time of one run: the stream (judge bound) overlaps the fine-tunes."""
    return OVERHEAD_S + max(b["flagged"] / JUDGE_PER_MIN * 60, b["batches_max"] * CYCLE_S)


def next_series(series: list[str], budget: dict[str, dict], results: list[dict],
                cap_usd: float = CAP_USD, attempts: int = ATTEMPTS, since: str = "",
                extra_spent: float = 0.0) -> dict:
    """since: start of this launch of the runner (ISO time); only failures after it count towards
    `attempts`, so a series that failed for a reason fixed in between gets tried again."""
    done = completed(results)
    spent = spent_usd(results) + extra_spent
    fails: dict[str, int] = {}
    for r in results:
        if r.get("status") != "ok" and r.get("finished", "") >= since:
            fails[r["series"]] = fails.get(r["series"], 0) + 1
    todo = [s for s in ordered(series, budget) if s not in done]
    info = {"done": len(done), "total": len(series), "spent_usd": round(spent, 4), "cap_usd": cap_usd}
    over, gave_up = [], []
    for s in todo:
        if fails.get(s, 0) >= attempts:
            gave_up.append(s)
            continue
        e = est_usd(budget[s])
        if spent + e > cap_usd:
            over.append(s)
            continue
        return {"series": s, "est_usd": round(e, 4), "attempt": fails.get(s, 0) + 1,
                "expect_scored": int(budget[s].get("scored") or 0), **timeouts(budget[s]), **info}
    parts = []
    if over:
        parts.append(f"{len(over)} series would go over the ${cap_usd:.2f} cap: {', '.join(over)}")
    if gave_up:
        parts.append(f"{len(gave_up)} series failed {attempts} times: {', '.join(gave_up)}")
    return {"series": None, "reason": "; ".join(parts) or "all done", **info}


def judge_account(judge_url: str, run_id: str) -> dict | None:
    try:
        with urllib.request.urlopen(f"{judge_url.rstrip('/')}/runs/{run_id}", timeout=10) as r:
            return json.loads(r.read())
    except (OSError, ValueError):
        return None


def collect(run_id: str, series: str, rc: int, started: str, finished: str, out_dir: Path,
            judge_url: str = "http://localhost:8001", expect_scored: int = 0) -> dict:
    """One run's numbers, from the files the Phase 3 steps wrote into out_dir."""
    fa = _read(out_dir / "final-auc.json") or []
    js = _read(out_dir / "judge-summary.json") or {}
    fm = _read(out_dir / "final_models.json") or {}
    vt = _read(out_dir / "version-timeline.json") or {}
    row = next((r for r in fa if r.get("dataset") == series), None)
    r = row or {}
    acct = js.get("judge") or judge_account(judge_url, run_id) or {}
    summ = js.get("summary") or {}
    vs = sorted((v for v in fm.get("versions", []) if v.get("series_id") == series), key=lambda v: v["seq"])
    mets = [v.get("metrics") or {} for v in vs]
    segs = vt.get(series, []) if isinstance(vt, dict) else []
    pts = sum(s["points"] for s in segs)
    if not segs and summ.get("scored") is not None:
        pts = summ["scored"]        # failed before the version timeline: the judge report's count
    base_pts = sum(s["points"] for s in segs if s["model_version"] == "base")
    final = (fm.get("final") or {}).get(series) or {}
    seen = set(fm.get("batches") or {})
    reasons = []
    if rc != 0:
        reasons.append(f"run script exit code {rc}")
    if row is None:
        reasons.append("no final AUC")
    if not fm.get("complete"):
        reasons.append("fine-tuning incomplete")
    if not all(v.get("batch_id") in seen for v in vs):
        reasons.append("trained batches missing from the topic")
    nfailed = len(fm.get("failed") or [])
    if nfailed or len(vs) < len(seen):
        reasons.append(f"{nfailed or len(seen) - len(vs)} batches not trained")
    if expect_scored and pts < expect_scored:
        reasons.append(f"stream incomplete: {pts} of {expect_scored} points scored")
    ok = not reasons
    wall = (datetime.fromisoformat(finished) - datetime.fromisoformat(started)).total_seconds()
    return {
        "run_id": run_id, "series": series, "paper_name": paper.paper_name(series),
        "status": "ok" if ok else "failed", "reasons": reasons, "rc": rc, "started": started, "finished": finished,
        "wall_s": int(wall),
        "orig_auc": r.get("orig_auc"), "tuned_auc": r.get("tuned_auc"), "delta": r.get("delta"),
        "final_version": r.get("model_version"), "paper_orig": r.get("paper_orig"),
        "paper_tuned": r.get("paper_tuned"), "paper_delta": r.get("paper_delta"),
        "batches": len(fm.get("batches") or {}), "versions": len(vs), "failed_batches": len(fm.get("failed") or []),
        "finetune_s": round(sum(m.get("duration_s") or 0 for m in mets), 1),
        "finetune_wall_s": round(sum(m.get("wall_s") or 0 for m in mets), 1),
        "val_loss_worse": sum(1 for m in mets if (m.get("val_loss_after") or 0) > (m.get("val_loss_before") or 0)),
        "peak_memory_gb": max((m.get("peak_memory_gb") or 0 for m in mets), default=None),
        "flagged": summ.get("flagged"), "verdicts": summ.get("verdicts"), "keep": summ.get("keep"),
        "remove": summ.get("remove"), "judge_failed": summ.get("judge_failed"),
        "missing_verdicts": summ.get("missing"), "cache_hits": acct.get("cache_hits"),
        "llm_calls": acct.get("llm_calls"), "judge_usd": acct.get("usd"),
        "stream_points": pts, "base_scored_points": base_pts,
        "base_scored_frac": round(base_pts / pts, 4) if pts else None,
        "final_model": final.get("uri"),
    }


def prune_models(models_dir: Path, run_id: str, keep: set[str]) -> tuple[int, int]:
    """Delete the run's model files except `keep` (paths); returns (files, bytes) deleted. Best
    effort: a file another process still holds open stays and shows up in the status."""
    root = models_dir / run_id
    if not root.is_dir():
        return 0, 0
    keep_n = {str(Path(k).resolve()).lower() for k in keep if k}
    n = size = 0
    for f in root.rglob("*"):
        if f.is_file() and str(f.resolve()).lower() not in keep_n:
            try:
                b = f.stat().st_size
                f.unlink()
                n, size = n + 1, size + b
            except OSError:
                pass
    for d in sorted((p for p in root.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True) + [root]:
        try:
            d.rmdir()          # only empty folders go
        except OSError:
            pass
    return n, size


def clean_orphans(models_dir: Path, root: Path) -> tuple[int, int]:
    """At the start of the benchmark, while no run is going: a Phase 4 run without a result was
    stopped or paused, so none of its model files is needed; a run with an ok result keeps only
    its final model (a file that was locked when it finished goes now)."""
    n = size = 0
    if not models_dir.is_dir():
        return 0, 0
    for d in sorted(models_dir.glob("p4-*")):
        if d.is_dir():
            r = _read(root / d.name / "result.json") or {}
            keep = {r["final_model"]} if r.get("status") == "ok" and r.get("final_model") else set()
            a, b = prune_models(models_dir, d.name, keep)
            n, size = n + a, size + b
    return n, size


def write_result(res: dict, out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    p = out_dir / "result.json"
    p.write_text(json.dumps(res, indent=1), encoding="utf-8")
    return p


def _f(x, fmt=".4f"):
    return "" if x is None else format(x, fmt)


def progress(series: list[str], budget: dict[str, dict], results: list[dict], cap_usd: float = CAP_USD,
             models_dir: Path | None = None, extra_spent: float = 0.0) -> str:
    done = completed(results)
    fails: dict[str, int] = {}
    for r in results:
        if r.get("status") != "ok":
            fails[r["series"]] = fails.get(r["series"], 0) + 1
    L = ["# Phase 4 progress", "",
         "One Phase 3 run per series at full replay speed, smallest first. Δ = tuned − orig. hold-out AUC.", "",
         "| # | Series | Paper | Status | Orig. | Tuned | Δ | Batches | Base-scored | Judge $ | Fine-tune min | Run min |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    left_s = 0.0
    for i, s in enumerate(ordered(series, budget), 1):
        r = done.get(s)
        if r:
            st = "done"
        else:
            st = f"failed ×{fails[s]}" if fails.get(s) else "pending"
            left_s += est_run_s(budget[s])
        r = r or {}
        L.append(f"| {i} | {s} | {paper.paper_name(s) or ''} | {st} | {_f(r.get('orig_auc'))} | "
                 f"{_f(r.get('tuned_auc'))} | {_f(r.get('delta'), '+.4f')} | {r.get('batches', '')} | "
                 f"{_f(r.get('base_scored_frac'), '.0%')} | {_f(r.get('judge_usd'), '.2f')} | "
                 f"{_f((r.get('finetune_wall_s') or 0) / 60 if r else None, '.0f')} | "
                 f"{_f((r.get('wall_s') or 0) / 60 if r else None, '.0f')} |")
    ok = list(done.values())
    deltas = [r["delta"] for r in ok if r.get("delta") is not None]
    L += ["", f"- Done: {len(ok)} of {len(series)}; judge spend ${spent_usd(results) + extra_spent:.2f} of the "
              f"${cap_usd:.2f} cap (all Phase 4 runs, failed and set-aside ones included)."]
    if deltas:
        L.append(f"- Improved: {sum(d > 0 for d in deltas)} of {len(deltas)}; mean Δ {sum(deltas) / len(deltas):+.4f}.")
    L.append(f"- Fine-tuning so far: {sum(r.get('versions') or 0 for r in ok)} cycles, "
             f"{sum(r.get('finetune_wall_s') or 0 for r in ok) / 3600:.1f} h on the CPU.")
    if left_s:
        L.append(f"- Left: about {left_s / 3600:.1f} h (estimate from the budget, before any retries).")
    if models_dir is not None and models_dir.is_dir():
        gb = sum(f.stat().st_size for f in models_dir.rglob("*.pth") if f.is_file()) / 1e9
        L.append(f"- Model files on disk (all phases): {gb:.1f} GB.")
    return "\n".join(L) + "\n"
