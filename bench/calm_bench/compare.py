"""Phase 0 gate: our static-baseline AUC beside the paper's published "Orig." values."""
from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np

from . import paper
from .scoring import DEFAULT_VARIANT, VARIANTS


def _load_rows(run_dir: Path) -> list[dict]:
    rows = []
    for p in sorted(run_dir.glob("*.json")):
        if p.name == "manifest.json":
            continue
        rows.append(json.loads(p.read_text(encoding="utf-8")))
    return rows


def variant_stats(rows: list[dict]) -> dict[str, dict]:
    """Per scoring variant: n, MAE, bias, Pearson r, share within ±0.05 of the paper."""
    out = {}
    for v in VARIANTS:
        pairs = [(r["variants"][v], r["paper_orig"]) for r in rows
                 if r.get("status") == "ok" and r.get("paper_orig") is not None
                 and math.isfinite(r["variants"].get(v, float("nan")))]
        if not pairs:
            out[v] = {"n": 0}
            continue
        ours, ref = (np.array(x, dtype=float) for x in zip(*pairs))
        d = ours - ref
        r = (float(np.corrcoef(ours, ref)[0, 1])
             if len(pairs) >= 3 and ours.std() > 0 and ref.std() > 0 else float("nan"))
        out[v] = {"n": len(pairs), "mae": float(np.abs(d).mean()), "bias": float(d.mean()),
                  "pearson_r": r, "within_0.05": float((np.abs(d) <= 0.05).mean())}
    return out


def _fmt(x, nd=3) -> str:
    if x is None or (isinstance(x, float) and not math.isfinite(x)):
        return "—"
    return f"{x:.{nd}f}"


def compare(run_dir: Path, write: bool = True) -> str:
    rows = _load_rows(run_dir)
    stats = variant_stats(rows)
    ranked = sorted((v for v in VARIANTS if stats[v].get("n")), key=lambda v: stats[v]["mae"])
    best = ranked[0] if ranked else None
    L = [f"# Phase 0: static TimesFM vs. paper \"Orig.\" AUC", "",
         f"Run: `{run_dir.as_posix()}`. Default variant: `{DEFAULT_VARIANT}` (D-03, D-13).", ""]

    L += ["## Scoring variants vs. the paper", "",
          "| Variant | n | MAE | Bias (ours − paper) | Pearson r | Within ±0.05 |",
          "|---|---|---|---|---|---|"]
    for v in ranked:
        s = stats[v]
        mark = " (default)" if v == DEFAULT_VARIANT else ""
        L.append(f"| `{v}`{mark} | {s['n']} | {_fmt(s['mae'])} | {_fmt(s['bias'], 3)} | "
                 f"{_fmt(s['pearson_r'], 2)} | {s['within_0.05']:.0%} |")
    L.append("")

    by_name = {r["dataset"]: r for r in rows}
    L += ["## Per series", "",
          f"| Series | Paper Orig. | Ours `{DEFAULT_VARIANT}` | Ours `{best}` (best) | "
          f"Flag rate (interp) | Test anomalies |",
          "|---|---|---|---|---|---|"]
    for name in paper.core_set():
        r = by_name.get(name)
        ref = paper.orig_auc(name)
        if r is None or r.get("status") != "ok":
            status = "not run" if r is None else r.get("status")
            L.append(f"| {name} | {_fmt(ref)} | {status} | | | |")
            continue
        v = r["variants"]
        L.append(f"| {name} | {_fmt(ref)} | {_fmt(v[DEFAULT_VARIANT])} | "
                 f"{_fmt(v[best]) if best else '—'} | {v.get('interp_flag_rate', float('nan')):.2%} | "
                 f"{r['test_anomaly_points']} |")
    L.append("")

    L += ["## Gate", ""]
    w = by_name.get(paper.SENSITIVITY_DATASET)
    lo, hi = paper.WSD94_SANITY_RANGE
    if w and w.get("status") == "ok":
        val = w["variants"][DEFAULT_VARIANT]
        ok = lo <= val <= hi
        L.append(f"- WSD_94 `{DEFAULT_VARIANT}` = {val:.4f} (paper {paper.SENSITIVITY_ORIG_AUC}); "
                 f"sanity range [{lo}, {hi}]: **{'PASS' if ok else 'INVESTIGATE'}**")
    else:
        L.append("- WSD_94 not scored: **INVESTIGATE**")
    if best:
        mae = stats[best]["mae"]
        verdict = ("close match" if mae <= 0.05 else "rough match" if mae <= 0.10
                   else "no match; investigate before Phase 1")
        L.append(f"- Best variant `{best}`: MAE {mae:.3f} over {stats[best]['n']} series ({verdict}).")
        if best != DEFAULT_VARIANT:
            L.append(f"- Best differs from the default. If the gap is clear, switch "
                     f"`scoring.DEFAULT_*` and record it under D-14.")
    missing = [r["dataset"] for r in rows if r.get("status") == "missing"]
    if missing:
        L.append(f"- Missing from the dataset index: {', '.join(missing)} (see D-11).")
    text = "\n".join(L) + "\n"
    if write:
        (run_dir / "compare.md").write_text(text, encoding="utf-8")
        (run_dir / "compare.json").write_text(json.dumps(
            {"default_variant": DEFAULT_VARIANT, "best_variant": best, "stats": stats}, indent=1),
            encoding="utf-8")
    return text
