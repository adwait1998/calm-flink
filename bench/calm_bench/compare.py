"""Phase 0 gate: our static-baseline AUC beside the paper's published "Orig." values.

The scoring variant is judged only on series that map to exactly one file (D-11); candidates
for ambiguous paper names are reported separately and never used to pick the variant (D-14).
"""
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
        if p.name in ("manifest.json", "compare.json"):
            continue
        rows.append(json.loads(p.read_text(encoding="utf-8")))
    return rows


def _comparable(r: dict) -> bool:
    return (r.get("status") == "ok" and paper.orig_auc(r["dataset"]) is not None
            and not paper.is_ambiguous(r["dataset"]))


def variant_stats(rows: list[dict]) -> dict[str, dict]:
    """Per scoring variant over unambiguous series: n, MAE, bias, Pearson r, share within ±0.05."""
    out = {}
    for v in VARIANTS:
        pairs = [(r["variants"][v], paper.orig_auc(r["dataset"])) for r in rows
                 if _comparable(r) and math.isfinite(r["variants"].get(v, float("nan")))]
        if not pairs:
            out[v] = {"n": 0}
            continue
        ours, ref = (np.array(x, dtype=float) for x in zip(*pairs))
        d = ours - ref
        r = (float(np.corrcoef(ours, ref)[0, 1])
             if len(pairs) >= 3 and ours.std() > 0 and ref.std() > 0 else float("nan"))
        out[v] = {"n": len(pairs), "mae": float(np.abs(d).mean()), "bias": float(d.mean()),
                  "pearson_r": r, "within_0.05": float((np.abs(d) <= 0.05).mean()),
                  "exact": int((np.abs(d) <= 0.0005 + 1e-9).sum())}
    return out


def _fmt(x, nd=3) -> str:
    if x is None or (isinstance(x, float) and not math.isfinite(x)):
        return "—"
    return f"{x:.{nd}f}"


def compare(run_dir: Path, write: bool = True) -> str:
    rows = _load_rows(run_dir)
    by_name = {r["dataset"]: r for r in rows}
    stats = variant_stats(rows)
    ranked = sorted((v for v in VARIANTS if stats[v].get("n")), key=lambda v: stats[v]["mae"])
    best = ranked[0] if ranked else None
    align = next((r.get("align") for r in rows if r.get("align")), "split (pre-D-18 run)")
    L = ['# Phase 0: static TimesFM vs. paper "Orig." AUC', "",
         f"Run: `{run_dir.as_posix()}` (window alignment: `{align}`, D-18). "
         f"Default variant: `{DEFAULT_VARIANT}` (D-03, D-13). "
         "Variant statistics use only series that map to exactly one file (D-11). "
         "\"Exact\" = matches the paper's 3-decimal value after rounding.", ""]

    L += ["## Scoring variants vs. the paper", "",
          "| Variant | n | Exact | MAE | Bias (ours − paper) | Pearson r | Within ±0.05 |",
          "|---|---|---|---|---|---|---|"]
    for v in ranked:
        s = stats[v]
        mark = " (default)" if v == DEFAULT_VARIANT else ""
        L.append(f"| `{v}`{mark} | {s['n']} | {s['exact']} | {_fmt(s['mae'])} | {_fmt(s['bias'])} | "
                 f"{_fmt(s['pearson_r'], 2)} | {s['within_0.05']:.0%} |")
    L.append("")

    def row_cells(r):
        v = r["variants"]
        return (f"{_fmt(v[DEFAULT_VARIANT])} | {_fmt(v[best]) if best else '—'} | "
                f"{v.get('interp_flag_rate', float('nan')):.2%} | {r['test_anomaly_points']}")

    L += ["## Per series", "",
          f"| Paper name | File | Paper Orig. | Ours `{DEFAULT_VARIANT}` | Ours `{best}` (best) | "
          f"Flag rate (interp) | Test anomalies |",
          "|---|---|---|---|---|---|---|"]
    for pn in paper.paper_names():
        if pn in paper.AMBIGUOUS:
            continue
        f = paper.ALIASES.get(pn, pn)
        r = by_name.get(f)
        ref = paper.orig_auc(pn)
        fcell = "same" if f == pn else f"`{f}`"
        if r is None or r.get("status") != "ok":
            status = "not run" if r is None else r.get("status")
            L.append(f"| {pn} | {fcell} | {_fmt(ref)} | {status} | | | |")
        else:
            L.append(f"| {pn} | {fcell} | {_fmt(ref)} | {row_cells(r)} |")
    L.append("")

    if paper.AMBIGUOUS:
        L += ["## Ambiguous paper names (candidates, not used for the variant choice)", "",
              f"| Paper name | Candidate file | Paper Orig. | Ours `{DEFAULT_VARIANT}` | "
              f"Ours `{best}` | Flag rate (interp) | Test anomalies |",
              "|---|---|---|---|---|---|---|"]
        for pn, files in paper.AMBIGUOUS.items():
            for f in files:
                r = by_name.get(f)
                ref = paper.orig_auc(pn)
                if r is None or r.get("status") != "ok":
                    status = "not run" if r is None else r.get("status")
                    L.append(f"| {pn} | `{f}` | {_fmt(ref)} | {status} | | | |")
                else:
                    L.append(f"| {pn} | `{f}` | {_fmt(ref)} | {row_cells(r)} |")
        L.append("")

    L += ["## Gate", ""]
    w = by_name.get(paper.SENSITIVITY_DATASET)
    lo, hi = paper.WSD94_SANITY_RANGE
    if w and w.get("status") == "ok":
        val = w["variants"][DEFAULT_VARIANT]
        ok = lo <= val <= hi
        L.append(f"- WSD_94 `{DEFAULT_VARIANT}` = {val:.4f} (paper {paper.SENSITIVITY_ORIG_AUC}); "
                 f"sanity range [{lo}, {hi}]: **{'PASS' if ok else 'INVESTIGATE'}**")
        if best and best != DEFAULT_VARIANT:
            L.append(f"- WSD_94 `{best}` = {w['variants'][best]:.4f}")
    else:
        L.append("- WSD_94 not scored: **INVESTIGATE**")
    if best:
        mae = stats[best]["mae"]
        verdict = ("close match" if mae <= 0.05 else "rough match" if mae <= 0.10
                   else "no match; investigate before Phase 1")
        L.append(f"- Best variant `{best}`: MAE {mae:.3f} over {stats[best]['n']} series ({verdict}).")
        if best != DEFAULT_VARIANT:
            L.append("- Best differs from the default. If the gap is clear, switch "
                     "`scoring.DEFAULT_*` and record it under D-14.")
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
