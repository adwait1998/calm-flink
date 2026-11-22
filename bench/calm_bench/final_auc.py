"""Phase 3: score each series' 20% hold-out with its final fine-tuned model (D-10) and compare
with the static baseline (runs/baseline) and the paper. Same windows and scoring as Phase 0."""
from __future__ import annotations

import json
from pathlib import Path

from . import paper
from .baseline import BaselineConfig, run_series
from .scoring import iqr_band, is_anomaly
from .series import Series


def band_stats(arrays: dict) -> dict:
    """How the forecast band sits on the hold-out: share of points outside it, and its median
    width relative to the median absolute value (calibration, not accuracy)."""
    import numpy as np
    lo, hi, _ = iqr_band(arrays["q20"], arrays["q30"], arrays["q70"], arrays["q80"])
    x = arrays["actual"]
    scale = float(np.median(np.abs(x))) or 1.0
    labels = np.asarray(arrays["labels"]).astype(bool)
    flagged = is_anomaly(x, lo, hi)
    return {"flagged_frac": float(np.mean(flagged)),
            "flagged_frac_normal": float(np.mean(flagged[~labels])) if (~labels).any() else None,
            "band_width_rel": float(np.median(hi - lo)) / scale}


def score_versions(s: Series, versions: list[dict], baseline: dict, forecaster_for) -> list[dict]:
    """Hold-out AUC and band statistics for the base model and every saved version, in order."""
    rows = []
    for v in [{"model_version": "base", "uri": None}] + versions:
        res, arrays = run_series(s, forecaster_for(v["uri"]), BaselineConfig())
        rows.append({"dataset": s.name, "model_version": v["model_version"], "seq": v.get("seq", 0),
                     "batch_end_ts": v.get("end_ts"), "auc": res["orig_auc"],
                     "delta_vs_base": res["orig_auc"] - baseline["orig_auc"], **band_stats(arrays)})
    return rows


def versions_report(run_id: str, rows: list[dict]) -> str:
    L = [f"# Hold-out AUC of every model version, run `{run_id}`", "",
         "Each version scored on the same hold-out windows as Phase 0. Flagged = share of hold-out points "
         "outside the band (all points / labelled-normal points); band width = median (hi − lo) relative "
         "to the median |value|.", "",
         "| Series | Version | Trained on batch ending at | AUC | Δ vs base | Flagged | Flagged (normal) | Band width |",
         "|---|---|---|---|---|---|---|---|"]
    for r in rows:
        fn = r["flagged_frac_normal"]
        L.append(f"| {r['dataset']} | {r['model_version']} | {r['batch_end_ts'] or ''} | {r['auc']:.4f} | "
                 f"{r['delta_vs_base']:+.4f} | {r['flagged_frac']:.1%} | "
                 f"{'' if fn is None else format(fn, '.1%')} | {r['band_width_rel']:.3f} |")
    return "\n".join(L) + "\n"


def score(series: list[Series], final: dict[str, dict], baseline_dir: Path, forecaster_for) -> list[dict]:
    """``final``: series -> {model_version, uri, ...} (final_models.json). ``forecaster_for(uri)``
    builds a forecaster from a saved model (None = the base model)."""
    rows = []
    for s in series:
        base = json.loads((baseline_dir / f"{s.name}.json").read_text(encoding="utf-8"))
        fm = final.get(s.name)
        row = {"dataset": s.name, "orig_auc": base["orig_auc"], "paper_orig": paper.orig_auc(s.name),
               "paper_tuned": paper.tuned_auc(s.name)}
        if fm is None:
            row.update(model_version="base", tuned_auc=base["orig_auc"], delta=0.0,
                       note="no fine-tune cycle: the base model is the final model")
        else:
            res, _ = run_series(s, forecaster_for(fm["uri"]), BaselineConfig())
            row.update(model_version=fm["model_version"], uri=fm["uri"], tuned_auc=res["orig_auc"],
                       delta=res["orig_auc"] - base["orig_auc"])
        if row["paper_orig"] is not None and row["paper_tuned"] is not None:
            row["paper_delta"] = row["paper_tuned"] - row["paper_orig"]
        rows.append(row)
    return rows


def report(run_id: str, rows: list[dict]) -> str:
    def f(x):
        return "" if x is None else f"{x:.4f}"

    L = [f"# Phase 3: hold-out AUC with the final model, run `{run_id}`", "",
         "Hold-out = the last 20% of each series, never replayed; windows and scoring as in Phase 0 "
         "(D-10, D-18). Orig. = static TimesFM 1.0 (`runs/baseline`).", "",
         "| Series | Final model | Orig. AUC | Tuned AUC | Δ | Paper orig. | Paper tuned | Paper Δ |",
         "|---|---|---|---|---|---|---|---|"]
    for r in rows:
        L.append(f"| {r['dataset']} | {r['model_version']} | {f(r['orig_auc'])} | {f(r['tuned_auc'])} | "
                 f"{r['delta']:+.4f} | {f(r['paper_orig'])} | {f(r['paper_tuned'])} | "
                 f"{'' if r.get('paper_delta') is None else format(r['paper_delta'], '+.4f')} |")
    notes = [r["note"] for r in rows if r.get("note")]
    return "\n".join(L + ([""] + [f"- {n}" for n in notes] if notes else [])) + "\n"


def run(run_id: str, series: list[Series], final_models_path: Path, baseline_dir: Path, out_dir: Path,
        device: str | None = None, all_versions: bool = False) -> list[dict]:
    from .timesfm_wrapper import TimesFMForecaster

    body = json.loads(final_models_path.read_text(encoding="utf-8"))
    final = body.get("final", {})
    if all_versions:
        rows = []
        for s in series:
            base = json.loads((baseline_dir / f"{s.name}.json").read_text(encoding="utf-8"))
            vs = sorted((v for v in body.get("versions", []) if v["series_id"] == s.name), key=lambda v: v["seq"])
            rows += score_versions(s, vs, base, lambda uri: TimesFMForecaster(checkpoint_path=uri, device=device))
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "version-auc.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
        text = versions_report(run_id, rows)
        (out_dir / "version-auc.md").write_text(text, encoding="utf-8")
        print(text)
        return rows
    rows = score(series, final, baseline_dir,
                 lambda uri: TimesFMForecaster(checkpoint_path=uri, device=device))
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "final-auc.json").write_text(json.dumps(rows, indent=1), encoding="utf-8")
    text = report(run_id, rows)
    (out_dir / "final-auc.md").write_text(text, encoding="utf-8")
    print(text)
    return rows
