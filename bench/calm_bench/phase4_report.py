"""Phase 4 report (plan section 8.4): RESULTS.md and two figures from every series' result.json.

    python -m calm_bench phase4-report            # -> runs/phase4/report/
    scripts\\phase4-report.cmd                      # same, then copies RESULTS.md and docs/*.png

Verdict rules, fixed before the numbers came in:
  C1 (fine-tuning improves AUC on most datasets): supported if more than half the series improve
     and the mean change is positive; not reproduced if at most half improve and the mean change
     is zero or negative; mixed otherwise.
  C2 (Table 2's per-dataset changes): the plan asks for the direction, not the values. Supported
     if the sign matches on at least 15 of the 20 series, not reproduced at 10 or fewer (a coin
     would match about 10), partly in between."""
from __future__ import annotations

import statistics
from pathlib import Path

from . import paper
from .phase4 import completed, load_budget, load_results, ordered, set_aside_spend, spent_usd

FIG5 = "fig5_ours.png"
DELTA_FIG = "phase4-delta.png"
BLUE, ORANGE, RED, GRAY = "#257de0", "#f47230", "#ec4647", "#9c9c9c"
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"


def c1_verdict(deltas: list[float]) -> str:
    up = sum(d > 0 for d in deltas)
    mean = sum(deltas) / len(deltas)
    if up / len(deltas) > 0.5 and mean > 0:
        return "supported"
    if up / len(deltas) <= 0.5 and mean <= 0:
        return "not reproduced"
    return "mixed"


def c2_rows(done: dict[str, dict]) -> list[dict]:
    rows = []
    for name, (p_orig, p_tuned) in paper.TABLE2.items():
        f = paper.ALIASES.get(name, name)
        r = done.get(f)
        d = None if r is None else r.get("delta")
        p_d = p_tuned - p_orig
        rows.append({"paper_name": name, "series": f, "paper_orig": p_orig, "paper_tuned": p_tuned, "paper_delta": p_d,
                     "orig": None if r is None else r.get("orig_auc"), "tuned": None if r is None else r.get("tuned_auc"),
                     "delta": d, "same": None if d is None else (d > 0) == (p_d > 0) and d != 0})
    return rows


def c2_verdict(matches: int, n: int) -> str:
    if n < 20:
        return "incomplete"
    return "supported" if matches >= 15 else "not reproduced" if matches <= 10 else "partly reproduced"


def _f(x, fmt=".3f"):
    return "–" if x is None else format(x, fmt)


def _label(r: dict) -> str:
    return r.get("paper_name") or r["series"]


def _style(plt) -> None:
    plt.rcParams.update({
        "font.size": 10, "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "xtick.color": INK2,
        "ytick.color": INK2, "text.color": INK, "axes.spines.top": False, "axes.spines.right": False,
        "axes.titlelocation": "left", "axes.titlesize": 12, "axes.titleweight": "bold",
        "figure.facecolor": "white", "axes.facecolor": "white", "savefig.facecolor": "white",
        "legend.frameon": False, "legend.labelcolor": INK2})


def histogram(ok: list[dict], out: Path) -> None:
    """Our Fig. 5: hold-out AUC of every series with the static model and with its final model."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    _style(plt)
    orig = np.array([r["orig_auc"] for r in ok])
    tuned = np.array([r["tuned_auc"] for r in ok])
    lo = np.floor(min(orig.min(), tuned.min()) / 0.05) * 0.05
    edges = np.arange(lo, 1.0001, 0.05)
    c_o, _ = np.histogram(orig, edges)
    c_t, _ = np.histogram(tuned, edges)
    fig, ax = plt.subplots(figsize=(9, 4.6), dpi=150)
    w = 0.021
    mid = edges[:-1] + 0.025
    ax.bar(mid - w / 2 - 0.001, c_o, w, color=BLUE, label=f"Static TimesFM (orig.), mean {orig.mean():.3f}")
    ax.bar(mid + w / 2 + 0.001, c_t, w, color=ORANGE, label=f"After CALM fine-tuning, mean {tuned.mean():.3f}")
    ax.axvline(0.5, color=GRAY, lw=1, ls=(0, (3, 3)), zorder=0)
    top = max(c_o.max(), c_t.max())
    ax.text(0.5, top + 0.4, " chance", color=INK2, va="bottom", ha="left", fontsize=9)
    ax.set_xlim(edges[0], 1.0)
    ax.set_ylim(0, top + 1.6)
    ax.set_xticks(edges)
    ax.set_xticklabels([f"{e:.2f}" for e in edges], fontsize=8)
    ax.yaxis.get_major_locator().set_params(integer=True)
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel("ROC AUC on the hold-out (last 20% of each series)")
    ax.set_ylabel("Series")
    ax.set_title(f"Hold-out ROC AUC across {len(ok)} series, before and after fine-tuning", pad=30)
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, borderaxespad=0.3, fontsize=9)
    fig.tight_layout()
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out)
    plt.close(fig)


def delta_chart(ok: list[dict], out: Path) -> None:
    """Change in hold-out AUC per series, ours as bars and the paper's as a marker where it has one."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch

    _style(plt)
    rows = sorted(ok, key=lambda r: r["delta"])
    n = len(rows)
    fig, ax = plt.subplots(figsize=(9, 0.27 * n + 1.6), dpi=150)
    ys = range(n)
    ax.barh(ys, [r["delta"] for r in rows], height=0.62,
            color=[BLUE if r["delta"] > 0 else RED if r["delta"] < 0 else GRAY for r in rows])
    pts = [(r["paper_delta"], y) for y, r in zip(ys, rows) if r.get("paper_delta") is not None]
    if pts:
        ax.scatter([p[0] for p in pts], [p[1] for p in pts], marker="D", s=26, facecolors="white",
                   edgecolors=INK, linewidths=1.2, zorder=3)
    ax.axvline(0, color=AXIS, lw=1)
    ax.set_yticks(list(ys))
    ax.set_yticklabels([_label(r) for r in rows], fontsize=8)
    ax.set_ylim(-0.7, n - 0.3)
    ax.grid(axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel("Change in hold-out ROC AUC (tuned − orig.)")
    ax.set_title("Change in hold-out AUC per series", pad=26)
    ax.legend(handles=[Patch(color=BLUE, label="Ours: better"), Patch(color=RED, label="Ours: worse"),
                       Line2D([], [], marker="D", ls="", markerfacecolor="white", markeredgecolor=INK,
                              label="Paper (Table 2; WSD_94 from §4.4)")],
              loc="lower left", bbox_to_anchor=(0, 1.0), ncol=3, borderaxespad=0.2, fontsize=8)
    fig.tight_layout()
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out)
    plt.close(fig)


def build(root: Path, series: list[str], fig_dir: str = "docs") -> tuple[str, list[dict]]:
    budget = load_budget(root)
    results = load_results(root)
    done = completed(results)
    ok = [done[s] for s in ordered(series, budget) if s in done and done[s].get("delta") is not None]
    if not ok:
        return "# Results\n\nNo Phase 4 series has finished yet.\n", ok
    deltas = [r["delta"] for r in ok]
    up, down = sum(d > 0 for d in deltas), sum(d < 0 for d in deltas)
    v1 = c1_verdict(deltas)
    c2 = c2_rows(done)
    c2_have = [r for r in c2 if r["delta"] is not None]
    matches = sum(bool(r["same"]) for r in c2_have)
    v2 = c2_verdict(matches, len(c2_have))
    named = [r for r in ok if r.get("paper_name")]
    cycles = sum(r.get("versions") or 0 for r in ok)
    ft_h = sum(r.get("finetune_wall_s") or 0 for r in ok) / 3600
    worse_val = sum(r.get("val_loss_worse") or 0 for r in ok)
    pts = sum(r.get("stream_points") or 0 for r in ok)
    base_pts = sum(r.get("base_scored_points") or 0 for r in ok)
    wall_h = sum(r.get("wall_s") or 0 for r in ok) / 3600
    missing = [s for s in ordered(series, budget) if s not in done]

    L = ["# Results: CALM on Kafka + Flink", "",
         f"Replication of Devireddy & Huang, *CALM* ({paper.PAPER_ID}): TimesFM forecasts with an IQR band flag points, "
         "an LLM judge marks each flagged point KEEP or REMOVE, and KEEP-driven batches fine-tune the forecaster. "
         "Each series streams its first 80% through the pipeline at full replay speed with the static model; its "
         "batches are then trained in order, after the stream (D-33; the in-stream hot swap is shown in Phase 3), and "
         "the final model is scored on the last 20%, which was never streamed (D-10).", "",
         f"Generated by `python -m calm_bench phase4-report` from `runs/phase4/*/result.json`. "
         f"Series finished: **{len(ok)} of {len(series)}**.", "",
         "## Verdicts", "",
         "| Claim | Paper | Ours | Verdict |", "|---|---|---|---|",
         f"| C1: fine-tuning improves ROC AUC on most datasets | improves on most (Fig. 5) | {up} of {len(ok)} better, "
         f"{down} worse; mean Δ {statistics.mean(deltas):+.3f}, median Δ {statistics.median(deltas):+.3f} | **{v1}** |",
         f"| C2: per-dataset changes in Table 2 (direction) | 10 better, 10 worse | same direction on {matches} of "
         f"{len(c2_have)} | **{v2}** |",
         "| C3: most of the gain comes in epoch 1 | WSD_94 0.5436 → 0.5900 | Phase 5 | pending |",
         "| C4: robust to the horizon, best at 32 | WSD_94 0.6392 at h = 32 | Phase 5 | pending |", "",
         "Verdict rules were fixed before the runs (see `bench/calm_bench/phase4_report.py`): C1 is supported when more "
         "than half the series improve and the mean change is positive, not reproduced when at most half improve and "
         "the mean change is zero or negative. C2 compares signs only, as the plan asks; 15 or more matches of 20 "
         "supports it, 10 or fewer (what a coin would get) does not.", "",
         "## Hold-out AUC before and after (our Fig. 5)", "",
         f"![Histogram of hold-out AUC before and after fine-tuning]({fig_dir}/{FIG5})", "",
         f"Mean AUC {statistics.mean(r['orig_auc'] for r in ok):.3f} with the static model, "
         f"{statistics.mean(r['tuned_auc'] for r in ok):.3f} after fine-tuning. The paper's Fig. 5 shows "
         f"{paper.DATASETS_FIG5_COUNT} datasets while its text says {paper.DATASETS_TEXT_COUNT}; we run "
         f"{len(series)}: the 21 the paper names plus 12 drawn with a fixed seed from the series that pass its "
         "selection rules (D-15).", "",
         f"![Change in AUC per series]({fig_dir}/{DELTA_FIG})", "",
         "## Paper vs ours on the 20 series of Table 2", "",
         "Orig. is the static model. Our Orig. reproduces the paper's (Phase 0, D-14); Tuned does not have to.", "",
         "| Paper name | Paper orig. | Paper tuned | Paper Δ | Our orig. | Our tuned | Our Δ | Same direction |",
         "|---|---|---|---|---|---|---|---|"]
    for r in c2:
        L.append(f"| {r['paper_name']} | {r['paper_orig']:.3f} | {r['paper_tuned']:.3f} | {r['paper_delta']:+.3f} | "
                 f"{_f(r['orig'])} | {_f(r['tuned'])} | {_f(r['delta'], '+.3f')} | "
                 f"{'' if r['same'] is None else 'yes' if r['same'] else 'no'} |")
    w = done.get(paper.SENSITIVITY_DATASET)
    if w:
        L += ["", f"WSD_94 (§4.4, not in Table 2): paper {paper.SENSITIVITY_ORIG_AUC:.4f} → "
                  f"{paper.SENSITIVITY_EPOCH1_AUC:.4f}; ours {w['orig_auc']:.4f} → {w['tuned_auc']:.4f}."]
    best = sorted(ok, key=lambda r: r["delta"], reverse=True)
    L += ["", "## Our top 10 and bottom 10 by change (Table 2 layout)", "",
          "| Series | Paper name | Orig. | Tuned | Δ |", "|---|---|---|---|---|"]
    for r in best if len(best) <= 20 else best[:10] + [None] + best[-10:]:
        L.append("| … | | | | |" if r is None else
                 f"| {r['series']} | {r.get('paper_name') or ''} | {r['orig_auc']:.3f} | {r['tuned_auc']:.3f} | "
                 f"{r['delta']:+.3f} |")
    L += ["", "## Every series", "",
          "Flagged, KEEP and REMOVE count the judge's verdicts on the streamed 80%. Base-scored = share of the stream "
          "the static model scored (all of it, since fine-tuning runs after the stream, D-33). Val. loss worse = "
          "fine-tune cycles whose validation loss went up.", "",
          "| # | Series | Paper | Train points | Flagged | KEEP | REMOVE | Batches | Final | Orig. | Tuned | Δ | "
          "Base-scored | Val. loss worse | Judge $ |",
          "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for i, r in enumerate(ok, 1):
        b = budget.get(r["series"], {})
        L.append(f"| {i} | {r['series']} | {r.get('paper_name') or ''} | {b.get('train', 0):,} | {r.get('flagged') or 0:,} | "
                 f"{r.get('keep') or 0:,} | {r.get('remove') or 0:,} | {r.get('batches') or 0} | {r.get('final_version')} | "
                 f"{r['orig_auc']:.3f} | {r['tuned_auc']:.3f} | {r['delta']:+.3f} | {_f(r.get('base_scored_frac'), '.0%')} | "
                 f"{r.get('val_loss_worse') or 0} of {r.get('versions') or 0} | {_f(r.get('judge_usd'), '.2f')} |")
    L += ["", "## Cost and compute", "",
          f"- Judge: {sum(r.get('verdicts') or 0 for r in ok):,} verdicts ({sum(r.get('keep') or 0 for r in ok):,} KEEP, "
          f"{sum(r.get('remove') or 0 for r in ok):,} REMOVE, {sum(r.get('judge_failed') or 0 for r in ok)} failed calls "
          f"counted as REMOVE) and {sum(r.get('llm_calls') or 0 for r in ok):,} model calls in the counted runs, "
          f"${sum(r.get('judge_usd') or 0 for r in ok):.2f}; **${spent_usd(results) + set_aside_spend(root):.2f}** over "
          "every Phase 4 run, failed and set-aside ones included (claude-haiku-5-5, D-07). Reruns were cheaper "
          "because the judge cache kept the verdicts of earlier attempts.",
          f"- Fine-tuning: **{cycles} cycles**, {ft_h:.1f} hours on the CPU (D-29; the paper used a GPU), "
          f"{(ft_h * 3600 / cycles if cycles else 0):.0f} s per cycle on average; validation loss went up in "
          f"{worse_val} of {cycles} cycles.",
          f"- Stream: {pts:,} points, {base_pts / pts if pts else 0:.0%} of them scored by the static model "
          "(fine-tuning runs after the stream, D-33).",
          f"- Wall time: {wall_h:.1f} hours of runs, one series at a time on one laptop."]
    if missing:
        L += ["", f"Not finished: {', '.join(missing)}."]
    L += ["", "Deviations from the paper are listed in `DEVIATIONS.md`; per-run reports are in `runs/phase4/<run id>/`.", ""]
    return "\n".join(L), ok


def run(root: Path, series: list[str], out_dir: Path) -> Path:
    text, ok = build(root, series)
    out_dir.mkdir(parents=True, exist_ok=True)
    if ok:
        histogram(ok, out_dir / FIG5)
        delta_chart(ok, out_dir / DELTA_FIG)
    p = out_dir / "RESULTS.md"
    p.write_text(text, encoding="utf-8")
    return p
