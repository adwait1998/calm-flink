"""Phase 2 hand check (plan §6, acceptance): sample verdicts, plot each flagged point with the
data around it, and write a markdown table to fill in. Stratified: half KEEP, half REMOVE when
both exist, so the check covers both decisions."""
from __future__ import annotations

import random
from pathlib import Path

from .judge_report import read_verdicts

WINDOW = 80   # points shown on each side (the judge saw 25)


def sample(verdicts: list[dict], n: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    keep = sorted((v for v in verdicts if v["decision"] == "KEEP"), key=lambda v: (v["series_id"], v["ts"]))
    rem = sorted((v for v in verdicts if v["decision"] == "REMOVE"), key=lambda v: (v["series_id"], v["ts"]))
    k = min(len(keep), n // 2)
    picked = rng.sample(keep, k) + rng.sample(rem, min(len(rem), n - k))
    return sorted(picked, key=lambda v: (v["series_id"], v["ts"]))


def plot(series, v: dict, path: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    t = int(v["ts"])
    lo, hi = max(0, t - WINDOW), min(len(series), t + WINDOW + 1)
    xs = list(range(lo, hi))
    fig, ax = plt.subplots(figsize=(7.5, 2.6), dpi=110)
    ax.plot(xs, series.values[lo:hi], color="#4a6fa5", lw=1.1)
    ax.axvspan(t - 25, t + 25, color="#e8e8e8", zorder=0, label="what the judge saw (±25)")
    ax.axhspan(v["lo"], v["hi"], color="#9bc59d", alpha=0.25, zorder=0, label="forecast band")
    ax.scatter([t], [v["actual"]], color="#c0392b", zorder=3, s=22, label="flagged point")
    ax.scatter([t], [v["predicted"]], color="#2c3e50", marker="x", zorder=3, s=22, label="forecast")
    ax.set_title(f"{v['series_id']} @ {t}: {v['decision']} ({v['confidence']:.2f})", fontsize=9)
    ax.tick_params(labelsize=7)
    ax.legend(fontsize=6, loc="upper left", ncol=4, frameon=False)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def spotcheck(series: dict, run_id: str, warehouse: str, out_dir: Path, n: int = 20, seed: int = 7) -> Path:
    verdicts = [v for v in read_verdicts(warehouse, run_id) if not (v["judge_failed"] or v["budget_exhausted"])]
    picked = sample(verdicts, n, seed)
    out_dir.mkdir(parents=True, exist_ok=True)
    rows = ["| # | Series @ ts | Judge | Conf. | After pts | Judge's reasoning | Plot | My call | Agree? |",
            "|---|---|---|---|---|---|---|---|---|"]
    for i, v in enumerate(picked, 1):
        name = f"{i:02d}-{v['series_id']}-{int(v['ts'])}.png"
        plot(series[v["series_id"]], v, out_dir / name)
        why = (v["reasoning"] or "").replace("|", "/").replace("\n", " ")
        rows.append(f"| {i} | {v['series_id']} @ {int(v['ts'])} | {v['decision']} | {v['confidence']:.2f} | "
                    f"{v['after_count']} | {why} | ![]({name}) | | |")
    md = out_dir / "spotcheck.md"
    md.write_text(f"# Judge spot check, run `{run_id}` ({len(picked)} verdicts, seed {seed})\n\n" + "\n".join(rows) + "\n",
                  encoding="utf-8")
    print(f"wrote {md} and {len(picked)} plots")
    return md
