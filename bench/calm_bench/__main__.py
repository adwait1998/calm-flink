"""Command line: python -m calm_bench <command>."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import paper
from .paths import data_dir, runs_dir


def _baseline_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--set", default="core",
                   help="core | selected | extended | comma-separated names (default: core)")
    p.add_argument("--forecaster", choices=("timesfm", "naive"), default="timesfm")
    p.add_argument("--device", help="cuda | cpu (default: CALM_DEVICE, else auto)")
    p.add_argument("--checkpoint", help="local TimesFM .ckpt/.pth instead of the HF checkpoint")
    p.add_argument("--context-len", type=int, default=512)
    p.add_argument("--horizon", type=int, default=paper.DEFAULT_HORIZON)
    p.add_argument("--stride", type=int)
    p.add_argument("--align", choices=("grid", "split"), default="grid",
                   help="window alignment (D-18, default grid)")
    p.add_argument("--batch-size", type=int, default=32)
    p.add_argument("--limit", type=int, help="only the first N series of the set")
    p.add_argument("--out", type=Path, help="run directory (default: runs/baseline[-naive])")
    p.add_argument("--resume", action="store_true", help="skip series that already have results")


def _make_forecaster(a):
    from .timesfm_wrapper import make_forecaster

    kw = {"context_len": a.context_len, "horizon_len": max(a.horizon, 128)}
    if a.forecaster == "timesfm":
        kw.update(device=a.device, batch_size=a.batch_size, checkpoint_path=a.checkpoint)
    return make_forecaster(a.forecaster, **kw)


def _run_baseline(a, align: str = "grid", fc=None) -> Path:
    from .baseline import BaselineConfig, run
    from .datasets import resolve_set

    names = resolve_set(a.set)[: a.limit] if a.limit else resolve_set(a.set)
    cfg = BaselineConfig(context_len=a.context_len, horizon=a.horizon, stride=a.stride,
                         align=align)
    fc = fc or _make_forecaster(a)
    default = "baseline" if a.forecaster == "timesfm" else "baseline-naive"
    if align != "grid":
        default += f"-{align}"
    out = a.out or runs_dir() / default
    print(f"{len(names)} series -> {out}  (forecaster={a.forecaster}, align={align})")
    run(names, fc, cfg, out, resume=a.resume)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="calm_bench", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("download", help="fetch + extract TSB-UAD v2 into data/raw")
    d.add_argument("--url", default=paper.TSB_UAD_V2_URL)
    d.add_argument("--zip", type=Path, help="use an already-downloaded zip")
    d.add_argument("--force", action="store_true")
    sub.add_parser("index", help="index series files under data/raw")
    sub.add_parser("check-paper", help="confirm the paper's 21 named series are present")
    s = sub.add_parser("select", help="apply the paper's selection criteria")
    s.add_argument("--frac", type=float, default=paper.SPLIT_FRAC)
    s.add_argument("--min-groups", type=int, default=2)
    _baseline_args(sub.add_parser("baseline", help="static forecaster over the 20%% hold-out"))
    r = sub.add_parser("replay", help="replay series into Kafka (Phase 1)")
    r.add_argument("--set", default="WSD_94")
    r.add_argument("--run-id", required=True)
    r.add_argument("--bootstrap", default="localhost:19092")
    r.add_argument("--topic", default="ts.raw")
    r.add_argument("--max-lateness", type=int, default=10)
    r.add_argument("--late-fraction", type=float, default=0.0)
    r.add_argument("--speed", type=float, default=0.0, help="events/s; 0 = as fast as possible")
    r.add_argument("--seed", type=int, default=42)
    r.add_argument("--portion", choices=("all", "train"), default="all",
                   help="train = only the first 80%% (Phase 2: the judge works on the live stream)")
    pa = sub.add_parser("pipeline-auc", help="score a pipeline run and compare with Phase 0")
    pa.add_argument("--set", default="WSD_94")
    pa.add_argument("--run-id", required=True)
    pa.add_argument("--bootstrap", default="localhost:19092")
    pa.add_argument("--baseline", type=Path, help="Phase 0 run dir (default runs/baseline)")
    pa.add_argument("--timeout", type=float, default=900)
    pa.add_argument("--idle", type=float, default=120)
    pa.add_argument("--check-late", action="store_true", help="also read ts.late and report on-time AUC")
    pa.add_argument("--source", choices=("kafka", "iceberg"), default="kafka",
                    help="read anomaly.scores from Kafka, or the calm.scores Iceberg table")
    pa.add_argument("--warehouse", default="/warehouse", help="Iceberg warehouse path (--source iceberg)")
    jr = sub.add_parser("judge-report", help="Phase 2: verdicts in calm.verdicts vs flagged points")
    jr.add_argument("--run-id", required=True)
    jr.add_argument("--warehouse", default="/warehouse")
    jr.add_argument("--judge-url", default="http://judge:8001")
    jr.add_argument("--timeout", type=float, default=3600)
    jr.add_argument("--phase", default="phase2", help="output folder under runs/ (phase2 | phase3)")
    jr.add_argument("--expect-scored", type=int, default=0,
                    help="also wait until the run has scored this many points (the whole stream)")
    sc = sub.add_parser("judge-spotcheck", help="Phase 2: plots of sampled verdicts for a hand check")
    sc.add_argument("--set", default="WSD_94")
    sc.add_argument("--run-id", required=True)
    sc.add_argument("--n", type=int, default=20)
    sc.add_argument("--seed", type=int, default=7)
    sc.add_argument("--warehouse", default="/warehouse")
    st = sub.add_parser("iceberg-stats", help="flagged points per series in calm.scores (judge workload)")
    st.add_argument("--set", default="WSD_94")
    st.add_argument("--run-id", required=True)
    st.add_argument("--warehouse", default="/warehouse")
    kr = sub.add_parser("keep-runs", help="Phase 3: runs of consecutive KEEP verdicts (strict batching, D-26)")
    kr.add_argument("--run-id", required=True)
    kr.add_argument("--warehouse", default="/warehouse")
    vt = sub.add_parser("version-timeline", help="Phase 3: which model version scored which points")
    vt.add_argument("--run-id", required=True)
    vt.add_argument("--warehouse", default="/warehouse")
    vt.add_argument("--phase", default="phase3", help="output folder under runs/")
    fa = sub.add_parser("final-auc", help="Phase 3: hold-out AUC with each series' final fine-tuned model")
    fa.add_argument("--run-id", required=True)
    fa.add_argument("--set", default="WSD_94")
    fa.add_argument("--final-models", type=Path, help="default: runs/phase3/<run>/final_models.json")
    fa.add_argument("--baseline", type=Path, help="default: runs/baseline")
    fa.add_argument("--device", default=None)
    fa.add_argument("--all-versions", action="store_true", help="score the base model and every saved version")
    fa.add_argument("--phase", default="phase3", help="output folder under runs/")
    bu = sub.add_parser("budget", help="Phase 4: static-model flags on every training portion -> cost estimate")
    bu.add_argument("--set", default="extended")
    bu.add_argument("--device", default=None)
    p4n = sub.add_parser("phase4-next", help="Phase 4: the next series to run, as JSON (resume, judge cap)")
    p4s = sub.add_parser("phase4-status", help="Phase 4: progress table -> runs/phase4/progress.md")
    for x in (p4n, p4s):
        x.add_argument("--set", default="extended")
        x.add_argument("--only", default="", help="comma-separated series instead of the set (dry run)")
        x.add_argument("--cap-usd", type=float, default=25.0, help="total judge spend of all Phase 4 runs")
    p4p = sub.add_parser("phase4-report", help="Phase 4: RESULTS.md and figures -> runs/phase4/report/")
    p4p.add_argument("--set", default="extended")
    p4p.add_argument("--only", default="", help="comma-separated series instead of the set")
    p4p.add_argument("--cap-usd", type=float, default=25.0)
    sub.add_parser("phase4-clean", help="Phase 4: delete model files of stopped runs (no run may be going)")
    p4n.add_argument("--since", default="", help="count failures from this ISO time on (the runner's start)")
    p4r = sub.add_parser("phase4-result", help="Phase 4: one run's numbers -> runs/phase4/<run>/result.json")
    p4r.add_argument("--run-id", required=True)
    p4r.add_argument("--series", required=True)
    p4r.add_argument("--rc", type=int, required=True, help="exit code of the run script")
    p4r.add_argument("--started", required=True)
    p4r.add_argument("--finished", required=True)
    p4r.add_argument("--judge-url", default="http://localhost:8001")
    p4r.add_argument("--prune-models", action="store_true", help="delete the run's model files but the final one")
    dc = sub.add_parser("check-dashboard", help="run every Grafana panel query against Prometheus")
    dc.add_argument("--dashboard", type=Path, default=Path("infra/grafana/dashboards/calm-pipeline.json"))
    dc.add_argument("--prom", default="http://localhost:9090")
    dc.add_argument("--minutes", type=float, default=60, help="check the last N minutes")
    c = sub.add_parser("compare", help="baseline AUC vs. the paper's Orig. column")
    c.add_argument("--run", type=Path, help="run directory (default: runs/baseline)")
    p = sub.add_parser("phase0", help="download, index, check, select, baseline, compare")
    _baseline_args(p)
    p.add_argument("--skip-download", action="store_true")
    p.add_argument("--allow-missing", action="store_true",
                   help="continue even if paper-named series are missing")
    p.add_argument("--reselect", action="store_true",
                   help="re-run selection even if data/selected_datasets.json exists")
    a = ap.parse_args(argv)

    from . import datasets
    from .compare import compare

    if a.cmd == "download":
        print(datasets.download(a.url, zip_path=a.zip, force=a.force))
    elif a.cmd == "index":
        print(f"{len(datasets.build_index())} series indexed -> {data_dir() / 'index.json'}")
    elif a.cmd == "check-paper":
        return _report_missing(datasets.check_paper())
    elif a.cmd == "select":
        datasets.select_datasets(frac=a.frac, min_groups=a.min_groups)
    elif a.cmd == "baseline":
        _run_baseline(a, a.align)
    elif a.cmd == "replay":
        from .replay import ReplayConfig, replay
        series = [datasets.load_series(n) for n in datasets.resolve_set(a.set)]
        if a.portion == "train":
            from .split import split_index
            series = [s.slice(0, split_index(len(s))) for s in series]
        cfg = ReplayConfig(max_lateness=a.max_lateness, late_fraction=a.late_fraction, seed=a.seed)
        info = replay(series, a.run_id, a.bootstrap, a.topic, cfg, a.speed)
        out = runs_dir() / "phase1" / a.run_id
        out.mkdir(parents=True, exist_ok=True)
        import json as _json
        (out / "replay.json").write_text(_json.dumps({"set": a.set, "portion": a.portion, **info,
                                                     "config": vars(cfg)}, indent=1),
                                         encoding="utf-8")
    elif a.cmd == "pipeline-auc":
        from .pipeline_auc import run_check
        series = [datasets.load_series(n) for n in datasets.resolve_set(a.set)]
        rows = run_check(series, a.run_id, a.bootstrap, a.baseline or runs_dir() / "baseline",
                         runs_dir() / "phase1" / a.run_id, a.timeout, a.idle, check_late=a.check_late,
                         source=a.source, warehouse=a.warehouse)
        if a.source == "iceberg" and any(r.get("duplicates", 0) for r in rows):
            print("FAIL: duplicate (series, ts) rows in calm.scores: the sink is not exactly-once")
            return 5
        if a.check_late:   # late points change windows by design; the on-time Δ is reported, not gated
            return 0 if all(r.get("status") == "ok" for r in rows) else 3
        return 0 if all(r.get("verdict") in ("exact", "near") for r in rows) else 3
    elif a.cmd == "judge-report":
        from .judge_report import run_report
        from .judge_report import stream_incomplete
        s = run_report(a.run_id, a.warehouse, a.judge_url, runs_dir() / a.phase / a.run_id, a.timeout,
                       expect_scored=a.expect_scored)
        if stream_incomplete(s):
            return 8        # the stream stopped short (phase1.ps1 then skips fine-tuning)
        ok = s["verdicts"] and not (s["missing"] or s["duplicates"] or s["unexpected"])
        return 0 if ok else 7
    elif a.cmd == "judge-spotcheck":
        from .judge_spotcheck import spotcheck
        series = {n: datasets.load_series(n) for n in datasets.resolve_set(a.set)}
        spotcheck(series, a.run_id, a.warehouse, runs_dir() / "phase2" / a.run_id / "spotcheck", a.n, a.seed)
    elif a.cmd == "iceberg-stats":
        from . import iceberg_scores as ice
        from .split import split_index
        table = ice.table_dir(a.warehouse)
        rows = ice.read_run(table, a.run_id, columns=("series_id", "ts", "score"))
        print(f"| Series | n | Scored | Flagged | Flagged in first 80% | Flagged in hold-out | Events | Longest event |")
        print("|---|---|---|---|---|---|---|---|")
        for name in datasets.resolve_set(a.set):
            s = datasets.load_series(name)
            k = split_index(len(s))
            st = ice.anomaly_stats([r for r in rows if r["series_id"] == name], int(s.ts[k]))
            print(f"| {name} | {len(s):,} | {st['scored']:,} | {st['flagged']:,} | {st['flagged_train']:,} | "
                  f"{st['flagged_test']:,} | {st['events']:,} | {st['longest_event']:,} |")
    elif a.cmd == "keep-runs":
        from .judge_report import read_verdicts
        from .keep_runs import report as kr_report, runs as kr_runs
        print(kr_report(a.run_id, kr_runs(read_verdicts(a.warehouse, a.run_id))))
    elif a.cmd == "version-timeline":
        from .version_timeline import run as vt_run
        vt_run(a.run_id, a.warehouse, runs_dir() / a.phase / a.run_id)
    elif a.cmd == "final-auc":
        from .final_auc import run as fa_run
        out = runs_dir() / a.phase / a.run_id
        series = [datasets.load_series(n) for n in datasets.resolve_set(a.set)]
        fa_run(a.run_id, series, a.final_models or out / "final_models.json", a.baseline or runs_dir() / "baseline",
               out, a.device, a.all_versions)
    elif a.cmd == "budget":
        from .budget import run as budget_run
        from .timesfm_wrapper import make_forecaster
        fc = make_forecaster("timesfm", device=a.device)
        index = datasets.load_index()
        budget_run(datasets.resolve_set(a.set), fc, runs_dir() / "phase4", runs_dir() / "baseline",
                   lambda n: datasets.load_series(n, index))
    elif a.cmd in ("phase4-next", "phase4-status", "phase4-result", "phase4-clean", "phase4-report"):
        import json

        from . import phase4
        root = runs_dir() / "phase4"
        if a.cmd == "phase4-clean":
            from .paths import repo_root
            n, b = phase4.clean_orphans(repo_root() / "models", root)
            print(json.dumps({"files": n, "gb": round(b / 1e9, 2)}))
            return 0
        if a.cmd == "phase4-result":
            out = root / a.run_id
            b = phase4.load_budget(root).get(a.series, {})
            res = phase4.collect(a.run_id, a.series, a.rc, a.started, a.finished, out, a.judge_url,
                                 expect_scored=int(b.get("scored") or 0))
            if a.prune_models:
                from .paths import repo_root
                keep = {res["final_model"]} if res["status"] == "ok" and res["final_model"] else set()
                n, b = phase4.prune_models(repo_root() / "models", a.run_id, keep)   # a failed run keeps nothing
                res["pruned_files"], res["pruned_gb"] = n, round(b / 1e9, 2)
            phase4.write_result(res, out)
            print(json.dumps(res))
            return 0
        series = [x.strip() for x in a.only.split(",") if x.strip()] or datasets.resolve_set(a.set)
        budget, results = phase4.load_budget(root), phase4.load_results(root)
        if a.cmd == "phase4-report":
            from .phase4_report import run as report_run
            print(f"wrote {report_run(root, series, root / 'report')}")
            return 0
        if a.cmd == "phase4-next":
            print(json.dumps(phase4.next_series(series, budget, results, a.cap_usd, since=a.since,
                                                extra_spent=phase4.set_aside_spend(root))))
        else:
            from .paths import repo_root
            text = phase4.progress(series, budget, results, a.cap_usd, repo_root() / "models",
                                   extra_spent=phase4.set_aside_spend(root))
            (root / "progress.md").write_text(text, encoding="utf-8")
            print(text)
    elif a.cmd == "check-dashboard":
        import time as _time
        from .dashboard_check import check, failed, report as dash_report
        end = _time.time()
        rows = check(a.dashboard, a.prom, end - a.minutes * 60, end)
        print(dash_report(rows))
        return 4 if any(failed(r) for r in rows) else 0
    elif a.cmd == "compare":
        print(compare(a.run or runs_dir() / "baseline"))
    elif a.cmd == "phase0":
        if not (data_dir() / "index.json").exists():
            if not a.skip_download:
                datasets.download()
            print(f"{len(datasets.build_index())} series indexed")
        rc = _report_missing(datasets.check_paper())
        if rc and not a.allow_missing:
            print("Stopping: fix the dataset mapping (D-11) or rerun with --allow-missing.")
            return rc
        if a.reselect or not (data_dir() / "selected_datasets.json").exists():
            datasets.select_datasets()
        fc = _make_forecaster(a)
        out = _run_baseline(a, a.align, fc)
        print()
        print(compare(out))
    return 0


def _report_missing(missing: dict[str, list[str]]) -> int:
    if not missing:
        print(f"All {len(paper.paper_names())} paper-named series found "
              f"({len(paper.core_set())} files incl. ambiguous candidates).")
        return 0
    print(f"{len(missing)} paper-named series (or candidates) not found:")
    for name, near in missing.items():
        print(f"  {name}: closest index names {near or '(none)'}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
