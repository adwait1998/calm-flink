"""calm-finetune: worker | probe | versions."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path


def _repo() -> Path:
    return Path(os.environ.get("CALM_REPO", Path(__file__).resolve().parents[2]))


def cmd_probe(a) -> int:
    """One fine-tune cycle on a slice of a real series, to measure time and memory (D-29)."""
    from calm_bench import datasets

    from .train import TrainConfig, finetune_batch

    s = datasets.load_series(a.series)
    end = a.end or int(len(s.values) * 0.8)
    values = s.values[end - a.n:end]
    cfg = TrainConfig(device=a.device, trainable=a.trainable, epochs=a.epochs, threads=a.threads)
    out = _repo() / "models" / "probe" / f"probe-{a.device}-{a.trainable.replace(':', '')}.pth"
    t0 = time.perf_counter()
    r = finetune_batch(values, out, None, cfg)
    r.update(series=a.series, end=end, wall_s=round(time.perf_counter() - t0, 2))
    if not a.keep:
        out.unlink(missing_ok=True)
    print(json.dumps(r))
    log = _repo() / "runs" / "finetune-probe.jsonl"
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("a", encoding="utf-8") as f:
        f.write(json.dumps(r) + "\n")
    return 0


class _Metrics:
    def __init__(self, port: int) -> None:
        from prometheus_client import Counter, Gauge, Histogram, start_http_server
        self.cycles = Counter("calm_finetune_cycles_total", "Fine-tune cycles completed", ["series_id"])
        self.seconds = Histogram("calm_finetune_cycle_seconds", "Fine-tune cycle time (load, train, save)",
                                 buckets=(5, 10, 20, 30, 60, 90, 120, 180, 300, 600))
        self.ratio = Gauge("calm_finetune_val_loss_ratio", "Validation loss after / before, last cycle",
                           ["series_id"])
        self.seq = Gauge("calm_finetune_model_seq", "Latest model version number", ["series_id"])
        if port:
            start_http_server(port, addr="127.0.0.1")   # loopback only: no firewall prompt; Docker reaches it

    def cycle(self, rec: dict) -> None:
        m = rec["metrics"]
        self.cycles.labels(rec["series_id"]).inc()
        self.seconds.observe(m.get("duration_s", 0))
        if m.get("val_loss_before"):
            self.ratio.labels(rec["series_id"]).set(m["val_loss_after"] / m["val_loss_before"])
        self.seq.labels(rec["series_id"]).set(rec["seq"])


def cmd_worker(a) -> int:
    import logging
    import signal

    from .registry import Registry
    from .train import TrainConfig, finetune_batch
    from .worker import Worker, run_kafka

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    repo = _repo()
    models = Path(a.models_dir or repo / "models")
    reg = Registry(a.registry or models / "finetune-registry.sqlite")
    cfg = TrainConfig(device=a.device, trainable=a.trainable, epochs=a.epochs, threads=a.threads)
    w = Worker(reg, models, finetune_batch, cfg, metrics=_Metrics(a.metrics_port), keep_files=a.keep_files)
    stopping = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stopping.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stopping.update(flag=True))
    status = Path(a.status) if a.status else repo / "runs" / "logs" / "finetune-status.json"
    status.parent.mkdir(parents=True, exist_ok=True)
    runs = {r for r in a.run_id.split(",") if r}
    run_kafka(w, a.bootstrap, a.batch_topic, a.version_topic, a.group, status, lambda: stopping["flag"],
              run_ids=runs)
    return 0


def cmd_versions(a) -> int:
    """Versions trained for a run, from the registry (final_models.json comes from this)."""
    from .registry import Registry

    models = Path(a.models_dir or _repo() / "models")
    reg = Registry(a.registry or models / "finetune-registry.sqlite")
    vs = reg.versions(a.run_id)
    final: dict[str, dict] = {}
    for v in vs:
        final[v["series_id"]] = v
    out = {"run_id": a.run_id, "versions": vs,
           "final": {s: {k: v[k] for k in ("model_version", "seq", "uri", "batch_id", "created_at_ms")}
                     for s, v in final.items()},
           "attempts": {v["batch_id"]: reg.attempts(v["batch_id"]) for v in vs}}
    text = json.dumps(out, indent=1)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(text, encoding="utf-8")
    print(text)
    return 0


def cmd_wait(a) -> int:
    from .registry import Registry
    from .wait import wait

    repo = _repo()
    models = Path(a.models_dir or repo / "models")
    reg = Registry(a.registry or models / "finetune-registry.sqlite")
    out = Path(a.out) if a.out else repo / "runs" / "phase3" / a.run_id / "final_models.json"
    status = Path(a.status) if a.status else repo / "runs" / "logs" / "finetune-status.json"
    ms = None if (a.model_server or "").strip().lower() in ("", "none") else a.model_server
    return wait(a.run_id, a.bootstrap, reg, status, ms, out, a.batch_topic,
                a.quiet, a.timeout, log=lambda m: print(m, flush=True), worker_pid=a.worker_pid or None)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="calm-finetune")
    sub = ap.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("probe", help="time and memory of one fine-tune cycle")
    pr.add_argument("--series", default="WSD_94")
    pr.add_argument("--end", type=int, default=4096, help="batch ends before this index")
    pr.add_argument("--n", type=int, default=1024)
    pr.add_argument("--device", default="cpu")
    pr.add_argument("--trainable", default="all")
    pr.add_argument("--epochs", type=int, default=1)
    pr.add_argument("--threads", type=int, default=0)
    pr.add_argument("--keep", action="store_true")
    wk = sub.add_parser("worker", help="consume finetune.batches, train, publish model.versions")
    wk.add_argument("--bootstrap", default="localhost:19092")
    wk.add_argument("--batch-topic", default="finetune.batches")
    wk.add_argument("--version-topic", default="model.versions")
    wk.add_argument("--group", default="calm-finetune")
    wk.add_argument("--models-dir", default="")
    wk.add_argument("--registry", default="")
    wk.add_argument("--status", default="")
    wk.add_argument("--device", default="cpu")
    wk.add_argument("--trainable", default="all")
    wk.add_argument("--epochs", type=int, default=1)
    wk.add_argument("--threads", type=int, default=0)
    wk.add_argument("--metrics-port", type=int, default=8002)
    wk.add_argument("--run-id", default="", help="train only these runs' batches (comma-separated; empty = all)")
    wk.add_argument("--keep-files", type=int, default=0,
                    help="keep only the newest N model files per run and series (0 = keep all)")
    vs = sub.add_parser("versions", help="model versions trained for a run (JSON)")
    vs.add_argument("--run-id", required=True)
    vs.add_argument("--models-dir", default="")
    vs.add_argument("--registry", default="")
    vs.add_argument("--out", default="")
    wt = sub.add_parser("wait", help="Phase 3 run completion: all batches trained and final versions serving")
    wt.add_argument("--run-id", required=True)
    wt.add_argument("--bootstrap", default="localhost:19092")
    wt.add_argument("--batch-topic", default="finetune.batches")
    wt.add_argument("--model-server", default="http://127.0.0.1:8000", help="none = do not check what it serves")
    wt.add_argument("--models-dir", default="")
    wt.add_argument("--registry", default="")
    wt.add_argument("--status", default="")
    wt.add_argument("--out", default="")
    wt.add_argument("--quiet", type=float, default=30, help="seconds without a new batch")
    wt.add_argument("--timeout", type=float, default=3600)
    wt.add_argument("--worker-pid", type=int, default=0, help="exit with 4 as soon as this process is gone")
    a = ap.parse_args(argv)
    return {"probe": cmd_probe, "worker": cmd_worker, "versions": cmd_versions, "wait": cmd_wait}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
