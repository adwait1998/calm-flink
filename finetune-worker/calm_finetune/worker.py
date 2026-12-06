"""The fine-tune worker loop (plan §7.2): one batch at a time from finetune.batches; start from the
latest version of that run and series, else the base model; train (calm_finetune.train); save
models/<run>/<series>/timesfm_finetuned_<timestamp>.pth (paper §3.6 naming); record it; publish it
on model.versions; then commit the Kafka offset.

Crash safety: a batch is "done" once its version row is in the registry. A crash before that
retrains the batch once on restart (the half-written file is an orphan and is deleted); a crash
after it re-publishes the same version instead of training again; a redelivered message is
skipped. Version numbers are per run and series: v1, v2, ... in batch order.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from .registry import Registry

log = logging.getLogger("calm_finetune")


def _safe(s: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in s)


class Worker:
    def __init__(self, registry: Registry, models_dir: str | Path, trainer: Callable, cfg=None,
                 publish: Callable[[dict], None] | None = None, base_checkpoint: str | None = None,
                 metrics=None, keep_files: int = 0) -> None:
        self.registry = registry
        self.models_dir = Path(models_dir)
        self.trainer = trainer            # trainer(values, out_path, parent_checkpoint, cfg) -> metrics dict
        self.cfg = cfg
        self.publish = publish or (lambda rec: None)
        self.base_checkpoint = base_checkpoint
        self.metrics = metrics
        self.keep_files = keep_files      # newest model files to keep per run and series; 0 = all
        self.trained = 0
        self.skipped = 0

    def cleanup_orphans(self) -> list[Path]:
        """Model files no version refers to: left by a crash mid-training or mid-save."""
        if not self.models_dir.exists():
            return []
        keep = {str(Path(u).resolve()) for u in self.registry.uris()}
        gone = []
        for f in list(self.models_dir.rglob("timesfm_finetuned_*.pth*")):
            if str(f.resolve()) not in keep:
                f.unlink(missing_ok=True)
                gone.append(f)
        return gone

    def prune(self, run_id: str, series_id: str) -> list[str]:
        """Delete the files of all but the newest `keep_files` versions of this run and series. The
        newest is the parent of the next fine-tune and the final model; older ones are needed by
        nothing (their metrics stay in the registry). Best effort: a file the model server is still
        reading cannot be deleted on Windows, so it is tried again after the next version."""
        if self.keep_files <= 0:
            return []
        vs = [v for v in self.registry.versions(run_id) if v["series_id"] == series_id]
        gone = []
        for v in vs[:-self.keep_files]:
            f = Path(v["uri"])
            try:
                if f.exists():
                    f.unlink()
                    gone.append(str(f))
            except OSError:
                pass
        return gone

    def republish_pending(self) -> int:
        n = 0
        for rec in self.registry.unpublished():
            self._publish(rec)
            n += 1
        return n

    def _publish(self, rec: dict) -> None:
        self.publish({k: v for k, v in rec.items() if k != "published"})
        self.registry.mark_published(rec["batch_id"])

    def handle(self, batch: dict) -> dict:
        """Train on one batch unless it was trained before. Returns the version record."""
        bid = batch["batch_id"]
        prev = self.registry.done(bid)
        if prev is not None:
            self.skipped += 1
            if not prev["published"]:
                self._publish(prev)
            return {**prev, "status": "already_trained"}
        run, series = batch["run_id"], batch["series_id"]
        parent = self.registry.latest(run, series)
        seq = (parent["seq"] if parent else 0) + 1
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")[:-3] + "Z"
        out = self.models_dir / _safe(run) / _safe(series) / f"timesfm_finetuned_{stamp}.pth"
        attempt = self.registry.start_attempt(bid)
        t0 = time.time()
        try:
            m = self.trainer(batch["values"], out, parent["uri"] if parent else self.base_checkpoint, self.cfg)
        except Exception as e:
            self.registry.finish_attempt(attempt, "error", f"{type(e).__name__}: {e}"[:500])
            raise
        rec = {
            "run_id": run, "series_id": series, "model_version": f"v{seq}", "seq": seq,
            "parent_version": parent["model_version"] if parent else "base",
            "batch_id": bid, "uri": str(out.resolve()), "created_at_ms": int(time.time() * 1000),
            "start_ts": batch.get("start_ts"), "end_ts": batch.get("end_ts"), "mode": batch.get("mode"),
            "batch_keep": batch.get("keep"), "batch_replaced": batch.get("replaced"),
            "trained_from_model_version": batch.get("base_model_version"),
            "metrics": {**{k: v for k, v in m.items() if k not in ("config", "artifact")},
                        "epochs": (m.get("config") or {}).get("epochs"),
                        "device": (m.get("config") or {}).get("device"),
                        "trainable": (m.get("config") or {}).get("trainable"),
                        "train_points": len(batch["values"]), "wall_s": round(time.time() - t0, 2)},
        }
        self.registry.record(rec)                     # the batch is now done
        self.registry.finish_attempt(attempt, "ok")
        self._publish(rec)
        self.trained += 1
        self.prune(run, series)
        if self.metrics:
            self.metrics.cycle(rec)
        return {**rec, "status": "trained"}


def run_kafka(worker: Worker, bootstrap: str, batch_topic: str = "finetune.batches",
              version_topic: str = "model.versions", group: str = "calm-finetune",
              status_path: Path | None = None, stop: Callable[[], bool] = lambda: False,
              max_attempts: int = 3, run_ids: set[str] | None = None) -> None:
    from confluent_kafka import Consumer, Producer, TopicPartition

    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all"})

    def publish(rec: dict) -> None:
        producer.produce(version_topic, key=f"{rec['run_id']}/{rec['series_id']}".encode(),
                         value=json.dumps(rec).encode())
        if producer.flush(30) != 0:
            raise RuntimeError("model.versions publish did not complete")

    worker.publish = publish
    removed = worker.cleanup_orphans()
    if removed:
        log.info("removed %d orphaned model files", len(removed))
    log.info("re-published %d versions", worker.republish_pending())
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "max.poll.interval.ms": 1_800_000})
    consumer.subscribe([batch_topic])

    last = {"body": None, "at": 0.0}

    def status(state: str, **kw) -> None:
        """Best effort: never let the status file stop the worker. Windows refuses to replace a
        file another process has open (a launcher reading it), so retry briefly, then give up."""
        if status_path is None:
            return
        body = {"state": state, "trained": worker.trained, "skipped": worker.skipped, **kw}
        if body == last["body"] and time.monotonic() - last["at"] < 5:
            return                       # unchanged: refresh at most every 5 s
        text = json.dumps({**body, "updated": datetime.now(timezone.utc).isoformat(timespec="seconds")})
        tmp = status_path.with_name(status_path.name + ".tmp")
        for _ in range(40):
            try:
                tmp.write_text(text, encoding="utf-8")
                tmp.replace(status_path)
                last.update(body=body, at=time.monotonic())
                return
            except OSError:
                time.sleep(0.05)
        log.warning("could not update %s", status_path)

    status("idle")
    try:
        while not stop():
            m = consumer.poll(1.0)
            if m is None:
                status("idle")
                continue
            if m.error():
                log.warning("kafka: %s", m.error())
                continue
            batch = json.loads(m.value())
            bid = batch.get("batch_id", "?")
            if run_ids and batch.get("run_id") not in run_ids:
                log.info("%s: another run, skipped", bid)
                consumer.commit(message=m, asynchronous=False)
                continue
            if worker.registry.failed(bid):
                consumer.commit(message=m, asynchronous=False)
                continue
            status("training", batch_id=bid, series_id=batch.get("series_id"))
            try:
                rec = worker.handle(batch)
                log.info("%s: %s %s", bid, rec["status"], rec["model_version"])
            except Exception as e:  # noqa: BLE001
                n = len(worker.registry.attempts(bid))
                log.exception("%s: attempt %d failed", bid, n)
                if n < max_attempts:
                    consumer.seek(TopicPartition(m.topic(), m.partition(), m.offset()))
                    time.sleep(5)
                    continue
                worker.registry.mark_failed(bid, f"{type(e).__name__}: {e}"[:500])
            consumer.commit(message=m, asynchronous=False)
    finally:
        status("stopped")
        consumer.close()
        producer.flush(10)
