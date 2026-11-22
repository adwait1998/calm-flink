"""Run completion for Phase 3 (plan §7.4): wait until every batch Flink emitted for the run has been
trained (or given up on), no new batch has appeared for a while, the worker is idle, and the model
server serves each series' final version. Then write final_models.json."""
from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from .registry import Registry


def _served(model_server: str, run_id: str, series_id: str) -> dict:
    q = urllib.parse.urlencode({"run_id": run_id, "series_id": series_id})
    with urllib.request.urlopen(f"{model_server.rstrip('/')}/model/version?{q}", timeout=10) as r:
        return json.load(r)


def wait(run_id: str, bootstrap: str, registry: Registry, status_path: Path, model_server: str | None,
         out: Path, batch_topic: str = "finetune.batches", quiet_s: float = 30, timeout_s: float = 3600,
         poll_s: float = 5, log=print) -> int:
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"calm-wait-{uuid.uuid4()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([batch_topic])
    batches: dict[str, dict] = {}
    t0 = last_new = time.monotonic()
    next_log = 0.0
    ok = False
    try:
        while time.monotonic() - t0 < timeout_s:
            deadline = time.monotonic() + poll_s
            while time.monotonic() < deadline:
                m = c.poll(0.5)
                if m is None or m.error():
                    continue
                b = json.loads(m.value())
                if b.get("run_id") == run_id and b["batch_id"] not in batches:
                    batches[b["batch_id"]] = {k: b.get(k) for k in ("series_id", "start_ts", "end_ts", "keep",
                                                                    "replaced", "base_model_version")}
                    last_new = time.monotonic()
            done = {bid for bid in batches if registry.done(bid) or registry.failed(bid)}
            try:
                st = json.loads(status_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                st = {"state": "?"}
            final = {}
            for v in registry.versions(run_id):
                final[v["series_id"]] = v
            serving = True
            if model_server and final:
                try:
                    serving = all(_served(model_server, run_id, s)["seq"] >= v["seq"] for s, v in final.items())
                except OSError:
                    serving = False
            quiet = time.monotonic() - last_new >= quiet_s
            if time.monotonic() >= next_log:
                log(f"  batches {len(done)}/{len(batches)} trained, worker {st.get('state')}, "
                    f"final versions {({s: v['model_version'] for s, v in final.items()})}, serving {serving}, "
                    f"quiet {int(time.monotonic() - last_new)} s")
                next_log = time.monotonic() + 30
            if quiet and len(done) == len(batches) and st.get("state") == "idle" and serving:
                ok = True
                break
    finally:
        c.close()
    versions = registry.versions(run_id)
    final = {}
    for v in versions:
        final[v["series_id"]] = v
    body = {"run_id": run_id, "complete": ok, "batches": batches,
            "final": {s: {k: v[k] for k in ("model_version", "seq", "uri", "batch_id", "created_at_ms")}
                      for s, v in final.items()},
            "versions": versions,
            "attempts": {bid: registry.attempts(bid) for bid in batches},
            "failed": [bid for bid in batches if registry.failed(bid)]}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(body, indent=1), encoding="utf-8")
    log(f"final_models.json: {len(batches)} batches, {len(versions)} versions, complete={ok}")
    return 0 if ok else 3
