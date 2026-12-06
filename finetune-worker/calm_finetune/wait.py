"""Run completion for Phase 3 (plan §7.4): wait until every batch Flink emitted for the run has been
trained (or given up on), no new batch has appeared for a while, the worker is idle, and the model
server serves each series' final version. Then write final_models.json."""
from __future__ import annotations

import json
import os
import time
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from .registry import Registry


def pid_alive(pid: int) -> bool:
    """True while the process runs. On Windows os.kill(pid, 0) would terminate it, so ask with
    OpenProcess + GetExitCodeProcess (259 = STILL_ACTIVE)."""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        k = ctypes.WinDLL("kernel32", use_last_error=True)
        k.OpenProcess.restype = wintypes.HANDLE
        k.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        k.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        k.CloseHandle.argtypes = [wintypes.HANDLE]
        h = k.OpenProcess(0x1000, False, pid)            # PROCESS_QUERY_LIMITED_INFORMATION
        if not h:
            return False
        try:
            code = wintypes.DWORD()
            return bool(k.GetExitCodeProcess(h, ctypes.byref(code))) and code.value == 259
        finally:
            k.CloseHandle(h)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _served(model_server: str, run_id: str, series_id: str) -> dict:
    q = urllib.parse.urlencode({"run_id": run_id, "series_id": series_id})
    with urllib.request.urlopen(f"{model_server.rstrip('/')}/model/version?{q}", timeout=10) as r:
        return json.load(r)


def wait(run_id: str, bootstrap: str, registry: Registry, status_path: Path, model_server: str | None,
         out: Path, batch_topic: str = "finetune.batches", quiet_s: float = 30, timeout_s: float = 3600,
         poll_s: float = 5, log=print, worker_pid: int | None = None, alive=pid_alive) -> int:
    """Returns 0 when complete, 3 on timeout, 4 as soon as the worker process (worker_pid) is gone
    with batches still to train, so the caller can restart it instead of waiting out the timeout,
    5 when the registry holds versions of this run whose batch the topic no longer has (the
    broker lost data, 2026-12-05): such a run is never complete."""
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"calm-wait-{uuid.uuid4()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([batch_topic])
    batches: dict[str, dict] = {}
    t0 = last_new = time.monotonic()
    next_log = 0.0
    ok = False
    gone = False
    lost = False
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
            unseen = {v["batch_id"] for v in registry.versions(run_id)} - set(batches)
            if quiet and unseen:
                log(f"  {len(unseen)} trained batches are missing from {batch_topic}: the topic lost data")
                lost = True
                break
            if quiet and len(done) == len(batches) and st.get("state") == "idle" and serving:
                ok = True
                break
            if worker_pid and not alive(worker_pid):
                log(f"  the fine-tune worker (pid {worker_pid}) is gone with {len(batches) - len(done)} batches left")
                gone = True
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
    return 0 if ok else 5 if lost else 4 if gone else 3
