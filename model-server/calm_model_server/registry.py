"""Per-series models (Phase 3, plan §7.3). The base model serves every series until a fine-tuned
version of that (run_id, series_id) is published on model.versions. A version is loaded off to the
side and swapped in under the series' lock, so the old model serves until the new one is ready;
updates copy weights into the series' existing model, so the GPU holds one copy per series.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

BASE_VERSION = "base"


@dataclass
class Entry:
    version: str
    seq: int
    forecaster: object
    published_ms: int = 0
    ready_ms: int = 0
    first_served: bool = False
    last_used: float = field(default_factory=time.monotonic)
    lock: threading.Lock = field(default_factory=threading.Lock)


class TimesFMLoader:
    """Loads saved state dicts (calm_finetune.train) for the TimesFM forecaster."""

    def __init__(self, **forecaster_kwargs) -> None:
        self.kw = forecaster_kwargs

    def new(self, uri: str):
        from calm_bench.timesfm_wrapper import TimesFMForecaster
        return TimesFMForecaster(checkpoint_path=uri, **self.kw)

    def update(self, forecaster, uri: str, lock: threading.Lock) -> None:
        import torch
        state = torch.load(uri, map_location="cpu", weights_only=True)    # slow part, unlocked
        with lock:
            forecaster._tfm._model.load_state_dict(state)
            forecaster.checkpoint_path = uri

    def release(self, forecaster) -> None:
        import gc

        import torch
        del forecaster
        gc.collect()
        if torch.cuda.is_available():
            torch.cuda.empty_cache()


class Registry:
    def __init__(self, base, loader=None, max_models: int = 2, metrics=None) -> None:
        self.base = base
        self.base_lock = threading.Lock()
        self.loader = loader
        self.max_models = max_models
        self.metrics = metrics            # object with swap(kind, load_s, publish_to_ready_s), first_serve(s)
        self._entries: dict[tuple[str, str], Entry] = {}
        self._mu = threading.Lock()

    def resolve(self, run_id: str | None, series_id: str):
        """(version, forecaster, lock, entry or None) for a request."""
        with self._mu:
            e = self._entries.get((run_id or "", series_id))
            if e is not None:
                e.last_used = time.monotonic()
                return e.version, e.forecaster, e.lock, e
        return BASE_VERSION, self.base, self.base_lock, None

    def served(self, entry: Entry | None) -> None:
        """Called after a forecast was served from entry (records publish -> first forecast)."""
        if entry is not None and not entry.first_served:
            entry.first_served = True
            if self.metrics and entry.published_ms:
                self.metrics.first_serve(max(0.0, time.time() - entry.published_ms / 1000))

    def version(self, run_id: str | None, series_id: str) -> dict:
        with self._mu:
            e = self._entries.get((run_id or "", series_id))
            if e is None:
                return {"run_id": run_id, "series_id": series_id, "model_version": BASE_VERSION, "seq": 0}
            return {"run_id": run_id, "series_id": series_id, "model_version": e.version, "seq": e.seq,
                    "uri": getattr(e.forecaster, "checkpoint_path", None), "ready_ms": e.ready_ms,
                    "first_served": e.first_served}

    def loaded(self) -> list[dict]:
        with self._mu:
            keys = list(self._entries)
        return [self.version(r, s) for r, s in keys]

    def apply(self, rec: dict) -> bool:
        """Load a model.versions record if it is newer than what serves that series."""
        if self.loader is None:
            raise RuntimeError("no model loader configured")
        key = (rec.get("run_id") or "", rec["series_id"])
        seq, version, uri = int(rec["seq"]), str(rec["model_version"]), str(rec["uri"])
        published_ms = int(rec.get("created_at_ms") or 0)
        with self._mu:
            cur = self._entries.get(key)
            if cur is not None and cur.seq >= seq:
                return False
        t0 = time.perf_counter()
        if cur is None:
            fc = self.loader.new(uri)
            evicted = []
            with self._mu:
                self._entries[key] = Entry(version, seq, fc, published_ms, int(time.time() * 1000))
                while len(self._entries) > self.max_models:
                    old = min((k for k in self._entries if k != key), key=lambda k: self._entries[k].last_used)
                    evicted.append(self._entries.pop(old))
            for e in evicted:
                with e.lock:
                    self.loader.release(e.forecaster)
            kind = "new"
        else:
            self.loader.update(cur.forecaster, uri, cur.lock)
            with self._mu:
                cur.version, cur.seq, cur.published_ms = version, seq, published_ms
                cur.ready_ms, cur.first_served = int(time.time() * 1000), False
            kind = "update"
        if self.metrics:
            self.metrics.swap(kind, time.perf_counter() - t0,
                              max(0.0, time.time() - published_ms / 1000) if published_ms else None,
                              key[1], seq)
        return True


class VersionWatcher(threading.Thread):
    """Consumes model.versions from the beginning and applies each record (its own consumer group,
    so it sees every version whatever the fine-tune worker or Flink have read)."""

    def __init__(self, registry: Registry, bootstrap: str, topic: str = "model.versions",
                 on_error=None, run_ids: set[str] | None = None) -> None:
        super().__init__(name="model-version-watcher", daemon=True)
        self.registry, self.bootstrap, self.topic = registry, bootstrap, topic
        self.on_error = on_error
        self.run_ids = run_ids or set()     # empty = every run
        self._stop = threading.Event()
        self.applied = 0

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        import json
        import uuid

        from confluent_kafka import Consumer

        c = Consumer({"bootstrap.servers": self.bootstrap, "group.id": f"model-server-{uuid.uuid4()}",
                      "auto.offset.reset": "earliest", "enable.auto.commit": False})
        c.subscribe([self.topic])
        try:
            while not self._stop.is_set():
                m = c.poll(1.0)
                if m is None or m.error():
                    continue
                try:
                    rec = json.loads(m.value())
                    if self.run_ids and rec.get("run_id") not in self.run_ids:
                        continue                  # another run's model: never load it
                    if self.registry.apply(rec):
                        self.applied += 1
                except Exception as e:  # noqa: BLE001 - a bad record must not stop the watcher
                    if self.on_error:
                        self.on_error(e)
        finally:
            c.close()
