"""Micro-batching: requests arriving within `linger_ms` (up to `max_batch`) share one
forward pass. Flink's async operator sends many small requests; the GPU wants batches.
Requests are grouped by the model that serves them (Phase 3: per-series fine-tuned models)."""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

import numpy as np

from .registry import Registry


@dataclass
class _Item:
    context: np.ndarray
    horizon: int
    future: asyncio.Future
    run_id: str | None = None
    series_id: str = ""
    enqueued: float = field(default_factory=time.perf_counter)


class Batcher:
    def __init__(self, forecaster=None, max_batch: int = 16, linger_ms: float = 20.0,
                 on_batch=None, registry: Registry | None = None) -> None:
        self.registry = registry or Registry(forecaster)
        self.forecaster = self.registry.base
        self.max_batch = max_batch
        self.linger = linger_ms / 1000.0
        self.on_batch = on_batch            # callback(batch_size, seconds) for metrics
        self._queue: asyncio.Queue[_Item] | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._queue = asyncio.Queue()
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def submit(self, context: np.ndarray, horizon: int, run_id: str | None = None,
                     series_id: str = "") -> dict:
        """Forecast arrays for one context, plus ``model_version``: the version that served it."""
        if self._queue is None:
            raise RuntimeError("batcher not started")
        fut = asyncio.get_running_loop().create_future()
        await self._queue.put(_Item(np.asarray(context, dtype=np.float64), horizon, fut, run_id, series_id))
        return await fut

    async def _run(self) -> None:
        assert self._queue is not None
        loop = asyncio.get_running_loop()
        while True:
            first = await self._queue.get()
            batch = [first]
            deadline = loop.time() + self.linger
            while len(batch) < self.max_batch:
                timeout = deadline - loop.time()
                if timeout <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self._queue.get(), timeout))
                except asyncio.TimeoutError:
                    break
            # One forward pass per (model, horizon) in the batch; series on the base model share one.
            groups: dict[tuple[int, int], tuple[str, object, object, object, list[_Item]]] = {}
            for it in batch:
                version, fc, lock, entry = self.registry.resolve(it.run_id, it.series_id)
                g = groups.setdefault((id(fc), it.horizon), (version, fc, lock, entry, []))
                g[4].append(it)
            for (_, horizon), (version, fc, lock, entry, group) in groups.items():
                t0 = time.perf_counter()

                def call(g=group, h=horizon, f=fc, lk=lock):
                    with lk:
                        return f.forecast([it.context for it in g], horizon=h)
                try:
                    out = await loop.run_in_executor(None, call)
                except Exception as e:  # deliver the error to every waiter
                    for it in group:
                        if not it.future.done():
                            it.future.set_exception(e)
                    continue
                if self.on_batch:
                    self.on_batch(len(group), time.perf_counter() - t0)
                self.registry.served(entry)
                for i, it in enumerate(group):
                    if not it.future.done():
                        res = {k: v[i] for k, v in out.items()}
                        res["model_version"] = version
                        it.future.set_result(res)
