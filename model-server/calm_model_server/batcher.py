"""Micro-batching: requests arriving within `linger_ms` (up to `max_batch`) share one
forward pass. Flink's async operator sends many small requests; the GPU wants batches."""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

import numpy as np


@dataclass
class _Item:
    context: np.ndarray
    horizon: int
    future: asyncio.Future
    enqueued: float = field(default_factory=time.perf_counter)


class Batcher:
    def __init__(self, forecaster, max_batch: int = 16, linger_ms: float = 20.0,
                 on_batch=None) -> None:
        self.forecaster = forecaster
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

    async def submit(self, context: np.ndarray, horizon: int) -> dict[str, np.ndarray]:
        if self._queue is None:
            raise RuntimeError("batcher not started")
        fut = asyncio.get_running_loop().create_future()
        await self._queue.put(_Item(np.asarray(context, dtype=np.float64), horizon, fut))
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
            # One forward pass per horizon present in the batch.
            for horizon in sorted({it.horizon for it in batch}):
                group = [it for it in batch if it.horizon == horizon]
                t0 = time.perf_counter()
                try:
                    out = await loop.run_in_executor(
                        None, lambda g=group, h=horizon: self.forecaster.forecast(
                            [it.context for it in g], horizon=h))
                except Exception as e:  # deliver the error to every waiter
                    for it in group:
                        if not it.future.done():
                            it.future.set_exception(e)
                    continue
                if self.on_batch:
                    self.on_batch(len(group), time.perf_counter() - t0)
                for i, it in enumerate(group):
                    if not it.future.done():
                        it.future.set_result({k: v[i] for k, v in out.items()})
