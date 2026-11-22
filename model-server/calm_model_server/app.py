"""FastAPI forecast service.

POST /forecast  {run_id?, series_id, context: [float], horizon, model_version_hint?}
                -> {series_id, model_version, point, mean, q10..q90}  (+ header X-Served-Version)
GET  /health, /model/version?run_id=..&series_id=.., /models, /metrics (Prometheus)
POST /model/apply  a model.versions record (what the Kafka watcher does; for tests and operators)

Config (env): CALM_FORECASTER=timesfm|naive, CALM_DEVICE=cuda|cpu, CALM_MAX_BATCH (16),
CALM_LINGER_MS (20), CALM_CONTEXT_LEN (512), CALM_HORIZON_LEN (128), CALM_CHECKPOINT.
Phase 3: CALM_VERSIONS_BOOTSTRAP (e.g. localhost:19092; empty = no watcher), CALM_VERSIONS_TOPIC
(model.versions), CALM_VERSIONS_RUN_ID (load only these runs' versions, comma-separated; empty = all),
CALM_MAX_SERIES_MODELS (2 fine-tuned models on the device at once).
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

import numpy as np
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

from calm_bench.timesfm_wrapper import QUANTILE_KEYS, make_forecaster

from .batcher import Batcher
from .registry import BASE_VERSION, Registry, TimesFMLoader, VersionWatcher

REQUESTS = Counter("calm_forecast_requests_total", "Forecast requests", ["status"])
LATENCY = Histogram("calm_forecast_request_seconds", "Request latency incl. queueing",
                    buckets=(.005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10))
BATCH = Histogram("calm_forecast_batch_size", "Contexts per forward pass",
                  buckets=(1, 2, 4, 8, 12, 16, 24, 32))
FORWARD = Histogram("calm_forecast_forward_seconds", "Forward pass time",
                    buckets=(.005, .01, .02, .05, .1, .2, .5, 1, 2, 5))
SWAPS = Counter("calm_model_swaps_total", "Fine-tuned model versions loaded", ["kind"])
SWAP_LOAD = Histogram("calm_model_swap_load_seconds", "Time to load a version and swap it in",
                      buckets=(.1, .25, .5, 1, 2, 5, 10, 20, 60))
SWAP_READY = Histogram("calm_model_publish_to_ready_seconds", "model.versions publish -> serving",
                       buckets=(.5, 1, 2, 5, 10, 20, 60, 120, 300))
SWAP_FIRST = Histogram("calm_model_publish_to_first_forecast_seconds",
                       "model.versions publish -> first forecast served with it",
                       buckets=(.5, 1, 2, 5, 10, 20, 60, 120, 300))
SERVING = Gauge("calm_model_serving_seq", "Model version number serving each series (0 = base)", ["series_id"])
HINT_AHEAD = Counter("calm_forecast_hint_ahead_total", "Requests whose hint named a version not serving yet")
VERSION_ERRORS = Counter("calm_model_version_errors_total", "model.versions records that failed to load")


class _SwapMetrics:
    def swap(self, kind, load_s, publish_to_ready_s, series_id=None, seq=None):
        SWAPS.labels(kind).inc()
        if series_id is not None:
            SERVING.labels(series_id).set(seq)
        SWAP_LOAD.observe(load_s)
        if publish_to_ready_s is not None:
            SWAP_READY.observe(publish_to_ready_s)

    def first_serve(self, s):
        SWAP_FIRST.observe(s)


class ForecastRequest(BaseModel):
    run_id: str | None = None
    series_id: str
    context: list[float] = Field(min_length=1)
    horizon: int = Field(default=128, ge=1, le=512)
    model_version_hint: str | None = None


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def create_app(forecaster=None, loader=None) -> FastAPI:
    state: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        fc = forecaster
        ld = loader
        if fc is None:
            kind = os.environ.get("CALM_FORECASTER", "timesfm")
            kw = {"context_len": _env_int("CALM_CONTEXT_LEN", 512),
                  "horizon_len": _env_int("CALM_HORIZON_LEN", 128)}
            if kind == "timesfm":
                kw.update(device=os.environ.get("CALM_DEVICE"),
                          checkpoint_path=os.environ.get("CALM_CHECKPOINT") or None)
            fc = make_forecaster(kind, **kw)
            if kind == "timesfm" and ld is None:
                ld = TimesFMLoader(device=fc.device, context_len=kw["context_len"],
                                   horizon_len=kw["horizon_len"])
        registry = Registry(fc, ld, max_models=_env_int("CALM_MAX_SERIES_MODELS", 2),
                            metrics=_SwapMetrics())
        batcher = Batcher(max_batch=_env_int("CALM_MAX_BATCH", 16),
                          linger_ms=float(os.environ.get("CALM_LINGER_MS", 20)),
                          on_batch=lambda n, s: (BATCH.observe(n), FORWARD.observe(s)), registry=registry)
        await batcher.start()
        watcher = None
        bootstrap = os.environ.get("CALM_VERSIONS_BOOTSTRAP", "")
        if bootstrap and ld is not None:
            runs = {r for r in os.environ.get("CALM_VERSIONS_RUN_ID", "").split(",") if r}
            watcher = VersionWatcher(registry, bootstrap, os.environ.get("CALM_VERSIONS_TOPIC", "model.versions"),
                                     on_error=lambda e: VERSION_ERRORS.inc(), run_ids=runs)
            watcher.start()
        state.update(forecaster=fc, batcher=batcher, registry=registry, watcher=watcher)
        yield
        if watcher:
            watcher.stop()
        await batcher.stop()

    app = FastAPI(title="calm-model-server", lifespan=lifespan)

    @app.get("/health")
    def health():
        fc = state["forecaster"]
        w = state.get("watcher")
        return {"status": "ok", **fc.describe(), "series_models": len(state["registry"].loaded()),
                "version_watcher": None if w is None else {"alive": w.is_alive(), "applied": w.applied}}

    @app.get("/model/version")
    def model_version(series_id: str = "", run_id: str | None = None):
        return state["registry"].version(run_id, series_id)

    @app.get("/models")
    def models():
        return {"base": BASE_VERSION, "series": state["registry"].loaded()}

    @app.post("/model/apply")
    async def model_apply(rec: dict):
        import asyncio
        try:
            applied = await asyncio.get_running_loop().run_in_executor(None, state["registry"].apply, rec)
        except Exception as e:
            VERSION_ERRORS.inc()
            raise HTTPException(400, f"could not apply version: {type(e).__name__}: {e}")
        return {"applied": applied, **state["registry"].version(rec.get("run_id"), rec.get("series_id", ""))}

    @app.post("/forecast")
    async def forecast(req: ForecastRequest, response: Response):
        with LATENCY.time():
            ctx = np.asarray(req.context, dtype=np.float64)
            if not np.isfinite(ctx).all():
                REQUESTS.labels("bad_request").inc()
                raise HTTPException(400, "context contains NaN or inf")
            try:
                out = await state["batcher"].submit(ctx, req.horizon, req.run_id, req.series_id)
            except Exception as e:
                REQUESTS.labels("error").inc()
                raise HTTPException(500, f"forecast failed: {type(e).__name__}: {e}")
        REQUESTS.labels("ok").inc()
        served = out["model_version"]
        if req.model_version_hint and req.model_version_hint != served:
            HINT_AHEAD.inc()
        response.headers["X-Served-Version"] = served
        body = {"series_id": req.series_id, "model_version": served,
                "point": out["point"].tolist(), "mean": out["mean"].tolist()}
        body.update({k: out[k].tolist() for k in QUANTILE_KEYS})
        return body

    @app.get("/metrics")
    def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    import uvicorn

    uvicorn.run(create_app(), host=os.environ.get("CALM_HOST", "0.0.0.0"),
                port=_env_int("CALM_PORT", 8000), log_level="info")


if __name__ == "__main__":
    main()
