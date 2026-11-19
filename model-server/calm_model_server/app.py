"""FastAPI forecast service.

POST /forecast  {series_id, context: [float], horizon, model_version_hint?}
                -> {series_id, model_version, point, mean, q10..q90}  (+ header X-Served-Version)
GET  /health, /model/version?series_id=..., /metrics (Prometheus)

Config (env): CALM_FORECASTER=timesfm|naive, CALM_DEVICE=cuda|cpu, CALM_MAX_BATCH (16),
CALM_LINGER_MS (20), CALM_CONTEXT_LEN (512), CALM_HORIZON_LEN (128), CALM_CHECKPOINT.
Phase 1 serves the base model only; per-series model versions arrive in Phase 3.
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager

import numpy as np
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from calm_bench.timesfm_wrapper import QUANTILE_KEYS, make_forecaster

from .batcher import Batcher

BASE_VERSION = "base"

REQUESTS = Counter("calm_forecast_requests_total", "Forecast requests", ["status"])
LATENCY = Histogram("calm_forecast_request_seconds", "Request latency incl. queueing",
                    buckets=(.005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10))
BATCH = Histogram("calm_forecast_batch_size", "Contexts per forward pass",
                  buckets=(1, 2, 4, 8, 12, 16, 24, 32))
FORWARD = Histogram("calm_forecast_forward_seconds", "Forward pass time",
                    buckets=(.005, .01, .02, .05, .1, .2, .5, 1, 2, 5))


class ForecastRequest(BaseModel):
    series_id: str
    context: list[float] = Field(min_length=1)
    horizon: int = Field(default=128, ge=1, le=512)
    model_version_hint: str | None = None


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def create_app(forecaster=None) -> FastAPI:
    state: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        fc = forecaster
        if fc is None:
            kind = os.environ.get("CALM_FORECASTER", "timesfm")
            kw = {"context_len": _env_int("CALM_CONTEXT_LEN", 512),
                  "horizon_len": _env_int("CALM_HORIZON_LEN", 128)}
            if kind == "timesfm":
                kw.update(device=os.environ.get("CALM_DEVICE"),
                          checkpoint_path=os.environ.get("CALM_CHECKPOINT") or None)
            fc = make_forecaster(kind, **kw)
        batcher = Batcher(fc, max_batch=_env_int("CALM_MAX_BATCH", 16),
                          linger_ms=float(os.environ.get("CALM_LINGER_MS", 20)),
                          on_batch=lambda n, s: (BATCH.observe(n), FORWARD.observe(s)))
        await batcher.start()
        state.update(forecaster=fc, batcher=batcher)
        yield
        await batcher.stop()

    app = FastAPI(title="calm-model-server", lifespan=lifespan)

    @app.get("/health")
    def health():
        fc = state["forecaster"]
        return {"status": "ok", **fc.describe()}

    @app.get("/model/version")
    def model_version(series_id: str = ""):
        return {"series_id": series_id, "model_version": BASE_VERSION}

    @app.post("/forecast")
    async def forecast(req: ForecastRequest, response: Response):
        with LATENCY.time():
            ctx = np.asarray(req.context, dtype=np.float64)
            if not np.isfinite(ctx).all():
                REQUESTS.labels("bad_request").inc()
                raise HTTPException(400, "context contains NaN or inf")
            try:
                out = await state["batcher"].submit(ctx, req.horizon)
            except Exception as e:
                REQUESTS.labels("error").inc()
                raise HTTPException(500, f"forecast failed: {type(e).__name__}: {e}")
        REQUESTS.labels("ok").inc()
        response.headers["X-Served-Version"] = BASE_VERSION
        body = {"series_id": req.series_id, "model_version": BASE_VERSION,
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
