import asyncio

import httpx
import numpy as np
import pytest
from fastapi.testclient import TestClient

from calm_bench.timesfm_wrapper import QUANTILE_KEYS, NaiveForecaster
from calm_model_server.app import create_app
from calm_model_server.batcher import Batcher


class CountingForecaster(NaiveForecaster):
    def __init__(self):
        super().__init__()
        self.calls = []

    def forecast(self, contexts, horizon=None, freq=0):
        self.calls.append(len(contexts))
        return super().forecast(contexts, horizon, freq)


def test_health_and_version():
    with TestClient(create_app(NaiveForecaster())) as c:
        assert c.get("/health").json()["forecaster"] == "naive"
        assert c.get("/model/version", params={"series_id": "WSD_94"}).json()["model_version"] == "base"


def test_forecast_shape_and_header():
    with TestClient(create_app(NaiveForecaster())) as c:
        r = c.post("/forecast", json={"series_id": "s", "context": [1.0, 2.0, 3.0], "horizon": 32})
        assert r.status_code == 200 and r.headers["X-Served-Version"] == "base"
        body = r.json()
        for k in ("point", "mean", *QUANTILE_KEYS):
            assert len(body[k]) == 32
        assert body["q50"][0] == 3.0            # naive: last value


def test_forecast_validation():
    with TestClient(create_app(NaiveForecaster())) as c:
        assert c.post("/forecast", json={"series_id": "s", "context": []}).status_code == 422
        assert c.post("/forecast", json={"series_id": "s", "context": [1.0], "horizon": 0}).status_code == 422


def test_metrics_exposed():
    with TestClient(create_app(NaiveForecaster())) as c:
        c.post("/forecast", json={"series_id": "s", "context": [1.0, 2.0]})
        text = c.get("/metrics").text
        assert "calm_forecast_requests_total" in text and "calm_forecast_batch_size" in text


def test_batcher_groups_concurrent_requests():
    fc = CountingForecaster()

    async def go():
        b = Batcher(fc, max_batch=8, linger_ms=50)
        await b.start()
        outs = await asyncio.gather(*[b.submit(np.array([float(i), float(i)]), 16) for i in range(8)])
        await b.stop()
        return outs

    outs = asyncio.run(go())
    assert fc.calls == [8]                                # one forward pass for all 8
    assert [o["q50"][0] for o in outs] == [float(i) for i in range(8)]   # results routed back


def test_batcher_respects_max_batch_and_horizons():
    fc = CountingForecaster()

    async def go():
        b = Batcher(fc, max_batch=4, linger_ms=50)
        await b.start()
        reqs = [b.submit(np.array([1.0, 2.0]), 16 if i % 2 else 32) for i in range(8)]
        outs = await asyncio.gather(*reqs)
        await b.stop()
        return outs

    outs = asyncio.run(go())
    assert sum(fc.calls) == 8 and max(fc.calls) <= 4
    assert {len(o["q50"]) for o in outs} == {16, 32}


def test_forecaster_error_propagates():
    class Boom(NaiveForecaster):
        def forecast(self, *a, **k):
            raise RuntimeError("gpu on fire")

    with TestClient(create_app(Boom())) as c:
        r = c.post("/forecast", json={"series_id": "s", "context": [1.0]})
        assert r.status_code == 500 and "gpu on fire" in r.json()["detail"]
