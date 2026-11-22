import asyncio

import numpy as np
from fastapi.testclient import TestClient

from calm_bench.timesfm_wrapper import NaiveForecaster
from calm_model_server.app import create_app
from calm_model_server.batcher import Batcher
from calm_model_server.registry import Registry


class OffsetForecaster(NaiveForecaster):
    """Naive forecast + a constant, so each 'model' is recognisable in its output."""

    def __init__(self, offset=0.0):
        super().__init__()
        self.offset, self.checkpoint_path, self.calls = offset, None, []

    def forecast(self, contexts, horizon=None, freq=0):
        self.calls.append(len(contexts))
        return {k: v + self.offset for k, v in super().forecast(contexts, horizon, freq).items()}


class FakeLoader:
    """uri 'm+<offset>' -> a model adding <offset>."""

    def __init__(self):
        self.new_calls, self.updates, self.released = [], [], 0

    def new(self, uri):
        self.new_calls.append(uri)
        fc = OffsetForecaster(float(uri.split("+")[1]))
        fc.checkpoint_path = uri
        return fc

    def update(self, fc, uri, lock):
        with lock:
            fc.offset, fc.checkpoint_path = float(uri.split("+")[1]), uri
        self.updates.append(uri)

    def release(self, fc):
        self.released += 1


def rec(series, seq, offset, run="r1"):
    return {"run_id": run, "series_id": series, "model_version": f"v{seq}", "seq": seq,
            "uri": f"m+{offset}", "created_at_ms": 0}


def forecast(c, series, run="r1", hint=None):
    body = {"run_id": run, "series_id": series, "context": [1.0, 2.0, 3.0], "horizon": 4}
    if hint:
        body["model_version_hint"] = hint
    return c.post("/forecast", json=body)


def test_a_version_serves_only_its_run_and_series():
    loader = FakeLoader()
    with TestClient(create_app(OffsetForecaster(), loader)) as c:
        assert c.post("/model/apply", json=rec("s", 1, 100)).json()["applied"] is True
        r = forecast(c, "s")
        assert r.headers["X-Served-Version"] == "v1" and r.json()["q50"][0] == 103.0
        assert forecast(c, "other").json()["model_version"] == "base"
        assert forecast(c, "s", run="r2").json()["model_version"] == "base"
        v = c.get("/model/version", params={"run_id": "r1", "series_id": "s"}).json()
        assert (v["model_version"], v["seq"], v["first_served"]) == ("v1", 1, True)


def test_older_or_repeated_versions_are_ignored_and_updates_are_in_place():
    loader = FakeLoader()
    with TestClient(create_app(OffsetForecaster(), loader)) as c:
        c.post("/model/apply", json=rec("s", 2, 200))
        assert c.post("/model/apply", json=rec("s", 2, 999)).json()["applied"] is False
        assert c.post("/model/apply", json=rec("s", 1, 999)).json()["applied"] is False
        assert c.post("/model/apply", json=rec("s", 3, 300)).json()["applied"] is True
        assert loader.new_calls == ["m+200"] and loader.updates == ["m+300"]
        assert forecast(c, "s").json()["q50"][0] == 303.0


def test_hint_ahead_of_the_loaded_version_serves_what_is_loaded():
    with TestClient(create_app(OffsetForecaster(), FakeLoader())) as c:
        c.post("/model/apply", json=rec("s", 1, 100))
        r = forecast(c, "s", hint="v2")
        assert r.headers["X-Served-Version"] == "v1"
        assert "calm_forecast_hint_ahead_total 1.0" in c.get("/metrics").text
        assert "calm_model_swaps_total" in c.get("/metrics").text


def test_least_recently_used_series_model_is_evicted():
    loader = FakeLoader()
    base = OffsetForecaster()
    reg = Registry(base, loader, max_models=1)
    reg.apply(rec("a", 1, 100))
    reg.apply(rec("b", 1, 200))
    assert loader.released == 1
    assert reg.resolve("r1", "a")[0] == "base" and reg.resolve("r1", "b")[0] == "v1"


def test_base_series_share_a_forward_pass_and_fine_tuned_ones_get_their_own():
    base = OffsetForecaster()
    reg = Registry(base, FakeLoader())
    reg.apply(rec("tuned", 1, 100))
    tuned = reg.resolve("r1", "tuned")[1]

    async def go():
        b = Batcher(max_batch=16, linger_ms=50, registry=reg)
        await b.start()
        outs = await asyncio.gather(*[b.submit(np.array([1.0, 2.0]), 4, "r1", s)
                                      for s in ("x", "y", "z", "tuned", "tuned")])
        await b.stop()
        return outs

    outs = asyncio.run(go())
    assert [o["model_version"] for o in outs] == ["base"] * 3 + ["v1"] * 2
    assert base.calls == [3] and tuned.calls == [2]
    assert outs[3]["q50"][0] == 102.0
