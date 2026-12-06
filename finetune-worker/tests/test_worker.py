import json
from pathlib import Path

import pytest

from calm_finetune.registry import Registry
from calm_finetune.worker import Worker


class FakeTrainer:
    def __init__(self, fail_on=None):
        self.calls, self.fail_on = [], fail_on

    def __call__(self, values, out, parent, cfg):
        self.calls.append((len(values), Path(out).name, parent))
        Path(out).parent.mkdir(parents=True, exist_ok=True)
        Path(out).write_bytes(b"partial")
        if self.fail_on and len(self.calls) in self.fail_on:
            raise RuntimeError("killed mid-train")
        return {"val_loss_before": 2.0, "val_loss_after": 1.0, "duration_s": 0.1,
                "config": {"epochs": 1, "device": "cpu", "trainable": "all"}}


def batch(end, series="s", run="r1"):
    return {"run_id": run, "series_id": series, "batch_id": f"{run}/{series}/{end}", "values": [0.0] * 8,
            "start_ts": end - 7, "end_ts": end, "mode": "window", "keep": 1, "replaced": 0,
            "base_model_version": "base"}


def make(tmp_path, trainer, published):
    return Worker(Registry(tmp_path / "reg.sqlite"), tmp_path / "models", trainer, publish=published.append)


def test_trains_once_and_versions_chain_per_series(tmp_path):
    published, t = [], FakeTrainer()
    w = make(tmp_path, t, published)
    r1 = w.handle(batch(100))
    r2 = w.handle(batch(200))
    other = w.handle(batch(100, series="x"))
    again = w.handle(batch(100))
    assert (r1["model_version"], r1["parent_version"], r2["model_version"], r2["parent_version"]) == \
        ("v1", "base", "v2", "v1")
    assert other["model_version"] == "v1"
    assert again["status"] == "already_trained" and len(t.calls) == 3
    assert t.calls[0][2] is None and t.calls[1][2] == r1["uri"]      # v2 starts from v1
    assert [p["model_version"] for p in published] == ["v1", "v2", "v1"]
    assert Path(r1["uri"]).name.startswith("timesfm_finetuned_") and r1["uri"].endswith(".pth")
    assert "published" not in published[0]


def test_crash_mid_training_retrains_the_batch_exactly_once(tmp_path):
    published = []
    w = make(tmp_path, FakeTrainer(fail_on={1}), published)
    with pytest.raises(RuntimeError):
        w.handle(batch(100))
    assert w.registry.done("r1/s/100") is None and len(list((tmp_path / "models").rglob("*.pth"))) == 1
    # restart: a new worker on the same registry
    t2 = FakeTrainer()
    w2 = make(tmp_path, t2, published)
    assert len(w2.cleanup_orphans()) == 1
    rec = w2.handle(batch(100))
    w2.handle(batch(100))                     # the redelivered message
    assert rec["model_version"] == "v1" and len(t2.calls) == 1
    attempts = w2.registry.attempts("r1/s/100")
    assert [a["outcome"] for a in attempts] == ["error", "ok"]
    assert len(w2.registry.versions("r1")) == 1 and len(published) == 1


def test_a_killed_attempt_leaves_no_version_and_is_retrained_once(tmp_path):
    reg = Registry(tmp_path / "reg.sqlite")
    reg.start_attempt("r1/s/100")             # the process died here: never finished
    reg.close()
    published, t = [], FakeTrainer()
    w = make(tmp_path, t, published)
    w.handle(batch(100))
    w.handle(batch(100))
    assert len(t.calls) == 1
    assert [a["outcome"] for a in w.registry.attempts("r1/s/100")] == [None, "ok"]


def test_crash_after_recording_republishes_instead_of_retraining(tmp_path):
    published, t = [], FakeTrainer()

    def flaky(rec):
        raise ConnectionError("broker down")

    w = Worker(Registry(tmp_path / "reg.sqlite"), tmp_path / "models", t, publish=flaky)
    with pytest.raises(ConnectionError):
        w.handle(batch(100))
    w2 = make(tmp_path, t, published)
    assert w2.cleanup_orphans() == []        # the file belongs to a recorded version
    assert w2.republish_pending() == 1 and published[0]["model_version"] == "v1"
    assert w2.handle(batch(100))["status"] == "already_trained"
    assert len(t.calls) == 1 and w2.registry.unpublished() == []


def test_keep_files_prunes_all_but_the_newest(tmp_path):
    published = []
    w = Worker(Registry(tmp_path / "reg.sqlite"), tmp_path / "models", FakeTrainer(),
               publish=published.append, keep_files=1)
    r1 = w.handle(batch(100))
    r2 = w.handle(batch(200))
    other = w.handle(batch(100, series="x"))
    r3 = w.handle(batch(300))
    assert not Path(r1["uri"]).exists() and not Path(r2["uri"]).exists()
    assert Path(r3["uri"]).exists() and Path(other["uri"]).exists()      # other series untouched
    assert [v["model_version"] for v in w.registry.versions("r1") if v["series_id"] == "s"] == ["v1", "v2", "v3"]
    assert w.cleanup_orphans() == []                                      # nothing left to clean


def test_keep_files_zero_keeps_everything(tmp_path):
    w = Worker(Registry(tmp_path / "reg.sqlite"), tmp_path / "models", FakeTrainer(), publish=lambda r: None)
    a, b = w.handle(batch(100)), w.handle(batch(200))
    assert Path(a["uri"]).exists() and Path(b["uri"]).exists()


def test_wait_returns_4_when_the_worker_is_gone(tmp_path, monkeypatch):
    import sys
    import types

    from calm_finetune import wait as wait_mod

    class FakeMsg:
        def __init__(self, v):
            self.v = v

        def error(self):
            return None

        def value(self):
            return self.v

    msgs = [FakeMsg(json.dumps({"run_id": "r1", "batch_id": "r1/s/100", "series_id": "s"}).encode())]

    class FakeConsumer:
        def __init__(self, conf):
            pass

        def subscribe(self, topics):
            pass

        def poll(self, t):
            return msgs.pop() if msgs else None

        def close(self):
            pass

    monkeypatch.setitem(sys.modules, "confluent_kafka", types.SimpleNamespace(Consumer=FakeConsumer))
    status = tmp_path / "status.json"
    status.write_text(json.dumps({"state": "training"}))
    rc = wait_mod.wait("r1", "x", Registry(tmp_path / "reg.sqlite"), status, None, tmp_path / "out.json",
                       quiet_s=0, timeout_s=30, poll_s=0.2, log=lambda m: None, worker_pid=123, alive=lambda pid: False)
    assert rc == 4 and json.loads((tmp_path / "out.json").read_text())["complete"] is False


def test_pid_alive_for_this_process():
    import os

    from calm_finetune.wait import pid_alive
    assert pid_alive(os.getpid())


def test_wait_returns_5_when_the_topic_lost_trained_batches(tmp_path, monkeypatch):
    import sys
    import types

    from calm_finetune import wait as wait_mod

    class FakeConsumer:            # the topic is empty: the broker lost its data
        def __init__(self, conf):
            pass

        def subscribe(self, topics):
            pass

        def poll(self, t):
            return None

        def close(self):
            pass

    monkeypatch.setitem(sys.modules, "confluent_kafka", types.SimpleNamespace(Consumer=FakeConsumer))
    reg = Registry(tmp_path / "reg.sqlite")
    w = Worker(reg, tmp_path / "models", FakeTrainer(), publish=lambda r: None)
    w.handle(batch(100))            # a version exists for r1/s/100, but the topic no longer has the batch
    status = tmp_path / "status.json"
    status.write_text(json.dumps({"state": "idle"}))
    rc = wait_mod.wait("r1", "x", reg, status, None, tmp_path / "out.json", quiet_s=0, timeout_s=30,
                       poll_s=0.2, log=lambda m: None)
    assert rc == 5 and json.loads((tmp_path / "out.json").read_text())["complete"] is False
