"""Runs the real timesfm==1.3.0 code path with randomly initialised weights (no download).

Opt-in because it builds the full 200M-parameter model: set CALM_TEST_TIMESFM=1.
It checks the wrapper's wiring (hparams, checkpoint loading, output layout), not accuracy.
"""
import os

import numpy as np
import pytest

pytestmark = pytest.mark.skipif(os.environ.get("CALM_TEST_TIMESFM") != "1",
                                reason="set CALM_TEST_TIMESFM=1 to run")


@pytest.fixture(scope="module")
def random_ckpt(tmp_path_factory):
    torch = pytest.importorskip("torch")
    ppd = pytest.importorskip("timesfm.pytorch_patched_decoder")
    from timesfm.timesfm_base import TimesFmHparams

    hp = TimesFmHparams()
    cfg = ppd.TimesFMConfig(
        num_layers=hp.num_layers, num_heads=hp.num_heads, hidden_size=hp.model_dims,
        intermediate_size=hp.model_dims, patch_len=hp.input_patch_len,
        horizon_len=hp.output_patch_len, head_dim=hp.model_dims // hp.num_heads,
        quantiles=hp.quantiles, use_positional_embedding=hp.use_positional_embedding)
    torch.manual_seed(0)
    path = tmp_path_factory.mktemp("ckpt") / "torch_model.ckpt"
    state = ppd.PatchedTimeSeriesDecoder(cfg).state_dict()
    # self_attn.scaling is allocated with torch.empty (real checkpoints overwrite it), so a
    # randomly initialised model holds garbage there. Zero it so the forward pass is finite.
    for name, t in state.items():
        if name.endswith("self_attn.scaling"):
            t.zero_()
    torch.save(state, path)
    return str(path)


def test_forecaster_output_layout(random_ckpt):
    from calm_bench.timesfm_wrapper import QUANTILE_KEYS, TimesFMForecaster

    fc = TimesFMForecaster(checkpoint_path=random_ckpt, device="cpu", batch_size=4)
    rng = np.random.default_rng(0)
    contexts = [rng.standard_normal(512), rng.standard_normal(100), rng.standard_normal(700)]
    out = fc.forecast(contexts, horizon=128)
    for k in ("point", "mean", *QUANTILE_KEYS):
        assert out[k].shape == (3, 128), k
        assert np.isfinite(out[k]).all(), k
    q = np.stack([out[k] for k in QUANTILE_KEYS], axis=2)
    assert (np.diff(q, axis=2) >= 0).all()
    np.testing.assert_array_equal(out["point"], out["q50"])
    assert fc.forecast(contexts[:1], horizon=32)["q20"].shape == (1, 32)
    d = fc.describe()
    assert d["timesfm_version"] == "1.3.0" and d["device"] == "cpu"


def test_baseline_with_timesfm(random_ckpt):
    from calm_bench.baseline import BaselineConfig, run_series
    from calm_bench.series import Series
    from calm_bench.timesfm_wrapper import TimesFMForecaster

    n = 1500
    v = np.sin(np.arange(n) / 8.0)
    lab = np.zeros(n, dtype=np.int8); lab[1300] = 1; v[1300] += 3
    fc = TimesFMForecaster(checkpoint_path=random_ckpt, device="cpu", batch_size=4)
    result, arrays = run_series(Series("syn", v, lab), fc, BaselineConfig())
    assert result["n_test"] == 300 and result["n_windows"] == 3
    assert len(arrays["q80"]) == 300
