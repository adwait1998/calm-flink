import csv
import json

import numpy as np
import pytest

from calm_bench import baseline as B
from calm_bench.compare import compare
from calm_bench.series import Series
from calm_bench.timesfm_wrapper import QUANTILE_KEYS, NaiveForecaster, postprocess
from conftest import make_values


def test_scoring_windows_cover_test_once():
    for n, split, stride in [(100, 80, 8), (100, 80, 128), (1000, 800, 128), (1001, 800, 7)]:
        for align in ("split", "grid"):
            wins = B.scoring_windows(n, split, stride, align)
            covered = np.concatenate([np.arange(max(s, split), e) for s, e in wins])
            np.testing.assert_array_equal(covered, np.arange(split, n))
            assert all(e - s <= stride for s, e in wins)
            assert wins[0][0] <= split
    assert B.scoring_windows(100, 80, 128, "split") == [(80, 100)]
    assert B.scoring_windows(100, 80, 128, "grid") == [(0, 100)]
    assert B.scoring_windows(10, 10, 4) == []


def test_grid_windows():
    # split not on the grid: first window starts at the previous multiple of stride
    wins = B.scoring_windows(1000, 805, 128, "grid")
    assert wins[0] == (768, 896) and wins[-1][1] == 1000
    assert all(s % 128 == 0 for s, _ in wins)
    # split on the grid: identical to split alignment
    assert B.scoring_windows(1000, 768, 128, "grid") == B.scoring_windows(1000, 768, 128, "split")


def test_grid_scores_each_test_point_once_with_grid_context():
    v = np.arange(2000, dtype=float)
    rec = Recorder()
    out = B.forecast_test_portion(v, 1601, rec, B.BaselineConfig(align="grid"))
    np.testing.assert_array_equal(rec.contexts[0], v[1024:1536])   # window 1536..1664
    assert len(out["q50"]) == 399 and np.isfinite(out["q50"]).all()
    # naive forecaster = last context value, so the first scored point uses context ending at 1536
    assert out["q50"][0] == 1535.0


def test_config_validation():
    assert B.BaselineConfig().stride == 128
    with pytest.raises(ValueError):
        B.BaselineConfig(horizon=32, stride=64)
    with pytest.raises(ValueError):
        B.BaselineConfig(align="diagonal")


class Recorder(NaiveForecaster):
    def __init__(self):
        super().__init__()
        self.contexts = []

    def forecast(self, contexts, horizon=None, freq=0):
        self.contexts += [np.asarray(c) for c in contexts]
        return super().forecast(contexts, horizon, freq)


def test_contexts_end_at_window_start():
    v = np.arange(2000, dtype=float)
    rec = Recorder()
    cfg = B.BaselineConfig(context_len=512, horizon=128, chunk=3, align="split")  # small chunk: batching
    out = B.forecast_test_portion(v, 1600, rec, cfg)   # 1600 % 128 != 0 -> grid window at 1536
    assert len(rec.contexts) == len(B.scoring_windows(2000, 1600, 128))
    np.testing.assert_array_equal(rec.contexts[0], v[1088:1600])
    np.testing.assert_array_equal(rec.contexts[1], v[1216:1728])
    assert all(len(out[k]) == 400 and np.isfinite(out[k]).all() for k in out)


def test_short_series_context_starts_at_zero():
    v = np.arange(300, dtype=float)
    rec = Recorder()
    B.forecast_test_portion(v, 240, rec, B.BaselineConfig(align="split"))
    np.testing.assert_array_equal(rec.contexts[0], v[:240])


def test_run_series_detects_spikes():
    n = 3000
    v = make_values(n, seed=1)
    lab = np.zeros(n, dtype=np.int8)
    for i in (2450, 2600, 2800, 2950):
        v[i] += 5; lab[i] = 1
    result, arrays = B.run_series(Series("syn", v, lab), NaiveForecaster(), B.BaselineConfig())
    assert result["n_test"] == 600 and result["test_anomaly_points"] == 4
    assert result["orig_auc"] > 0.95
    assert set(arrays) >= {"actual", "labels", "point", *QUANTILE_KEYS}


def test_postprocess_repairs_crossings_and_truncates():
    full = np.zeros((2, 128, 10))
    full[:, :, 1:] = np.linspace(-1, 1, 9)
    full[0, 0, 3], full[0, 0, 4] = 0.5, -0.5         # one crossing
    out, crossings = postprocess(full, 32)
    assert crossings >= 1
    assert out["q10"].shape == (2, 32)
    q = np.stack([out[k] for k in QUANTILE_KEYS], axis=2)
    assert (np.diff(q, axis=2) >= 0).all()
    np.testing.assert_array_equal(out["point"], out["q50"])
    with pytest.raises(ValueError):
        postprocess(np.zeros((2, 128, 5)), 32)
    with pytest.raises(ValueError):
        postprocess(full, 256)


def test_run_end_to_end(data_env, tmp_path):
    from calm_bench.datasets import build_index
    build_index()
    out = tmp_path / "runs" / "smoke"
    rows = B.run(["WSD_94", "9_3_500000_74.test_col_3", "NAB_data_KnownCause_4"], NaiveForecaster(),
                 B.BaselineConfig(), out)
    assert [r["status"] for r in rows] == ["ok", "ok", "missing"]
    for f in ("manifest.json", "summary.csv", "WSD_94.json", "WSD_94.npz"):
        assert (out / f).exists()
    with open(out / "summary.csv", newline="") as f:
        summary = list(csv.DictReader(f))
    assert len(summary) == 3 and summary[0]["paper_orig"] == "0.5436"
    assert json.loads((out / "manifest.json").read_text())["forecaster"]["forecaster"] == "naive"
    npz = np.load(out / "WSD_94.npz")
    assert len(npz["actual"]) == len(npz["q20"]) == 400

    # resume reuses existing results
    rows2 = B.run(["WSD_94"], NaiveForecaster(), B.BaselineConfig(), out, resume=True)
    assert rows2[0]["seconds"] == rows[0]["seconds"]

    text = compare(out)
    assert "## Gate" in text and "WSD_94" in text and "NAB_data_KnownCause_4" in text
    assert rows[1]["paper_name"] == "9.374_col_3" and rows[1]["paper_orig"] == 0.499
    assert (out / "compare.md").exists() and (out / "compare.json").exists()


def test_cli_smoke(data_env, tmp_path, capsys):
    from calm_bench.__main__ import main
    assert main(["index"]) == 0
    assert main(["check-paper"]) == 2                    # most paper series absent in the fake release
    out = tmp_path / "runs" / "cli"
    assert main(["baseline", "--set", "WSD_94", "--forecaster", "naive", "--out", str(out)]) == 0
    assert main(["compare", "--run", str(out)]) == 0
    assert "Phase 0" in capsys.readouterr().out
    assert main(["phase0", "--skip-download", "--allow-missing", "--forecaster", "naive",
                 "--set", "WSD_94"]) == 0
    runs = tmp_path / "runs"
    assert "alignment: `grid`" in (runs / "baseline-naive" / "compare.md").read_text()
    assert main(["baseline", "--set", "WSD_94", "--forecaster", "naive", "--align", "split"]) == 0
    assert main(["compare", "--run", str(runs / "baseline-naive-split")]) == 0
    assert "alignment: `split`" in (runs / "baseline-naive-split" / "compare.md").read_text()
