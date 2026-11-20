import numpy as np

from calm_bench import baseline as B
from calm_bench.pipeline_auc import absorb, expected_count, report, score_series
from calm_bench.replay import EOS_TS, ReplayConfig, arrival_times, eos_record, interleave, record
from calm_bench.scoring import anomaly_score, iqr_band
from calm_bench.series import Series
from calm_bench.timesfm_wrapper import NaiveForecaster
from conftest import make_values


def test_arrival_times_bounded_disorder():
    a, late = arrival_times(5000, ReplayConfig(max_lateness=10))
    assert not late.any()
    d = a - np.arange(5000)
    assert d.min() >= 0 and d.max() <= 10
    order = np.argsort(a, kind="stable")
    # a point never arrives after a point more than 10 intervals ahead of it
    pos = np.empty(5000, dtype=int); pos[order] = np.arange(5000)
    assert all(pos[i] < pos[i + 11] for i in range(0, 5000 - 11, 7))


def test_late_points_delayed_past_their_window():
    cfg = ReplayConfig(max_lateness=10, late_fraction=0.01, horizon=128)
    a, late = arrival_times(10000, cfg)
    assert late.sum() == 100
    assert ((a - np.arange(10000))[late] > 10 + 128).all()


def test_interleave_merges_by_arrival_and_is_deterministic():
    s1 = Series("a", np.zeros(300), np.zeros(300, dtype=np.int8))
    s2 = Series("b", np.zeros(200), np.zeros(200, dtype=np.int8))
    cfg = ReplayConfig(max_lateness=5)
    ev = interleave([s1, s2], cfg)
    assert len(ev) == 500 and ev == interleave([s1, s2], cfg)
    assert sorted(i for j, i, _ in ev if j == 0) == list(range(300))
    assert not any(late for _, _, late in ev)
    # merged stream stays roughly in event-time order across series
    ts = [i for _, i, _ in ev]
    assert max(ts[k] - ts[k + 1] for k in range(len(ts) - 1)) <= 5


def test_record_formats():
    s = Series("WSD_94", np.array([1.5, 2.5]), np.zeros(2, dtype=np.int8))
    r = record("run1", s, 1, 7)
    assert r == {"run_id": "run1", "series_id": "WSD_94", "ts": 1, "value": 2.5, "seq": 7}
    e = eos_record("run1", 3)
    assert e["eos"] is True and e["ts"] == EOS_TS and e["series_id"].startswith("__eos__")


def _pipeline_records(series: Series, stride: int = 128) -> dict[int, dict]:
    """What a correct pipeline emits: grid windows over the whole series from t = stride."""
    cfg = B.BaselineConfig(align="grid")
    fc = B.forecast_test_portion(series.values, stride, NaiveForecaster(), cfg)
    actual = series.values[stride:]
    lo, hi, iqr = iqr_band(fc["q20"], fc["q30"], fc["q70"], fc["q80"])
    score = anomaly_score(actual, lo, hi, iqr)
    return {stride + i: {"actual": float(actual[i]), "score": float(score[i]), "model_version": "base",
                         **{k: float(fc[k][i]) for k in ("q20", "q30", "q70", "q80")}}
            for i in range(len(actual))}


def _syn(n=3000):
    v = make_values(n, seed=2)
    lab = np.zeros(n, dtype=np.int8)
    for i in (2450, 2700, 2900):
        v[i] += 5; lab[i] = 1
    return Series("syn", v, lab)


def test_pipeline_records_reproduce_phase0_exactly():
    s = _syn()
    base, _ = B.run_series(s, NaiveForecaster(), B.BaselineConfig(align="grid"))
    recs = _pipeline_records(s)
    assert len(recs) == expected_count(len(s))
    row = score_series(s, recs, base)
    assert row["status"] == "ok" and row["verdict"] == "exact" and row["delta"] == 0
    assert row["actual_max_abs_diff"] == 0 and row["java_vs_python_score_max_abs_diff"] == 0
    assert "| syn |" in report([row], "r1")


def test_score_series_flags_missing_and_mismatch():
    s = _syn()
    base, _ = B.run_series(s, NaiveForecaster(), B.BaselineConfig(align="grid"))
    recs = _pipeline_records(s)
    del recs[2500]
    assert score_series(s, recs, base)["status"] == "incomplete"
    recs = _pipeline_records(s)
    for t in range(2400, 3000):
        recs[t]["q80"] += 10.0           # a different model / wrong window
    row = score_series(s, recs, base)
    assert row["verdict"] in ("near", "mismatch") and row["java_vs_python_score_max_abs_diff"] > 0


def test_ontime_delta_is_zero_when_only_late_points_differ(tmp_path):
    s = _syn()
    base, arrays = B.run_series(s, NaiveForecaster(), B.BaselineConfig(align="grid"))
    np.savez(tmp_path / "syn.npz", **arrays)
    recs = _pipeline_records(s)
    late = {2500, 2501, 2900}
    for t in late:
        recs[t]["actual"] += 3.0                 # late point: window saw an interpolated value
    row = score_series(s, recs, base, late_ts=late, baseline_npz=tmp_path / "syn.npz")
    assert row["late_total"] == 3 and row["late_in_test"] == 3
    assert row["ontime_delta"] == 0.0


def test_absorb_counts_duplicates_and_their_disagreement():
    got = {"a": {}, "b": {}}
    stats = {}
    rec = lambda sid, ts, score: {"series_id": sid, "ts": ts, "actual": 1.0, "score": score,
                                  "q20": 0.0, "q30": 0.5, "q70": 1.5, "q80": 2.0}
    assert absorb(got, stats, rec("a", 1, 0.0))
    assert absorb(got, stats, rec("a", 2, 0.0))
    assert not absorb(got, stats, rec("a", 2, 0.0))       # identical replay
    assert absorb(got, stats, rec("b", 1, 3.0))
    assert not absorb(got, stats, rec("b", 1, 3.25))      # replay that disagrees
    assert stats["a"] == {"records": 3, "duplicates": 1, "dup_max_abs_diff": 0.0}
    assert stats["b"]["duplicates"] == 1 and stats["b"]["dup_max_abs_diff"] == 0.25
    assert len(got["a"]) == 2 and got["b"][1]["score"] == 3.25   # last write wins
