import json

from calm_bench.final_auc import report, score
from calm_bench.version_timeline import segments


def test_segments_follow_version_changes_in_ts_order():
    rows = [{"series_id": "s", "ts": t, "model_version": v, "is_anomaly": t == 5}
            for t, v in [(3, "base"), (1, "base"), (5, "v1"), (6, "v1"), (9, "v2"), (7, "v1")]]
    segs = segments(rows)["s"]
    assert [(x["model_version"], x["first_ts"], x["last_ts"], x["points"]) for x in segs] == \
        [("base", 1, 3, 2), ("v1", 5, 7, 3), ("v2", 9, 9, 1)]
    assert segs[1]["flagged"] == 1


class S:
    def __init__(self, name):
        self.name = name


def test_series_without_a_fine_tune_cycle_keeps_the_base_auc(tmp_path):
    (tmp_path / "x.json").write_text(json.dumps({"orig_auc": 0.6}))
    rows = score([S("x")], {}, tmp_path, lambda uri: None)
    assert rows[0]["tuned_auc"] == 0.6 and rows[0]["delta"] == 0.0 and rows[0]["model_version"] == "base"
    assert "no fine-tune cycle" in report("r", rows)


def test_keep_runs():
    from calm_bench.keep_runs import runs
    vs = [{"series_id": "s", "ts": t, "decision": d} for t, d in
          [(1, "KEEP"), (2, "KEEP"), (3, "REMOVE"), (4, "KEEP"), (5, "KEEP"), (6, "KEEP"), (9, "KEEP")]]
    r = runs(vs)["s"]
    assert (r["keep_points"], r["keep_runs"], r["longest_keep_run"], r["longest_flagged_run"]) == (6, 3, 3, 6)
    assert r["keep_run_lengths"] == {1: 1, 2: 1, 3: 1}


def test_band_stats_and_version_rows():
    import numpy as np
    from calm_bench.final_auc import band_stats, versions_report
    n = 100
    arrays = {"actual": np.r_[np.full(90, 10.0), np.full(10, 50.0)], "labels": np.r_[np.zeros(90), np.ones(10)],
              "q20": np.full(n, 9.0), "q30": np.full(n, 9.5), "q70": np.full(n, 10.5), "q80": np.full(n, 11.0)}
    st = band_stats(arrays)
    assert st["flagged_frac"] == 0.1 and st["flagged_frac_normal"] == 0.0
    assert abs(st["band_width_rel"] - (13.0 - 7.0) / 10.0) < 1e-9     # band 7.0 .. 13.0 (k = 1.5)
    rows = [{"dataset": "s", "model_version": "base", "seq": 0, "batch_end_ts": None, "auc": 0.5,
             "delta_vs_base": 0.0, **st}]
    assert "| s | base |  | 0.5000 | +0.0000 | 10.0% | 0.0% | 0.600 |" in versions_report("r", rows)


def test_budget_batch_estimate_and_runs():
    import numpy as np
    from calm_bench.budget import estimate_batches, longest_run
    # first scored ts 128, N = 1024: earliest possible batch end is 1151
    assert estimate_batches(np.array([500, 1150]), 128) == 0
    assert estimate_batches(np.array([1151, 1200, 2174, 2175]), 128) == 2      # 1151, then 2175 (> 1151 + 1023)
    assert longest_run(np.array([5, 6, 7, 10, 11])) == 3 and longest_run(np.array([], dtype=int)) == 0
