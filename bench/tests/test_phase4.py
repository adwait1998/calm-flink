import json

from calm_bench import phase4

BUDGET = {
    "big": {"dataset": "big", "flagged": 14000, "batches_max": 169},
    "small": {"dataset": "small", "flagged": 34, "batches_max": 2},
    "mid": {"dataset": "mid", "flagged": 695, "batches_max": 5},
    "WSD_94": {"dataset": "WSD_94", "flagged": 1237, "batches_max": 11},
}


def res(series, status="ok", usd=0.1, finished="2026-12-04T10:00:00", **kw):
    return {"series": series, "status": status, "judge_usd": usd, "finished": finished, **kw}


def test_order_resume_and_cap():
    s = list(BUDGET)
    assert phase4.ordered(s, BUDGET) == ["small", "mid", "WSD_94", "big"]
    n = phase4.next_series(s, BUDGET, [])
    assert n["series"] == "small" and n["attempt"] == 1 and n["done"] == 0
    assert n["wait_timeout"] == int(2 * 55 * 1.5 + 1800) and n["judge_timeout"] == 3600
    n = phase4.next_series(s, BUDGET, [res("small"), res("mid", "failed")])
    assert n["series"] == "mid" and n["attempt"] == 2 and n["done"] == 1
    # failed twice: left alone; the next series is picked
    n = phase4.next_series(s, BUDGET, [res("small"), res("mid", "failed"), res("mid", "failed")])
    assert n["series"] == "WSD_94"
    # the cap skips what does not fit and takes what still does
    n = phase4.next_series(s, BUDGET, [res("small", usd=22.5), res("mid")], cap_usd=25)
    assert n["series"] == "WSD_94"                       # 22.6 + 0.26 fits, big (2.94) would not
    n = phase4.next_series(s, BUDGET, [res("small", usd=22.5), res("mid"), res("WSD_94")], cap_usd=25)
    assert n["series"] is None and "cap" in n["reason"] and "big" in n["reason"]
    n = phase4.next_series(s, BUDGET, [res(x) for x in s])
    assert n["series"] is None and n["reason"] == "all done" and n["done"] == 4


def test_newest_ok_result_wins():
    r = phase4.completed([res("a", delta=0.1, finished="2026-12-04T10:00:00"),
                          res("a", delta=0.2, finished="2026-12-04T11:00:00"),
                          res("a", "failed", finished="2026-12-04T12:00:00")])
    assert r["a"]["delta"] == 0.2


def _run_dir(tmp_path, rc_files=True):
    out = tmp_path / "p4-x"
    out.mkdir()
    if rc_files:
        (out / "final-auc.json").write_text(json.dumps([{"dataset": "s", "orig_auc": 0.5, "tuned_auc": 0.6,
                                                         "delta": 0.1, "model_version": "v2", "paper_orig": None,
                                                         "paper_tuned": None}]))
        (out / "judge-summary.json").write_text(json.dumps({
            "summary": {"flagged": 10, "verdicts": 10, "keep": 6, "remove": 4, "judge_failed": 0, "missing": 0},
            "judge": {"usd": 0.002, "llm_calls": 9, "cache_hits": 1}}))
        m = lambda d, b, a: {"duration_s": d, "wall_s": d + 1, "val_loss_before": b, "val_loss_after": a,
                             "peak_memory_gb": 6.2}
        (out / "final_models.json").write_text(json.dumps({
            "complete": True, "batches": {"b1": {}, "b2": {}}, "failed": [],
            "final": {"s": {"uri": str(tmp_path / "models" / "p4-x" / "s" / "v2.pth")}},
            "versions": [{"series_id": "s", "seq": 2, "batch_id": "b2", "metrics": m(50, 1.0, 2.0)},
                         {"series_id": "s", "seq": 1, "batch_id": "b1", "metrics": m(40, 2.0, 1.0)}]}))
        (out / "version-timeline.json").write_text(json.dumps({"s": [
            {"model_version": "base", "points": 900}, {"model_version": "v1", "points": 100}]}))
    return out


def test_collect_ok_and_failed(tmp_path):
    out = _run_dir(tmp_path)
    r = phase4.collect("p4-x", "s", 0, "2026-12-04T10:00:00", "2026-12-04T10:30:00", out, judge_url="http://127.0.0.1:9")
    assert r["status"] == "ok" and r["delta"] == 0.1 and r["final_version"] == "v2" and r["wall_s"] == 1800
    assert r["batches"] == 2 and r["versions"] == 2 and r["finetune_s"] == 90 and r["finetune_wall_s"] == 92
    assert r["val_loss_worse"] == 1 and r["judge_usd"] == 0.002 and r["keep"] == 6
    assert r["base_scored_frac"] == 0.9 and r["final_model"].endswith("v2.pth")
    assert phase4.collect("p4-x", "s", 21, "2026-12-04T10:00:00", "2026-12-04T10:30:00", out,
                          judge_url="http://127.0.0.1:9")["status"] == "failed"
    (tmp_path / "e").mkdir()
    empty = _run_dir(tmp_path / "e", rc_files=False)
    r = phase4.collect("p4-y", "s", 1, "2026-12-04T10:00:00", "2026-12-04T10:01:00", empty, judge_url="http://127.0.0.1:9")
    assert r["status"] == "failed" and r["judge_usd"] is None and r["delta"] is None


def test_a_run_stopped_after_the_judge_report_names_its_scored_count(tmp_path):
    # phase1.ps1 fails a run whose stream stopped short before fine-tuning (judge-report exit 8)
    out = tmp_path / "p4-z"
    out.mkdir()
    (out / "judge-summary.json").write_text(json.dumps({
        "summary": {"flagged": 10, "verdicts": 10, "keep": 6, "remove": 4, "judge_failed": 0, "missing": 0,
                    "scored": 700, "expect_scored": 1000},
        "judge": {"usd": 0.002, "llm_calls": 9, "cache_hits": 1}}))
    r = phase4.collect("p4-z", "s", 1, "2026-12-04T10:00:00", "2026-12-04T10:20:00", out,
                       judge_url="http://127.0.0.1:9", expect_scored=1000)
    assert r["status"] == "failed" and "stream incomplete: 700 of 1000 points scored" in r["reasons"]


def test_prune_keeps_only_the_final_model(tmp_path):
    d = tmp_path / "models" / "p4-x" / "s"
    d.mkdir(parents=True)
    for n in ("v1.pth", "v2.pth", "v3.pth"):
        (d / n).write_bytes(b"x" * 10)
    other = tmp_path / "models" / "p4-other" / "s"
    other.mkdir(parents=True)
    (other / "v1.pth").write_bytes(b"x")
    n, b = phase4.prune_models(tmp_path / "models", "p4-x", {str(d / "v3.pth")})
    assert (n, b) == (2, 20) and sorted(p.name for p in d.iterdir()) == ["v3.pth"]
    assert (other / "v1.pth").exists()
    # a failed run keeps nothing, and its folders go too
    assert phase4.prune_models(tmp_path / "models", "p4-x", set()) == (1, 10)
    assert not (tmp_path / "models" / "p4-x").exists()


def test_progress_table(tmp_path):
    s = list(BUDGET)
    text = phase4.progress(s, BUDGET, [res("small", delta=0.05, orig_auc=0.5, tuned_auc=0.55, batches=1,
                                           base_scored_frac=1.0, versions=1, finetune_wall_s=60, wall_s=600),
                                       res("mid", "failed")])
    assert "| 1 | small |  | done | 0.5000 | 0.5500 | +0.0500 | 1 | 100% | 0.10 | 1 | 10 |" in text
    assert "failed ×1" in text and "Improved: 1 of 1" in text and "Done: 1 of 4" in text


def test_clean_orphans(tmp_path):
    models, root = tmp_path / "models", tmp_path / "runs"
    for run, files in (("p4-ok", ("a.pth", "b.pth")), ("p4-stopped", ("a.pth",)), ("p3-old", ("a.pth",))):
        d = models / run / "s"
        d.mkdir(parents=True)
        for f in files:
            (d / f).write_bytes(b"xx")
    phase4.write_result({"status": "ok", "final_model": str(models / "p4-ok" / "s" / "b.pth")}, root / "p4-ok")
    assert phase4.clean_orphans(models, root) == (2, 4)
    assert [p.name for p in (models / "p4-ok" / "s").iterdir()] == ["b.pth"]
    assert not (models / "p4-stopped").exists() and (models / "p3-old" / "s" / "a.pth").exists()


def test_failures_before_this_launch_do_not_count():
    s = list(BUDGET)
    old = [res("small", "failed", finished="2026-12-04T12:30:00"), res("small", "failed", finished="2026-12-04T12:35:00")]
    assert phase4.next_series(s, BUDGET, old)["series"] == "mid"                       # failed twice: skipped
    n = phase4.next_series(s, BUDGET, old, since="2026-12-04T12:40:00")
    assert n["series"] == "small" and n["attempt"] == 1


def test_versions_without_their_batch_are_not_ok(tmp_path):
    out = _run_dir(tmp_path)
    fm = json.loads((out / "final_models.json").read_text())
    fm["batches"] = {}                      # the broker lost the topic: "complete" with 0 of 0 batches
    (out / "final_models.json").write_text(json.dumps(fm))
    r = phase4.collect("p4-x", "s", 0, "2026-12-04T10:00:00", "2026-12-04T10:30:00", out, judge_url="http://127.0.0.1:9")
    assert r["status"] == "failed"


def test_an_incomplete_stream_is_not_ok(tmp_path):
    out = _run_dir(tmp_path)                 # its version timeline has 1,000 points
    r = phase4.collect("p4-x", "s", 0, "2026-12-04T10:00:00", "2026-12-04T10:30:00", out,
                       judge_url="http://127.0.0.1:9", expect_scored=4000)
    assert r["status"] == "failed" and r["reasons"] == ["stream incomplete: 1000 of 4000 points scored"]
    r = phase4.collect("p4-x", "s", 0, "2026-12-04T10:00:00", "2026-12-04T10:30:00", out,
                       judge_url="http://127.0.0.1:9", expect_scored=1000)
    assert r["status"] == "ok" and r["reasons"] == []


def test_next_series_says_how_many_points_the_stream_scores():
    b = {k: {**v, "scored": 100} for k, v in BUDGET.items()}
    assert phase4.next_series(list(b), b, [])["expect_scored"] == 100
