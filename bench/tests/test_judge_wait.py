from calm_bench import judge_report


def test_the_wait_lasts_until_the_whole_stream_is_scored(monkeypatch):
    # The judge has caught up with every flagged point, but the stream is still going (2026-12-05).
    polls = iter([(500, {"s": {1, 2}}), (900, {"s": {1, 2, 3}}), (1000, {"s": {1, 2, 3}})])
    verdicts = iter([[{"series_id": "s", "ts": 1}, {"series_id": "s", "ts": 2}],
                     [{"series_id": "s", "ts": t} for t in (1, 2, 3)],
                     [{"series_id": "s", "ts": t} for t in (1, 2, 3)]])
    calls = []
    monkeypatch.setattr(judge_report, "scored_and_flagged", lambda w, r: calls.append(1) or next(polls))
    monkeypatch.setattr(judge_report, "read_verdicts", lambda w, r: next(verdicts))
    monkeypatch.setattr(judge_report.time, "sleep", lambda s: None)
    v, f = judge_report.wait_for_verdicts("/w", "r", poll_s=0, expect_scored=1000)
    assert len(calls) == 3 and len(v) == 3


def test_without_an_expected_count_it_stops_once_every_flag_is_judged(monkeypatch):
    monkeypatch.setattr(judge_report, "scored_and_flagged", lambda w, r: (500, {"s": {1}}))
    monkeypatch.setattr(judge_report, "read_verdicts", lambda w, r: [{"series_id": "s", "ts": 1}])
    v, f = judge_report.wait_for_verdicts("/w", "r", poll_s=0)
    assert len(v) == 1


def _fake_run(monkeypatch, scored):
    monkeypatch.setattr(judge_report, "scored_and_flagged", lambda w, r: (scored, {"s": {1}}))
    monkeypatch.setattr(judge_report, "read_verdicts", lambda w, r: [
        {"series_id": "s", "ts": 1, "decision": "KEEP", "reasoning": "x", "cache_hit": False,
         "parse_failed": False, "budget_exhausted": False, "judge_failed": False, "refused": False,
         "after_count": 25, "usd": 0.001, "input_tokens": 10, "output_tokens": 5, "confidence": 0.9,
         "latency_ms": 100, "judge_model": "m", "prompt_version": "v1"}])
    monkeypatch.setattr(judge_report, "judge_accounting", lambda u, r: {})
    monkeypatch.setattr(judge_report.time, "sleep", lambda s: None)


def test_a_stream_that_stopped_short_is_reported_and_fails_the_report(monkeypatch, tmp_path):
    # 2026-12-06: the stream stalled at 72,254 of 103,229 points; every flagged point had its verdict
    _fake_run(monkeypatch, scored=700)
    monkeypatch.setattr(judge_report, "wait_for_verdicts",
                        lambda *a, **k: (judge_report.read_verdicts("/w", "r"), {"s": {1}}))
    s = judge_report.run_report("r", "/w", "http://judge", tmp_path, expect_scored=1000)
    assert (s["scored"], s["expect_scored"]) == (700, 1000) and judge_report.stream_incomplete(s)
    assert "STREAM INCOMPLETE" in (tmp_path / "judge-report.md").read_text(encoding="utf-8")


def test_a_complete_stream_passes(monkeypatch, tmp_path):
    _fake_run(monkeypatch, scored=1000)
    s = judge_report.run_report("r", "/w", "http://judge", tmp_path, expect_scored=1000)
    assert not judge_report.stream_incomplete(s)
    assert "Points scored: 1,000 of 1,000\n" in (tmp_path / "judge-report.md").read_text(encoding="utf-8")
    assert not judge_report.stream_incomplete({"scored": 5, "expect_scored": 0})   # no expected count given
