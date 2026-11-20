from calm_bench.judge_report import report, summarise
from calm_bench.judge_spotcheck import sample


def v(ts, decision="KEEP", cache=False, after=25, series="s", usd=0.0002, reasoning="steady new level"):
    return {"series_id": series, "ts": ts, "decision": decision, "confidence": 0.8, "cache_hit": cache,
            "reasoning": reasoning,
            "parse_failed": False, "budget_exhausted": False, "judge_failed": False, "refused": False,
            "after_count": after, "usd": usd, "input_tokens": 900, "output_tokens": 120, "latency_ms": 700,
            "judge_model": "claude-haiku-5-5", "prompt_version": "v1"}


def test_summary_checks_one_verdict_per_flagged_point():
    flagged = {"s": {1, 2, 3}}
    s = summarise([v(1), v(2, "REMOVE"), v(2, "REMOVE"), v(9, after=4)], flagged)
    assert (s["verdicts"], s["missing"], s["duplicates"], s["unexpected"]) == (4, 1, 1, 1)
    assert (s["keep"], s["remove"], s["partial_context"]) == (2, 2, 1)
    assert abs(s["usd"] - 0.0008) < 1e-12
    assert s["with_reasoning"] == 4


def test_blank_reasoning_is_counted():
    s = summarise([v(1), v(2, reasoning=""), v(3, reasoning=None), v(4, reasoning="  ")], {"s": {1, 2, 3, 4}})
    assert s["with_reasoning"] == 1
    assert "| Verdicts with reasoning text | 1 of 4 |" in report("r", s, None)


def test_second_run_report_shows_full_cache_hits():
    s = summarise([v(1, cache=True, usd=0), v(2, cache=True, usd=0)], {"s": {1, 2}})
    text = report("r2", s, {"llm_calls": 0, "usd": 0.0, "cap_usd": 5.0, "cache_hits": 2, "requests": 2})
    assert "| Cache hits | 2 (100.0%) |" in text and "0 LLM calls" in text


def test_sample_is_stratified_and_deterministic():
    vs = [v(t, "KEEP" if t % 5 == 0 else "REMOVE") for t in range(100)]
    a, b = sample(vs, 20, seed=1), sample(vs, 20, seed=1)
    assert a == b and len(a) == 20
    assert sum(x["decision"] == "KEEP" for x in a) == 10
    few = sample(vs[:12], 20, seed=1)
    assert len(few) == 12
