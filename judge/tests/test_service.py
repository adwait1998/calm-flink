import asyncio

import pytest
from conftest import ScriptedLLM, answer, request

from calm_judge.budget import Budget, cost_usd, price_for
from calm_judge.cache import Store, cache_key
from calm_judge.llm import HeuristicLLM, LlmError
from calm_judge.golden import cases


def run(coro):
    return asyncio.run(coro)


def test_second_run_over_the_same_data_is_all_cache_hits(make):
    llm = ScriptedLLM(answer("KEEP", 0.8))
    j = make(llm)
    v1 = run(j.judge(request(run="r1")))
    v2 = run(j.judge(request(run="r2")))          # another run, same inputs
    assert v1["decision"] == v2["decision"] == "KEEP" and not v1["cache_hit"] and v2["cache_hit"]
    assert len(llm.calls) == 1 and v2["usd"] == 0
    r1, r2 = j.store.run("r1"), j.store.run("r2")
    assert (r1["llm_calls"], r1["cache_hits"]) == (1, 0) and (r2["llm_calls"], r2["cache_hits"]) == (0, 1)
    assert r1["usd"] == pytest.approx(cost_usd(price_for("claude-haiku-5-5"), 900, 150))


def test_bad_answer_is_retried_once_with_a_reminder(make):
    llm = ScriptedLLM("not json", answer("REMOVE", 0.7))
    v = run(make(llm).judge(request()))
    assert v["decision"] == "REMOVE" and v["confidence"] == 0.7 and not v["parse_failed"]
    assert len(llm.calls) == 2 and "could not be parsed" in llm.calls[1]
    assert v["input_tokens"] == 1800   # both calls are paid for


def test_two_bad_answers_give_remove_zero_confidence_and_are_cached(make):
    llm = ScriptedLLM("nope")
    j = make(llm)
    v = run(j.judge(request()))
    assert (v["decision"], v["confidence"], v["parse_failed"]) == ("REMOVE", 0.0, True)
    again = run(j.judge(request(run="r2")))
    assert again["cache_hit"] and again["parse_failed"] and len(llm.calls) == 2


def test_budget_cap_answers_remove_without_calling(make):
    llm = ScriptedLLM(answer())
    j = make(llm, max_usd=0.0008)       # worst case ~$0.0006 per call, actual ~$0.00017
    vs = [run(j.judge(request(ts=t))) for t in range(500, 505)]
    called = [v for v in vs if not v["budget_exhausted"]]
    assert 1 <= len(called) < 5 and len(llm.calls) == len(called)
    assert all(v["decision"] == "REMOVE" and v["confidence"] == 0 for v in vs if v["budget_exhausted"])
    assert j.store.run("r1")["usd"] <= 0.0008
    assert j.store.run("r1")["budget_exhausted"] == 5 - len(called)


def test_max_calls_cap(make):
    llm = ScriptedLLM(answer())
    j = make(llm, max_calls=2)
    vs = [run(j.judge(request(ts=t))) for t in range(3)]
    assert [v["budget_exhausted"] for v in vs] == [False, False, True]


def test_concurrent_calls_never_overshoot_the_cap(make):
    class Slow(ScriptedLLM):
        async def complete(self, system, user):
            await asyncio.sleep(0.01)
            return await super().complete(system, user)
    llm = Slow(answer())
    j = make(llm, max_usd=0.002)

    async def many():
        return await asyncio.gather(*(j.judge(request(ts=t)) for t in range(40)))
    run(many())
    assert j.store.run("r1")["usd"] <= 0.002


def test_failed_call_is_remove_and_not_cached(make):
    llm = ScriptedLLM(LlmError("AuthenticationError: bad key"))
    j = make(llm)
    v = run(j.judge(request()))
    assert v["judge_failed"] and v["decision"] == "REMOVE" and "bad key" in v["error"]
    llm.answers = [answer("KEEP")]
    assert run(j.judge(request()))["decision"] == "KEEP"     # retried next time, not cached


def test_refusal_is_remove_and_replays_identically(make):
    llm = ScriptedLLM("", stop_reason="refusal")
    j = make(llm)
    v = run(j.judge(request()))
    assert v["refused"] and v["decision"] == "REMOVE"
    again = run(j.judge(request(run="r2")))
    assert again["cache_hit"] and again["refused"] and len(llm.calls) == 1


def test_identical_concurrent_requests_make_one_call(make):
    class Slow(ScriptedLLM):
        async def complete(self, system, user):
            await asyncio.sleep(0.05)
            return await super().complete(system, user)
    llm = Slow(answer())
    j = make(llm)

    async def two():
        return await asyncio.gather(j.judge(request()), j.judge(request()))
    a, b = run(two())
    assert len(llm.calls) == 1 and {a["cache_hit"], b["cache_hit"]} == {False, True}


def test_cache_key_depends_on_model_version_and_prompt():
    k = cache_key("m", "v1", "sys", "user")
    assert k == cache_key("m", "v1", "sys", "user")
    assert len({k, cache_key("m2", "v1", "sys", "user"), cache_key("m", "v2", "sys", "user"),
                cache_key("m", "v1", "sys", "user!")}) == 4


def test_haiku_55_long_prompt_tier():
    p = price_for("claude-haiku-5-5")
    assert cost_usd(p, 100_000, 0) == pytest.approx(0.01)          # at the threshold: standard rate
    assert cost_usd(p, 200_000, 1_000_000) == pytest.approx(0.1 + 2.5)


def test_unknown_model_has_no_price():
    with pytest.raises(ValueError):
        Budget(Store(":memory:"), "some-new-model", 1.0)


def test_heuristic_llm_on_the_golden_cases(make):
    from calm_judge.app import JudgeRequest
    j = make(HeuristicLLM())
    for _, req, expected in cases():
        assert run(j.judge(JudgeRequest(**req)))["decision"] == expected
