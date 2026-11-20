import asyncio
import json

from fastapi.testclient import TestClient

from calm_judge.app import create_app, make_judge
from calm_judge.cache import Store
from calm_judge.golden import cases
from calm_judge.llm import AnthropicLLM, HeuristicLLM


def test_http_api_end_to_end_with_the_heuristic():
    judge = make_judge(env={"CALM_JUDGE_LLM": "heuristic"}, store=Store(":memory:"))
    with TestClient(create_app(judge)) as c:
        body = {**cases()[0][1], "run_id": "web"}
        v = c.post("/judge", json=body).json()
        assert v["decision"] == "KEEP" and v["after_count"] == 25 and v["model"] == "fake-heuristic"
        assert c.post("/judge", json=body).json()["cache_hit"] is True
        r = c.get("/runs/web").json()
        assert (r["requests"], r["cache_hits"], r["cache_hit_rate"]) == (2, 1, 0.5)
        assert c.get("/health").json()["cached_verdicts"] == 1
        assert "calm_judge_requests_total" in c.get("/metrics").text
        bad = c.post("/judge", content=json.dumps({**body, "actual": float("nan")}),
                     headers={"content-type": "application/json"})
        assert bad.status_code == 422


def test_anthropic_request_shape_and_response_handling():
    """The real SDK against a mock transport: no sampling parameters, structured output +
    low effort, thinking blocks skipped, usage read."""
    import httpx2
    from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
    seen = {}

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx2.Response(200, json={
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-haiku-5-5",
            "content": [{"type": "thinking", "thinking": "", "signature": "sig"},
                        {"type": "text", "text": '{"reasoning_steps":"ok","decision":"KEEP","confidence_score":0.9}'}],
            "stop_reason": "end_turn", "stop_sequence": None,
            "usage": {"input_tokens": 812, "output_tokens": 97}},
            headers={"anthropic-ratelimit-requests-limit": "1000",
                     "anthropic-ratelimit-input-tokens-limit": "450000",
                     "anthropic-ratelimit-output-tokens-limit": "90000"})

    client = AsyncAnthropic(api_key="test", http_client=DefaultAsyncHttpxClient(transport=httpx2.MockTransport(handler)))
    llm = AnthropicLLM(client=client, rpm="auto")
    assert llm.limiter.rpm == 50
    r = asyncio.run(llm.complete("sys", "user text"))
    # requests 0.8*1000=800, input 0.8*450000/812=443, output 0.8*90000/97=742 -> input tokens bind
    assert abs(llm.limiter.rpm - 0.8 * 450000 / 812) < 1
    b = seen["body"]
    assert seen["path"] == "/v1/messages" and b["model"] == "claude-haiku-5-5" and b["max_tokens"] == 1024
    assert not {"temperature", "top_p", "top_k"} & b.keys()
    assert b["output_config"]["effort"] == "low" and b["output_config"]["format"]["type"] == "json_schema"
    assert b["messages"] == [{"role": "user", "content": "user text"}] and b["system"] == "sys"
    assert (r.text, r.input_tokens, r.output_tokens, r.stop_reason) == (
        '{"reasoning_steps":"ok","decision":"KEEP","confidence_score":0.9}', 812, 97, "end_turn")


def test_missing_api_key_is_a_clear_error():
    import pytest
    with pytest.raises(RuntimeError, match="ANTHROPIC_API_KEY"):
        make_judge(env={}, store=Store(":memory:"))


def test_ollama_request_shape_and_response_handling():
    import httpx
    from calm_judge.llm import OllamaLLM
    seen = {}

    def handler(request):
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={
            "model": "qwen3:4b", "done": True, "done_reason": "stop", "prompt_eval_count": 640, "eval_count": 88,
            "message": {"role": "assistant", "content": '{"reasoning_steps":"r","decision":"REMOVE","confidence_score":0.7}'}})

    llm = OllamaLLM("qwen3:4b", base_url="http://ollama:11434",
                    client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    r = asyncio.run(llm.complete("sys", "user"))
    b = seen["body"]
    assert seen["path"] == "/api/chat" and b["model"] == "qwen3:4b" and b["stream"] is False
    assert b["format"]["properties"]["decision"]["enum"] == ["KEEP", "REMOVE"]
    assert b["options"]["temperature"] == 0 and b["options"]["seed"] == 42 and b["think"] is False
    assert [m["role"] for m in b["messages"]] == ["system", "user"]
    assert (r.model, r.input_tokens, r.output_tokens, r.stop_reason) == ("ollama/qwen3:4b", 640, 88, "end_turn")
    assert "think" not in OllamaLLM("gemma3:4b", client=httpx.AsyncClient()).payload("s", "u")


def test_ollama_unreachable_is_a_judge_failure_not_a_crash():
    import httpx
    from calm_judge.llm import LlmError, OllamaLLM
    import pytest

    def handler(request):
        raise httpx.ConnectError("refused")
    llm = OllamaLLM("qwen3:1.7b", retries=1, client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    with pytest.raises(LlmError, match="unreachable"):
        asyncio.run(llm.complete("s", "u"))


def test_ollama_models_cost_nothing_but_keep_the_budget():
    from calm_judge.budget import price_for
    j = make_judge(env={"CALM_JUDGE_LLM": "ollama", "CALM_JUDGE_OLLAMA_MODEL": "phi4-mini:latest"},
                   store=Store(":memory:"))
    assert j.model == "ollama/phi4-mini:latest" and price_for(j.model) == {"input": 0.0, "output": 0.0}


def test_rpm_from_limits_takes_the_tightest_and_ignores_missing_headers():
    from calm_judge.llm import rpm_from_limits
    assert rpm_from_limits({}, 900, 200) is None
    assert rpm_from_limits({"anthropic-ratelimit-requests-limit": "50"}, 900, 200) == 40
    h = {"anthropic-ratelimit-requests-limit": "4000", "anthropic-ratelimit-input-tokens-limit": "50000",
         "anthropic-ratelimit-output-tokens-limit": "10000"}
    assert rpm_from_limits(h, 1000, 200) == 40       # output tokens: 0.8 * 10000 / 200
