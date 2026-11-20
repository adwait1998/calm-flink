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
            "usage": {"input_tokens": 812, "output_tokens": 97}})

    client = AsyncAnthropic(api_key="test", http_client=DefaultAsyncHttpxClient(transport=httpx2.MockTransport(handler)))
    llm = AnthropicLLM(client=client, rpm=0)
    r = asyncio.run(llm.complete("sys", "user text"))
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
