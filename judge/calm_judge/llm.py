"""LLM backends for the judge.

AnthropicLLM: Claude through the official SDK (D-07). Haiku 5.5 takes no temperature/top_p/top_k
(the API rejects them) and no assistant prefill, so the answer format comes from structured
outputs (output_config.format = JSON schema) and adaptive thinking is kept low (effort "low").

OllamaLLM: a local model through Ollama's /api/chat (D-07): the same prompt and JSON schema
(Ollama's `format`), temperature 0 and a fixed seed, so verdicts are deterministic and free.

HeuristicLLM: a free, deterministic stand-in that compares the level before and after the
outlier. For dry runs and tests of the stream plumbing only; never a substitute in results.
"""
from __future__ import annotations

import asyncio
import json
import math
import re
import time
from dataclasses import dataclass

from .parse import SCHEMA


@dataclass
class LlmReply:
    text: str
    input_tokens: int
    output_tokens: int
    stop_reason: str
    model: str
    request_id: str | None = None


class LlmError(RuntimeError):
    """The call failed after the SDK's own retries (auth, bad request, persistent 429/5xx...)."""


class RateLimiter:
    """At most `rpm` call starts per minute, evenly spaced (stays under the API tier's limit
    instead of leaning on 429 retries)."""

    def __init__(self, rpm: float):
        self.interval = 60.0 / rpm if rpm and rpm > 0 else 0.0
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        if not self.interval:
            return
        async with self._lock:
            now = time.monotonic()
            delay = self._next - now
            self._next = max(now, self._next) + self.interval
        if delay > 0:
            await asyncio.sleep(delay)


class AnthropicLLM:
    def __init__(self, model: str = "claude-haiku-5-5", max_tokens: int = 1024, effort: str = "low",
                 timeout_s: float = 20.0, max_retries: int = 4, rpm: float = 50, concurrency: int = 8,
                 client=None):
        from anthropic import AsyncAnthropic
        self.model = model
        self.max_tokens = max_tokens
        self.effort = effort
        # The SDK retries connection errors, 408/409/429 and 5xx with exponential backoff and jitter.
        self.client = client or AsyncAnthropic(timeout=timeout_s, max_retries=max_retries)
        self.limiter = RateLimiter(rpm)
        self.sem = asyncio.Semaphore(concurrency)

    async def complete(self, system: str, user: str) -> LlmReply:
        import anthropic
        output_config = {"format": {"type": "json_schema", "schema": SCHEMA}}
        if self.effort:
            output_config["effort"] = self.effort
        async with self.sem:
            await self.limiter.wait()
            try:
                msg = await self.client.messages.create(
                    model=self.model, max_tokens=self.max_tokens, system=system,
                    messages=[{"role": "user", "content": user}], output_config=output_config)
            except anthropic.APIError as e:
                raise LlmError(f"{type(e).__name__}: {e}") from e
        text = "".join(b.text for b in msg.content if getattr(b, "type", None) == "text")
        u = msg.usage
        input_tokens = (u.input_tokens or 0) + (u.cache_creation_input_tokens or 0) + (u.cache_read_input_tokens or 0)
        return LlmReply(text, input_tokens, u.output_tokens or 0, msg.stop_reason or "", msg.model,
                        getattr(msg, "_request_id", None))


class OllamaLLM:
    """POST {base}/api/chat with stream=false. `model` is recorded as ollama/<name> so cache keys
    and verdicts never mix local and API models."""

    THINKING_FAMILIES = ("qwen3", "deepseek-r1", "gpt-oss", "magistral")

    def __init__(self, name: str = "qwen3:4b", base_url: str = "http://host.docker.internal:11434",
                 max_tokens: int = 1024, timeout_s: float = 300.0, concurrency: int = 2, num_ctx: int = 4096,
                 seed: int = 42, think: str | None = None, keep_alive: str = "30m", retries: int = 2, client=None):
        import httpx
        self.name = name
        self.model = f"ollama/{name}"
        self.base_url = base_url.rstrip("/")
        self.max_tokens = max_tokens
        self.num_ctx = num_ctx
        self.seed = seed
        # Thinking models reason before answering; off by default (slower, and the schema already
        # makes the answer start with its reasoning). CALM_JUDGE_OLLAMA_THINK=true turns it on.
        if think is None:
            self.think = False if name.split(":")[0].startswith(self.THINKING_FAMILIES) else None
        else:
            self.think = think.strip().lower() in ("1", "true", "yes", "on")
        self.keep_alive = keep_alive
        self.retries = retries
        self.sem = asyncio.Semaphore(concurrency)
        self.client = client or httpx.AsyncClient(timeout=timeout_s)

    def payload(self, system: str, user: str) -> dict:
        body = {"model": self.name, "stream": False, "format": SCHEMA, "keep_alive": self.keep_alive,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
                "options": {"temperature": 0, "seed": self.seed, "num_ctx": self.num_ctx,
                            "num_predict": self.max_tokens}}
        if self.think is not None:
            body["think"] = self.think
        return body

    async def complete(self, system: str, user: str) -> LlmReply:
        import httpx
        body = self.payload(system, user)
        last = None
        async with self.sem:
            for attempt in range(self.retries + 1):
                try:
                    r = await self.client.post(f"{self.base_url}/api/chat", json=body)
                    if r.status_code >= 500:
                        raise httpx.HTTPStatusError(f"ollama {r.status_code}: {r.text[:200]}", request=r.request, response=r)
                    if r.status_code != 200:
                        raise LlmError(f"ollama {r.status_code}: {r.text[:300]}")
                    d = r.json()
                    break
                except (httpx.TransportError, httpx.HTTPStatusError) as e:
                    last = e
                    if attempt == self.retries:
                        raise LlmError(f"ollama unreachable at {self.base_url}: {e}") from e
                    await asyncio.sleep(2 ** attempt)
        msg = d.get("message") or {}
        stop = {"stop": "end_turn", "length": "max_tokens"}.get(d.get("done_reason", ""), d.get("done_reason", ""))
        return LlmReply(msg.get("content", ""), int(d.get("prompt_eval_count") or 0), int(d.get("eval_count") or 0),
                        stop, self.model)


class HeuristicLLM:
    """KEEP if the mean after the outlier moved more than 2 standard deviations (of the data
    before) from the mean before; REMOVE otherwise. Reads the numbers back from the prompt."""
    model = "fake-heuristic"

    async def complete(self, system: str, user: str) -> LlmReply:
        def grab(label):
            m = re.search(label + r"[^\n]*?\n(\[[^\]]*\])", user)
            return json.loads(m.group(1)) if m else []
        before, after = grab("Values before"), grab("Values after")
        if not before or not after:
            ans = {"reasoning_steps": "not enough context; heuristic defaults to REMOVE",
                   "decision": "REMOVE", "confidence_score": 0.5}
        else:
            mb = sum(before) / len(before)
            sb = math.sqrt(sum((x - mb) ** 2 for x in before) / len(before)) or 1e-9
            ma = sum(after) / len(after)
            shift = abs(ma - mb) / sb
            keep = shift > 2
            ans = {"reasoning_steps": f"mean moved {shift:.2f} std from {mb:.4g} to {ma:.4g}",
                   "decision": "KEEP" if keep else "REMOVE",
                   "confidence_score": round(min(1.0, 0.5 + abs(shift - 2) / 4), 3)}
        return LlmReply(json.dumps(ans), 0, 0, "end_turn", self.model)
