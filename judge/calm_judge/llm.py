"""LLM backends for the judge.

AnthropicLLM: Claude through the official SDK (D-07). Haiku 5.5 takes no temperature/top_p/top_k
(the API rejects them) and no assistant prefill, so the answer format comes from structured
outputs (output_config.format = JSON schema) and adaptive thinking is kept low (effort "low").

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
