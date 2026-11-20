"""The judge: cache -> budget -> LLM -> strict parse (one retry) -> cache. Never raises for a
bad answer or a failed call; the stream always gets a verdict (paper §3.4, plan §6)."""
from __future__ import annotations

import asyncio
import logging
import time

from prometheus_client import Counter, Histogram

from . import prompt as P
from .budget import Budget, estimate_prompt_tokens
from .cache import Store, cache_key
from .llm import LlmError
from .parse import JSON_ONLY_REMINDER, ParseError, parse_answer

log = logging.getLogger("calm_judge")

REQUESTS = Counter("calm_judge_requests_total", "Judge requests by outcome", ["outcome"])
LLM_CALLS = Counter("calm_judge_llm_calls_total", "LLM API calls (retries included)")
TOKENS = Counter("calm_judge_tokens_total", "LLM tokens", ["kind"])
USD = Counter("calm_judge_usd_total", "LLM spend in USD")
PARSE_FAILURES = Counter("calm_judge_parse_failures_total", "Answers that failed the strict parser")
LATENCY = Histogram("calm_judge_request_seconds", "Judge request latency, queueing included",
                    buckets=(.001, .01, .1, .5, 1, 2, 5, 10, 30, 60, 120, 300))
LLM_LATENCY = Histogram("calm_judge_llm_seconds", "One LLM call", buckets=(.1, .25, .5, 1, 2, 4, 8, 16, 32))


class Judge:
    def __init__(self, llm, store: Store, budget: Budget, prompt_version: str = P.PROMPT_VERSION,
                 max_tokens: int = 1024):
        self.llm = llm
        self.store = store
        self.budget = budget
        self.prompt_version = prompt_version
        self.max_tokens = max_tokens
        self._inflight: dict[str, asyncio.Future] = {}
        self._last_budget_log = 0.0

    @property
    def model(self) -> str:
        return self.llm.model

    def _base(self, req) -> dict:
        return {"run_id": req.run_id, "series_id": req.series_id, "ts": req.ts, "model": self.model,
                "prompt_version": self.prompt_version, "before_count": len(req.before),
                "after_count": len(req.after), "cache_hit": False, "parse_failed": False,
                "budget_exhausted": False, "judge_failed": False, "refused": False,
                "input_tokens": 0, "output_tokens": 0, "usd": 0.0, "error": None}

    async def judge(self, req) -> dict:
        t0 = time.monotonic()
        try:
            out = await self._judge(req)
        finally:
            LATENCY.observe(time.monotonic() - t0)
        out["latency_ms"] = int((time.monotonic() - t0) * 1000)
        return out

    async def _judge(self, req) -> dict:
        pr = P.build(req, self.prompt_version)
        key = cache_key(self.model, self.prompt_version, pr.system, pr.user)
        base = self._base(req)
        self.store.add_to_run(req.run_id, requests=1)

        hit = self.store.get(key)
        if hit is None and key in self._inflight:      # identical request already being judged
            await asyncio.shield(self._inflight[key])
            hit = self.store.get(key)
        if hit is not None:
            REQUESTS.labels("cache_hit").inc()
            self.store.add_to_run(req.run_id, cache_hits=1)
            return {**base, **hit, "cache_hit": True, "model": hit["model"]}

        fut = asyncio.get_running_loop().create_future()
        self._inflight[key] = fut
        try:
            return await self._ask(req, pr, key, base)
        finally:
            self._inflight.pop(key, None)
            if not fut.done():
                fut.set_result(None)

    async def _ask(self, req, pr, key: str, base: dict) -> dict:
        raw, err = None, None
        for attempt in (1, 2):
            user = pr.user if attempt == 1 else pr.user + JSON_ONLY_REMINDER
            worst = self.budget.price["input"] * estimate_prompt_tokens(pr.system + user) / 1e6 \
                + self.budget.price["output"] * self.max_tokens / 1e6
            if not self.budget.try_reserve(req.run_id, worst):
                return self._budget_exhausted(req, base)
            t = time.monotonic()
            try:
                reply = await self.llm.complete(pr.system, user)
            except LlmError as e:
                self.budget.release(req.run_id, worst)
                self.store.add_to_run(req.run_id, failures=1)
                REQUESTS.labels("failed").inc()
                log.warning("judge call failed for %s/%s@%s: %s", req.run_id, req.series_id, req.ts, e)
                return {**base, "decision": "REMOVE", "confidence": 0.0, "reasoning": "", "judge_failed": True,
                        "error": str(e)[:300]}
            LLM_LATENCY.observe(time.monotonic() - t)
            LLM_CALLS.inc()
            usd = self.budget.settle(req.run_id, worst, reply.input_tokens, reply.output_tokens)
            TOKENS.labels("input").inc(reply.input_tokens)
            TOKENS.labels("output").inc(reply.output_tokens)
            USD.inc(usd)
            base["input_tokens"] += reply.input_tokens
            base["output_tokens"] += reply.output_tokens
            base["usd"] += usd
            raw = reply.text
            if reply.stop_reason == "refusal":
                REQUESTS.labels("refused").inc()
                v = {**base, "decision": "REMOVE", "confidence": 0.0, "reasoning": "", "refused": True,
                     "error": "model refused"}
                self.store.put(key, v, pr.user, raw)
                return v
            try:
                a = parse_answer(raw)
            except ParseError as e:
                err = str(e)
                PARSE_FAILURES.inc()
                log.info("unparseable judge answer (attempt %d, stop_reason %s): %s", attempt, reply.stop_reason, err)
                continue
            REQUESTS.labels("llm").inc()
            v = {**base, "decision": a.decision, "confidence": a.confidence, "reasoning": a.reasoning}
            self.store.put(key, v, pr.user, raw)
            return v
        # Two unparseable answers: REMOVE with zero confidence, cached so a replay is identical.
        self.store.add_to_run(req.run_id, parse_failures=1)
        REQUESTS.labels("parse_failed").inc()
        v = {**base, "decision": "REMOVE", "confidence": 0.0, "reasoning": "", "parse_failed": True,
             "error": f"unparseable answer: {err}"}
        self.store.put(key, v, pr.user, raw)
        return v

    def _budget_exhausted(self, req, base: dict) -> dict:
        self.store.add_to_run(req.run_id, budget_exhausted=1)
        REQUESTS.labels("budget_exhausted").inc()
        now = time.monotonic()
        if now - self._last_budget_log > 60:
            self._last_budget_log = now
            log.warning("judge budget exhausted for run %s (cap $%.2f): answering REMOVE", req.run_id,
                        self.budget.max_usd)
        return {**base, "decision": "REMOVE", "confidence": 0.0, "reasoning": "", "budget_exhausted": True}
