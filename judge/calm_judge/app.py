"""FastAPI judge service.

POST /judge          JudgeRequest -> verdict (decision, confidence, reasoning, cache_hit, ...)
GET  /runs/{run_id}  per-run accounting: requests, cache hits, LLM calls, tokens, USD
GET  /health, /metrics (Prometheus)

Config (env): ANTHROPIC_API_KEY, CALM_JUDGE_LLM=anthropic|ollama|heuristic, CALM_JUDGE_MODEL
(claude-haiku-5-5), CALM_JUDGE_MAX_USD (5.00 per run), CALM_JUDGE_MAX_CALLS (0 = no limit),
CALM_JUDGE_RPM (auto: 80% of the limits the API reports, starting at 50; or a number),
CALM_JUDGE_RPM_MAX (1000), CALM_JUDGE_CONCURRENCY (8), CALM_JUDGE_TIMEOUT_S (20),
CALM_JUDGE_MAX_TOKENS (1024), CALM_JUDGE_EFFORT (low), CALM_JUDGE_CACHE (/data/judge-cache.sqlite),
CALM_JUDGE_HOST (0.0.0.0), CALM_JUDGE_PORT (8001).
Ollama: CALM_JUDGE_OLLAMA_MODEL (qwen3:4b), CALM_JUDGE_OLLAMA_URL (http://host.docker.internal:11434),
CALM_JUDGE_OLLAMA_NUM_CTX (4096), CALM_JUDGE_OLLAMA_THINK (off for thinking models);
CALM_JUDGE_CONCURRENCY defaults to 2 and CALM_JUDGE_TIMEOUT_S to 300 for it.
"""
from __future__ import annotations

import logging
import math
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field, field_validator

from .budget import Budget
from .cache import Store
from .service import Judge


class JudgeRequest(BaseModel):
    run_id: str
    series_id: str
    ts: int
    actual: float
    predicted: float
    lo: float
    hi: float
    score: float = 0.0
    before: list[float] = Field(default_factory=list)
    after: list[float] = Field(default_factory=list)
    model_version: str = "base"

    @field_validator("actual", "predicted", "lo", "hi")
    @classmethod
    def _finite(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("must be finite")
        return v


def make_llm(env=os.environ):
    kind = env.get("CALM_JUDGE_LLM", "anthropic")
    if kind == "heuristic":
        from .llm import HeuristicLLM
        return HeuristicLLM()
    if kind == "ollama":
        from .llm import OllamaLLM
        return OllamaLLM(name=env.get("CALM_JUDGE_OLLAMA_MODEL", "qwen3:4b"),
                         base_url=env.get("CALM_JUDGE_OLLAMA_URL", "http://host.docker.internal:11434"),
                         max_tokens=int(env.get("CALM_JUDGE_MAX_TOKENS", 1024)),
                         timeout_s=float(env.get("CALM_JUDGE_TIMEOUT_S", 300)),
                         concurrency=int(env.get("CALM_JUDGE_CONCURRENCY", 2)),
                         num_ctx=int(env.get("CALM_JUDGE_OLLAMA_NUM_CTX", 4096)),
                         think=env.get("CALM_JUDGE_OLLAMA_THINK") or None)
    if kind != "anthropic":
        raise ValueError(f"CALM_JUDGE_LLM must be anthropic, ollama or heuristic, got {kind!r}")
    if not env.get("ANTHROPIC_API_KEY"):
        raise RuntimeError("ANTHROPIC_API_KEY is not set (put it in .env; see .env.example)")
    from .llm import AnthropicLLM
    return AnthropicLLM(model=env.get("CALM_JUDGE_MODEL", "claude-haiku-5-5"),
                        max_tokens=int(env.get("CALM_JUDGE_MAX_TOKENS", 1024)),
                        effort=env.get("CALM_JUDGE_EFFORT", "low"),
                        timeout_s=float(env.get("CALM_JUDGE_TIMEOUT_S", 20)),
                        rpm=env.get("CALM_JUDGE_RPM", "auto"),
                        rpm_max=float(env.get("CALM_JUDGE_RPM_MAX", 1000)),
                        concurrency=int(env.get("CALM_JUDGE_CONCURRENCY", 8)))


def make_judge(env=os.environ, llm=None, store=None) -> Judge:
    llm = llm or make_llm(env)
    store = store or Store(env.get("CALM_JUDGE_CACHE", "/data/judge-cache.sqlite"))
    budget = Budget(store, llm.model, float(env.get("CALM_JUDGE_MAX_USD", 5.0)),
                    int(env.get("CALM_JUDGE_MAX_CALLS", 0)))
    return Judge(llm, store, budget, max_tokens=int(env.get("CALM_JUDGE_MAX_TOKENS", 1024)))


def create_app(judge: Judge | None = None) -> FastAPI:
    state: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state["judge"] = judge or make_judge()
        j = state["judge"]
        logging.getLogger("calm_judge").info("judge ready: model %s, prompt %s, cap $%.2f/run, %d cached verdicts",
                                             j.model, j.prompt_version, j.budget.max_usd, j.store.verdict_count())
        yield

    app = FastAPI(title="calm-judge", lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc: RequestValidationError):
        # FastAPI's default echoes the input, and a NaN input cannot be serialised back.
        return JSONResponse(status_code=422, content={"detail": [
            {"loc": list(e.get("loc", ())), "msg": e.get("msg", "")} for e in exc.errors()]})

    @app.post("/judge")
    async def judge_endpoint(req: JudgeRequest):
        return await state["judge"].judge(req)

    @app.get("/runs/{run_id}")
    async def run_endpoint(run_id: str):
        j = state["judge"]
        r = j.store.run(run_id)
        r["cap_usd"] = j.budget.max_usd
        r["cache_hit_rate"] = r["cache_hits"] / r["requests"] if r["requests"] else None
        return r

    @app.get("/health")
    async def health():
        j = state["judge"]
        lim = getattr(j.llm, "limiter", None)
        return {"status": "ok", "model": j.model, "prompt_version": j.prompt_version,
                "cap_usd_per_run": j.budget.max_usd, "cached_verdicts": j.store.verdict_count(),
                "calls_per_minute": lim.rpm if lim else None,
                "api_limits": getattr(j.llm, "limits_seen", None)}

    @app.get("/metrics")
    async def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    import uvicorn
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    uvicorn.run(create_app(), host=os.environ.get("CALM_JUDGE_HOST", "0.0.0.0"),
                port=int(os.environ.get("CALM_JUDGE_PORT", 8001)), log_level="warning")


if __name__ == "__main__":
    main()
