"""Per-run spend cap for LLM calls (CALM_JUDGE_MAX_USD, CALM_JUDGE_MAX_CALLS).

Each call reserves its worst-case cost first (estimated prompt tokens + max_tokens of output),
so concurrent calls can never overshoot the cap, then settles at the cost the API reports.
Spend is persisted per run in the Store, so a judge restart keeps counting.
"""
from __future__ import annotations

import os
import threading

# USD per million tokens (platform.claude.com/docs/en/about-claude/pricing, 2026-11-20).
# Haiku 5.5 is tiered: prompts over 100K tokens cost more; the judge's prompts are ~1K tokens.
PRICES = {
    "claude-haiku-5-5": {"input": 0.10, "output": 0.50, "input_long": 0.50, "output_long": 2.50, "long_from": 100_000},
    "claude-haiku-4-5": {"input": 1.00, "output": 5.00},
    "claude-sonnet-5-5": {"input": 2.00, "output": 10.00},
    "fake-heuristic": {"input": 0.0, "output": 0.0},
}


def price_for(model: str) -> dict:
    if model.startswith("ollama/"):          # local model: no per-token cost (calls can still be capped)
        return {"input": 0.0, "output": 0.0}
    p = dict(PRICES.get(model, {}))
    if "CALM_JUDGE_PRICE_IN" in os.environ:
        p["input"] = float(os.environ["CALM_JUDGE_PRICE_IN"])
    if "CALM_JUDGE_PRICE_OUT" in os.environ:
        p["output"] = float(os.environ["CALM_JUDGE_PRICE_OUT"])
    if "input" not in p or "output" not in p:
        raise ValueError(f"no price for model {model!r}: add it to budget.PRICES or set "
                         "CALM_JUDGE_PRICE_IN / CALM_JUDGE_PRICE_OUT (USD per million tokens)")
    return p


def cost_usd(price: dict, input_tokens: int, output_tokens: int) -> float:
    long_ = "long_from" in price and input_tokens > price["long_from"]
    pin = price["input_long"] if long_ else price["input"]
    pout = price["output_long"] if long_ else price["output"]
    return (input_tokens * pin + output_tokens * pout) / 1e6


def estimate_prompt_tokens(text: str) -> int:
    """Deliberately high: about 2.5 characters per token (digits and commas tokenize densely)."""
    return int(len(text) / 2.5) + 64


class Budget:
    def __init__(self, store, model: str, max_usd: float, max_calls: int = 0):
        self.store = store
        self.price = price_for(model)
        self.max_usd = max_usd
        self.max_calls = max_calls      # 0 = no limit on the number of calls
        self._lock = threading.Lock()
        self._reserved: dict[str, tuple[float, int]] = {}   # run -> (usd, calls) in flight

    def try_reserve(self, run_id: str, worst_usd: float) -> bool:
        with self._lock:
            spent = self.store.run(run_id)
            r_usd, r_calls = self._reserved.get(run_id, (0.0, 0))
            if spent["usd"] + r_usd + worst_usd > self.max_usd:
                return False
            if self.max_calls and spent["llm_calls"] + r_calls + 1 > self.max_calls:
                return False
            self._reserved[run_id] = (r_usd + worst_usd, r_calls + 1)
            return True

    def release(self, run_id: str, worst_usd: float) -> None:
        with self._lock:
            r_usd, r_calls = self._reserved.get(run_id, (0.0, 0))
            self._reserved[run_id] = (max(0.0, r_usd - worst_usd), max(0, r_calls - 1))

    def settle(self, run_id: str, worst_usd: float, input_tokens: int, output_tokens: int) -> float:
        usd = cost_usd(self.price, input_tokens, output_tokens)
        with self._lock:
            self.store.add_to_run(run_id, llm_calls=1, input_tokens=input_tokens,
                                  output_tokens=output_tokens, usd=usd)
            r_usd, r_calls = self._reserved.get(run_id, (0.0, 0))
            self._reserved[run_id] = (max(0.0, r_usd - worst_usd), max(0, r_calls - 1))
        return usd
