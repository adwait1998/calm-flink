import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from calm_judge.budget import Budget  # noqa: E402
from calm_judge.cache import Store  # noqa: E402
from calm_judge.llm import LlmReply  # noqa: E402
from calm_judge.service import Judge  # noqa: E402


class ScriptedLLM:
    """Returns the queued answers in order (str = answer text, Exception = raised)."""
    model = "claude-haiku-5-5"

    def __init__(self, *answers, tokens=(900, 150), stop_reason="end_turn"):
        self.answers = list(answers)
        self.calls = []
        self.tokens = tokens
        self.stop_reason = stop_reason

    async def complete(self, system, user):
        self.calls.append(user)
        a = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(a, Exception):
            raise a
        return LlmReply(a, self.tokens[0], self.tokens[1], self.stop_reason, self.model)


def answer(decision="KEEP", conf=0.9, why="level moved"):
    return json.dumps({"reasoning_steps": why, "decision": decision, "confidence_score": conf})


def request(run="r1", ts=500, after=None, **kw):
    from calm_judge.app import JudgeRequest
    before = [10.0 + 0.1 * (i % 3) for i in range(25)]
    after = [20.0 + 0.1 * (i % 3) for i in range(25)] if after is None else after
    return JudgeRequest(run_id=run, series_id="s", ts=ts, actual=30.0, predicted=10.1, lo=9.5, hi=10.7,
                        score=30.0, before=before, after=after, **kw)


@pytest.fixture
def make():
    def _make(llm, max_usd=5.0, max_calls=0):
        store = Store(":memory:")
        return Judge(llm, store, Budget(store, llm.model, max_usd, max_calls))
    return _make
