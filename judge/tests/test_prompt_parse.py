import json

import pytest

from calm_judge import prompt as P
from calm_judge.golden import cases
from calm_judge.parse import ParseError, parse_answer


def test_prompt_has_the_papers_sections_and_fills_every_field():
    p = P.build(cases()[0][1])
    assert p.version == "v1" and p.system.startswith("You are an expert time-series analyst")
    for part in ("## Outlier", "Timestamp: 1000", "Actual value: 95", "Predicted value: 30.3",
                 "[26.8, 33.7]", "(25 points)", "## Statistical context", "mean 60.88", "KEEP if", "REMOVE if",
                 '{"reasoning_steps"'):
        assert part in p.user, part
    assert "{" not in p.user.replace('{"reasoning_steps"', "")   # no unfilled placeholder


def test_prompt_is_deterministic_and_notes_missing_after_points():
    req = dict(cases()[0][1])
    assert P.build(req).user == P.build(dict(req)).user
    short = P.build({**req, "after": req["after"][:7]}).user
    assert "Only 7 values after the outlier" in short and "(7 points)" in short
    none = P.build({**req, "after": []}).user
    assert "No values after the outlier" in none and "mean n/a" in none


def test_num_is_six_significant_digits():
    assert P.num(1234567.891) == "1.23457e+06" and P.num(0.1 + 0.2) == "0.3"
    assert P.num(-0.0) == "0" and P.num(float("nan")) == "n/a"


def test_parser_accepts_strict_json_and_fences():
    a = parse_answer('{"reasoning_steps": "x", "decision": "keep", "confidence_score": 1}')
    assert (a.decision, a.confidence, a.reasoning) == ("KEEP", 1.0, "x")
    assert parse_answer('```json\n{"reasoning_steps":"y","decision":"REMOVE","confidence_score":0.25}\n```').decision == "REMOVE"


@pytest.mark.parametrize("text", [
    "", "KEEP", "[1]", '{"decision": "KEEP", "confidence_score": 0.5}',
    '{"reasoning_steps": "x", "decision": "MAYBE", "confidence_score": 0.5}',
    '{"reasoning_steps": "x", "decision": "KEEP", "confidence_score": 1.5}',
    '{"reasoning_steps": "x", "decision": "KEEP", "confidence_score": true}',
    '{"reasoning_steps": "x", "decision": "KEEP", "confidence_score": "0.9"}',
    'Sure! {"reasoning_steps": "x", "decision": "KEEP", "confidence_score": 0.9}',
])
def test_parser_rejects_anything_else(text):
    with pytest.raises(ParseError):
        parse_answer(text)
