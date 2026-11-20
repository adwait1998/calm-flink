"""Strict parser for the judge's JSON answer."""
from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass

SCHEMA = {   # sent as the structured-output schema; reasoning first, so it precedes the decision
    "type": "object",
    "properties": {
        "reasoning_steps": {"type": "string"},
        "decision": {"type": "string", "enum": ["KEEP", "REMOVE"]},
        "confidence_score": {"type": "number"},
    },
    "required": ["reasoning_steps", "decision", "confidence_score"],
    "additionalProperties": False,
}

JSON_ONLY_REMINDER = ("\n\nYour previous answer could not be parsed. Reply with exactly one JSON object with the "
                      "keys reasoning_steps (string), decision (\"KEEP\" or \"REMOVE\") and confidence_score "
                      "(number from 0 to 1), and nothing else.")


class ParseError(ValueError):
    pass


@dataclass(frozen=True)
class Answer:
    decision: str          # KEEP | REMOVE
    confidence: float      # 0..1
    reasoning: str


def parse_answer(text: str) -> Answer:
    """Exactly one JSON object (optionally inside a ```json fence) with the three keys.
    Decision is case-insensitive (structured outputs may change enum casing); confidence
    must be a finite number in [0, 1]. Anything else raises ParseError."""
    if text is None:
        raise ParseError("empty answer")
    s = text.strip()
    m = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", s, flags=re.S)
    if m:
        s = m.group(1)
    try:
        obj = json.loads(s)
    except json.JSONDecodeError as e:
        raise ParseError(f"not JSON: {e.msg}") from None
    if not isinstance(obj, dict):
        raise ParseError("not a JSON object")
    missing = {"reasoning_steps", "decision", "confidence_score"} - obj.keys()
    if missing:
        raise ParseError(f"missing keys: {sorted(missing)}")
    decision = obj["decision"]
    if not isinstance(decision, str) or decision.strip().upper() not in ("KEEP", "REMOVE"):
        raise ParseError(f"decision must be KEEP or REMOVE, got {decision!r}")
    conf = obj["confidence_score"]
    if isinstance(conf, bool) or not isinstance(conf, (int, float)) or not math.isfinite(conf) or not 0 <= conf <= 1:
        raise ParseError(f"confidence_score must be a number in [0, 1], got {conf!r}")
    reasoning = obj["reasoning_steps"]
    if not isinstance(reasoning, str):
        raise ParseError("reasoning_steps must be a string")
    return Answer(decision.strip().upper(), float(conf), reasoning.strip())
