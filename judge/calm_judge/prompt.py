"""Renders the versioned judge prompt (prompt_v1.md) from a judge request."""
from __future__ import annotations

import math
import re
from dataclasses import dataclass
from importlib import resources

PROMPT_VERSION = "v1"
FULL_CONTEXT = 25   # points before and after the outlier (paper §3.5 example: 25 and 25)


@dataclass(frozen=True)
class Prompt:
    version: str
    system: str
    user: str


def _load_template(version: str) -> tuple[str, str]:
    text = resources.files("calm_judge").joinpath(f"prompt_{version}.md").read_text(encoding="utf-8")
    text = re.sub(r"<!--.*?-->\s*", "", text, flags=re.S)
    m = re.match(r"\s*=== system ===\n(.*?)\n=== user ===\n(.*)\Z", text, flags=re.S)
    if not m:
        raise ValueError(f"prompt_{version}.md: expected '=== system ===' and '=== user ===' sections")
    return m.group(1).strip(), m.group(2).rstrip() + "\n"


def num(x: float) -> str:
    """Six significant digits: stable across platforms, so equal inputs give equal prompts
    (and cache keys), and short enough to keep the prompt small."""
    if x is None or not math.isfinite(x):
        return "n/a"
    s = f"{x:.6g}"
    return "0" if s == "-0" else s


def _mean_std(xs: list[float]) -> tuple[str, str]:
    if not xs:
        return "n/a", "n/a"
    m = sum(xs) / len(xs)
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / len(xs))   # population std
    return num(m), num(sd)


def build(req, version: str = PROMPT_VERSION) -> Prompt:
    """`req` needs ts, actual, predicted, lo, hi, before, after (attributes or dict keys)."""
    get = req.get if isinstance(req, dict) else (lambda k: getattr(req, k))
    system, user = _load_template(version)
    before, after = list(get("before")), list(get("after"))
    mb, sb = _mean_std(before)
    ma, sa = _mean_std(after)
    if not after:
        note = "No values after the outlier are available yet (end of the stream or missing data).\n"
    elif len(after) < FULL_CONTEXT:
        note = (f"Only {len(after)} values after the outlier were available "
                "(end of the stream or missing data).\n")
    else:
        note = ""
    fields = {
        "ts": str(get("ts")), "actual": num(get("actual")), "predicted": num(get("predicted")),
        "lo": num(get("lo")), "hi": num(get("hi")),
        "n_before": str(len(before)), "n_after": str(len(after)),
        "before": "[" + ", ".join(num(v) for v in before) + "]",
        "after": "[" + ", ".join(num(v) for v in after) + "]" if after else "[]",
        "after_note": note,
        "mean_before": mb, "std_before": sb, "mean_after": ma, "std_after": sa,
    }
    # Plain {name} substitution: the JSON example in the template contains braces too.
    rendered = re.sub(r"\{(\w+)\}", lambda m: fields.get(m.group(1), m.group(0)), user)
    return Prompt(version, system, rendered)
