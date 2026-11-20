"""python -m calm_judge [serve | golden]"""
from __future__ import annotations

import asyncio
import sys


def golden() -> int:
    from .app import JudgeRequest, make_judge
    from .golden import cases
    judge = make_judge()
    ok = True
    for name, req, expected in cases():
        v = asyncio.run(judge.judge(JudgeRequest(**req)))
        good = v["decision"] == expected and not (v["parse_failed"] or v["judge_failed"] or v["budget_exhausted"])
        ok &= good
        print(f"{'PASS' if good else 'FAIL'}  {name}: {v['decision']} (expected {expected}), "
              f"confidence {v['confidence']:.2f}, cache_hit={v['cache_hit']}, ${v['usd']:.5f}, "
              f"{v['input_tokens']} in / {v['output_tokens']} out tokens")
        print(f"      reasoning: {v['reasoning'][:400]}")
        if v.get("error"):
            print(f"      error: {v['error']}")
    return 0 if ok else 6


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    cmd = argv[0] if argv else "serve"
    if cmd == "serve":
        from .app import main as serve
        serve()
        return 0
    if cmd == "golden":
        return golden()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main())
