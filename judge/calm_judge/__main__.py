"""python -m calm_judge [serve | golden | bakeoff]

golden   the acceptance cases (paper §3.5 CPU example and its mirror); exit 6 if any is wrong
bakeoff  golden + harder synthetic cases, with latency and tokens: for choosing a local model
"""
from __future__ import annotations

import asyncio
import sys


def golden() -> int:
    """One event loop for every case: the HTTP clients (Ollama, Anthropic) belong to the loop that
    first used them."""
    from .app import JudgeRequest, make_judge
    from .golden import cases

    async def run() -> bool:
        judge = make_judge()
        ok = True
        for name, req, expected in cases():
            v = await judge.judge(JudgeRequest(**req))
            good = v["decision"] == expected and not (v["parse_failed"] or v["judge_failed"] or v["budget_exhausted"])
            ok &= good
            print(f"{'PASS' if good else 'FAIL'}  {name}: {v['decision']} (expected {expected}), "
                  f"confidence {v['confidence']:.2f}, cache_hit={v['cache_hit']}, ${v['usd']:.5f}, "
                  f"{v['input_tokens']} in / {v['output_tokens']} out tokens")
            print(f"      reasoning: {v['reasoning'][:400]}")
            if v.get("error"):
                print(f"      error: {v['error']}")
        return ok
    return 0 if asyncio.run(run()) else 6


def bakeoff() -> int:
    """Golden + harder cases against a throwaway in-memory cache, after one untimed warm-up call
    (loading the model), so the timings are per judgment."""
    import time
    from .app import JudgeRequest, make_judge
    from .cache import Store
    from .golden import cases, extra_cases
    all_cases = cases() + extra_cases()

    async def run() -> int:
        judge = make_judge(store=Store(":memory:"))
        print(f"model {judge.model}")
        t = time.monotonic()
        try:
            await judge.llm.complete("Answer in JSON.", 'Reply {"reasoning_steps": "ok", "decision": "REMOVE", '
                                                       '"confidence_score": 0.5}')
        except Exception as e:  # noqa: BLE001
            print(f"warm-up failed: {e}")
        print(f"warm-up (model load) {time.monotonic() - t:.1f}s")
        right, total = 0, 0.0
        for name, req, expected in all_cases:
            t = time.monotonic()
            v = await judge.judge(JudgeRequest(**req))
            dt = time.monotonic() - t
            total += dt
            ok = v["decision"] == expected and not (v["parse_failed"] or v["judge_failed"])
            right += ok
            flag = "parse_failed" if v["parse_failed"] else (
                "judge_failed: " + str(v["error"])[:120] if v["judge_failed"] else "")
            print(f"{'OK ' if ok else 'BAD'} {dt:6.1f}s  {v['decision']:6s} {v['confidence']:.2f}  (expected {expected})  "
                  f"{v['input_tokens']:>5} in {v['output_tokens']:>4} out  {name} {flag}")
            print(f"         {v['reasoning'][:220]}")
        print(f"RESULT {judge.model}: {right}/{len(all_cases)} right, {total:.1f}s total, "
              f"{total / len(all_cases):.1f}s per judgment")
        return right
    right = asyncio.run(run())
    return 0 if right == len(all_cases) else 6


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    cmd = argv[0] if argv else "serve"
    if cmd == "serve":
        from .app import main as serve
        serve()
        return 0
    if cmd == "golden":
        return golden()
    if cmd == "bakeoff":
        return bakeoff()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main())
