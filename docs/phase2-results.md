# Phase 2 results: the LLM judge

Date: 2026-11-20. Plan: §6 of `IMPLEMENTATION_PLAN.md`. Deviations: D-07, D-23, D-24 (and D-25, open).

## What was built

- **Judge service** (`judge/`, FastAPI in Docker, compose profile `judge`, port 8001). One request per
  flagged point: build the prompt (`prompt_v1.md`, the paper's five parts), look it up in a SQLite cache,
  reserve the worst-case cost against the run's budget, call the model, parse the JSON answer (one retry
  with a "JSON only" reminder), cache it. Claude Haiku 5.5 through the Anthropic API with structured
  outputs (a JSON schema, so the answer always parses) and effort `low`. Pacing adapts to the account's
  rate limits from the API's response headers. Backends: `anthropic` (used here), `ollama` (local models,
  see [judge-bakeoff.md](judge-bakeoff.md)), and a deterministic `heuristic` for dry runs and tests.
- **Delayed judgment in Flink** (`DelayedJudgeFunction`). The anomaly scorer emits each flagged point
  as a candidate with the 25 points before it; the function collects the 25 scored points after it and
  sends it as soon as it has them, or when an event-time timer at the end of the window that holds
  ts + 25 fires (end of stream). The request goes to the judge through Flink's async I/O (512 in flight).
  KEEP goes to a `keep` output with the actual value, REMOVE to a `cleaned` output with the value
  replaced by the forecast (Phase 3 consumes both), and every verdict, with its reasoning, goes to the
  Iceberg table `calm.verdicts` (exactly-once) and the `judge.verdicts` topic.
- **Checks**: 33 judge tests, 34 Java tests (9 for the delayed-judgment paths the plan lists: mid-window,
  end of window, end of stream with partial context, overlapping anomalies; plus a MiniCluster run with a
  fake judge), 58 bench tests. A Grafana row for the judge (verdicts, cache hits, latency, spend).

## Acceptance (plan §6)

Data: WSD_94, the first 80% (the training portion, 14,600 points), static TimesFM 1.0. The replay flags
1,237 points (391 runs of consecutive points, the longest 85).

| Check | Result |
|---|---|
| Golden test: the paper's CPU example → KEEP | **pass**: KEEP, confidence 0.93. Its mirror (spike, then back to 30%) → REMOVE, 0.97 |
| Verdicts land in Iceberg with reasoning | **pass**: `calm.verdicts` has 1,237 rows for run 1, one per flagged point (0 missing, 0 duplicates, 0 unexpected), all 1,237 with reasoning text |
| Cache hit rate on a second run = 100% | **pass**: run 2 had 1,237 of 1,237 cache hits, 0 LLM calls, $0, and the same 878 KEEP / 359 REMOVE |
| USD spend printed and under cap | **pass**: run 1 printed $0.1491 of the $5.00 cap |
| Hand-check 20 verdicts on WSD_94 | **done**: 13 of 20 agree, all 10 KEEP, 3 of 10 REMOVE; see [judge-spotcheck.md](judge-spotcheck.md) |

### The two runs

| | Run 1 `p2-20261120-134203` | Run 2 `p2-20261120-134855` |
|---|---|---|
| Verdicts / flagged points | 1,237 / 1,237 | 1,237 / 1,237 |
| KEEP / REMOVE | 878 / 359 | 878 / 359 |
| Mean confidence, KEEP / REMOVE | 0.79 / 0.76 | same |
| Full context (25 after) / partial | 1,237 / 0 | same |
| Cache hits | 522 (42%)¹ | 1,237 (100%) |
| LLM calls | 715 | 0 |
| Parse failures / refusals / judge failures / budget exhausted | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |
| Tokens in / out | 667,011 / 164,745 | 0 / 0 |
| Spend | $0.1491 | $0.0000 |
| Replay start to report | 3 min 13 s | 25 s |

¹ The 522 hits are the points an earlier, failed attempt had already judged (below). With an empty cache
run 1 would have made 1,237 calls for about $0.26.

The judge paced itself to 80% of the tightest per-minute limit the API reported (4,000 requests,
2M input tokens, 400K output tokens per minute), i.e. 1,000 calls/min, after starting at 50/min until
the first answer. The median uncached latency in the verdict rows, 90 s, is mostly queueing: the 1,237
requests arrive within seconds of each other and Flink holds up to 512 of them open at once.

### Spend

Everything Phase 2 sent to the API, from the judge's own accounting (`scripts\judge-spend.cmd`):

| Run | Calls | Tokens in / out | USD |
|---|---|---|---|
| `p2-20261120-132900` (failed attempt) | 522 | 489,034 / 115,340 | 0.1066 |
| golden tests | 8 | 4,385 / 998 | 0.0004 |
| `p2-20261120-134203` (run 1) | 715 | 667,011 / 164,745 | 0.1491 |
| `p2-20261120-134855` (run 2) | 0 | 0 / 0 | 0.0000 |
| **Total** | **1,245** | **1,160,430 / 281,083** | **0.2560** |

About $0.21 per 1,000 verdicts (≈ 940 input and 230 output tokens each). The cache now holds a verdict for
every flagged point of WSD_94's training portion, so replays of it are free.

## What went wrong first

The first live attempt (`p2-20261120-132900`) judged 522 points but committed nothing: no checkpoint
completed, so the Iceberg sinks never committed and the report waited until it timed out with 0 verdicts.
Two causes, both fixed (commit e08951c):

1. **A stale job jar.** The build was skipped because the jar was newer than the sources, but a source
   edit had landed during the previous build, so the jar lacked unaligned checkpoints and tolerable
   checkpoint failures. With a burst of judge requests the job is back-pressured, aligned checkpoints
   time out, and the first failure failed the job. The freshness check now compares a hash of the
   sources (`flink/target/source.sha256`), not timestamps.
2. **TaskManager out of metaspace.** Each submitted job loads the Iceberg, Kafka and Hadoop classes again
   and the old classloaders are not freed, so after several jobs on one TaskManager the next one fails
   with `OutOfMemoryError: Metaspace`. The second run of that attempt (`p2-20261120-133516`) died this
   way before it judged anything. Now: 512 MB metaspace, a 2 GB TaskManager, and a TaskManager restart
   before each run. This is a mitigation; the proper fix is to put those jars in Flink's `lib/` instead
   of the job jar (to do before Phase 4's long runs).

Also changed after that attempt: `phase2.cmd` stops if run 1 fails, the report waits for the first
commit before it starts its idle timer, and the judge's pacing adapts to the account's limits instead of
a fixed 50 calls/min.

## Judge quality

From the hand check ([judge-spotcheck.md](judge-spotcheck.md)): KEEP verdicts were all right; most
REMOVE verdicts in the sample were wrong in one systematic way. When a level shift started before the
±25-point window, the judge sees similar values on both sides, calls the point transient, and REMOVE
would replace a good value with the stale forecast. The paper reports no accuracy figure for its judge
(§3.5 shows examples only), so there is nothing to compare this with. Prompt v1 is kept for now so that
Phases 3 and 4 replicate the paper's design; a v2 prompt is the obvious candidate for Phase 5's extension
(D-25).

## Local models

Before using Claude, four local models were tried through Ollama on the laptop (4 GB GPU). Three fail
the paper's mirror case (they lean to KEEP). qwen3:4b gets 6 of 7 cases right with the GPU to itself, but
at about 20 s per judgment WSD_94's 1,237 points would take some 7 hours, against 3 minutes and $0.15
for Claude. Details in [judge-bakeoff.md](judge-bakeoff.md). The backend stays in the code
(`CALM_JUDGE_LLM=ollama`).

## How to reproduce

`scripts\phase2.cmd` (needs `ANTHROPIC_API_KEY` in `.env`, see `.env.example`): build, start the stack
and the judge, golden tests, run 1, then run 2 from the cache. Logs: `runs\logs\phase2-run1-latest.log`,
`phase2-run2-latest.log`; reports: `runs\phase2\<run>\judge-report.md`. Then `judge-spotcheck.cmd`
for the plots, `judge-report.cmd` to re-read the verdicts, `judge-spend.cmd` for the spend table.
`phase2-dryrun.cmd` runs the same pipeline with the heuristic judge and no API key.
