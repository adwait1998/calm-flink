# Phase 3 results: closing the loop

Date: 2026-11-21. Plan: §7 of `IMPLEMENTATION_PLAN.md`. Deviations: D-26 to D-32.
Acceptance run: `p3-20261121-170802` (WSD_94, first 80% replayed at 15 points/s, judge on).

## What was built

- **Batching** (`FinetuneBatchFunction`, Flink). The cleaned stream is the scored stream with every
  REMOVE point replaced by its forecast (paper §3.5). A batch is the 1,024 cleaned points ending at a
  KEEP point; batches do not overlap. It is released only once event time guarantees that every verdict
  up to it has arrived, so the batches do not depend on the order verdicts come back in (D-26). The
  paper's literal rule (N consecutive KEEP points) is implemented too, but never fires on real data.
- **Fine-tune worker** (`finetune-worker/calm_finetune`, native on the laptop). One batch at a time from
  `finetune.batches`; starts from the run's latest version of that series, else the base model; trains
  with TimesFM's own routine (`TimesFMFinetuner`, all 204M parameters, on the CPU; D-27 to D-29); saves
  `models/<run>/<series>/timesfm_finetuned_<timestamp>.pth`; publishes the version on `model.versions`.
  A SQLite registry makes it idempotent on the batch id and records every attempt.
- **Hot swap** (model server + Flink). The model server watches `model.versions` and swaps a series'
  model in place under a lock, so the old version serves until the new one is ready. Flink broadcasts the
  versions too (broadcast state) and sends the latest one as a hint. Every score records the version the
  server actually used (D-30).
- **Run completion and scoring**: `calm_finetune wait` (every batch trained, the final version serving)
  writes `final_models.json`. Then the final model, and each earlier version, is scored on the 20% hold-out
  with the Phase 0 scorer (D-10).
- **Grafana**: a "Fine-tuning and model swap (Phase 3)" row.
- **Tests**: 50 Java (including the batching, version broadcast and watermark tests), 9 worker,
  12 model server, 60 bench, 33 judge.

## Acceptance (plan §7)

| Check | Result |
|---|---|
| At least one fine-tune cycle completes | **pass**: 13 cycles (v1–v13), 43–62 s each |
| `model.versions` shows ≥ 1 version | **pass**: 13 versions, each trained from the one before |
| Grafana shows the swap | **pass**: "Model version serving" steps from 0 to 13 during the run (screenshot below) |
| `anomaly.scores.model_version` changes mid-run | **pass**: 12 changes; base and v1–v12 each scored part of the stream (v13 arrived after the last window) |
| Final model on the 20% hold-out | **logged, direction does not match**: v13 scores AUC **0.4698** vs **0.5435** for the static model (Δ −0.074). The paper reports 0.5436 → 0.5900 (+0.046) |
| Kill the fine-tune worker mid-train → retrained once | **pass**: the first batch's attempts are "killed (unfinished), ok", and it has one version |
| Pipeline integrity (from Phase 2) | **pass**: 4,705 flagged points, 4,705 verdicts (0 missing, 0 duplicates); all 13 batches trained |

![Grafana: the Phase 3 acceptance run](img/phase3-dashboard.png)

## The fine-tune cycles

Hold-out AUC, flagged share and band width are measured for each version on its own, on the same
hold-out windows as Phase 0 (`scripts\version-auc.cmd`). Band width is the median (hi − lo) of the
anomaly band, divided by the median |value|.

| Version | Batch (ts) | KEEP / replaced in the batch | Trained from | Val. loss before → after | Cycle | Hold-out AUC | Δ vs static | Hold-out flagged | Band width |
|---|---|---|---|---|---|---|---|---|---|
| base (static) | | | | | | 0.5435 | | 4.9% | 0.60 |
| v1 | 271–1,294 | 28 / 15 | base | 40,077 → 51,888 | 62 s | 0.5178 | -0.0257 | 14.2% | 0.40 |
| v2 | 1,480–2,503 | 59 / 24 | v1 | 51,234 → 13,625 | 57 s | 0.5749 | +0.0314 | 15.2% | 0.38 |
| v3 | 2,537–3,560 | 62 / 47 | v2 | 42,647 → 48,750 | 56 s | 0.5429 | -0.0005 | 21.4% | 0.29 |
| v4 | 3,611–4,634 | 167 / 89 | v3 | 6,598 → 9,516 | 55 s | 0.5553 | +0.0118 | 60.4% | 0.20 |
| v5 | 4,637–5,660 | 52 / 119 | v4 | 47,443 → 37,947 | 57 s | 0.3824 | -0.1610 | 49.2% | 0.24 |
| v6 | 5,742–6,765 | 348 / 344 | v5 | 126,145 → 69,735 | 56 s | 0.3675 | -0.1760 | 47.0% | 0.26 |
| v7 | 6,820–7,843 | 291 / 229 | v6 | 55,353 → 53,143 | 57 s | 0.3898 | -0.1537 | 48.3% | 0.23 |
| v8 | 7,849–8,872 | 342 / 187 | v7 | 153,185 → 87,203 | 54 s | 0.4374 | -0.1060 | 37.1% | 0.30 |
| v9 | 8,890–9,913 | 160 / 159 | v8 | 72,439 → 74,556 | 44 s | 0.4458 | -0.0977 | 33.3% | 0.30 |
| v10 | 10,072–11,095 | 339 / 184 | v9 | 16,716 → 13,442 | 44 s | 0.4582 | -0.0852 | 28.1% | 0.32 |
| v11 | 11,221–12,244 | 318 / 159 | v10 | 18,062 → 36,507 | 43 s | 0.4475 | -0.0959 | 30.5% | 0.31 |
| v12 | 12,298–13,321 | 34 / 113 | v11 | 14,549 → 25,441 | 44 s | 0.4665 | -0.0769 | 20.9% | 0.37 |
| v13 | 13,330–14,353 | 148 / 60 | v12 | 66,874 → 387,133 | 46 s | 0.4698 | -0.0737 | 37.9% | 0.31 |

v1–v3 come out identical in both full runs (same AUC to four decimals), so training is deterministic.
The later versions differ a little, because swap timing decides which model scored which points.

## Which model scored which points

| Model version | Scored ts | Points | Flagged |
|---|---|---|---|
| base | 128–3,455 | 3,328 | 304 (9%) |
| v1 | 3,456–3,967 | 512 | 130 (25%) |
| v2 | 3,968–4,863 | 896 | 154 (17%) |
| v3 | 4,864–5,887 | 1,024 | 262 (26%) |
| v4 | 5,888–6,911 | 1,024 | 809 (79%) |
| v5 | 6,912–8,447 | 1,536 | 571 (37%) |
| v6 | 8,448–9,471 | 1,024 | 540 (53%) |
| v7 | 9,472–10,367 | 896 | 635 (71%) |
| v8 | 10,368–10,879 | 512 | 219 (43%) |
| v9 | 10,880–12,415 | 1,536 | 571 (37%) |
| v10 | 12,416–13,951 | 1,536 | 194 (13%) |
| v11 | 13,952–14,463 | 512 | 258 (50%) |
| v12 | 14,464–14,599 | 136 | 58 (43%) |

## The result: fine-tuning hurts WSD_94 here

The paper's sensitivity study fine-tunes WSD_94 and gains +0.046. The loop as reconstructed here loses
0.074. The per-version numbers show how:

1. **Every fine-tune narrows the anomaly band.** It is 0.60 of the median value for the static model and
   0.20–0.40 for the fine-tuned versions. On the hold-out the static model flags 4.9% of points; the
   versions flag 14–60%, normal and anomalous points alike.
2. **Validation loss gets worse in 7 of 13 cycles** (v1, v3, v4, v9, v11, v12 and v13; v13 goes from
   66,874 to 387,133). The paper describes no validation check before a model is used, so none is applied.
3. **The cleaned stream feeds the model its own forecasts.** As the band narrows, more points are flagged;
   about 40% of them are judged REMOVE and replaced by the forecast in the next batch (D-25 already showed
   that many REMOVEs are wrong). The batches for v6–v11 each hold 159–344 replaced points out of 1,024:
   the model is increasingly trained on its own forecasts.
4. **Some early versions are better.** v2 (+0.031) and v4 (+0.012) beat the static model, in the range
   of the paper's gain; v1 (−0.026) and v3 (−0.001) do not. The steady decline starts at v5, one version
   after v4 narrowed the band furthest (60% of hold-out points flagged).

I found no bug behind this: training uses TimesFM's own routine on the same model code inference uses,
and the training is deterministic. But the paper leaves open the settings that decide it: N, the
learning rate, the loss, whether REMOVE values enter training, and any validation gate. Changing them is tuning, which the plan holds until Phase 5. Candidates logged for then:
- publish a version only if its validation loss improves;
- train on actual values, or leave replaced points out of training batches;
- a loss normalised per window (the routine's MSE is in raw units, so at WSD_94's scale it probably
  dominates the quantile loss that shapes the band);
- the paper's best horizon, 32 (C4).

## Judge workload and spend

Narrower bands mean more flagged points: 4,705 in the clean run, against 1,237 for the static model in
Phase 2. Only 703 (15%) were cache hits, since every swap changes the forecasts and therefore the prompts.

| Run | Judge requests | LLM calls | Spend | Note |
|---|---|---|---|---|
| `p3-20261120-145452` | 304 | 0 | $0.00 | paused by the user |
| `p3-20261121-161616` | 266 | 0 | $0.00 | worker crash (below), stopped |
| `p3-20261121-162201` | 4,972 | 4,668 | $1.00 | event time stalled at the end (below) |
| `p3-20261121-170802` | 4,705 | 3,999 | $0.85 | acceptance run |
| **Phase 3** | | **8,667** | **$1.85** | project total so far: **$2.10** |

3 of the 4,705 verdicts are judge failures (the API call failed after retries) and so count as REMOVE,
as designed (D-24).

## Resources

- Fine-tune worker: **6.2 GB peak RAM** (all 204M parameters with Adam state, on the CPU), 43–62 s per
  cycle while the rest of the stack runs.
- Swap: publish → serving about 1–2 s; publish → first forecast with the new model about 20 s (Grafana).
- C: drive: 17.1 GB free at the start, 16.7 GB at the end (the Windows page file on C: grows with memory
  use; everything the project writes is on E:).

## What went wrong on the way

1. **Worker crash on Windows.** The worker rewrote its status file every second by replacing it; when the
   launcher was reading it at that moment, Windows refused the replace and the exception stopped the
   worker. The status file is now best effort: it retries and never stops the worker.
2. **Event time stalled after the end of the stream** (run `p3-20261121-162201`, D-31). Flink marked the
   finished source idle while the async forecast and judge operators still had requests in flight; the
   watermarks they released afterwards were dropped. 7 flagged points were never judged, and the last
   ~4 batches never formed. Found by reading each operator's input and output watermark
   (`scripts\flink-watermarks.cmd`). Fixed with a watermark generator that never goes idle after this run's
   end of stream; unit-tested and confirmed by the acceptance run.
3. **The judge was the bottleneck** at 8 concurrent calls once flags quadrupled; now 32 (D-32).

The first full run (`p3-20261121-162201`) got as far as v9 before stalling; its v9 scores 0.4473 and its
per-version table matches the acceptance run's (`runs/phase3/p3-20261121-162201/version-auc.md`).

## How to reproduce

`scripts\phase3.cmd` (needs `ANTHROPIC_API_KEY` in `.env`) replays WSD_94's first 80% at 15 points/s with
the judge, the batching and the worker. It kills the worker once while it trains, waits for every batch,
scores the final model on the hold-out, and writes `runs\phase3\<run>\` (final_models.json,
version-timeline.md, final-auc.md, judge-report.md). Then `version-auc.cmd` scores every version, and
`check-dashboard-phase3.cmd` checks and screenshots Grafana. `finetune-probe.cmd` measures one fine-tune
cycle on CPU and GPU. Expect about 20 minutes and about $0.85.
