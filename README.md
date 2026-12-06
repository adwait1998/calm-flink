# CALM on Flink

A from-scratch replication of **CALM: A Framework for Continuous, Adaptive, and
LLM-Mediated Anomaly Detection in Time-Series Streams** (Devireddy & Huang,
[arXiv 2508.21273](https://arxiv.org/abs/2508.21273), Sept 2025), rebuilt on
**Kafka + Apache Flink** instead of Apache Beam. TimesFM 1.0 forecasts each
window, points outside the forecast's IQR band are flagged, an LLM judge decides
whether each flag is a transient glitch (REMOVE) or a real pattern shift (KEEP),
and KEEP data continuously fine-tunes the model, which is hot-swapped into the
running stream.

The paper has no public code. This repo aims to be the reference
implementation, with every place the paper is underspecified logged in
[`DEVIATIONS.md`](DEVIATIONS.md).

## Status

| Phase | What | State |
|---|---|---|
| 0 | Benchmark harness + static TimesFM baseline (no streaming) | **done**: reproduces the paper's baseline ([results](docs/phase0-results.md)) |
| 1 | Streaming skeleton (Kafka, Flink ordered buffer, gap-fill, async inference, Iceberg) | **done**: reproduces Phase 0 exactly, survives late data and a TaskManager kill with exactly-once Iceberg output ([results](docs/phase1-results.md)) |
| 2 | LLM judge with delayed judgment, cache and budget cap | **done**: one verdict per flagged point in Iceberg, 100% cache hits on a replay, $0.26 in total; hand check 13/20 ([results](docs/phase2-results.md), [spot check](docs/judge-spotcheck.md)) |
| 3 | Closed loop: batching, fine-tune worker, in-flight model swap | **done**: 13 fine-tune cycles and 12 hot swaps in one run, crash-safe worker; but fine-tuning *lowers* WSD_94's hold-out AUC (0.544 → 0.470) where the paper gains ([results](docs/phase3-results.md)) |
| 4 | Full benchmark run | **done**: all 33 series; fine-tuning raises hold-out AUC on 23 of 33 (mean 0.550 → 0.603, C1 supported); same direction as the paper's Table 2 on 12 of 20 (partly); $20.83 of judge calls ([results](docs/phase4-results.md), [RESULTS.md](RESULTS.md)) |
| 5 | Sensitivity sweeps + one extension | not started |
| 6 | Failure experiments + write-up | not started |

The full plan is in [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md).

**Phase 0 result.** The static TimesFM baseline reproduces the paper's "Orig." ROC AUC to
three decimals on 13 of the 18 series that map unambiguously to TSB-UAD v2 files
(MAE 0.002, Pearson r 1.00). Getting there pinned down three things the paper leaves
unstated: how its shortened series names map to files (D-11), how the IQR band and the
anomaly score are built (D-03, D-13, D-14), and that hold-out windows sit on a fixed
stream-style grid rather than starting at the split (D-18).

**Phase 1 result.** Replaying three full series (115,300 points, out of order by up to 10
intervals) through Redpanda and a Flink job that buffers, windows, gap-fills and calls a
TimesFM model server asynchronously gives the same hold-out AUC as Phase 0 to the last bit
(Δ = 0), with the Java scorer matching the Python one exactly. With 1% of points arriving
after their window fired, they go to a side output and AUC moves by at most 7×10⁻⁴. Killing the
TaskManager mid-stream, the job restores from its last checkpoint and still gives Δ = 0. The
at-least-once Kafka sink re-emits thousands of scores (all bit-identical to the originals); the
Iceberg table `calm.scores`, written through Iceberg's checkpoint-aligned Flink committer, has
exactly one row per point.

![Grafana: the TaskManager-kill run, drain of the Kafka backlog after the restore](docs/img/phase1-dashboard-tmkill.png)

**Phase 2 result.** Flink holds each flagged point until the 25 points after it have been scored,
then asks an LLM judge (Claude Haiku 5.5, through a FastAPI service with a SQLite cache, a per-run
budget cap and rate limiting that follows the API's own limits) whether it is a transient to REMOVE
or a real shift to KEEP. On WSD_94's training portion all 1,237 flagged points got exactly one verdict
in the Iceberg table `calm.verdicts`, each with its reasoning; a second replay was served entirely
from the cache (0 calls, $0); the paper's CPU example comes back KEEP. All of Phase 2 cost $0.26 of
API calls. A hand check of 20 verdicts agrees with every KEEP but only 3 of 10 REMOVEs: when a level
shift began before the 25-point window, the judge mistakes a stale forecast for a transient point
(D-25). The prompt stays as is for Phases 3–4 and a revised one is a Phase 5 candidate.

**Phase 3 result.** The loop closes in the stream. KEEP points close batches of 1,024 cleaned points;
a worker fine-tunes all 204M parameters of TimesFM on the laptop's CPU with TimesFM's own training
routine (about a minute a cycle) and publishes each version on Kafka. The model server swaps it in
while it keeps serving, and Flink records which version scored each point. On WSD_94's training stream:
13 cycles, 12 swaps, every flagged point judged. A worker killed mid-training retrains that batch
exactly once. The replication finding is the opposite of the paper's: the final model's hold-out AUC
is **0.470 against 0.544** for the static model (the paper: 0.544 → 0.590). Each fine-tune narrows the
forecast band, more points are flagged, and REMOVE verdicts feed the model's own forecasts back into
its training batches. Two early versions do beat the static model. Getting there also meant fixing a
Flink pitfall: an idle source after the end of the stream swallowed watermarks behind the async
operators (D-31).

![Grafana: the Phase 3 run, model version serving steps from 0 to 13](docs/img/phase3-dashboard.png)

**Phase 4 result.** All 33 series ran through the pipeline, one at a time at full replay speed: 1,009,312
streamed points, 94,961 verdicts, 623 fine-tune cycles on the CPU and $20.83 of judge calls. Fine-tuning on
the KEEP-driven batches raises hold-out AUC on 23 of 33 series (mean 0.550 → 0.603; sign test p = 0.02), so
the paper's headline claim (C1) holds here. The per-series directions match the paper's Table 2 on only 12
of 20: we reproduce 9 of its 10 gains but only 3 of its 10 losses. On this 16 GB laptop the closed loop ran
out of memory, so each series' batches are trained after its stream (D-33). WSD_94 still loses AUC that way
(0.544 → 0.512), but half as much as with the loop closed in Phase 3. Two pipeline bugs surfaced at full
speed and are fixed: the judge report could finish before the stream did, and under back-pressure an
idleness rule let the watermark jump to the end of the stream and strand the rest of it (D-31). Every number
is in [RESULTS.md](RESULTS.md).

![Hold-out ROC AUC across 33 series, before and after fine-tuning](docs/fig5_ours.png)

## Quickstart (Windows, NVIDIA GPU)

Everything runs from double-clickable launchers in `scripts\` that log to `runs\logs\`.
They need no conda: on first run they build a repo-local `.venv` (Python 3.11 via
[`uv`](https://docs.astral.sh/uv/)), install a CUDA build of PyTorch and TimesFM 1.0
(`timesfm==1.3.0`; the 2.x releases cannot load the 1.0 checkpoint), and keep every cache
under `E:\DevCache` (`scripts\env.ps1`).

| Launcher | What it does | Log |
|---|---|---|
| `run-phase0.cmd` | download TSB-UAD v2, check the paper's series, static TimesFM baseline, compare with the paper | `phase0-latest.log` |
| `phase1.cmd` | build the Flink job (Maven in Docker), `docker compose up`, create topics, start the model server on the GPU, submit the job, replay, score against Phase 0 | `phase1-latest.log` |
| `phase1-checks.cmd` | the late-data and TaskManager-kill variants of `phase1.cmd` | `phase1-late-latest.log`, `phase1-tmkill-latest.log` |
| `rescore.cmd` | re-score the last run from Kafka, no replay | `rescore-latest.log` |
| `check-dashboard.cmd` | check every Grafana panel query returns data for the last run, and screenshot the dashboard (Grafana: http://localhost:3000) | `check-dashboard-latest.log` |
| `phase2.cmd` | Phase 2: as `phase1.cmd` on WSD_94's training portion with the LLM judge (needs `ANTHROPIC_API_KEY` in `.env`), golden tests, then a second run from the cache | `phase2-run1-latest.log`, `phase2-run2-latest.log` |
| `phase2-dryrun.cmd` | the same with a deterministic stand-in judge, no API key | `phase2-dryrun-latest.log` |
| `judge-spotcheck.cmd`, `judge-report.cmd`, `judge-spend.cmd` | plots of 20 sampled verdicts; re-read the verdicts from Iceberg; the judge's spend per run | `judge-*.log` |
| `phase3.cmd` | Phase 3: WSD_94's first 80% at 15 points/s with the judge, batching, the fine-tune worker (killed once mid-training) and hot swaps; then the final model on the hold-out | `phase3-run-latest.log` |
| `version-auc.cmd`, `check-dashboard-phase3.cmd`, `finetune-probe.cmd` | hold-out AUC of every model version; Grafana check and screenshot; one fine-tune cycle on CPU and GPU | `version-auc.log`, `check-dashboard-latest.log`, `finetune-probe.log` |
| `phase4.cmd` | Phase 4: the benchmark. All 33 series one after another, smallest first, each as a Phase 3 run at full replay speed; stops at $25 of judge spend; run it again to resume | `phase4-latest.log`, `runs/phase4/progress.md` |
| `phase4-dryrun.cmd`, `phase4-report.cmd`, `phase4-budget.cmd` | the loop on the two smallest series; `RESULTS.md` and its figures from the finished series; the pre-run cost estimate | `phase4-latest.log`, `phase4-report.log`, `phase4-budget.log` |
| `disk-check.cmd`, `pause-all.cmd`, `diag.cmd`, `flink-watermarks.cmd` | C: and E: free space and page file; stop everything; job, checkpoint and judge state; every operator's watermark | `disk-check.log`, `pause-all.log`, `diag.log`, `flink-watermarks.log` |
| `stack-down.cmd` | stop the Docker stack | |

Phase 1 also needs Docker Desktop (WSL 2 backend). The stack is Redpanda, a Flink 1.20
JobManager and TaskManager, Prometheus and Grafana (`docker-compose.yml`); the model server
runs natively so it can use the GPU, and containers reach it at `host.docker.internal:8000`.
Scores land in Kafka (`anomaly.scores`) and in the Iceberg table `calm.scores` (Docker volume
`iceberg-warehouse`), which the `scorer` container reads:
`docker compose run --rm scorer pipeline-auc --source iceberg --set WSD_94 --run-id <run>`.
Phase 2 adds the `judge` service (compose profile `judge`, port 8001); copy `.env.example` to `.env`
and set `ANTHROPIC_API_KEY`. `CALM_JUDGE_LLM=ollama` uses a local model instead
([bake-off](docs/judge-bakeoff.md)).

Manual Phase 0, in any Python 3.10/3.11 environment:

```powershell
nvidia-smi   # pick a cuXXX at or below the "CUDA Version" it prints; cu128 covers RTX 20- to 50-series
pip install torch --index-url https://download.pytorch.org/whl/cu128
pip install -e "./bench[timesfm,dev,stream]"
python -m calm_bench phase0
```

Phase 0 downloads TSB-UAD-Public-v2 into `data\` (gitignored), checks the paper's named series
are present, applies the paper's selection criteria, runs static TimesFM over the 21 series the
paper reports, and writes `runs\baseline\compare.md`: our "Orig." AUC beside the paper's.
Smoke test without a GPU or TimesFM: `python -m calm_bench baseline --set core --forecaster naive --out runs\smoke`.
Tests: `pytest bench/tests model-server/tests judge/tests finetune-worker/tests` and `mvn -f flink/pom.xml verify`.

## Layout

```
bench/            Python harness (calm_bench): datasets, split, scoring, baseline, compare
docs/             implementation plan, paper notes, architecture (later)
flink/            Java Flink job (Phase 1+)
model-server/     TimesFM inference service (Phase 1+)
judge/            LLM judge service (Phase 2+)
finetune-worker/  fine-tuning worker (Phase 3+)
infra/            docker-compose configs (Phase 1+)
experiments/      failure experiments (Phase 6)
```
