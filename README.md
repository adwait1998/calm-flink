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
| 2 | LLM judge with delayed judgment, cache and budget cap | not started |
| 3 | Closed loop: batching, fine-tune worker, in-flight model swap | not started |
| 4 | Full benchmark run | not started |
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
| `stack-down.cmd` | stop the Docker stack | |

Phase 1 also needs Docker Desktop (WSL 2 backend). The stack is Redpanda, a Flink 1.20
JobManager and TaskManager, Prometheus and Grafana (`docker-compose.yml`); the model server
runs natively so it can use the GPU, and containers reach it at `host.docker.internal:8000`.
Scores land in Kafka (`anomaly.scores`) and in the Iceberg table `calm.scores` (Docker volume
`iceberg-warehouse`), which the `scorer` container reads:
`docker compose run --rm scorer pipeline-auc --source iceberg --set WSD_94 --run-id <run>`.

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
Tests: `pytest bench/tests model-server/tests` and `mvn -f flink/pom.xml verify`.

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
