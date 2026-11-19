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
| 1 | Streaming skeleton (Kafka, Flink ordered buffer, gap-fill, async inference) | in progress: code + tests written, first run pending |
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

## Phase 0 quickstart (Windows, NVIDIA GPU)

One-time setup in an Anaconda Prompt (TimesFM 1.0 needs Python 3.10 or 3.11).
`.\scripts\setup-env.ps1` does all of the following; the manual steps are:

```powershell
conda create -n calm python=3.11 -y
conda activate calm
nvidia-smi                      # confirm the GPU and driver
# CUDA build of PyTorch (the plain PyPI wheel on Windows is CPU-only). Pick a cuXXX at or
# below the "CUDA Version" nvidia-smi prints; cu128 covers RTX 20- through 50-series on a
# recent driver. If pip finds no wheel, copy the Windows + Pip + CUDA command from
# https://pytorch.org/get-started/locally/
pip install torch --index-url https://download.pytorch.org/whl/cu128
cd E:\JobHuntClaude\calm-flink\bench
pip install -e ".[timesfm,dev]"
python -c "import torch; print(torch.cuda.is_available(), torch.cuda.get_device_name(0))"
```

Run Phase 0 from the repo root:

```powershell
cd E:\JobHuntClaude\calm-flink
.\scripts\phase0.ps1
```

Or double-click `scripts\run-phase0.cmd`: it needs no conda, builds a repo-local `.venv`
(Python 3.11 via `uv`) if conda isn't installed, installs everything, runs Phase 0 and logs
to `runs\logs\phase0-latest.log`.

That downloads TSB-UAD-Public-v2 (into `data\`, gitignored), checks the
paper's named series are present, applies the paper's selection criteria,
runs static TimesFM over the 21 series the paper reports numbers for, and
writes `runs\baseline\compare.md`: our "Orig." AUC beside the paper's. A second run
downloads nothing and skips selection.

Smoke test without a GPU or TimesFM (naive forecaster, same pipeline):

```powershell
python -m calm_bench baseline --set core --forecaster naive --out runs\smoke
```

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
