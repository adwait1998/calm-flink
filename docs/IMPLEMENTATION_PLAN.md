# CALM-on-Flink — Implementation Plan (0 → 100)

Replication of **CALM: A Framework for Continuous, Adaptive, and LLM-Mediated Anomaly
Detection in Time-Series Streams** (Devireddy & Huang, arXiv 2508.21273, Sept 2025),
reimplemented on **Kafka + Apache Flink** instead of Apache Beam, with TimesFM as the
forecaster and Claude as the LLM judge.

This document is written to be executed by Claude Code. Read the whole thing once, then
work **phase by phase**. Every phase ends with acceptance criteria. Do not start the next
phase until the current one's criteria pass.

## Updates since the plan was written (2026-10-25)

- **Phase 3 done (2026-11-21).** Results: `docs/phase3-results.md`. Changes from §7: batching uses the
  §7.1 fallback (the window reading), since the strict reading cannot form a batch; N = 1024, not 512
  (D-26); 80/20 split by target position (D-27); `TimesFMFinetuner` as is (Adam, MSE + quantile loss,
  D-28); full fine-tune on the CPU, not the GPU (D-29); local model files, no object store (D-30). New:
  the ts.raw watermark generator never goes idle after end of stream (D-31); judge concurrency 32 (D-32).
  Fine-tuning lowers WSD_94's hold-out AUC (0.544 → 0.470): logged, not tuned; candidates for Phase 5
  are in the results. Phase 4 needs: per-run worker and model server (they already filter by run id),
  about 20 minutes and about $0.85 of judge calls per series like WSD_94, and the metaspace and
  throughput items from Phases 1–2.

- **Phase 2 done (2026-11-20).** Results: `docs/phase2-results.md`; hand check:
  `docs/judge-spotcheck.md`. Changes from §6: judge model Claude Haiku 5.5 with structured outputs and
  no temperature (D-07); the 25 before-points come from the scoring window, so they are always complete
  (D-23); the cache key uses six significant digits, not six decimal places, and pacing follows the
  API's rate-limit headers (D-24); `calm.verdicts` is a second path-based Iceberg table, laid out like
  `calm.scores` (D-22). The
  TaskManager is restarted before each run to work around a metaspace leak; move the Iceberg/Kafka jars
  into Flink's `lib/` before Phase 4. Open: when a level shift predates the window, the judge often
  says REMOVE although only the stale forecast is off (D-25); prompt v1 stays through Phase 4.

- **Phase 1 done (2026-11-20).** Results and acceptance table: `docs/phase1-results.md`.
  Changes from §5: no MinIO or REST catalog; `calm.scores` is a path-based Iceberg table in
  a Docker volume and is read by a pyiceberg scorer container (D-22). Phase 1 AUC is computed
  from both Kafka and Iceberg. Throughput is about 4,500 points/s, limited by the model
  server's batch cycle rather than GPU time; revisit before Phase 4.

- **TimesFM package pin.** `timesfm` 2.x/3.x (current on PyPI) only load TimesFM 2.5/3.
  Use `timesfm==1.3.0` (Python 3.10–3.11) for `google/timesfm-1.0-200m-pytorch`. It also
  ships `finetuning/finetuning_torch.py` (`TimesFMFinetuner`), used for Phase 3. Import
  `timesfm.timesfm_torch.TimesFmTorch` directly. Full forecast output is
  `[mean, q10, q20, …, q90]` along the last axis.
- **Dataset URL.** TSB-UAD v2 = `https://www.thedatum.org/datasets/TSB-UAD-Public-v2.zip`
  (29 datasets, 3,427 series).
- **New deviations D-13 to D-17** (IQR from deciles, choosing the scoring variant,
  narrowing to 33 datasets, TimesFM call settings, index timestamps). See `DEVIATIONS.md`.
- **Phase 0 gate widened.** Instead of checking WSD_94 alone, Phase 0 runs the 21 series
  the paper publishes "Orig." AUC for (Table 2 + WSD_94) and compares six scoring variants
  against them (`calm_bench compare`). This picks the scoring definition with evidence.
- **Host.** Windows laptop, RTX 3050 Ti Laptop GPU with **4 GB VRAM**; repo at
  `E:\JobHuntClaude\calm-flink`. Phase 0 runs natively in a repo-local `.venv`
  (`scripts\run-phase0.cmd`). Phases 1+ need Docker (Docker Desktop + WSL2). The plan's
  "≥6 GB VRAM" assumption does not hold: Phase 3 fine-tuning needs a memory plan (small
  batch + gradient checkpointing, LoRA, or CPU), recorded as a deviation when chosen.
- **Phase 0 done (2026-10-25).** Static baseline matches the paper's "Orig." AUC to three
  decimals on 13 of 18 unambiguous series (MAE 0.002). New deviation **D-18**: hold-out
  windows are grid-aligned (every 128 points from t=0), not started at the split. Phase 1's
  acceptance check ("pipeline AUC equals Phase 0") compares against `runs/baseline`.

---

## 0. How to work on this repo (read first)

### 0.1 Operating rules for Claude Code

1. **One phase at a time.** Finish the phase, run its acceptance tests, commit, then stop and
   report. Do not skip ahead "while you're there".
2. **Every judgment call goes in `DEVIATIONS.md`.** The paper leaves many things unspecified
   (see §3). Whenever you pick a value or an approach the paper does not state, append an entry:
   `## D-NN — <topic>` / what the paper says / what we chose / why / expected effect on results.
3. **Reproducibility over cleverness.** Fixed seeds, pinned versions, every run writes a
   `runs/<run_id>/manifest.json` with config, git SHA, model version, dataset list.
4. **Never commit data or model weights.** `data/`, `models/`, `runs/` are gitignored.
   Scripts download/produce them.
5. **Cost guard is mandatory.** No LLM call path exists without the budget cap (§6.3). If the
   cap is hit, the pipeline must degrade (treat anomaly as REMOVE, log `budget_exhausted`) and
   keep running, not crash.
6. **Tests before features.** Each Flink operator gets a unit test with
   `KeyedOneInputStreamOperatorTestHarness` (or `ProcessFunctionTestHarnesses`) covering
   out-of-order input, late input, and timer firing. Python services get pytest.
7. **Don't tune ML in streaming phases.** Phases 1–3 use fixed hyperparameters. Sweeps live in
   Phase 5 only.
8. **Ask (stop and report) when:** a dataset named in the paper can't be found; a library
   version conflict blocks progress for more than ~30 min of attempts; GPU is unavailable
   and a step needs it; any step would cost more than the configured LLM budget.

### 0.2 Target environment

- Dev machine: Linux or WSL2, Docker + Docker Compose v2, NVIDIA GPU (laptop RTX class,
  ≥6 GB VRAM) with the NVIDIA container toolkit. Everything must also run CPU-only in
  degraded mode (slower fine-tunes, smaller batch sizes) — gate GPU use behind
  `CALM_DEVICE=cuda|cpu`.
- Java 17, Maven 3.9, Python 3.11, `uv` for Python envs.
- Apache Flink **1.20** (LTS; best connector coverage for Iceberg/Kafka at time of writing —
  verify current compatibility before pinning; if Iceberg's Flink runtime jar for 1.20 is
  unavailable, pin to the latest 1.x that Iceberg supports and record in DEVIATIONS).
- Kafka via **Redpanda** single-node (Kafka-API compatible, no ZooKeeper, light) — or Apache
  Kafka KRaft if preferred. Either is fine; pick one, record it.
- Object store: **MinIO**. Table format: **Apache Iceberg** with the REST catalog.
- Observability: Prometheus + Grafana (Flink metrics reporter, service `/metrics` endpoints).

### 0.3 Repository layout (create in Phase 0)

```
calm-flink/
  README.md
  RESULTS.md                 # filled in Phase 5
  DEVIATIONS.md              # append-only log of every underspecified choice
  CLAUDE.md                  # short: conventions, make targets, where things live
  Makefile
  docker-compose.yml
  .env.example
  infra/
    flink/                   # Dockerfile (flink:1.20 + connector jars), flink-conf.yaml
    iceberg/                 # REST catalog config
    grafana/                 # provisioned dashboards (JSON)
    prometheus/prometheus.yml
  bench/                     # Python package `calm_bench`
    pyproject.toml
    calm_bench/
      datasets.py            # TSB-UAD download, parsing, selection criteria
      split.py               # 80/20 temporal split
      scoring.py             # anomaly score + ROC AUC
      baseline.py            # static TimesFM over all datasets (Phase 0)
      replay.py              # Kafka producer with lateness injection (Phase 1)
      run_benchmark.py       # orchestrates full runs (Phase 4)
      sweeps.py              # horizon / epoch / noise sweeps (Phase 5)
      report.py              # builds RESULTS.md tables + histogram
    tests/
  model-server/              # Python package `calm_model_server` (FastAPI)
    calm_model_server/
      app.py                 # /forecast, /health, /model/version, /metrics
      timesfm_wrapper.py     # load, quantile forecast, hot reload
      registry.py            # watches MinIO / control topic for new versions
    tests/
  judge/                     # Python package `calm_judge` (FastAPI)
    calm_judge/
      app.py                 # /judge, /metrics
      prompt.py              # exact prompt construction (§6.1)
      cache.py               # content-hash cache (SQLite)
      budget.py              # cost cap
      llm_client.py          # Anthropic client, retries, timeouts
    tests/
  finetune-worker/           # Python package `calm_finetune`
    calm_finetune/
      worker.py              # consumes finetune.batches, trains, publishes model version
      train.py               # TimesFM fine-tuning routine
      noise.py               # NoisyTimeSeriesDataset (Phase 5 extension)
    tests/
  flink/                     # Maven project, Java 17
    pom.xml
    src/main/java/calm/
      CalmJob.java           # job graph assembly
      model/                 # POJOs: RawPoint, Window, ScoredPoint, Anomaly, Verdict, ...
      ops/
        OrderedBufferFunction.java      # §5.1
        GapFillFunction.java            # §5.2
        ForecastAsyncFunction.java      # §5.3 (Async I/O → model-server)
        AnomalyScoreFunction.java       # §5.3
        DelayedJudgeFunction.java       # §5.4 (state + timer, then Async I/O → judge)
        ContiguousBatchFunction.java    # §5.5
        ModelVersionBroadcast.java      # §5.6 (broadcast state)
      io/                    # Kafka sources/sinks, Iceberg sinks, JSON serde
    src/test/java/calm/      # operator harness tests
  experiments/               # Phase 6: failure experiments, each with README + evidence
  docs/
    architecture.md          # diagram + component mapping (Beam → Flink)
    paper-notes.md           # extracted facts from the paper, with section refs
```

Note (2026-10-25): the TimesFM wrapper lives in `bench/calm_bench/timesfm_wrapper.py` for
Phase 0; the model server will import it rather than duplicate it.

---

## 1. What we are replicating

### 1.1 The loop (paper §3)

```
unordered univariate stream
  → stateful ordered buffer + watermark-driven sliding windows
  → gap-fill / interpolation
  → TimesFM quantile forecast; IQR band from q20/q30/q70/q80; outside band ⇒ anomaly
  → LLM judge: KEEP (sustained shift) or REMOVE (transient)   [delayed until enough "after" context]
      REMOVE → replace value with forecast (clean the stream)
      KEEP   → forward to fine-tuning
  → contiguous batching of KEEP points (emit when a contiguous segment of length N exists)
  → fine-tune job (start from latest model, 80/20 split, save new artifact)
  → in-flight model swap (broadcast of new model version) → back to detection
```

### 1.2 Claims to verify

| ID | Claim (paper) | Our test |
|----|---------------|----------|
| C1 | Continuous, LLM-guided fine-tuning improves ROC AUC on most TSB-UAD datasets vs. static TimesFM | Full benchmark; our histogram vs. their Fig. 5 |
| C2 | Per-dataset deltas, e.g. `9.374_col_3` 0.499→0.851 (+0.351); `WSD_79` 0.923→0.691 (−0.232) | Our Table 2 vs. theirs (expect direction, not exact values) |
| C3 | Most gain in epoch 1 (WSD_94: 0.5436→0.5900); later epochs overfit | Epoch sweep 0..5 on WSD_94 |
| C4 | Robust to horizon; best = 32 (AUC 0.6392 on WSD_94) | Horizon sweep 16/32/64/96/128 on WSD_94 |

Known inconsistency in the paper: text says **33** datasets selected; Fig. 5 caption says **45**.
Report which count we end up with and why.

### 1.3 Fixed facts from the paper (do not deviate without a DEVIATIONS entry)

- Forecaster: TimesFM (paper used 1.0; univariate). Quantiles used: q20, q30, q70, q80.
- Band: `[Q1 − 1.5·IQR, Q3 + 1.5·IQR]` where IQR is computed from those quantiles.
- Judge prompt sections: persona ("expert time-series analyst"), outlier details (timestamp,
  actual, predicted, bounds), surrounding data (configurable; example uses 25 before / 25
  after), statistical context (mean & std before and after). Output JSON:
  `{"reasoning_steps": str, "decision": "KEEP"|"REMOVE", "confidence_score": float}`.
- Delayed judgment: if not enough "after" points, buffer the anomaly, accumulate subsequent
  points, timer fires the judge once context is complete.
- Fine-tune: start from latest fine-tuned model if one exists, else base; 80/20 train/val
  split of the KEEP batch; save `timesfm_finetuned_{timestamp}.pth`.
- Eval: TSB-UAD; first 80% of each series = live stream (adaptation); final 20% = hold-out
  test; metric = ROC AUC. Selection criteria: (1) multiple labeled anomaly groups,
  (2) anomalies present in the final 20%.
- Sensitivity dataset: `WSD_94`. Horizons tested: 16, 32, 64, 96, 128 (128 default).
- Noise augmentation (preliminary): Gaussian, σ_noise = σ_data × noise_level, noise_level 0.01.

---

## 2. Architecture (Beam → Flink mapping)

| CALM component (Beam) | Flink implementation |
|---|---|
| Per-key `OrderedListState` buffer + watermark timer that fires once watermark passes window end | `KeyedProcessFunction` with `MapState<Long, Double>` (ts → value) + event-time timers; sort on emit; sliding windows via timers at each stride boundary; state pruned after the oldest window that still needs a point has been emitted |
| Gap-filling + interpolation | `ProcessFunction` on emitted windows |
| `RunInference` with TimesFM, context/horizon split, quantile output | `AsyncDataStream.unorderedWait` → HTTP to `model-server` (`/forecast`) |
| Side input carrying latest model path; callback reloads weights | `BroadcastProcessFunction` with broadcast state `{model_version}` fed from Kafka topic `model.versions`; model-server also watches the topic and hot-reloads; Flink tags each forecast request with the version it expects |
| LLM-as-a-Judge with delayed, stateful judgment | `KeyedProcessFunction` (buffer anomaly + accumulate after-points + timer) → `AsyncDataStream` → HTTP to `judge` (`/judge`) |
| KEEP/REMOVE routing | Side outputs: `keep` → `finetune` path; `remove` → replacement value emitted into cleaned stream |
| Stateful contiguous batching (segment of length N) | `KeyedProcessFunction` with `MapState<Long, Double>` + contiguity check on expected interval |
| Fine-tuning job + artifact store | Kafka `finetune.batches` → `finetune-worker` → MinIO `models/` → publishes `model.versions` |

Kafka topics (all JSON, key = `series_id`):

| Topic | Producer | Consumer | Payload |
|---|---|---|---|
| `ts.raw` | `bench/replay.py` | Flink | `{run_id, series_id, ts, value, seq}` |
| `anomaly.scores` | Flink | Iceberg sink, Grafana | `{run_id, series_id, ts, actual, q20,q30,q70,q80, lo, hi, score, is_anomaly, model_version}` |
| `judge.verdicts` | Flink (after judge) | Iceberg sink | `{run_id, series_id, ts, decision, confidence, reasoning, cache_hit, model_version, judge_latency_ms}` |
| `finetune.batches` | Flink | `finetune-worker` | `{run_id, series_id, batch_id, start_ts, end_ts, values:[...], base_model_version}` |
| `model.versions` | `finetune-worker` | Flink broadcast, model-server | `{run_id, series_id, model_version, uri, parent_version, created_at, metrics}` |
| `run.control` | bench | Flink, workers | `{run_id, event: start|end_of_stream|abort}` |

Iceberg tables (namespace `calm`): `scores`, `verdicts`, `model_versions`, `runs`, `finetune_batches`.

**Per-series model scoping.** The paper fine-tunes per dataset (each dataset = one series).
Model versions are therefore keyed by `(run_id, series_id)`. The model-server holds a map
`series_id → loaded model`, defaulting to base. Record this in DEVIATIONS as an explicit
interpretation.

---

## 3. Decisions the paper leaves open (defaults; all must be logged in DEVIATIONS.md)

| ID | Topic | Default |
|---|---|---|
| D-01 | TimesFM version | `google/timesfm-1.0-200m-pytorch` via `timesfm==1.3.0` (fidelity; 512 max context). |
| D-02 | Window geometry | context = 512, horizon = 128, stride = 128 (non-overlapping scoring; sliding buffer still needed for context). Horizon sweep in Phase 5. |
| D-03 | Continuous anomaly score (needed for ROC AUC) | `score = max(0, lo − x, x − hi) / max(IQR, ε)`; 0 inside band. |
| D-04 | Judge context | 25 points before, 25 after. Delayed-judgment timer: fire when 25 after-points have arrived OR when event-time has advanced 25×interval past the anomaly (whichever first); if end-of-stream, judge with what exists. |
| D-05 | Batch size N | 512 points (one context window). |
| D-06 | Fine-tune hyperparameters | 1 epoch, AdamW, lr 1e-5, batch 8, full fine-tune of the PyTorch model (LoRA is a Phase 5 extension). |
| D-07 | Judge model | Claude Haiku (latest), temperature 0, max_tokens 400, JSON mode via instruction + strict parse. Paper used Gemini 1.5 Flash. |
| D-08 | Out-of-order simulation | Replay shuffles within a bounded delay of `max_lateness = 10 × interval`; also emits 1% of points with lateness beyond watermark allowed lateness (`allowedLateness = 5 × interval`) to exercise late-data handling. Watermark = bounded-out-of-orderness(10 × interval). |
| D-09 | Interpolation | linear; forward-fill at window start. |
| D-10 | Test-time model | Final fine-tuned model for that series after the 80% stream has fully drained (all pending fine-tunes complete). Scored offline through the model-server on the 20% hold-out (same scorer as Phase 0 baseline). |
| D-11 | Datasets | TSB-UAD v2 as the paper states (`TSB-UAD-Public-v2.zip`). If names in Table 2 are not found under file stems, record the mapping. |
| D-12 | Watermark idleness / end of stream | `run.control: end_of_stream` triggers a max-watermark so all timers fire. |
| D-13 | IQR from deciles | Q1 = (q20+q30)/2, Q3 = (q70+q80)/2; `outer`/`inner` variants computed for comparison. |
| D-14 | Scoring variant | Pick the variant whose static-baseline AUC best matches the paper's 21 published "Orig." values. |
| D-15 | Narrowing to 33 | `core` (21 named) + seeded sample of criteria-passing series up to 33. |
| D-16 | TimesFM call settings | freq=0, normalize=False, median point forecast, sort-repair quantile crossings. |
| D-17 | Timestamps | ts = index, interval = 1. |

---

## 4. Phase 0 — Harness first (no streaming)

**Goal:** the "Orig." column of Table 2 from a plain Python baseline, and a scorer we trust.

### Tasks
0.1 Scaffold repo layout (§0.3), `Makefile`, `.env.example`, `CLAUDE.md`, `DEVIATIONS.md`
    (with D-01…D-17 pre-filled), `docs/paper-notes.md` (facts from §1.3 with section refs).
0.2 `calm_bench/datasets.py`
    - `download()` — fetch TSB-UAD v2 into `data/raw/`.
    - `load_series(name) -> Series(values, labels, interval)`.
    - `select_datasets() -> list[dict]` implementing both paper criteria; write
      `data/selected_datasets.json` with per-dataset: length, #anomaly groups, #anomalies in
      final 20%, interval. Print count; compare with 33/45.
    - Verify every dataset named in the paper's Table 2 and `WSD_94` is present; if not, stop and report.
0.3 `calm_bench/split.py` — `temporal_split(series, frac=0.8)`; assert test portion contains ≥1 anomaly.
0.4 `calm_bench/scoring.py`
    - `iqr_band(q20,q30,q70,q80) -> (lo, hi, iqr)`
    - `anomaly_score(x, lo, hi, iqr)` per D-03
    - `roc_auc(scores, labels)` (sklearn).
0.5 Model wrapper `timesfm_wrapper.py`
    - load TimesFM per D-01 on `CALM_DEVICE`
    - `forecast(contexts, horizon) -> dict(point, q10..q90)` using the model's quantile heads;
      repair and count quantile crossings (D-16).
0.6 `calm_bench/baseline.py` — for each selected dataset: slide (context=512, horizon=128,
    stride=128) over the **test 20%** with context from the preceding data; compute scores;
    ROC AUC; write `runs/baseline/<dataset>.json` and `runs/baseline/summary.csv`.
0.7 Sanity: on `WSD_94` baseline AUC should be in the neighborhood of 0.54 (paper: 0.5436).
    If it's far off (e.g. <0.45 or >0.65), investigate scoring/window alignment before continuing.
    `calm_bench compare` reports MAE/correlation vs. the paper's 21 "Orig." values per variant.

### Acceptance
- `python -m calm_bench phase0` runs end to end on CPU and GPU.
- `runs/baseline/summary.csv` has one row per dataset with `orig_auc`.
- `pytest bench/tests` green: scoring math (hand-computed cases), split invariants, selector criteria on a synthetic series.
- `DEVIATIONS.md` has entries for every D-xx touched; D-11, D-14, D-15 resolved with real numbers.

---

## 5. Phase 1 — Streaming skeleton with the static model

**Goal:** the pipeline reproduces Phase 0's AUC exactly when the model never changes. That
is the correctness test for windowing, ordering, and gap-fill.

### 5.0 Infrastructure
1.1 `docker-compose.yml` services: `redpanda` (or kafka), `minio` + `mc` init (buckets
    `models`, `warehouse`), `iceberg-rest`, `flink-jobmanager`, `flink-taskmanager`,
    `model-server`, `prometheus`, `grafana`. Healthchecks on all. `make up / down / logs`.
1.2 `infra/flink/Dockerfile`: flink:1.20 + Kafka connector + Iceberg Flink runtime + Prometheus reporter.
1.3 Topic creation script with partitions = 4, retention 7d; `make topics`.

### 5.1 `OrderedBufferFunction` (Java)
- Keyed by `series_id`. State: `MapState<Long, Double> points`, `ValueState<Long> nextWindowEnd`, `ValueState<Long> interval`.
- On element: put in map (dedupe by ts — last write wins, count duplicates metric). Register event-time timer at `nextWindowEnd` if not set.
- On timer (watermark ≥ window end): collect `[windowEnd − (context+horizon)×interval, windowEnd)` sorted by ts, emit `Window{series_id, start_ts, end_ts, points[]}`; set next timer at `windowEnd + stride×interval`; prune map entries older than `windowEnd − context×interval` (they can't be needed by future windows given stride ≥ 0 — verify arithmetic in a test).
- Late data (ts < already-emitted window start): route to side output `late`, metric `late_points`.
- Unit tests (harness): out-of-order arrival, duplicate ts, late point, exact prune boundary, two keys interleaved.

### 5.2 `GapFillFunction`
- Given window and interval, insert NaN at missing ts; linear interpolate; forward-fill leading NaNs; metric `gaps_filled`.
- Tests: no gaps, single gap, leading gap, trailing gap.

### 5.3 Forecast + score
- `ForecastAsyncFunction`: `AsyncDataStream.unorderedWait`, capacity 32, timeout 30 s;
  POST `/forecast {series_id, model_version_hint, context[], horizon}` → quantiles.
  On timeout/error: retry ×3 with backoff, then emit `forecast_failed` side output (metric) — never block the stream.
- `AnomalyScoreFunction`: for each horizon point: band, score, `is_anomaly`; emit `ScoredPoint` to `anomaly.scores`; anomalies also to the next stage.
- Model-server `/forecast`: batch requests (≤16) with a 20 ms linger; GPU; `/metrics` with latency histogram and loaded model version per series.

### 5.4 Sinks
- Kafka sink `anomaly.scores`; Iceberg sink `calm.scores` (exactly-once via checkpointing, checkpoint interval 10 s).
- `run.control: end_of_stream` → Flink source emits `Watermark.MAX` for that run (custom source or watermark strategy with idleness + control-topic trigger; document the mechanism).

### 5.5 Replay producer `calm_bench/replay.py`
- Args: `--dataset --run-id --speed (events/s) --max-lateness --late-fraction --portion train|test|all`.
- Emits `ts.raw` with lateness injection per D-08, then `end_of_stream` on `run.control`.
- `--speed 0` = as fast as possible (benchmark mode).

### 5.6 Offline scorer via pipeline output
- `calm_bench/scoring.py::auc_from_iceberg(run_id, dataset)` reads `calm.scores` for the test portion and computes AUC.

### Acceptance
- `make phase1 DATASET=WSD_94`: replays the **full** series (train+test) through the pipeline with the static model, computes AUC on the test portion from Iceberg, and it equals Phase 0's AUC for WSD_94 to within 1e-6 (same windows, same model, same math). Run for 3 datasets.
- With `--late-fraction 0.01`, late points appear in the `late` side output metric and AUC is unchanged on the non-late points (document the exact expectation).
- Operator harness tests green; `mvn verify` green.
- Grafana dashboard shows: input rate, window emit rate, forecast latency p50/p99, late points, Kafka lag, checkpoint duration.
- Kill `flink-taskmanager` mid-run → job restarts from checkpoint, no duplicate rows in `calm.scores` for the same `(run_id, series_id, ts)`.

---

## 6. Phase 2 — The LLM judge

### 6.1 Prompt (`judge/calm_judge/prompt.py`)
Reconstruct the paper's structure exactly; keep it in one versioned template file `prompt_v1.md`:
1. Persona: "You are an expert time-series analyst..."
2. Outlier details: timestamp, actual value, predicted value (point/median), band `[lo, hi]`.
3. Surrounding data: `before[]` (25) and `after[]` (25).
4. Statistical context: mean/std before, mean/std after.
5. Task: classify as `REMOVE` (transient, one-off event) or `KEEP` (sustained shift in the pattern). Respond with JSON only:
   `{"reasoning_steps": "...", "decision": "KEEP"|"REMOVE", "confidence_score": 0..1}`.
Strict parser; on malformed JSON retry once with a "JSON only" reminder; on second failure → `decision=REMOVE, confidence=0, parse_failed=true` (logged).

### 6.2 Cache (`cache.py`)
- Key = SHA-256 of canonical JSON of the prompt inputs (rounded to 6 dp) + prompt template version + model id.
- SQLite at `/data/judge-cache.sqlite` (volume). `cache_hit` returned in response and metric.
- Replay of the same stream must produce **zero** new LLM calls (Phase 6 experiment).

### 6.3 Budget (`budget.py`)
- Env: `CALM_JUDGE_MAX_USD` (default 5.00 per run), `CALM_JUDGE_MAX_CALLS`.
- Track input/output tokens from API usage; price table in config (updatable). When exceeded: respond `decision=REMOVE, budget_exhausted=true`, increment metric, log once per minute. Pipeline keeps running.

### 6.4 `DelayedJudgeFunction` (Java)
- Keyed by `series_id`. State: `ListState<Anomaly> pending`, `MapState<Long, Double> recent` (ring of last 25 + up to 25 after), timers per pending anomaly.
- On anomaly: store with `needed_after = 25`; register timer at `anomaly.ts + 25 × interval`.
- On every scored point: append to `recent`; if any pending anomaly now has ≥25 after-points, fire immediately (delete timer).
- On timer: judge with whatever after-points exist (`after_count` recorded).
- Output `JudgeRequest` → `AsyncDataStream` → `judge /judge` → `Verdict`.
- Routing: KEEP → side output `keep` (`ScoredPoint` with actual value); REMOVE → side output `cleaned` (point with value replaced by forecast). Both also → `judge.verdicts` and Iceberg.
- Tests: anomaly at end of window (delay path), anomaly mid-window (immediate path), end-of-stream with partial context, two overlapping anomalies.

### 6.5 Judge service
- FastAPI, async Anthropic client, concurrency limit 8, timeouts 20 s, retries with jitter on 429/5xx.
- `/metrics`: calls, cache hits, tokens, USD spent, latency histogram, parse failures.

### Acceptance
- `make phase2 DATASET=WSD_94` (train portion, static model): verdicts land in Iceberg with reasoning; cache hit rate on a second run = 100%; USD spend printed and under cap.
- Hand-check 20 verdicts on WSD_94 and record agreement in `docs/judge-spotcheck.md` (this is qualitative, like the paper's §3.5).
- Golden test: the paper's CPU example (≈30 before, ≈60 after) → `KEEP`.

---

## 7. Phase 3 — Close the loop (batching, fine-tune, hot swap)

### 7.1 `ContiguousBatchFunction` (Java)
- Keyed by `series_id`. State: `MapState<Long, Double> keep` (ts → value), `ValueState<Long> cursor`.
- On KEEP point: insert; scan from `cursor` for a contiguous run of N points at `interval` spacing; if found, emit `FinetuneBatch{values[N], start_ts, end_ts, base_model_version}` to `finetune.batches`, advance cursor, prune.
- **Note (DEVIATIONS):** with a per-point KEEP stream, a strictly contiguous N-run only forms if the judge KEEPs every point in a span. The paper's wording implies KEEP points are contiguous segments of the live stream. Implement the strict reading first; if no batch ever forms on real data, switch to: "batch = the N-point window of the cleaned stream ending at the latest KEEP point" (cleaned stream = REMOVE values replaced by forecasts, KEEP values kept) — this is the most faithful reading of "only validated pattern shifts are used to update the model". Record which reading produced the results.
- Tests: contiguity, gap breaks a run, N boundary.

### 7.2 Fine-tune worker (`calm_finetune/worker.py`)
- Consumes `finetune.batches` (consumer group `finetune`, one batch at a time per series; queue others).
- Start model = latest version for `(run_id, series_id)` from `model.versions` compacted view, else base.
- 80/20 split of the batch; train per D-06 (`train.py`, TimesFM PyTorch fine-tuning routine; freeze nothing by default); evaluate val loss; save `models/{run_id}/{series_id}/timesfm_finetuned_{timestamp}.pth` to MinIO.
- Publish `model.versions` with `parent_version`, `val_loss`, `train_points`, `epochs`, `duration_s`.
- Idempotent on `batch_id` (store processed ids in SQLite) — replays must not retrain.

### 7.3 Hot swap
- `ModelVersionBroadcast` in Flink: broadcast stream from `model.versions`; `BroadcastProcessFunction` updates `(run_id, series_id) → version`; forecast requests carry `model_version_hint`.
- Model-server watches `model.versions` (separate consumer group), downloads artifact, loads into `series_id → model` map atomically (old model served until new is ready); `/model/version?series_id=` for verification; metric `model_swaps`, `swap_latency_ms` (publish → first forecast served with new version).
- If Flink's hint > server's loaded version: serve current version and set header `X-Served-Version` so Flink records the version actually used (this is logged in `anomaly.scores.model_version`).

### 7.4 Run completion
- Bench orchestration waits for: `end_of_stream` processed (max watermark), `finetune.batches` lag = 0, worker idle, then snapshots final model version per series into `runs/<run_id>/final_models.json`.

### Acceptance
- `make phase3 DATASET=WSD_94`: at least one fine-tune cycle completes; `model.versions` shows ≥1 version; Grafana shows the swap; `anomaly.scores.model_version` changes mid-run.
- Final model scored offline on the 20% test → AUC; compare with baseline 0.5436 and paper tuned 0.5900 (direction should match; log the number).
- Kill the fine-tune worker mid-train → on restart, batch is retrained once, not twice (idempotency test).

---

## 8. Phase 4 — Run the benchmark

8.1 `run_benchmark.py --all --speed 0`: for each selected dataset: fresh `run_id`, replay train portion, wait for completion, score final model on test, write `runs/<run_id>/result.json`.
    Datasets run sequentially (per-series model state is independent; parallelism optional later).
8.2 Pre-run budgeting: count anomalies the static model flags on the train portions across all datasets (fast offline pass) → estimated judge calls → confirm under `CALM_JUDGE_MAX_USD_TOTAL`. Report the estimate before starting.
8.3 Run overnight; resume support (`--resume` skips datasets with `result.json`).
8.4 `report.py`: Table 2 (top/bottom 10 by Δ) and the AUC histogram (orig vs tuned) → `RESULTS.md` + `docs/fig5_ours.png`. Include paper values side by side for the 20 named datasets.

### Acceptance
- `RESULTS.md` contains: dataset count used, C1 verdict (fraction of datasets improved, mean Δ), full table, histogram, paper-vs-ours for named datasets, total judge spend, total fine-tune cycles and GPU hours.

---

## 9. Phase 5 — Sensitivity sweeps and one extension

9.1 `sweeps.py horizon --dataset WSD_94 --values 16 32 64 96 128` → C4 table/plot.
9.2 `sweeps.py epochs --dataset WSD_94 --values 0 1 2 3 4 5` → C3 table/plot.
9.3 **Extension (pick ONE; default = A):**
    - **A. KEEP-rate fine-tune trigger** (paper's future work): in `ContiguousBatchFunction`, track KEEP rate over a sliding window of judged anomalies; if rate ≥ θ (default 0.6 over last 20 verdicts), emit a batch immediately (window of cleaned stream ending now) even if N not reached. Compare AUC and #cycles vs. fixed-N trigger on 5 datasets.
    - B. Noise-augmentation sweep (`noise.py`, noise_level ∈ {0, 0.005, 0.01, 0.02, 0.05}) on WSD_94, epochs 0..5.
    - C. LoRA fine-tuning (PEFT) — compare AUC and fine-tune duration vs. full fine-tune.
9.4 Add results to `RESULTS.md` under "Sensitivity" and "Extension".

### Acceptance
- C3 and C4 verdicts written with plots. Extension has a clear before/after table.

---

## 10. Phase 6 — Failure experiments and write-up

Each experiment in `experiments/<name>/README.md`: what we did, expected, observed, evidence (Grafana screenshot, Iceberg query output).

E1 **TaskManager kill mid-loop** — buffer, delayed-judge, and batching state restore; no duplicate scores/verdicts/batches; exactly-once verified by `(run_id, series_id, ts)` uniqueness queries.
E2 **Replay the same stream** — judge cache hit rate 100%, USD delta 0, identical verdicts.
E3 **Judge throttling / outage** (block the judge container's egress) — backpressure visible, pipeline continues, verdicts default to REMOVE with `judge_unavailable=true`; recovery after unblock.
E4 **Late data** — late-fraction 5%; late points routed to side output; show watermark/lateness trade-off (two runs: max-lateness 10 vs 50 intervals; latency vs. completeness).
E5 **Model swap under load** — swap while forecasts in flight; no failed requests; `X-Served-Version` transitions cleanly.
E6 **Budget exhaustion** — set `CALM_JUDGE_MAX_USD=0.05`; pipeline degrades, finishes, logs once per minute.

Write-up:
- `README.md`: one-paragraph purpose; architecture diagram (Mermaid); "run in one command"; results summary with the C1–C4 verdicts; link to `RESULTS.md`, `DEVIATIONS.md`, `experiments/`.
- `docs/architecture.md`: Beam→Flink mapping table (§2) with the reasoning for each.
- `DEVIATIONS.md`: complete.
- Public demo: not required. The repo is the deliverable.

### Acceptance
- All six experiments have evidence.
- `make all` from a clean checkout (with data download) reproduces Phase 0 + a single-dataset loop on WSD_94.

---

## 11. Make targets (define in Phase 0, fill as phases land)

```
make setup        # uv envs, maven deps, pre-commit
make data         # download + select datasets
make phase0       # baseline
make up/down      # compose
make topics
make build-flink  # mvn package → infra/flink/jobs/calm-job.jar
make submit       # flink run
make phase1 DATASET=...
make phase2 DATASET=...
make phase3 DATASET=...
make bench        # phase 4 (all)
make sweeps
make report
make test         # pytest + mvn verify
```

On Windows without make, `scripts/*.ps1` mirror the Phase 0 targets.

---

## 12. Definition of done (100%)

- [ ] Phase 0–6 acceptance criteria all green and committed.
- [ ] `RESULTS.md` with C1–C4 verdicts, our numbers beside the paper's.
- [ ] `DEVIATIONS.md` with every D-xx and any new ones discovered.
- [ ] Six failure experiments with evidence.
- [ ] One extension with a before/after table.
- [ ] README that a stranger can run in one command on a laptop with Docker.
- [ ] Total LLM spend and GPU hours reported.

---

## Appendix A — Grafana panels (minimum)

Input rate · window emit rate · forecast latency p50/p99 · anomalies/min · judge calls/min · cache hit % · USD spent · judge latency · KEEP rate · fine-tune cycles · swap latency · Kafka consumer lag per topic · Flink checkpoint duration · backpressure (Flink metric `isBackPressured`) · late points.

## Appendix B — JSON schemas

Keep `schemas/*.json` (JSON Schema) for every topic payload; Java POJOs and Python models are generated/validated against them in tests.

## Appendix C — Things that will probably go wrong

- TimesFM pip package vs. HF checkpoint version mismatch → pin both (`timesfm==1.3.0`, `google/timesfm-1.0-200m-pytorch`); test `forecast()` returns 128 steps and ordered quantiles.
- Iceberg Flink runtime jar for the chosen Flink version → check before pinning Flink.
- Async I/O ordering: use `unorderedWait`; downstream keyed state must not assume order within a key across async boundaries → `DelayedJudgeFunction` sorts by ts in state, not arrival.
- Watermarks stalling on idle partitions → `withIdleness(10s)` and the `end_of_stream` max-watermark path.
- The strict contiguous-batch reading never forming batches → see §7.1 fallback.
- GPU memory with model-server + fine-tune worker concurrently → fine-tune worker uses GPU only when model-server is not mid-swap; or run worker on CPU for small N (document).
