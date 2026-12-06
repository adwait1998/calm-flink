# Deviations log

Every place this replication picks a value or an approach the paper does not
state, or departs from what it does state. Append-only: when a decision
changes, add a dated note under the entry rather than rewriting it.

Format: what the paper says / what we chose / why / expected effect on results.

Paper: Devireddy & Huang, *CALM*, arXiv 2508.21273 (Sept 2025). Section
references are to that version.

---

## D-01 — TimesFM version and package
- **Paper:** "TimesFM 1.0" (Limitations). No checkpoint id.
- **Chosen:** `google/timesfm-1.0-200m-pytorch`, loaded through `timesfm==1.3.0`
  (Python 3.10 or 3.11).
- **Why:** Fidelity. As of Oct 2026 the current `timesfm` releases (2.x, 3.x)
  only load the 2.5 and 3 checkpoints. 1.3.0 is the last release with the
  1.0 PyTorch path, and it ships Google's own PyTorch fine-tuning routine
  (`finetuning/finetuning_torch.py`), which we treat as "the TimesFM training
  routine" of §3.6.
- **Effect:** None expected if the paper used the same checkpoint. A TimesFM
  2.5 run would be a separate experiment, not a substitute.

## D-02 — Window geometry
- **Paper:** Default horizon 128; horizons 16/32/64/96/128 tested (§4.4).
  Context length and stride not stated.
- **Chosen:** context 512 (TimesFM 1.0's trained maximum), horizon 128,
  stride = horizon (each test point is scored exactly once, by the window that
  starts at or before it).
- **Why:** Largest context the checkpoint supports; non-overlapping scoring
  keeps the AUC definition unambiguous.
- **Effect:** A different stride changes how much context each point sees;
  small AUC differences.

## D-03 — Continuous anomaly score for ROC AUC
- **Paper:** Flags points outside the IQR band (§3.3) and reports ROC AUC
  (§4), which needs a per-point score. How the score was built is not stated.
- **Chosen:** `score = max(0, lo − x, x − hi) / max(IQR, 1e-6)`; 0 inside the band.
- **Why:** Monotone in "how far outside the band", scale-free across series.
- **Effect:** Probably the single largest source of numeric mismatch. See D-14
  for how Phase 0 checks it against the paper.
- **2026-10-25 (Phase 0):** Confirmed. With grid windows (D-18) this score reproduces
  the paper's "Orig." AUC to three decimals on 13 of the 18 unambiguous series; the
  binary-flag score matches on only 5.

## D-04 — Judge context and delayed-judgment timer (Phase 2)
- **Paper:** Configurable surrounding window; the worked example shows 25
  before / 25 after (§3.4).
- **Chosen:** 25 before, 25 after. Fire when 25 after-points have arrived, or
  when event time is 25 × interval past the anomaly, whichever comes first; at
  end of stream, judge with what exists.
- **Why:** Matches the worked example.

## D-05 — Fine-tune batch size N (Phase 3)
- **Paper:** "predefined length" N (§3.5–3.6), no value.
- **Chosen:** N = 512 points (one context window).

## D-06 — Fine-tune hyperparameters (Phase 3)
- **Paper:** One epoch is "sufficient and optimal" (§4.4). Optimizer, learning
  rate and batch size not reported. 80/20 train/val split of the KEEP batch (§3.6).
- **Chosen:** 1 epoch, AdamW, lr 1e-5, batch 8, full fine-tune, via
  `TimesFMFinetuner` from `timesfm==1.3.0`.

## D-07 — Judge model (Phase 2)
- **Paper:** Gemini 1.5 Flash; no generation settings reported.
- **Chosen:** Claude Haiku 5.5 (`claude-haiku-5-5`, the current Haiku), recorded in every
  verdict. Structured outputs (`output_config.format`, JSON schema with `reasoning_steps`,
  `decision` enum, `confidence_score`) plus the strict parser and one "JSON only" retry the plan
  asks for. `effort: low` and `max_tokens` 1024 (thinking tokens count against it).
- **Changed from the plan (2026-11-20):** the plan said temperature 0. API version 2026-10-21
  removed `temperature`/`top_p`/`top_k` and Haiku 5.5 rejects them, so the judge samples at the
  default. Replays are still deterministic because every verdict is cached (D-24). Assistant
  prefill is rejected too, hence structured outputs.
- **Effect:** Different judge, different KEEP/REMOVE mix. Reported, not hidden.

## D-08 — Out-of-order simulation (Phase 1)
- **Paper:** Designed for unordered streams; TSB-UAD files are ordered.
- **Chosen:** Replay shuffles within a bounded delay of 10 × interval; 1% of
  points arrive later than allowed lateness (5 × interval) to exercise
  late-data handling. Watermark: bounded out-of-orderness of 10 × interval.
- **2026-11-19 (Phase 1):** Late points are replayed as a tail after the on-time stream
  and a 3 s pause. Delaying them in-stream by a few hundred intervals did not make them
  late: Flink emits watermarks every 200 ms, and at full replay speed the stream moves
  ~900 intervals per series in that time, so only 1 of ~1,150 "late" points was late.

## D-09 — Interpolation
- **Paper:** Linear or forward-fill for missing timestamps (§3.2).
- **Chosen:** Linear; forward-fill at window start. Separately, NaN values in
  the source files are linearly interpolated at load time and counted.

## D-10 — Test-time model
- **Paper:** First 80% = live stream for adaptation; last 20% = hold-out (§4.2).
- **Chosen:** The final fine-tuned model for that series, after the 80% stream
  has drained and all pending fine-tunes have finished, scored offline on the
  20% hold-out with the same scorer as the Phase 0 baseline.

## D-11 — Dataset release and naming
- **Paper:** "the TSB-UAD v2 release" (§4.1).
- **Chosen:** `TSB-UAD-Public-v2.zip` from thedatum.org (linked from the
  TSB-UAD README: 29 datasets, 3,427 series). Each series is one "dataset" in
  the paper's naming (e.g. `WSD_94`); our name for a series is its file name
  without the extension.
- **2026-10-25 (Phase 0): resolved.** The release indexes 3,427 series. 9 paper
  names match file names exactly; 12 are shortened. The mapping lives in
  `bench/calm_bench/paper.py` (`ALIASES`):

  | Paper name | File | How resolved |
  |---|---|---|
  | 9.374_col_3, 9.374_col_1 | `9_3_500000_74.test_col_3`, `..._col_1` (Exathlon) | unique: app 9, trace 3, id 74 |
  | 8.373_col_2 | `8_3_200000_73.test_col_2` | unique |
  | 6.165_col_5 | `6_1_500000_65.test_col_5` | unique |
  | proc3-10_col_6, proc2-7_col_34 | `processed_test_machine-3-10_col_6`, `processed_test_machine-2-7_col_34` (SMD) | unique |
  | KPI-e0747cad | `KPI-e0747cad-8dc8-38a9-a9ab-855b61f5551d` (IOPS) | unique prefix |
  | SWaT_col_58, SWaT_col_60 | `processed_SWaT_A4_A5_Jul_2019_SWaT_dataset_Jul_19_col_58`, `..._col_60` | unique |
  | stock0.25_5 | `stock_pointg_20000_0.25_5` | 2 candidates; AUC match (0.607 = paper; the 10000 file gives 0.500) |
  | stock0.15_2 | `stock_pointg_20000_0.15_2` | 2 candidates; AUC match (0.879 = paper; 10000 gives 0.632) |
  | NAB_data4 | `NAB_data_KnownCause_4` | 7 candidates; 4 fail the paper's own criteria; of the rest KnownCause gives 0.502 (paper 0.503), Traffic 0.581, tweets 0.478 |

  The three AUC-matched names were assigned only after the scoring variant had been
  chosen on the 18 unambiguous series (D-14), so they did not influence that choice.

## D-12 — End of stream (Phase 1)
- **Chosen:** A `run.control` `end_of_stream` event advances the watermark to
  max so every pending timer fires.

## D-13 — Building the IQR band from deciles
- **Paper:** "q20, q30, q70 and q80" are used to compute the IQR, then the band
  is `[Q1 − 1.5·IQR, Q3 + 1.5·IQR]` (§3.3). Quartiles are q25/q75, which
  TimesFM 1.0 does not output (it outputs q10…q90). §5 separately mentions
  [q0.1, q0.9].
- **Chosen:** `Q1 = (q20 + q30) / 2`, `Q3 = (q70 + q80) / 2` (linear
  interpolation to q25 and q75). Phase 0 also computes `outer` (Q1 = q20,
  Q3 = q80) and `inner` (Q1 = q30, Q3 = q70) for comparison.
- **Why:** The only reading that uses all four named quantiles and yields
  quartiles.
- **2026-10-25 (Phase 0):** Confirmed. `interp` matches the paper on 13 of 18
  series; `outer` on 2; `inner` on 0.

## D-14 — Choosing the scoring variant with the paper's own numbers
- **Paper:** Reports "Orig." ROC AUC for 20 named series (Table 2) and WSD_94
  (§4.4: 0.5436).
- **Chosen:** Phase 0 computes AUC under six variants (3 band modes from D-13
  × continuous score from D-03 or binary flag) and compares each with the
  paper's 21 published "Orig." values. Default: `interp_continuous`. If another
  variant matches the paper clearly better, switch and record it here.
- **Why:** The static baseline has no LLM, no fine-tuning and no streaming, so
  it isolates the scoring definition. Several paper values sit at or near
  0.500, which is what an all-zero or mostly-binary score produces.
- **2026-10-25 (Phase 0): resolved.** `interp_continuous` with grid windows (D-18).
  On the 18 unambiguous series: 13 match the paper to three decimals, MAE 0.002,
  Pearson r 1.00, all 18 within ±0.05. WSD_94: 0.5435 vs the paper's 0.5436. The
  largest remaining gap is SWaT_col_58 (0.498 vs 0.512). Run:
  `runs/baseline` (summary committed as `docs/phase0-results.md`).

## D-15 — Narrowing to 33 datasets
- **Paper:** Two criteria: multiple labeled anomaly groups, and anomalies in
  the final 20% (§4.1). 33 datasets (text) or 45 (Fig. 5 caption).
- **Chosen:** Apply both criteria (`min_groups = 2`, ≥ 1 anomaly point in the
  last 20%). If far more than 33 series pass, as seems likely in a 3,427-series
  release, the paper's extra filter is unknown. Benchmark sets:
  `core` = the 20 Table 2 series + WSD_94; `extended` = core plus a seeded
  random sample (seed 42) of passing series up to 33 in total.
- **2026-10-25 (Phase 0):** 1,708 of 3,427 series pass both criteria, so the paper
  narrowed to 33 with a filter it does not describe. All 18 unambiguous paper series
  pass our implementation of the criteria (a check that it matches theirs). Decision
  stands: benchmark on `core` (the 21 paper series) and `extended` (core + seeded
  sample to 33).

## D-16 — TimesFM call settings
- **Paper:** Not stated.
- **Chosen:** `freq = 0` (high frequency) for every series, no extra input
  normalization (`normalize=False`; TimesFM normalizes per patch internally),
  median as the point forecast. Quantile crossings in TimesFM's experimental
  quantile head are repaired by sorting across quantiles; the count is
  recorded in each run manifest.
- **2026-10-25 (Phase 0):** 11,989 crossings repaired across the 29 series run. The
  near-exact match to the paper suggests either they did the same or crossings rarely
  touch q20/q30/q70/q80.

## D-17 — Timestamps
- **Paper:** Event-time streaming over timestamped points.
- **Chosen:** TSB-UAD files carry no timestamps; `ts = index`, `interval = 1`.

## D-18 — Window alignment on the hold-out
- **Paper:** Windows come from a stream processor: a watermark-driven timer emits a
  window every stride (§3.2). How hold-out points are assigned to windows for scoring
  is not stated.
- **Chosen:** Grid alignment. Windows sit on a fixed grid of `stride` (128) from the
  start of the series; each forecasts from the 512 points before its start. The first
  hold-out window may start before the 80% split; only its points at or after the split
  are scored.
- **Why:** It is what a streaming pipeline produces, and it reproduces the paper.
  Phase 0 first started windows at the split point: 3 of 18 exact matches, MAE 0.034,
  and the exact matches were precisely the series whose split is a multiple of 128 (where
  the two alignments coincide). Switching to grid gave 13 of 18 exact, MAE 0.002.
- **Effect:** Phase 1's Flink windows are grid-aligned by construction, so its
  "matches Phase 0 exactly" acceptance check compares like with like.

## D-19 — Where the model server runs
- **Paper:** `RunInference` inside the Beam pipeline.
- **Chosen:** A separate FastAPI service (`model-server/`), called from Flink with Async I/O
  and micro-batching (up to 16 windows, 20 ms linger). On the development laptop it runs
  natively on Windows against the GPU, bound to 127.0.0.1, and containers reach it at
  `host.docker.internal:8000`.
- **Why:** Keeps Java streaming and Python ML apart, as production systems do. Running it
  on the host avoids a ~5 GB CUDA image on a C: drive with 16 GB free, and binding to
  loopback avoids a Windows firewall prompt.
- **Effect:** None on results. A containerised CPU/GPU variant can be added for the
  "runs on any laptop with Docker" goal.

## D-20 — Stream stack versions (2026-11-19)
- Flink **1.20.5** (LTS), flink-connector-kafka **3.4.0-1.20**, Iceberg **1.12.0** (the
  Iceberg docs list 1.20 as maintained), Redpanda **v26.2.6**, Prometheus **v3.15.1**,
  Grafana **13.2.6**. The build runs Maven inside `maven:3.9-eclipse-temurin-17`, so no JDK
  is needed on the host.
- **Why 1.20 over 2.2/2.3:** LTS, and the APIs and test harnesses are stable and well
  documented; a later port to 2.x is a contained change.

## D-21 — Phase 1 stream mechanics
- **Run isolation:** every record carries `run_id`. The job's timestamp assigner gives
  other runs' records `Long.MIN_VALUE`, so leftovers on the topic can never move this run's
  watermark; they are filtered right after the source. The source starts from a timestamp
  shortly before submission.
- **One timeline for many series:** all TSB-UAD series start at ts 0 (D-17), so a run's
  series are replayed together, interleaved by arrival time, and share one watermark.
- **End of stream (D-12 implemented):** one record per partition with ts = 2^60 and
  `eos: true`; per-partition watermarks reach "infinity" and every window fires.
  Partitions with no data are covered by source idleness (10 s).
- **Late data:** a point is late if the window that scores it has already fired. It goes
  to `ts.late` and is still kept as context for later windows. The replay's late points are
  delayed by more than max_lateness + horizon, which guarantees lateness.
- **Delivery:** Kafka sinks are at-least-once; the scorer de-duplicates on
  (run_id, series_id, ts) and counts the repeats. The `calm.scores` Iceberg table is the
  exactly-once copy (D-22).
- **Acceptance tolerance:** the pipeline's AUC must equal Phase 0's. "Exact" is |Δ| ≤ 1e-6;
  "near" (≤ 1e-3) is accepted only with an explanation, e.g. GPU kernels behaving
  differently for different batch compositions in the model server.

## D-22 — Where `calm.scores` lives (Phase 1)
- **Plan:** Iceberg tables in MinIO behind an Iceberg REST catalog.
- **Done instead:** a path-based (Hadoop) Iceberg table at `file:///warehouse/calm/scores`,
  where `/warehouse` is the Docker volume `iceberg-warehouse` (inside Docker's disk image on E:).
  Partitioned by `run_id`, format v2, zstd Parquet. A first try bind-mounted `runs/warehouse`
  from Windows: Docker Desktop emulates Unix ownership there, and the TaskManager (user
  `flink`) could not write into directories the job client had created as root.
- **Why:** MinIO's community edition stopped publishing images and binaries in October 2025
  and its repository is archived. What Phase 1 tests is the sink's exactly-once commit
  protocol (data files closed at each checkpoint and committed when it completes, with the
  checkpoint id in the snapshot summary), and that protocol does not depend on where the files
  are stored. An object store adds moving parts without changing the guarantee under test.
- **Reading it:** the table stores absolute paths (`file:/warehouse/...`), so the scorer reads
  it in a small container (`infra/scorer`, pyiceberg 0.12.0) that mounts the same volume at
  the same path. It reads through Iceberg metadata only, so data files a killed TaskManager wrote
  but never committed are invisible. Reading the Parquet files directly would count them.
- **Cost:** Iceberg's Flink module needs Hadoop's classes even for a local file system. Hadoop's
  shaded client (`hadoop-client-api/-runtime` 3.4.1) goes on Flink's classpath through
  `HADOOP_CLASSPATH` (Flink's documented setup; the build copies the jars to
  `flink/target/hadoop-lib`). Bundled in the job jar instead, Hadoop's JVM shutdown hook fails
  once Flink has closed the job's classloader. The job jar grew from 20 MB to about 60 MB
  (Iceberg's runtime). A Hadoop table relies on atomic rename for commits, which is fine for one
  writer and not a production setup.
- **Later:** an S3-compatible store (SeaweedFS or Garage) with a REST catalog (Apache Polaris
  or Lakekeeper) when Phase 3's model registry needs shared object storage anyway.

## D-23 — Judge context and delayed judgment (Phase 2)
- **Paper:** "a configurable number of data points" around the outlier; its worked example uses
  25 before and 25 after; delayed judgment holds an anomaly near the end of a window until
  "enough new data" has arrived, with a timer. The full prompt text is not published.
- **Chosen:** 25 before and 25 after. The 25 before come from the window that scored the point
  (its context), so they are always complete, even for early anomalies whose earlier points were
  never scored. After-points the window lacks come from the next window's first 25 scored points.
  A candidate is sent as soon as it has 25; otherwise an event-time timer fires at the end of the
  window that holds ts + 25, when nothing more can arrive (the watermark passes the async forecast
  operator only after every window before it), and it goes out with what it has, e.g. at the end of
  the stream. `after_count` is recorded with every verdict.
- **Per point:** every flagged point is judged on its own, as in the paper, including each point of
  a run of consecutive flagged points (WSD_94's first 80%: 1,237 points in 391 runs, the longest 85).
- **Prompt:** `judge/calm_judge/prompt_v1.md` follows the paper's five parts (persona, outlier
  details, surrounding data, mean/std before and after, KEEP/REMOVE task with JSON answer); the
  wording is ours. "Predicted value" is TimesFM's point forecast; "bounds" is the IQR band (D-03).

## D-24 — Judge cache, budget and rate (Phase 2)
- **Cache key:** SHA-256 of model id, prompt version and the rendered prompt. The prompt renders
  every number with six significant digits (not six decimal places: the series' scales differ by
  orders of magnitude), so it is a canonical form of the inputs. The run id is not in the key, so
  a second run over the same data makes no LLM calls. Two unparseable answers are cached too (as
  REMOVE, confidence 0), so a replay is identical; failed calls and budget refusals are not.
- **Budget:** per run, `CALM_JUDGE_MAX_USD` (default $5) and optional `CALM_JUDGE_MAX_CALLS`.
  Each call reserves its worst-case cost (estimated prompt tokens + `max_tokens` of output)
  before it starts, so concurrent calls cannot overshoot; it then settles at the cost the API
  reports. Prices are in `judge/calm_judge/budget.py` (Haiku 5.5: $0.10 / $0.50 per million
  tokens, prompts under 100K tokens). Over the cap a point gets REMOVE with `budget_exhausted`.
- **Rate:** 8 calls at a time, paced to 80% of the tightest per-minute limit the API reports in its
  `anthropic-ratelimit-*` headers (requests, input tokens, output tokens), starting at 50 calls/min
  (API tier 1) until the first answer; `CALM_JUDGE_RPM` fixes it instead. The SDK retries 429/5xx
  with backoff. Flink allows 512 judge requests in flight and waits up to
  30 minutes for each. When flagged points are dense the judge back-pressures the whole job; with
  the judge on, checkpoints are unaligned so they keep completing, and up to 5 failures in a row
  are tolerated.
- **Failures:** a judge that cannot be reached, a refusal, or an exhausted budget all give REMOVE
  with a flag (`judge_failed`, `refused`, `budget_exhausted`), never a stalled stream.

## D-25 — Judge quality: forecast lag read as a transient (Phase 2, open)
- **Paper:** §3.5 shows the judge on examples; it reports no accuracy for it and does not publish the
  prompt text.
- **Found:** in the Phase 2 hand check (`docs/judge-spotcheck.md`) all 10 sampled KEEPs were right and
  7 of 10 REMOVEs were wrong in one way: the level had shifted before the ±25-point window, so the points
  before and after look alike and the judge calls the point transient, although the value is ordinary for
  its neighbours and only the (stale) forecast is far from it. REMOVE then replaces good data with that
  forecast. Roughly 80% agreement over all verdicts when weighted by class, from 20 points.
- **Chosen for now:** keep prompt v1 unchanged through Phases 3 and 4, so the closed loop replicates the
  paper's design as written, and treat a v2 prompt (say how far the forecast is from the surrounding
  values; define REMOVE as "differs from its neighbours, which then carry on as before") as the candidate
  for Phase 5's extension, measured by its effect on AUC. Changing the prompt is tuning, which the rules
  hold until Phase 5. A v2 gets its own cache keys, so v1's verdicts stay replayable.

## D-26 — Batching for fine-tuning: the window reading, N = 1024 (Phase 3)
- **Paper:** the batching step "only emits a batch when it has collected a full, continuous sequence
  of a predefined length" N of KEEP data (§3.6); N is not given.
- **Why not the literal reading:** a run of N consecutive KEEP points never forms. On WSD_94's first
  80% the longest run of flagged points is 85 (Phase 2), and a TimesFM training window needs at least
  640 points (512 context + 128 targets, D-27). The strict reading is implemented
  (`--batch-mode strict`, tested) but not used for results.
- **Chosen (the plan's fallback, §7.1):** a batch is the N points of the cleaned stream (paper §3.5:
  REMOVE points replaced by their forecast, KEEP and unflagged points as they are) ending at a KEEP
  point. Batches do not overlap, and the first needs N scored points of history. KEEP is the trigger:
  "only validated pattern shifts are used to update the model".
- **N = 1024** (supersedes D-05's 512, which gives no training window at all): the smallest power of
  two that leaves validation windows at the inference context (D-27).
- **Deterministic:** a KEEP point is considered only once the watermark passes the end of the window
  holding ts + 25, when every verdict and scored point up to it has arrived, and candidates are taken
  in timestamp order, so the batches do not depend on the order verdicts come back in
  (`FinetuneBatchFunction`).

## D-27 — Fine-tune windows and the 80/20 split (Phase 3)
- **Paper:** an 80/20 train/validation split of the batch (§3.6), with "the TimesFM training routine".
- **Chosen:** the routine's example splits the raw points 80/20 and slides context + horizon windows
  inside each part; with a 512-point context the validation part of a 1,024-point batch (205 points)
  holds no window. So the split is by target position: a training window's 128 targets lie in the
  first 80%, a validation window's in the last 20%; each context is the 512 points before its
  targets and may reach into the training part, as it does at forecast time. 1,024 points give 180
  training and 78 validation windows (stride 1). Context 512 = inference (D-02); horizon 128 = TimesFM
  1.0's output patch, which the routine's loss needs.

## D-28 — Fine-tune optimizer and loss (Phase 3)
- **Paper:** "the TimesFM training routine", no settings.
- **Chosen:** `TimesFMFinetuner` from timesfm==1.3.0 unchanged, so its optimizer is `torch.optim.Adam`
  with weight decay 0.01, not AdamW as D-06 says. Loss: MSE on the mean of the last output patch plus
  the quantile loss (`use_quantile_loss=True`, as in the routine's own example; the anomaly band is
  built from quantiles). lr 1e-5, batch 8, 1 epoch as D-06. The shuffle is seeded (0).

## D-29 — Where fine-tuning runs: full fine-tune on the CPU (Phase 3)
- **Paper:** not stated (cloud GPUs, presumably).
- **Measured** on the laptop, one 1,024-point WSD_94 batch, 1 epoch (`scripts\finetune-probe.cmd`):

  | Configuration | Time | Peak memory | Validation loss |
  |---|---|---|---|
  | CPU, all 204M parameters | 84 s | 6.2 GB RAM (peak, in the Phase 3 run) | 79,353 → 61,264 |
  | GPU, all parameters | 42 s | 3.8 GB of 4 GB VRAM | 79,353 → 61,247 |
  | GPU, last 4 layers + output head | 11 s | 1.4 GB | 79,353 → 77,162 |

- **Chosen:** full fine-tune on the CPU in a native worker process (`calm_finetune`). The GPU cannot
  hold a full fine-tune next to the model server, and training only the top layers barely moves the
  model; CPU and GPU full fine-tunes end in the same place. `--device cuda` and
  `--trainable last:<k>` remain options.

## D-30 — Model files, the hot swap and its timing (Phase 3)
- **Paper:** writes `timesfm_finetuned_{timestamp}.pth` to a bucket; a side input carries the
  latest path and a callback reloads the weights in flight (§3.3, §3.6).
- **Chosen:** files under `models/<run>/<series>/` (no object store, like D-22), named as in the
  paper; `model.versions` on Kafka carries the path. Versions are per run and series (v1, v2, ...),
  each trained from the previous one (the first from the base model). The model server watches
  `model.versions` (its own consumer, this run only): a series' first version is loaded beside the
  base model; later ones are loaded on the CPU and copied into that model under the series' lock, so
  the old version serves until the new one is ready and the GPU holds one copy per series (at most
  two series models; least recently used are evicted). Flink also broadcasts `model.versions`
  (broadcast state) and sends the latest version it has seen as a hint; scores record the version
  the server actually used.
- **Worker crash safety:** a batch counts as trained once its version is in the worker's SQLite
  registry; a crash before that retrains it once, after that the version is re-published, and a
  redelivered batch is skipped. Every attempt is recorded.
- **Timing:** swaps happen in wall-clock time, as in the paper, so which points a new model scores
  depends on how fast the worker trains relative to the replay. Phase 3 replays at 15 points/s so
  that fine-tunes (about a minute each) land mid-stream. Runs are therefore not bit-reproducible the
  way Phases 1 and 2 are; the verdict cache still makes unchanged prompts free.

## D-31 — Watermarks after the end of the stream (Phase 3)
- **Paper:** not applicable (Beam's runner handles this).
- **Found:** in run `p3-20261121-162201` the replay's partitions all went quiet after the end of the
  stream; Flink's `withIdleness` then marked the source idle while the async forecast and judge
  operators still had requests in flight (the judge was the bottleneck). The idle status overtook
  them, and the watermarks they released afterwards were dropped: their output watermarks stayed at
  12,489 and 10,492 although every request had completed and their inputs were at end of stream. So
  the end-of-stream timers never fired: 7 flagged points were never judged and the last batches
  never formed.
- **Chosen:** our own watermark generator for `ts.raw` (`StreamWatermarks`): bounded
  out-of-orderness as before (D-08) and idleness for partitions without data (D-21), but a
  partition that has seen this run's end-of-stream record never goes idle again. Another run's
  records count neither as data nor as activity.
- **Found again (Phase 4, 2026-12-06):** at full replay speed that rule released the end-of-stream
  watermark too early. The replay writes the end-of-stream record to every partition right after
  the data, so the partitions without data reach the end at once, while the judge back-pressures the
  partition holding the series. When that partition read nothing for longer than the idle timeout
  (10 s) it went idle, the watermark jumped to the end of the stream, the ordered buffer flushed what
  it had and cleared its state, and the rest of the stream piled up behind a timer that could never
  fire (the watermark was already at its maximum, so it never advanced again). Run
  `p4-20261206-073418` stopped at 72,254 of 103,229 points, with every watermark at the end and the
  ordered buffer holding the rest; the first attempts of 101-freeway-traffic (36,152 of 40,192
  points) and 64-40 (19,745 of 37,200) stopped the same way and passed on retry, when cached
  verdicts made the judge fast enough.
- **Chosen since:** only a partition that has seen none of this run's data can go idle; a partition
  with data stays active until its end-of-stream record, however long it is back-pressured. The
  watermark then waits for the slowest partition with data, as event time requires.
  `StreamWatermarksTest.aPartitionWithThisRunsDataStaysActiveWhileQuiet` fails on the old rule.

## D-32 — Judge concurrency 32 (Phase 3)
- **Was:** 8 calls at a time (D-24). With fine-tuned models flagging up to 60% of points, the judge
  (about 160 calls a minute at 8) back-pressured the whole job for 20+ minutes.
- **Chosen:** 32 at a time (`CALM_JUDGE_CONCURRENCY`, docker-compose). Still paced to 80% of the
  account's per-minute limits (D-24), far above what 32 calls in flight reach (about 600 a minute).
  Operational only: verdicts do not depend on it.

## D-33 — The benchmark run: one series per run, full replay speed (Phase 4)
- **Plan:** `run_benchmark.py --all --speed 0` (§8.1): datasets one after another, a `result.json`
  per run, resume, and a judge budget checked before starting (§8.2).
- **Chosen:** `scripts\phase4.ps1` runs the Phase 3 script once per series of the 33 (D-15), each
  with its own run id, Flink job, model server and fine-tune worker, smallest series first (by the
  budget's batch bound) so a problem shows on a cheap series and a stop at the cap drops big ones.
  `calm_bench phase4-next | phase4-result | phase4-status | phase4-report` keep the books: the next
  series (resume skips series with an ok `result.json`; a series that fails twice in one launch is
  left for a look by hand), each run's result, the progress table and `RESULTS.md`. Each run keeps
  its own $5 judge cap (D-24); the loop also stops before a series whose estimated judge cost (the
  budget pass, §8.2) would take all Phase 4 runs together, failed ones included, past $25.
- **Full replay speed**, as planned, and **fine-tuning after the stream** (from 2026-12-05). The
  stream runs with the static model; once every verdict is in, the model server is stopped and the
  worker trains the series' batches in order, each version from the previous one. The first launch
  ran the closed loop (worker and model server beside the stream) and the laptop ran out of memory:
  16 GB of RAM does not hold Docker's VM, the model server and a CPU fine-tune at once. The worker
  died repeatedly, and once the broker lost its topics. At full speed the loop was nearly open
  anyway: the stream is bound by the judge (about 600 verdicts a minute, D-32) and ends before the
  first fine-tune on most series; the static model scored 100% of the stream in all three series
  that finished before the change. What changes: on the biggest series fine-tuned versions no longer
  score the later part of the stream, so later flags, verdicts and the forecasts that replace REMOVE
  points all come from the static model. Batches then depend only on the static model and the judge,
  not on how fast the CPU trains, so runs are reproducible. The in-stream hot swap is shown in
  Phase 3 (D-30). The hold-out score (D-10) uses the final model, trained on every batch in order.
- **Model files:** the worker keeps only each series' newest file (`--keep-files 1`); after a run
  every file but the final model is deleted, and a stopped run's files go when the loop restarts.
  Earlier versions can no longer be rescored (`final-auc --all-versions` needs their files); their
  training metrics stay in the worker's registry and in `final_models.json`.
- **A worker that dies is restarted** (twice at most per run) and retrains the interrupted batch
  once (D-30); the wait step notices at once instead of at its timeout. A run whose broker lost
  batches the worker had already trained is never counted complete (it once reported "0 of 0
  batches trained"). The judge report waits until the run has scored every point of the stream,
  not only until every flagged point so far has a verdict: at full speed the judge caught up
  between two Iceberg commits while long streams were still running, the model server was then
  stopped, and 11 long series kept only 24-84% of their stream. Those runs were set aside
  (`result.truncated.json`) and rerun; a result now counts only with the whole stream scored. A
  second cause of short streams was in the watermarks (D-31, 2026-12-06): three attempts stalled
  for good part-way through. A stream that stops short now fails its run as soon as the judge report
  sees it (exit code 8), before fine-tuning, and a changed Flink job is rebuilt even under
  `-SkipBuild`, so a fix reaches the next run of the loop. The page file is a fixed 16 GB on C: (it
  cannot go on E:, see CLAUDE.md) and Docker's Linux VM is capped, with its swap file on E:.
