# Phase 1 results: the streaming pipeline vs. Phase 0

Run on 2026-11-19 on the development laptop: Flink 1.20.5 (1 JobManager, 1 TaskManager, parallelism 1),
Redpanda v26.2.6, TimesFM 1.0-200m served natively on the RTX 3050 Ti (micro-batches of up to 16 windows).
Series: WSD_94, 101-freeway-traffic, 9.374_col_3 (`9_3_500000_74.test_col_3`); 115,300 points replayed
out of order (delay U{0..10} intervals), 114,916 scored. Reproduce with `scripts\phase1.cmd`.

## 1. Main acceptance: the pipeline reproduces Phase 0 exactly

With the model fixed, the pipeline's ROC AUC on each 20% hold-out equals the static baseline's (`runs/baseline`)
with Δ = 0, the `actual` values Flink emits equal the dataset bit for bit, and the Java scorer agrees with the
Python one to the last bit. End to end (replay start to all scores back) took about 30 s.

| Series | Pipeline AUC | Phase 0 AUC | Δ | Verdict | Missing | max|actual − data| | max|Java − Python score| |
|---|---|---|---|---|---|---|---|
| WSD_94 | 0.543458 | 0.543458 | +0.00e+00 | exact | 0 | 0.00e+00 | 0.00e+00 |
| 101-freeway-traffic | 0.454423 | 0.454423 | +0.00e+00 | exact | 0 | 0.00e+00 | 0.00e+00 |
| 9_3_500000_74.test_col_3 | 0.499285 | 0.499285 | +0.00e+00 | exact | 0 | 0.00e+00 | 0.00e+00 |

Worst |Δ| over 3 series: 0.00e+00. 3 exact, 0 near, 0 mismatched.

## 2. Late data (1% of points)

1,152 points (1%) were held back and replayed after the on-time stream and a 3 s pause (D-08). 1,102 of them were
genuinely late, i.e. the window that scores them had already fired; the other 50 fall in each series' final window,
which only fires at end of stream. Every late point was routed to `ts.late`, gap-filled in its window, and the job
kept running. AUC moved by at most 7×10⁻⁴. The on-time Δ is of the same size because gap-filled values also sit in the
*context* of later windows and shift those forecasts slightly; that is the expected effect, now measured.

A first attempt delayed late points in-stream by ~140–200 intervals and produced only 1 late point: Flink emits
watermarks every 200 ms, and at full replay speed the stream moves ~900 intervals per series in that time.

| Series | Pipeline AUC | Phase 0 AUC | Δ | Verdict | Missing | max|actual − data| | max|Java − Python score| |
|---|---|---|---|---|---|---|---|
| WSD_94 | 0.544180 | 0.543458 | +7.22e-04 | near | 0 | 3.13e+02 | 0.00e+00 |
| 101-freeway-traffic | 0.453814 | 0.454423 | -6.09e-04 | near | 0 | 1.30e+01 | 0.00e+00 |
| 9_3_500000_74.test_col_3 | 0.499471 | 0.499285 | +1.86e-04 | near | 0 | 1.27e-01 | 0.00e+00 |



| Series | Late (all) | Late (hold-out) | On-time AUC | Phase 0 (same points) | Δ on-time |
|---|---|---|---|---|---|
| WSD_94 | 181 | 23 | 0.544292 | 0.543565 | +7.27e-04 |
| 101-freeway-traffic | 475 | 70 | 0.454411 | 0.455024 | -6.13e-04 |
| 9_3_500000_74.test_col_3 | 446 | 76 | 0.499507 | 0.499846 | -3.39e-04 |

Worst |Δ| over 3 series: 7.22e-04. 0 exact, 3 near, 0 mismatched.

## 3. TaskManager killed mid-run (run `p1-20261120-101718`, 2026-11-20)

`scripts\phase1-tmkill.cmd` replays the same 115,300 points paced at 4,000 points/s (about 29 s), kills the
TaskManager container 12 s in (`docker compose kill`: no graceful shutdown), starts it again 5 s later, and waits
until Flink reports `numRestarts ≥ 1` and the job is RUNNING again.

- 2 checkpoints had completed at the kill; the job restored from `chk-2` and finished the stream.
- The result is identical to the undisturbed run: Δ = 0 on all three series, no missing points,
  `actual` and Java/Python scores bit-identical.
- The Kafka sink is at-least-once, so everything emitted between `chk-2` and the kill was emitted again:
  **6,912 duplicate scores** (54 windows of 128). Every duplicate equals the first copy to the last bit, so the
  restored job recomputes exactly the same forecasts and scores; the scorer collapses them on (series, ts).
  The Iceberg sink below is what removes duplicates at the source.

| Series | Pipeline AUC | Phase 0 AUC | Δ | Verdict | Missing | max|actual − data| | max|Java − Python score| |
|---|---|---|---|---|---|---|---|
| WSD_94 | 0.543458 | 0.543458 | +0.00e+00 | exact | 0 | 0.00e+00 | 0.00e+00 |
| 101-freeway-traffic | 0.454423 | 0.454423 | +0.00e+00 | exact | 0 | 0.00e+00 | 0.00e+00 |
| 9_3_500000_74.test_col_3 | 0.499285 | 0.499285 | +0.00e+00 | exact | 0 | 0.00e+00 | 0.00e+00 |

| Series | Records read | Duplicates | max|duplicate − first| |
|---|---|---|---|
| WSD_94 | 20,426 | 2,304 | 0.00e+00 |
| 101-freeway-traffic | 52,832 | 2,560 | 0.00e+00 |
| 9_3_500000_74.test_col_3 | 48,570 | 2,048 | 0.00e+00 |

The first attempt (2026-11-19) restarted correctly too, but the launcher lost the replay's exit code (a Windows
PowerShell quirk with `Start-Process -PassThru`), and the re-run was cut short when Docker Desktop stopped because
drive C: was full. Docker's disk image now lives on E: (`E:\DockerDesktopWSL`, setting `CustomWslDistroDir`).

## 4. Grafana dashboard

`infra/grafana/dashboards/calm-pipeline.json` (folder CALM, uid `calm-pipeline`, provisioned at startup) shows input
rate, windows emitted, points scored, forecast latency p50/p99 and GPU time, batch size, forecast calls / retries /
failures, late points, gap-fills and duplicates, anomalies, Kafka source lag (`pendingRecords`), checkpoint
duration, and busy / back-pressure time, with a job picker (`job_name` = `calm_phase1_<run id>`).
`scripts\check-dashboard.cmd` restarts Grafana so it re-reads provisioning, runs every panel query against
Prometheus over the last run (`python -m calm_bench check-dashboard`: all 26 return data), and saves a headless-Edge
screenshot. `bench/tests/test_dashboard.py` checks the JSON offline (ids, grid, datasource, required panels).

The TaskManager-kill run above, as the dashboard shows it:

![Grafana dashboard during the TaskManager-kill run](img/phase1-dashboard-tmkill.png)

- **Before the kill** the job runs slowly, about 1,300 records/s, while the model server warms up (request p99 ≈ 5 s
  for the first CUDA calls).
- **After the restore** the source finds about 70,000 records waiting in `ts.raw` and drains them in about 25 s at up
  to 4,500 records/s, with the source 100% back-pressured and checkpoints stretching to about 3.7 s. This is the
  pipeline's throughput ceiling on this laptop: about 4,500 points/s, or 35–40 windows/s.
- **What limits it is the model server, not the GPU.** Mean batch is about 9 windows, GPU forward p50 is about 0.07 s,
  but request p50 is about 0.7 s. With 32 forecasts in flight (the async capacity) and 0.7 s each, Little's law gives
  about 45 windows/s, close to the 35–40 observed. So requests spend most of their time queued in the server, and each batch cycle
  costs roughly three times its forward pass. Likely causes are JSON handling and CPU-side pre/post-processing; not
  measured yet. It is fast enough for Phase 1. Revisit before the Phase 4 full benchmark.
- The top-row totals come from 5 s scrapes, so after a kill they are approximate (822 windows emitted against roughly
  950 actually emitted: whatever the dead TaskManager did after its last scrape is lost). The scorer's counts in
  section 3 are exact.

## 5. Exactly-once Iceberg sink (run `p1-20261120-110050`, TaskManager killed)

Scores also go to `calm.scores`, an Iceberg table partitioned by `run_id` (D-22), through Iceberg's Flink sink:
data files are closed at each checkpoint and committed only when the checkpoint completes, with the checkpoint id
recorded in the snapshot. The TaskManager-kill run repeated with the sink on (restored from `chk-1`), then scored
twice: once from Kafka, once from the table, read through its metadata by `pyiceberg` in the scorer container.

| Series | Kafka rows read | Kafka duplicates | Iceberg rows | Iceberg duplicates | AUC Δ vs. Phase 0 (both) |
|---|---|---|---|---|---|
| WSD_94 | 25,930 | 7,808 | 18,122 | **0** | 0 |
| 101-freeway-traffic | 58,080 | 7,808 | 50,272 | **0** | 0 |
| 9_3_500000_74.test_col_3 | 54,202 | 7,680 | 46,522 | **0** | 0 |

- The kill landed early (one checkpoint done), so the restored job re-emitted 23,296 scores to Kafka; all equal the
  first copies bit for bit.
- The table holds exactly the 114,916 expected rows, one per (series, ts). The rows the killed TaskManager had
  written after `chk-1` sat in data files no snapshot references, so they are invisible.
- Final table state: 3 snapshots, `flink.max-committed-checkpoint-id` = 6, `flink.job-id` = the job's id. A
  restore checks this before re-committing, so a checkpoint is never committed twice.
- The first attempt failed: the warehouse was a Windows bind mount, the `flink run` client (root under `docker exec`)
  created the table directories, and the TaskManager (user `flink`) could not write into them ("Mkdirs failed").
  Now the warehouse is a Docker volume and the job is submitted as `flink`.

## 6. Phase 1 acceptance

| Criterion (docs/IMPLEMENTATION_PLAN.md §5) | Result |
|---|---|
| Full series replayed with the static model, AUC equals Phase 0 within 1e-6, 3 datasets | Δ = 0 on all three (§1), and again from Iceberg (§5) |
| `--late-fraction 0.01`: late points in the side output, AUC on non-late points as expected | 1,102 late points routed; AUC within 7×10⁻⁴ (§2) |
| Operator harness tests and `mvn verify` green | 20 Java tests, 51 Python tests |
| Grafana: input rate, window emit rate, forecast latency p50/p99, late points, Kafka lag, checkpoint duration | all present and checked against Prometheus (§4) |
| Kill the TaskManager mid-run: job restarts from checkpoint, no duplicate rows in `calm.scores` | restored from checkpoint, 0 duplicates (§3, §5) |

Two plan items changed: AUC is computed from both Kafka and Iceberg rather than Iceberg only, and the table lives in
a local Hadoop-style warehouse instead of MinIO behind a REST catalog (D-22).
