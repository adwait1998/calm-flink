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
- **Paper:** Gemini 1.5 Flash.
- **Chosen:** Claude Haiku (current Haiku model at run time; exact model id
  recorded in every run manifest), temperature 0, max_tokens 400, JSON output
  with a strict parser.
- **Effect:** Different judge, different KEEP/REMOVE mix. Reported, not hidden.

## D-08 — Out-of-order simulation (Phase 1)
- **Paper:** Designed for unordered streams; TSB-UAD files are ordered.
- **Chosen:** Replay shuffles within a bounded delay of 10 × interval; 1% of
  points arrive later than allowed lateness (5 × interval) to exercise
  late-data handling. Watermark: bounded out-of-orderness of 10 × interval.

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
- **Status:** Open until `calm_bench check-paper` runs on the real files. If
  the paper's names don't match file stems, record the mapping here.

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
- **Status:** Open until the Phase 0 run.

## D-15 — Narrowing to 33 datasets
- **Paper:** Two criteria: multiple labeled anomaly groups, and anomalies in
  the final 20% (§4.1). 33 datasets (text) or 45 (Fig. 5 caption).
- **Chosen:** Apply both criteria (`min_groups = 2`, ≥ 1 anomaly point in the
  last 20%). If far more than 33 series pass, as seems likely in a 3,427-series
  release, the paper's extra filter is unknown. Benchmark sets:
  `core` = the 20 Table 2 series + WSD_94; `extended` = core plus a seeded
  random sample (seed 42) of passing series up to 33 in total.
- **Status:** Open until `calm_bench select` reports the passing count.

## D-16 — TimesFM call settings
- **Paper:** Not stated.
- **Chosen:** `freq = 0` (high frequency) for every series, no extra input
  normalization (`normalize=False`; TimesFM normalizes per patch internally),
  median as the point forecast. Quantile crossings in TimesFM's experimental
  quantile head are repaired by sorting across quantiles; the count is
  recorded in each run manifest.

## D-17 — Timestamps
- **Paper:** Event-time streaming over timestamped points.
- **Chosen:** TSB-UAD files carry no timestamps; `ts = index`, `interval = 1`.
