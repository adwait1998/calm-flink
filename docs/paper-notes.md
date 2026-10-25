# Paper notes

Facts extracted from Devireddy & Huang, *CALM*, arXiv 2508.21273 (Sept 2025),
with section references. Numbers used in code live in
`bench/calm_bench/paper.py`.

## Pipeline (§3)
- §3.2 Ingestion and preprocessing: unordered univariate stream; per-key
  ordered buffer; a watermark-driven timer emits a window only once the
  watermark passes its end. Missing timestamps get placeholders, then linear
  interpolation or forward-fill.
- §3.3 Detection: TimesFM (`RunInference`), window split into context and
  horizon. Quantiles q20, q30, q70, q80 are used to compute the IQR; a point is
  anomalous if outside `[Q1 − 1.5·IQR, Q3 + 1.5·IQR]`.
- §3.3 Model swap: a side input carries the latest model path; a callback
  reloads weights in flight.
- §3.4 LLM judge: prompt = persona ("expert time-series analyst"), outlier
  details (timestamp, actual, predicted, bounds), surrounding points (example:
  25 before, 25 after), mean and std before and after. Output JSON:
  `reasoning_steps`, `decision` (KEEP or REMOVE), `confidence_score`.
  Delayed judgment: an anomaly without enough "after" points is held in state
  and judged by a timer once context arrives.
- §3.5 REMOVE: value replaced by the forecast. KEEP: forwarded to fine-tuning.
  Stateful batching emits a batch once a contiguous segment of predefined
  length N exists.
- §3.6 Fine-tuning: start from the latest fine-tuned model (else base);
  80/20 train/val split of the batch; "the TimesFM training routine"; saves
  `timesfm_finetuned_{timestamp}.pth`.

## Evaluation (§4)
- §4.1 Benchmark: "the TSB-UAD v2 release". Selection: (1) multiple labeled
  anomaly groups; (2) anomalous points in the final 20% of the series.
  33 datasets (text) vs. 45 (Fig. 5 caption): unreconciled.
- §4.2 First 80% = live stream for fine-tuning; final 20% = strict hold-out
  test set. Metric: ROC AUC.
- §4.3 Table 2: top and bottom 10 series by ΔAUC (see `paper.py`).
  Largest gain 9.374_col_3, 0.499 → 0.851. Largest drop WSD_79, 0.923 → 0.691.
- §4.4 Sensitivity on WSD_94: base 0.5436 → 0.5900 after epoch 1, marginal
  after that (overfitting suggested). Horizons 16/32/64/96/128; 32 best at
  0.6392. Other horizon values only in Fig. 6.

## Discussion and limits (§5)
- Gaussian noise augmentation, `σ_noise = σ_data × noise_level`,
  noise_level = 0.01, via `NoisyTimeSeriesDataset` (preliminary).
- Mentions quantiles [q0.1, q0.9], which conflicts with §3.3 (see D-13).
- Limitations: univariate only (inherited from TimesFM 1.0); LLM calls and
  periodic fine-tuning add monetary cost and latency.
- Future work: trigger fine-tuning on a high KEEP rate (drift signal);
  noise-level search; cheaper adaptation (e.g. LoRA).

## Not in the paper
- No code release. Context length, stride, N, optimizer, learning rate, batch
  size, and how ROC AUC scores were built are all unstated (see DEVIATIONS).
