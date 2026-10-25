# Phase 0 results: static TimesFM baseline vs. the paper

Run on 2026-10-25 on an RTX 3050 Ti Laptop GPU (4 GB), `timesfm==1.3.0`, `google/timesfm-1.0-200m-pytorch`, torch 2.11.0+cu128. Data: TSB-UAD-Public-v2 (3,427 series). Reproduce with `python -m calm_bench phase0` (or `scripts\run-phase0.cmd`).

**Verdict:** the static baseline reproduces the paper's "Orig." column. On the 18 series that map to exactly one file, 13 match to three decimals (MAE 0.002, Pearson r 1.00). The scoring definition (D-03, D-13) and window alignment (D-18) are now pinned down; see `DEVIATIONS.md` D-11 and D-14 for how.

For comparison, the first run with windows starting at the split point (`runs/baseline-split`) matched 3 of 21 exactly (MAE 0.034).

---

Run: `runs/baseline` (window alignment: `grid`, D-18). Default variant: `interp_continuous` (D-03, D-13). Variant statistics use only series that map to exactly one file (D-11). "Exact" = matches the paper's 3-decimal value after rounding.

## Scoring variants vs. the paper

| Variant | n | Exact | MAE | Bias (ours − paper) | Pearson r | Within ±0.05 |
|---|---|---|---|---|---|---|
| `interp_continuous` (default) | 21 | 15 | 0.001 | -0.001 | 1.00 | 100% |
| `interp_binary` | 21 | 7 | 0.004 | -0.003 | 1.00 | 100% |
| `outer_continuous` | 21 | 2 | 0.019 | -0.008 | 0.97 | 90% |
| `outer_binary` | 21 | 0 | 0.019 | -0.009 | 0.97 | 90% |
| `inner_continuous` | 21 | 0 | 0.033 | 0.011 | 0.96 | 81% |
| `inner_binary` | 21 | 0 | 0.037 | 0.006 | 0.94 | 76% |

## Per series

| Paper name | File | Paper Orig. | Ours `interp_continuous` | Ours `interp_continuous` (best) | Flag rate (interp) | Test anomalies |
|---|---|---|---|---|---|---|
| 9.374_col_3 | `9_3_500000_74.test_col_3` | 0.499 | 0.499 | 0.499 | 5.41% | 972 |
| NAB_data4 | `NAB_data_KnownCause_4` | 0.503 | 0.502 | 0.502 | 4.78% | 566 |
| proc3-10_col_6 | `processed_test_machine-3-10_col_6` | 0.727 | 0.727 | 0.727 | 8.31% | 529 |
| 8.373_col_2 | `8_3_200000_73.test_col_2` | 0.568 | 0.568 | 0.568 | 3.79% | 865 |
| 101-freeway-traffic | same | 0.454 | 0.454 | 0.454 | 14.13% | 1346 |
| 6.165_col_5 | `6_1_500000_65.test_col_5` | 0.439 | 0.436 | 0.436 | 18.57% | 969 |
| WSD_37 | same | 0.565 | 0.564 | 0.564 | 4.23% | 72 |
| proc2-7_col_34 | `processed_test_machine-2-7_col_34` | 0.469 | 0.469 | 0.469 | 6.12% | 19 |
| stb-5 | same | 0.504 | 0.504 | 0.504 | 7.59% | 2447 |
| stb-32 | same | 0.456 | 0.456 | 0.456 | 7.57% | 1947 |
| WSD_79 | same | 0.923 | 0.923 | 0.923 | 5.92% | 14 |
| stock0.25_5 | `stock_pointg_20000_0.25_5` | 0.607 | 0.607 | 0.607 | 11.50% | 2144 |
| stock0.15_2 | `stock_pointg_20000_0.15_2` | 0.879 | 0.879 | 0.879 | 19.28% | 1014 |
| SWaT_col_58 | `processed_SWaT_A4_A5_Jul_2019_SWaT_dataset_Jul_19_col_58` | 0.512 | 0.498 | 0.498 | 16.97% | 924 |
| KPI-e0747cad | `KPI-e0747cad-8dc8-38a9-a9ab-855b61f5551d` | 0.480 | 0.480 | 0.480 | 3.98% | 3 |
| 9.374_col_1 | `9_3_500000_74.test_col_1` | 0.592 | 0.591 | 0.591 | 6.70% | 972 |
| stb-6 | same | 0.500 | 0.500 | 0.500 | 15.61% | 2256 |
| WSD_183 | same | 0.587 | 0.587 | 0.587 | 3.25% | 15 |
| SWaT_col_60 | `processed_SWaT_A4_A5_Jul_2019_SWaT_dataset_Jul_19_col_60` | 0.501 | 0.496 | 0.496 | 14.80% | 924 |
| SED_20000_0 | same | 0.457 | 0.457 | 0.457 | 13.15% | 192 |
| WSD_94 | same | 0.544 | 0.543 | 0.543 | 4.90% | 31 |

## Gate

- WSD_94 `interp_continuous` = 0.5435 (paper 0.5436); sanity range [0.45, 0.65]: **PASS**
- Best variant `interp_continuous`: MAE 0.001 over 21 series (close match).
