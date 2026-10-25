"""Every number quoted from the paper. Devireddy & Huang, CALM, arXiv 2508.21273 (Sept 2025)."""
from __future__ import annotations

PAPER_ID = "arXiv:2508.21273"

# Benchmark release (paper §4.1: "the TSB-UAD v2 release"); URL from the TSB-UAD README.
TSB_UAD_V2_URL = "https://www.thedatum.org/datasets/TSB-UAD-Public-v2.zip"

SPLIT_FRAC = 0.8                 # §4.2: first 80% live stream, last 20% hold-out
DATASETS_TEXT_COUNT = 33         # §4.1
DATASETS_FIG5_COUNT = 45         # Fig. 5 caption (inconsistent with the text)
DEFAULT_HORIZON = 128            # §4.4
HORIZONS = (16, 32, 64, 96, 128) # §4.4
IQR_K = 1.5                      # §3.3

# Table 2 (§4.3): ROC AUC, (Orig., Tuned). Top 10 and bottom 10 by improvement.
TABLE2: dict[str, tuple[float, float]] = {
    "9.374_col_3": (0.499, 0.851),
    "NAB_data4": (0.503, 0.748),
    "proc3-10_col_6": (0.727, 0.934),
    "8.373_col_2": (0.568, 0.774),
    "101-freeway-traffic": (0.454, 0.648),
    "6.165_col_5": (0.439, 0.600),
    "WSD_37": (0.565, 0.674),
    "proc2-7_col_34": (0.469, 0.557),
    "stb-5": (0.504, 0.583),
    "stb-32": (0.456, 0.527),
    "WSD_79": (0.923, 0.691),
    "stock0.25_5": (0.607, 0.500),
    "stock0.15_2": (0.879, 0.788),
    "SWaT_col_58": (0.512, 0.430),
    "KPI-e0747cad": (0.480, 0.423),
    "9.374_col_1": (0.592, 0.552),
    "stb-6": (0.500, 0.463),
    "WSD_183": (0.587, 0.558),
    "SWaT_col_60": (0.501, 0.480),
    "SED_20000_0": (0.457, 0.437),
}

# §4.4 sensitivity analysis.
SENSITIVITY_DATASET = "WSD_94"
SENSITIVITY_ORIG_AUC = 0.5436
SENSITIVITY_EPOCH1_AUC = 0.5900
SENSITIVITY_BEST_HORIZON = 32
SENSITIVITY_BEST_HORIZON_AUC = 0.6392

# Plan §4 task 0.7: investigate if the WSD_94 baseline lands outside this range.
WSD94_SANITY_RANGE = (0.45, 0.65)


def core_set() -> list[str]:
    """The 21 series the paper publishes an "Orig." AUC for."""
    return [*TABLE2, SENSITIVITY_DATASET]


def orig_auc(name: str) -> float | None:
    if name in TABLE2:
        return TABLE2[name][0]
    if name == SENSITIVITY_DATASET:
        return SENSITIVITY_ORIG_AUC
    return None


def tuned_auc(name: str) -> float | None:
    if name in TABLE2:
        return TABLE2[name][1]
    if name == SENSITIVITY_DATASET:
        return SENSITIVITY_EPOCH1_AUC
    return None
