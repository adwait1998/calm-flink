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


# Table 2 names are shortened forms of TSB-UAD v2 file names (D-11). Resolved 2026-10-25
# against the release's index. Names not listed here match a file name exactly.
ALIASES: dict[str, str] = {
    "9.374_col_3": "9_3_500000_74.test_col_3",          # Exathlon app 9, trace 3, id 74
    "9.374_col_1": "9_3_500000_74.test_col_1",
    "8.373_col_2": "8_3_200000_73.test_col_2",
    "6.165_col_5": "6_1_500000_65.test_col_5",
    "proc3-10_col_6": "processed_test_machine-3-10_col_6",   # SMD
    "proc2-7_col_34": "processed_test_machine-2-7_col_34",
    "KPI-e0747cad": "KPI-e0747cad-8dc8-38a9-a9ab-855b61f5551d",   # IOPS
    "SWaT_col_58": "processed_SWaT_A4_A5_Jul_2019_SWaT_dataset_Jul_19_col_58",
    "SWaT_col_60": "processed_SWaT_A4_A5_Jul_2019_SWaT_dataset_Jul_19_col_60",
    # These three fit several files. Resolved after the scoring was fixed on the 18
    # unambiguous series: the chosen file reproduces the paper's "Orig." AUC, the others don't
    # (D-11). Rejected candidates are listed in REJECTED_CANDIDATES.
    "stock0.25_5": "stock_pointg_20000_0.25_5",       # 0.607 = paper; 10000 variant 0.500
    "stock0.15_2": "stock_pointg_20000_0.15_2",       # 0.879 = paper; 10000 variant 0.632
    "NAB_data4": "NAB_data_KnownCause_4",             # 0.502 vs 0.503; Traffic 0.581, tweets 0.478
}
REJECTED_CANDIDATES: dict[str, list[str]] = {
    "stock0.25_5": ["stock_pointg_10000_0.25_5"],
    "stock0.15_2": ["stock_pointg_10000_0.15_2"],
    "NAB_data4": ["NAB_data_Traffic_4", "NAB_data_tweets_4",
                  # these four fail the paper's selection criteria (no test anomalies)
                  "NAB_data_CloudWatch_4", "NAB_data_Exchange_4", "NAB_data_art0_4",
                  "NAB_data_art1_4"],
}
# Paper names that still fit several files (none since 2026-10-25). Every candidate is run and
# none is used to choose the scoring variant.
AMBIGUOUS: dict[str, list[str]] = {}
_REVERSE = {f: p for p, f in ALIASES.items()}
_REVERSE.update({f: p for p, fs in AMBIGUOUS.items() for f in fs})


def paper_names() -> list[str]:
    """The 21 series the paper publishes an "Orig." AUC for, as the paper names them."""
    return [*TABLE2, SENSITIVITY_DATASET]


def core_set() -> list[str]:
    """File names to run for the paper's 21 series; ambiguous names expand to all candidates."""
    out: list[str] = []
    for n in paper_names():
        out += AMBIGUOUS.get(n, [ALIASES.get(n, n)])
    return out


def paper_name(name: str) -> str | None:
    """Paper name for a file name (or a paper name passed through); None if not in the paper."""
    if name in TABLE2 or name == SENSITIVITY_DATASET:
        return name
    return _REVERSE.get(name)


def is_ambiguous(name: str) -> bool:
    return name in AMBIGUOUS or any(name in fs for fs in AMBIGUOUS.values())


def orig_auc(name: str) -> float | None:
    n = paper_name(name)
    if n in TABLE2:
        return TABLE2[n][0]
    if n == SENSITIVITY_DATASET:
        return SENSITIVITY_ORIG_AUC
    return None


def tuned_auc(name: str) -> float | None:
    n = paper_name(name)
    if n in TABLE2:
        return TABLE2[n][1]
    if n == SENSITIVITY_DATASET:
        return SENSITIVITY_EPOCH1_AUC
    return None
