from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest


def make_values(n: int = 2000, seed: int = 0) -> np.ndarray:
    rng = np.random.default_rng(seed)
    t = np.arange(n)
    return np.sin(2 * np.pi * t / 50) + 0.05 * rng.standard_normal(n)


def write_out(path: Path, values, labels, header: str | None = None, sep: str = ",") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [header] if header else []
    lines += [f"{v}{sep}{int(l)}" for v, l in zip(values, labels)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


@pytest.fixture
def data_env(tmp_path, monkeypatch):
    """Isolated data/ and runs/ dirs with a small fake TSB-UAD release."""
    data = tmp_path / "data"
    monkeypatch.setenv("CALM_DATA_DIR", str(data))
    monkeypatch.setenv("CALM_RUNS_DIR", str(tmp_path / "runs"))
    raw = data / "raw" / "TSB-UAD-Public-v2"
    n = 2000
    v = make_values(n)

    # passes: 2 anomaly groups, one in the final 20%
    lab = np.zeros(n, dtype=int); lab[300:305] = 1; lab[1700:1703] = 1
    va = v.copy(); va[300:305] += 4; va[1700:1703] += 4
    write_out(raw / "WSD" / "WSD_94.out", va, lab)

    # fails criterion 1: a single group
    lab1 = np.zeros(n, dtype=int); lab1[1800:1810] = 1
    write_out(raw / "WSD" / "WSD_37.out", v, lab1)

    # fails criterion 2: anomalies only in the first 80%
    lab2 = np.zeros(n, dtype=int); lab2[100:103] = 1; lab2[900:903] = 1
    write_out(raw / "Stock" / "stock_pointg_10000_0.25_5.csv", v, lab2)

    # header CSV + dotted name; passes
    lab3 = np.zeros(n, dtype=int); lab3[500:502] = 1; lab3[1900:1905] = 1
    write_out(raw / "Exathlon" / "9_3_500000_74.test_col_3.csv", v, lab3, header="Data,Label")

    # not a series
    (raw / "README.txt").write_text("TSB-UAD v2 release notes\n", encoding="utf-8")
    return data
