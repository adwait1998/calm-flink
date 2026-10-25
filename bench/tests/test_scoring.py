import math

import numpy as np
import pytest

from calm_bench import scoring as S


def test_quartiles_modes():
    assert tuple(map(float, S.quartiles(1, 3, 7, 9, "interp"))) == (2.0, 8.0)
    assert tuple(map(float, S.quartiles(1, 3, 7, 9, "outer"))) == (1.0, 9.0)
    assert tuple(map(float, S.quartiles(1, 3, 7, 9, "inner"))) == (3.0, 7.0)
    with pytest.raises(ValueError):
        S.quartiles(1, 3, 7, 9, "nope")


def test_iqr_band_hand_computed():
    lo, hi, iqr = S.iqr_band(1, 3, 7, 9)          # Q1=2, Q3=8, IQR=6
    assert (float(lo), float(hi), float(iqr)) == (-7.0, 17.0, 6.0)


def test_anomaly_score_inside_and_outside():
    lo, hi, iqr = -7.0, 17.0, 6.0
    np.testing.assert_allclose(S.anomaly_score([5, 17, 20, -10], lo, hi, iqr), [0, 0, 0.5, 0.5])


def test_band_edge_is_not_anomalous():
    assert not S.is_anomaly(17.0, -7.0, 17.0)
    assert S.is_anomaly(17.0001, -7.0, 17.0)


def test_zero_iqr_uses_floor():
    lo, hi, iqr = S.iqr_band(5, 5, 5, 5)
    assert S.anomaly_score(5.0, lo, hi, iqr) == 0
    assert S.anomaly_score(6.0, lo, hi, iqr) == pytest.approx(1 / S.IQR_FLOOR)


def test_roc_auc_cases():
    y = [0, 0, 1, 1]
    assert S.roc_auc([0.1, 0.2, 0.8, 0.9], y) == 1.0
    assert S.roc_auc([0.9, 0.8, 0.2, 0.1], y) == 0.0
    assert S.roc_auc([0, 0, 0, 0], y) == 0.5            # nothing flagged -> 0.5
    assert math.isnan(S.roc_auc([0.1, 0.2], [0, 0]))
    with pytest.raises(ValueError):
        S.roc_auc([0.1, np.nan], [0, 1])


def test_score_variants_keys_and_values():
    actual = np.array([0.0, 0.0, 10.0, 0.0])
    q = {k: np.zeros(4) for k in ("q20", "q30", "q70", "q80")}
    q["q20"][:] = -1; q["q30"][:] = -0.5; q["q70"][:] = 0.5; q["q80"][:] = 1
    out = S.score_variants(actual, q, [0, 0, 1, 0])
    for v in S.VARIANTS:
        assert out[v] == 1.0
    assert out["interp_flag_rate"] == 0.25
    assert S.DEFAULT_VARIANT in S.VARIANTS
