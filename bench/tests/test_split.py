import numpy as np
import pytest

from calm_bench.series import Series
from calm_bench.split import split_index, temporal_split


def test_split_index_floor():
    assert split_index(10) == 8
    assert split_index(11) == 8
    assert split_index(0) == 0
    for bad in (0, 1, -0.1, 1.5):
        with pytest.raises(ValueError):
            split_index(10, bad)


def test_temporal_split_invariants():
    v = np.arange(100, dtype=float)
    lab = np.zeros(100, dtype=np.int8); lab[95] = 1
    train, test, k = temporal_split(Series("s", v, lab))
    assert k == 80 and len(train) == 80 and len(test) == 20
    np.testing.assert_array_equal(np.r_[train.values, test.values], v)
    assert train.values[-1] < test.values[0]          # strictly temporal


def test_temporal_split_requires_test_anomaly():
    v = np.arange(100, dtype=float)
    lab = np.zeros(100, dtype=np.int8); lab[10] = 1
    with pytest.raises(ValueError):
        temporal_split(Series("s", v, lab))
    _, test, _ = temporal_split(Series("s", v, lab), require_test_anomaly=False)
    assert test.labels.sum() == 0


def test_series_length_mismatch():
    with pytest.raises(ValueError):
        Series("s", np.zeros(3), np.zeros(4, dtype=np.int8))
