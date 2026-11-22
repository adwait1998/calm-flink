import numpy as np
import pytest

from calm_finetune import samples


def test_split_keeps_targets_on_one_side_of_the_cut():
    sp = samples.split(1024, 512, 128, 0.8)
    assert sp.cut == 819
    assert (sp.train[0], sp.train[-1], len(sp.train)) == (512, 691, 180)
    assert (sp.val[0], sp.val[-1], len(sp.val)) == (819, 896, 78)
    assert (sp.train + 128 <= sp.cut).all() and (sp.val >= sp.cut).all()
    assert (sp.val + 128 <= 1024).all() and (sp.val - 512 >= 0).all()


def test_windows_are_context_then_targets():
    v = np.arange(1024, dtype=float)
    x, y = samples.windows(v, np.array([512, 896]), 512, 128)
    assert x.shape == (2, 512) and y.shape == (2, 128) and x.dtype == np.float32
    assert (x[0, 0], x[0, -1], y[0, 0], y[0, -1]) == (0, 511, 512, 639)
    assert (x[1, 0], x[1, -1], y[1, 0], y[1, -1]) == (384, 895, 896, 1023)


def test_smallest_batch_with_validation_windows():
    n = samples.min_batch_points(512, 128, 0.8)
    assert len(samples.split(n).val) >= 1 and len(samples.split(n).train) >= 1
    assert len(samples.split(n - 1).val) == 0 or len(samples.split(n - 1).train) == 0
    assert n == 800                       # 0.8 * 800 = 640 = context + horizon
    assert len(samples.split(512).train) == 0     # D-05's N = 512 gives no window at all


@pytest.mark.parametrize("n", [640, 700])
def test_too_small_batches_have_no_validation(n):
    sp = samples.split(n)
    assert len(sp.train) == 0 or len(sp.val) == 0
