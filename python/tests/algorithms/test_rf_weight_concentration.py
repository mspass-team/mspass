import numpy as np
import pytest
from numpy.testing import assert_allclose, assert_array_equal

from mspasspy.algorithms.rf_array_weights import limit_weight_concentration


def test_analytic_limit():
    result = limit_weight_concentration([1, 1], [7, 1], min_effective_fraction=0.8)
    assert_allclose(result["mixing_fraction"], 2 / 3)
    assert_allclose(result["shares"], [0.75, 0.25])
    assert_allclose(result["effective_fold"], 1.6)
    assert_allclose(result["reference_effective_fold"], 2)
    assert_allclose(result["proposed_effective_fold"], 1.28)


def test_unit_floor_can_accept_improving_weights():
    reference = [2, 1]
    result = limit_weight_concentration(reference, [1, 2], min_effective_fraction=1)
    assert result["mixing_fraction"] == 1
    assert_allclose(result["shares"], [1 / 3, 2 / 3])
    blocked = limit_weight_concentration([1, 1], [4, 1], min_effective_fraction=1)
    assert blocked["mixing_fraction"] == 0
    assert_array_equal(blocked["shares"], [0.5, 0.5])


def test_bins_axes_and_identical_support():
    reference = np.array([[1, 1, 0], [0, 0, 0], [1, 2, 3]], dtype=float)
    proposed = np.array([[7, 1, 0], [0, 0, 0], [2, 1, 3]], dtype=float)
    result = limit_weight_concentration(
        reference, proposed, min_effective_fraction=0.8, axis=-1
    )
    swapped = limit_weight_concentration(
        reference.T, proposed.T, min_effective_fraction=0.8, axis=0
    )
    assert_array_equal(result["shares"], swapped["shares"].T)
    assert_array_equal(result["shares"].sum(axis=1), [1, 0, 1])
    assert result["mixing_fraction"][1] == 1
    for key in (
        "effective_fold",
        "reference_effective_fold",
        "proposed_effective_fold",
    ):
        assert result[key][1] == 0
    assert_array_equal(result["shares"] > 0, reference > 0)


def test_randomized_constraints_with_independent_scales():
    rng = np.random.default_rng(28)
    reference = rng.lognormal(size=(18, 21, 15))
    proposed = rng.lognormal(sigma=3, size=reference.shape)
    lower = limit_weight_concentration(reference, proposed, min_effective_fraction=0.7)
    higher = limit_weight_concentration(reference, proposed, min_effective_fraction=0.9)
    scaled = limit_weight_concentration(
        reference * 1e-311, proposed * 1e300, min_effective_fraction=0.9
    )
    assert_allclose(higher["shares"], scaled["shares"], atol=1e-11)
    assert_allclose(higher["shares"].sum(axis=0), 1)
    assert np.all(lower["mixing_fraction"] >= higher["mixing_fraction"])
    fold_ratio = higher["effective_fold"] / higher["reference_effective_fold"]
    assert np.any(higher["mixing_fraction"] == 1)
    active = higher["mixing_fraction"] < 1
    assert np.any(active)
    assert_allclose(fold_ratio[active], 0.9)
    assert np.all(fold_ratio >= 0.9 - 1e-14)


def test_finite_input_with_raw_sum_overflow_and_tiny_fold_fraction():
    result = limit_weight_concentration(
        [1.3e308, 1.3e308], [1e308, 1e307], min_effective_fraction=5e-324
    )
    assert_allclose(result["shares"], np.array([10, 1]) / 11)
    assert result["mixing_fraction"] == 1


@pytest.mark.parametrize(
    ("reference", "proposed"),
    [
        ([0.0, 1.0], [1.0, 1.0]),
        ([1.0], [1.0, 1.0]),
        ([], []),
        ([np.nan], [1.0]),
        ([1.0], [np.inf]),
        ([-1.0], [1.0]),
        (np.ma.array([1.0], mask=False), [1.0]),
        ([False], [1.0]),
        ([1j], [1.0]),
        ([np.nextafter(0.0, 1.0), 2.0], [1.0, 1.0]),
    ],
)
def test_invalid_weights(reference, proposed):
    with pytest.raises(ValueError):
        limit_weight_concentration(reference, proposed, min_effective_fraction=0.8)


@pytest.mark.parametrize("fraction", [0, -1, 1.1, np.nan, np.inf, True])
def test_invalid_fraction(fraction):
    with pytest.raises(ValueError, match="min_effective_fraction"):
        limit_weight_concentration([1.0], [1.0], min_effective_fraction=fraction)


@pytest.mark.parametrize("axis", [True, 1.0, 1, -2])
def test_invalid_axis(axis):
    with pytest.raises(ValueError, match="axis"):
        limit_weight_concentration([1.0], [1.0], min_effective_fraction=0.8, axis=axis)
