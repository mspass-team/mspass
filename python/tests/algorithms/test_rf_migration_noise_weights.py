"""Tests for per-event migration reliability from signed probe images."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_array_weights import rf_migration_noise_weights


def _run(probes, density, support, width=2, floor=0.7):
    return rf_migration_noise_weights(
        probes, density, support, rms_floor=floor, half_width_samples=width
    )


@pytest.mark.parametrize("width", [0, 1, 3, 12, 10**20])
@pytest.mark.parametrize("n_probes", [1, 2, 3])
def test_masked_native_depth_brute_force(width, n_probes):
    rng = np.random.default_rng(2036)
    density = rng.uniform(0.1, 1.5, (2, 3, 13))
    support = rng.random(density.shape) > 0.45
    support[..., 0] = False
    probes = rng.normal(size=(n_probes, *density.shape))
    probes[:, 0, 0] = 0
    # Unsupported samples are outside both the neighborhood mean and event median.
    probes[:, ~support] = 300
    density[~support] = 35
    original = [x.copy() for x in (probes, density, support)]
    got = _run(probes, density, support, width)
    expected = {name: np.zeros_like(values) for name, values in got.items()}
    median = np.median(density[support])
    for x, y, depth in zip(*np.nonzero(support)):
        local = support[x, y] & (abs(np.arange(density.shape[-1]) - depth) <= width)
        count = local.sum()
        v = np.mean(probes[:, x, y, local] ** 2)
        p = 1 / (1 + v / 0.7**2) if v else 0.5
        q = np.sqrt(2 * density[x, y, depth] / (density[x, y, depth] + median))
        for name, value in zip(
            (
                "weights",
                "relative_precision",
                "illumination_factor",
                "zero_response",
                "depth_count",
            ),
            (q * p, p, q, not v, count),
        ):
            expected[name][x, y, depth] = value
    for name in expected:
        np.testing.assert_allclose(got[name], expected[name], rtol=2e-14, atol=0)
    for before, after in zip(original, (probes, density, support)):
        np.testing.assert_array_equal(before, after)


def test_ignores_other_columns_for_precision_and_probe_order():
    probes = np.arange(30.0).reshape(3, 2, 5)
    support = np.ones((2, 5), dtype=bool)
    density = np.arange(1.0, 11.0).reshape(2, 5)
    reference = _run(probes, density, support)
    changed = probes[::-1].copy()
    changed[:, 1] *= -1000
    actual = _run(changed, density, support)
    np.testing.assert_allclose(
        reference["relative_precision"][0], actual["relative_precision"][0]
    )
    np.testing.assert_array_equal(
        reference["illumination_factor"], actual["illumination_factor"]
    )
    assert np.all(actual["relative_precision"][1] < reference["relative_precision"][1])


@pytest.mark.parametrize("factor", (1e-280, 1e280))
def test_change_of_units(factor):
    probes = np.arange(30.0).reshape(2, 3, 5)
    density = np.arange(1.0, 16.0).reshape(3, 5)
    support = density > 3
    reference = _run(probes, density, support)
    actual = _run(probes * factor, density * factor, support, floor=0.7 * factor)
    for name in reference:
        np.testing.assert_allclose(actual[name], reference[name], rtol=2e-13, atol=0)


def test_dead_and_empty_support():
    probes = np.zeros((1, 5))
    density = np.array([2.0, 2.0, 0.0, 2.0, 2.0])
    support = density > 0
    dead = _run(probes, density, support)
    np.testing.assert_array_equal(dead["zero_response"], support)
    np.testing.assert_allclose(dead["weights"], support * 0.5)
    assert dead["depth_count"].dtype.kind == "i"
    empty = _run(probes, density, np.zeros_like(support))
    assert all(not np.any(values) for values in empty.values())


def test_extreme_positive_weights_and_orphan_quiet_window():
    density = np.array([np.nextafter(0.0, 1.0), 1e308, 1e308, 1e308, 1e308])
    support = np.ones_like(density, dtype=bool)
    probes = np.array([[0.0, 1e150, 0.0, 0.0, 1e-150]])
    got = _run(probes, density, support, width=0, floor=1.0)
    assert np.all(got["weights"] > 0)
    assert got["relative_precision"][-1] == 1
    assert got["relative_precision"][1] == pytest.approx(1e-300, rel=1e-12, abs=0)
    assert got["relative_precision"][0] == 0.5

    with pytest.raises(ValueError, match="positive floating point range"):
        _run(np.array([[1e200]]), np.ones(1), np.ones(1, dtype=bool), floor=1.0)


@pytest.mark.parametrize(
    ("key", "bad"),
    [
        ("noise_images", np.zeros((0, 3))),
        ("noise_images", np.zeros((3,))),
        ("noise_images", np.array([[1, np.nan, 2]])),
        ("noise_images", np.array([[1, np.inf, 2]])),
        ("noise_images", np.array([[1, 2, 3]], dtype=complex)),
        ("noise_images", np.array([[True, False, True]])),
        ("noise_images", np.ma.array([[1, 2, 3]], mask=False)),
        ("illumination", [1, 0, 1]),
        ("illumination", [1, -1, 1]),
        ("illumination", [1, 2, np.inf]),
        ("support", [1, 0, 1]),
        ("support", np.ma.array([True, True, False], mask=[1, 0, 0])),
        ("rms_floor", False),
        ("rms_floor", np.inf),
        ("rms_floor", 0),
        ("half_width_samples", -1),
        ("half_width_samples", 1.0),
        ("half_width_samples", True),
    ],
)
def test_invalid_input(key, bad):
    options = dict(
        noise_images=np.ones((1, 3)),
        illumination=np.ones(3),
        support=np.ones(3, dtype=bool),
        rms_floor=1.0,
        half_width_samples=2,
    )
    options[key] = bad
    with pytest.raises(ValueError):
        rf_migration_noise_weights(**options)
