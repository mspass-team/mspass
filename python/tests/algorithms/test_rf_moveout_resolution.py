"""Tests for the aperiodic, array-weighted pulse resolution."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_array_weights import rf_moveout_resolution


def test_two_impulses_fractional_lags_and_zero_padding():
    delays = [[0, 0, 0, 0, 0], [0, 0.125, 0.25, 0.75, 2]]
    result = rf_moveout_resolution(delays, [1, 0, 0], 0.25, [[1, 1], [1, 3]])
    np.testing.assert_allclose(result[0], [0, 0.25, 0.5, 0.5, 0.5])
    np.testing.assert_allclose(result[1], [0, 0.1875, 0.375, 0.375, 0.375])
    # A lag of one sample overlaps one positive and one negative sample.
    signed = rf_moveout_resolution([[0, 0, 0], [1, 1.5, 2]], [1, -1], 1, [[1, 1]])
    np.testing.assert_allclose(signed, [[0.75, 0.625, 0.5]])


def test_exact_direct_residual_with_integer_shifts():
    wavelet = np.array([-0.7, -1.3, 0.2, 2.4, 0.19])
    delays = np.array([[0, 0, 2], [1, 5, 0], [5, 5, 3], [7, 4, 1]])
    weights = np.array([[1, 2, 3, 4], [8, 0, 3, 1]], dtype=float)
    shares = weights / weights.sum(axis=1, keepdims=True)
    expected = []
    for shifts in delays.T:
        pulses = np.zeros((len(shifts), shifts.max() + len(wavelet)))
        for i, shift in enumerate(shifts):
            pulses[i, shift : shift + len(wavelet)] = wavelet
        mean = shares @ pulses
        squared = np.sum((pulses[None] - mean[:, None]) ** 2, axis=2)
        expected.append(np.sum(shares * squared, axis=1) / np.sum(wavelet**2))
    result = rf_moveout_resolution(delays, wavelet, 1, weights)
    np.testing.assert_allclose(result, np.array(expected).T, atol=2e-15)
    order = [3, 0, 2, 1]
    actual = rf_moveout_resolution(
        delays[order],
        -wavelet * 1e300,
        1,
        weights[:, order] * np.array([[1e307], [1e-300]]),
    )
    np.testing.assert_allclose(actual, result, atol=2e-15)


def test_common_delays_single_station_and_small_resolution():
    np.testing.assert_array_equal(
        rf_moveout_resolution([[1, 2], [1, 2]], [1, 2], 0.5, [[1, 1]]), [[0, 0]]
    )
    np.testing.assert_array_equal(
        rf_moveout_resolution([[1, 2]], [1, 2], 0.5, [[1], [2]]), np.zeros((2, 2))
    )
    wavelet = np.sin(np.linspace(0, np.pi, 1001))
    w = np.array([[1, 1]])
    expected = 0.25e-12 * np.sum(np.diff(wavelet) ** 2) / np.sum(wavelet**2)
    got = rf_moveout_resolution([[0], [1e-12]], wavelet, 1, w)[0, 0]
    assert got > 0
    assert got == pytest.approx(expected, rel=1e-12, abs=0)


def test_gaussian_aperture_ricker_matches_analytic_direction_response():
    # The finite aperture is sampled every 5 km. This makes du*x/dt an
    # integer for every station, so the implementation's fractional-lag
    # interpolation does not enter the comparison.
    sigma_km = 105.0
    f0 = 0.125
    dt = 0.01
    positions_km = np.arange(-750.0, 750.0 + 5.0, 5.0)
    weights = np.exp(-0.5 * (positions_km / sigma_km) ** 2)[None, :]
    du = 0.014
    offsets = np.array([-du, 0.0, du])
    delays = positions_km[:, None] * offsets[None, :]
    assert np.allclose(delays / dt, np.rint(delays / dt))

    time = np.arange(-2000, 2001) * dt
    x = np.pi * f0 * time
    ricker = (1.0 - 2.0 * x**2) * np.exp(-(x**2))
    result = rf_moveout_resolution(delays, ricker, dt, weights)

    expected_coherence = (1.0 + 2.0 * (np.pi * f0 * sigma_km * du) ** 2) ** (-2.5)
    expected_resolution = 1.0 - expected_coherence
    np.testing.assert_allclose(result[0, 1], 0.0, atol=2e-14, rtol=0)
    np.testing.assert_allclose(
        result[0, [0, 2]], expected_resolution, atol=2e-6, rtol=0
    )
    np.testing.assert_allclose(result[0, 0], result[0, 2], atol=2e-14, rtol=0)


def test_extreme_finite_lags_and_dynamic_range():
    largest = np.finfo(float).max
    with np.errstate(over="raise", divide="raise", invalid="raise"):
        result = rf_moveout_resolution(
            [[-largest], [largest]], [largest, largest], 1, [[largest, largest]]
        )
        np.testing.assert_array_equal(result, [[0.5]])
        result = rf_moveout_resolution(
            [[-largest / 2], [largest]], [1, 1], largest, [[largest, largest]]
        )
        np.testing.assert_array_equal(result, [[0.375]])
        result = rf_moveout_resolution(
            [[0], [1]], [1], np.nextafter(0.0, 1.0), [[1, 1]]
        )
        np.testing.assert_array_equal(result, [[0.5]])


@pytest.mark.parametrize(
    "delays,pulse,dt,weights",
    [
        ([], [1], 1, [[1]]),
        ([[np.nan]], [1], 1, [[1]]),
        ([[1]], [0], 1, [[1]]),
        ([[1]], [[1]], 1, [[1]]),
        ([[1]], [np.inf], 1, [[1]]),
        ([[1]], [1], True, [[1]]),
        ([[1]], [1], 0, [[1]]),
        ([[1]], [1], np.inf, [[1]]),
        ([[1]], [1], 1, [1]),
        ([[1]], [1], 1, [[1, 2]]),
        ([[1]], [1], 1, [[1], [0]]),
        ([[1]], [1], 1, [[-1]]),
        ([[1]], [1], 1, [[np.nan]]),
        ([[1 + 2j]], [1], 1, [[1]]),
    ],
)
def test_invalid_parameters(delays, pulse, dt, weights):
    with pytest.raises(ValueError):
        rf_moveout_resolution(delays, pulse, dt, weights)


def test_pair_and_position_blocks_against_direct_residual():
    rng = np.random.default_rng(210)
    # 10,440 station pairs and 39 positions exceed both workspace blocks.
    delays = rng.integers(0, 8, size=(145, 39))
    pulse = np.array([1.0, -0.4, -0.2, 0.6, 0.2])
    weights = rng.uniform(size=(3, 145))
    normalized = weights / weights.sum(axis=1, keepdims=True)
    expected = np.empty((len(weights), delays.shape[1]))
    for p, shift in enumerate(delays.T):
        shifted = np.zeros((len(shift), 7 + len(pulse)))
        shifted[
            np.arange(len(shift))[:, None], shift[:, None] + np.arange(len(pulse))
        ] = pulse
        common = normalized @ shifted
        expected[:, p] = np.einsum(
            "as,ast->a", normalized, (shifted[None] - common[:, None]) ** 2
        ) / np.dot(pulse, pulse)
    np.testing.assert_allclose(
        rf_moveout_resolution(delays, pulse, 1, weights), expected, atol=5e-15, rtol=0
    )
