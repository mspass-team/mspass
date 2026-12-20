"""Synthetic tests for robust array source estimation without field data."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_array_wavelet import estimate_array_wavelets


DT = 0.05
SAMPLES = 501


def _pulse(time):
    return np.exp(-0.5 * (time / 0.38) ** 2) * (
        np.cos(2 * np.pi * 0.49 * time) + 0.23 * np.sin(2 * np.pi * 0.82 * time)
    )


def _event():
    shifts = np.array([0, 0, 0, 0, 0.131, -0.216, 0.07, -0.04])
    amps = np.array([0.8, 1.4, 1.1, 0.9, -1.5, 0.8, 1.8, -0.4])
    starts = -5 + np.array([0.012, -0.021, 0.002, 0.023, -0.006, 0.004, 0.019, -0.016])
    t = starts[:, None] + DT * np.arange(SAMPLES)
    wavelets = amps[:, None] * _pulse(t - shifts[:, None])
    folds = np.array([0, 0, 0, 0, 1, 1, 1, 1])
    noise = np.random.default_rng(7).normal(size=(len(folds), 2601)) * 0.02
    return wavelets, noise, starts, folds, shifts


def test_fractional_shift_polarity_native_grid_and_fraction():
    wavelets, noise, t0, folds, shifts = _event()
    result = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    np.testing.assert_allclose(result["lag"][4:], shifts[4:], atol=0.012)
    assert result["correlation"][4] < -0.99
    assert result["gain"][4] < 0
    assert result["gain"][5] > 0
    for key in ("robust", "shared", "mean", "local"):
        assert result[key].shape == wavelets.shape
        assert np.isfinite(result[key]).all()
    range_ = (t0[4] + DT * np.arange(SAMPLES) < 2) & (
        t0[4] + DT * np.arange(SAMPLES) > -1
    )
    assert np.dot(result["mean"][4, range_], wavelets[4, range_]) < 0
    assert np.dot(result["shared"][4, range_], wavelets[4, range_]) > 0
    np.testing.assert_allclose(
        result["shared"][4:, 78:220], result["local"][4:, 78:220], atol=0.03
    )
    assert np.all((result["shared_fraction"] >= 0) & (result["shared_fraction"] <= 1))
    assert np.any(result["shared_fraction"] > 0.2)


def test_held_fold_independence():
    wavelets, noise, t0, folds, _ = _event()
    expected = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    wavelets[4] += 4 * np.roll(wavelets[4], 18)
    noise[4] *= 30
    t0[4] += 0.021
    actual = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    for key in actual:
        np.testing.assert_array_equal(actual[key][5:], expected[key][5:])


def test_zero_noise_prefers_own_source_and_large_scales_preserve_waveforms():
    wavelets, noise, t0, folds, _ = _event()
    quiet = estimate_array_wavelets(wavelets, np.zeros_like(noise), DT, t0, folds)
    np.testing.assert_array_equal(quiet["robust"], quiet["local"])
    np.testing.assert_array_equal(quiet["shared_fraction"], 0)
    expected = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    scales = np.array([3e-230, 1e230, 0.5, 2.0, 1e-220, 1e220, 2.0, 0.5])[:, None]
    actual = estimate_array_wavelets(wavelets * scales, noise * scales, DT, t0, folds)
    for key in ("robust", "shared", "mean", "local"):
        np.testing.assert_allclose(actual[key] / scales, expected[key], atol=1e-10)
    np.testing.assert_allclose(
        actual["shared_fraction"], expected["shared_fraction"], atol=1e-10
    )


def test_outlier_is_suppressed_and_result_is_permutation_invariant():
    wavelets, noise, t0, folds, _ = _event()
    time = t0[0] + DT * np.arange(SAMPLES)
    wavelets[0] = (
        250 * np.exp(-0.25 * (time - 4) ** 2) * np.sin(2 * np.pi * time * 0.98)
    )
    ordinary = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    fit = (time >= -2) & (time <= 6)
    error = np.linalg.norm(ordinary["shared"][4:, fit] - ordinary["local"][4:, fit])
    mean_error = np.linalg.norm(ordinary["mean"][4:, fit] - ordinary["local"][4:, fit])
    assert error < 0.2 * mean_error
    order = np.array([5, 0, 1, 7, 4, 2, 6, 3])
    permuted = estimate_array_wavelets(
        wavelets[order], noise[order], DT, t0[order], folds[order]
    )
    for key in ordinary:
        np.testing.assert_allclose(ordinary[key][order], permuted[key], atol=1e-10)


def test_wiener_blend_preserves_distinct_high_energy_source_tail():
    wavelets, noise, t0, folds, _ = _event()
    time = t0[4] + DT * np.arange(SAMPLES)
    wavelets[4] += 3 * np.exp(-0.8 * (time - 11) ** 2) * np.sin(2 * np.pi * 1.7 * time)
    result = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    tail = (time > 9) & (time < 13)
    error = np.linalg.norm(result["robust"][4, tail] - result["local"][4, tail])
    shared_error = np.linalg.norm(result["shared"][4, tail] - result["local"][4, tail])
    assert error < 0.02 * shared_error


@pytest.mark.parametrize(
    "edit",
    [
        {"folds": np.ones(8, dtype=int)},
        {"folds": np.ones(8, dtype=bool)},
        {"wavelets": np.zeros((8, 501))},
        {"noise": np.ones((8, 500))},
        {"fit_window": (50, 52)},
        {"alignment_band": (1, 10)},
        {"quality_weights": np.zeros(8)},
        {"max_shift": -0.1},
        {"dt": True},
    ],
)
def test_invalid_inputs(edit):
    wavelets, noise, t0, folds, _ = _event()
    args = dict(wavelets=wavelets, noise=noise, dt=DT, t0=t0, folds=folds)
    with pytest.raises(ValueError):
        estimate_array_wavelets(**(args | edit))


def test_late_held_signal_cannot_change_shared_fit_and_noninteger_lag_bound():
    wavelets, noise, t0, folds, _ = _event()
    first = estimate_array_wavelets(wavelets, noise, DT, t0, folds, max_shift=0.071)
    late = t0[4] + DT * np.arange(SAMPLES) > 9
    wavelets[4, late] += 0.25
    altered = estimate_array_wavelets(wavelets, noise, DT, t0, folds, max_shift=0.071)
    for field in ("lag", "gain", "correlation", "shared"):
        np.testing.assert_allclose(altered[field][4], first[field][4], atol=1e-12)
    assert (np.abs(altered["lag"]) <= 0.071).all()
    assert first["fallback"].shape == (len(folds),)
    assert first["fallback"].dtype == bool


@pytest.mark.parametrize("tail_size", [0.25, 1.0e120])
def test_long_window_fit_is_independent_of_held_tail(tail_size):
    short, noise, t0, folds, _ = _event()
    wavelets = np.pad(short, ((0, 0), (0, 1600)))
    time = t0[:, None] + DT * np.arange(wavelets.shape[1])
    held = folds == 1
    first = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    altered = wavelets.copy()
    altered[held[:, None] & (time > 10)] += tail_size
    actual = estimate_array_wavelets(altered, noise, DT, t0, folds)

    assert not first["fallback"][held].any()
    for key in (
        "lag",
        "gain",
        "correlation",
        "shared",
        "mean",
        "training_ess",
        "fallback",
    ):
        np.testing.assert_array_equal(actual[key][held], first[key][held])
    assert not np.array_equal(actual["local"][held], first["local"][held])


def test_long_window_held_fit_preserves_physical_affine_gain():
    short, noise, t0, folds, _ = _event()
    wavelets = np.pad(short, ((0, 0), (0, 1600)))
    time = t0[:, None] + DT * np.arange(wavelets.shape[1])
    initial = estimate_array_wavelets(wavelets, noise, DT, t0, folds)
    held = 4
    fit = (time[held] >= -2) & (time[held] <= 6)
    wavelets[held, fit] = -2.5 * wavelets[held, fit] + 4.0
    changed = estimate_array_wavelets(wavelets, noise, DT, t0, folds)

    assert not (initial["fallback"][held] or changed["fallback"][held])
    for key, factor in (
        ("lag", 1),
        ("correlation", -1),
        ("gain", -2.5),
        ("shared", -2.5),
        ("mean", 2.5),
    ):
        np.testing.assert_allclose(
            changed[key][held], factor * initial[key][held], atol=2e-12
        )
    np.testing.assert_allclose(
        np.std(changed["mean"][held, fit]), np.std(wavelets[held, fit]), rtol=1e-14
    )


def test_flat_held_fit_with_nonzero_full_waveform_falls_back():
    time = -5.0 + DT * np.arange(2101)
    wavelets = np.stack([_pulse(time), _pulse(time), np.sin(time)])
    wavelets[2, (time >= -2) & (time <= 6)] = 0.011
    result = estimate_array_wavelets(
        wavelets, np.zeros_like(wavelets), DT, time[0], [0, 0, 1]
    )
    assert result["fallback"][2]
    np.testing.assert_array_equal(result["mean"][2], 0.0)
    for key in ("lag", "gain", "correlation", "shared_fraction"):
        assert result[key][2] == 0.0
    for key in ("shared", "robust"):
        np.testing.assert_array_equal(result[key][2], result["local"][2])


def test_cancelling_training_mean_returns_zero_diagnostic():
    time = -5.0 + DT * np.arange(2101)
    pulse = _pulse(time)
    wavelets = np.stack([pulse, -pulse, pulse])
    result = estimate_array_wavelets(
        wavelets, np.zeros_like(wavelets), DT, time[0], [0, 0, 1]
    )
    assert not result["fallback"][2]
    np.testing.assert_array_equal(result["mean"][2], 0.0)
    assert np.any(result["local"][2])


def test_no_common_fit_support_is_rejected():
    wavelets, noise, t0, folds, _ = _event()
    t0[0] = 5.8
    t0[1] = -26.8
    with pytest.raises(ValueError, match="overlapping"):
        estimate_array_wavelets(wavelets, noise, DT, t0, folds)


def test_out_of_window_delayed_source_does_not_wrap_to_native_start():
    t0 = -5.0
    time = t0 + np.arange(SAMPLES) * DT
    delayed = 0.83
    folds = [0, 0, 1, 1]
    reference = np.stack(
        [_pulse(time), _pulse(time), _pulse(time - delayed), _pulse(time - delayed)]
    )
    noise = np.zeros((len(folds), SAMPLES))
    copied = reference.copy()
    copied[:2] += 2 * np.exp(-0.5 * ((time - 19.6) / 0.04) ** 2)
    plain = estimate_array_wavelets(reference, noise, DT, t0, folds)
    added = estimate_array_wavelets(copied, noise, DT, t0, folds)
    np.testing.assert_allclose(added["lag"][2:], delayed, atol=0.02)
    np.testing.assert_array_equal(added["shared"][2:, :15], 0)
    np.testing.assert_array_equal(plain["shared"][2:, :15], 0)
    np.testing.assert_allclose(
        added["shared"][2:, 15:35], plain["shared"][2:, 15:35], atol=0.01
    )


def test_low_coherence_sets_fallback_and_returns_local_waveforms():
    t0 = -5.0
    time = t0 + np.arange(SAMPLES) * DT
    first = _pulse(time)
    second = _pulse(time - 5.4)
    wavelets = np.stack([first, first, second, second])
    actual = estimate_array_wavelets(
        wavelets, np.zeros((4, SAMPLES)), DT, t0, [0, 0, 1, 1], max_shift=0
    )
    np.testing.assert_array_equal(actual["fallback"], True)
    np.testing.assert_array_equal(actual["shared"], actual["local"])
    np.testing.assert_array_equal(actual["robust"], actual["local"])
    np.testing.assert_array_equal(actual["shared_fraction"], 0)
