"""Synthetic tests for the public event spectral RF tools."""

import numpy as np
import pytest
from scipy.fft import irfft, rfft
from scipy.signal import fftconvolve
from scipy.signal.windows import tukey

from mspasspy.algorithms.rf_array_spectral import (
    array_spectral_deconvolution,
    fit_array_prediction_weights,
    predict_array_waveforms,
)


DT, ZERO, LAG0 = 0.05, 100, -10.0


def _event():
    t = DT * (np.arange(201) - ZERO)
    source = t * np.exp(-0.5 * (t / 0.35) ** 2)
    wavelets = np.array([1.0, -2.5, 1.8])[:, None] * source
    truth = np.zeros((3, 801))
    truth[:, 250] = -1.5
    observed = fftconvolve(truth, wavelets, mode="full", axes=1)[
        :, ZERO : ZERO + truth.shape[1]
    ]
    time = np.broadcast_to(LAG0 + DT * np.arange(truth.shape[1]), truth.shape)
    noise = np.random.default_rng(21).normal(size=truth.shape) * 0.0001
    edges = np.array([[0, 2, 0], [2, 0, 0], [0, 0, 0]])
    return dict(
        observed=observed,
        wavelets=wavelets,
        noise=noise,
        dt=DT,
        wavelet_zero=ZERO,
        lag0=LAG0,
        comparison_times=time,
        adjacency=edges,
        global_weight=0.2,
        local_weight=0.4,
    )


def test_linear_waveform_algebra_and_signed_amplitude():
    data = _event()
    result = array_spectral_deconvolution(**data)
    np.testing.assert_array_equal(np.argmin(result["individual"], axis=1), 250)
    np.testing.assert_array_equal(np.argmin(result["receiver_functions"], axis=1), 250)
    assert (result["individual"][:, 250] < -0.1).all()
    assert (result["prior"][:, 250] < 0).all()
    expected = irfft(
        result["prior_gain"] * rfft(result["prior"], n=result["nfft"]),
        n=result["nfft"],
    )[:, : data["observed"].shape[1]]
    np.testing.assert_allclose(
        result["receiver_functions"], result["individual"] + expected
    )
    np.testing.assert_array_equal(result["local_neighbor_count"], [1, 1, 0])
    global_only = array_spectral_deconvolution(
        **(data | {"global_weight": 0.6, "local_weight": 0})
    )
    np.testing.assert_allclose(global_only["prior"][2], result["prior"][2], atol=1e-13)


def test_no_self_leakage_and_station_permutation():
    data = _event()
    first = array_spectral_deconvolution(**data)
    edited = {key: data[key].copy() for key in ("observed", "noise")}
    edited["observed"][0] *= -7
    edited["noise"][0] *= 2000
    second = array_spectral_deconvolution(**(data | edited))
    np.testing.assert_array_equal(first["prior"][0], second["prior"][0])
    assert not np.array_equal(first["individual"][0], second["individual"][0])
    order = np.array([1, 2, 0])
    moved = {
        key: data[key][order]
        for key in ("observed", "noise", "wavelets", "comparison_times")
    }
    moved["adjacency"] = data["adjacency"][np.ix_(order, order)]
    third = array_spectral_deconvolution(**(data | moved))
    for key in (
        "receiver_functions",
        "individual",
        "prior_gain",
        "prior",
        "reliability",
        "local_neighbor_count",
    ):
        np.testing.assert_allclose(first[key][order], third[key], atol=1e-13)


def test_predict_holdout_matches_direct_convolution_and_amplitude():
    data = _event()
    held = 0
    train = [1, 2]
    result = array_spectral_deconvolution(
        **(data | {"global_weight": 1, "local_weight": 0})
    )
    forecasts = predict_array_waveforms(
        data["observed"][train],
        data["wavelets"][train],
        data["noise"][train],
        DT,
        ZERO,
        LAG0,
        data["comparison_times"][train],
        data["wavelets"][[held]],
        data["comparison_times"][[held]],
        [[0, 0]],
    )
    source = data["wavelets"][held]
    source = (source - source.mean()) * tukey(len(source), alpha=0.1)
    expected = np.convolve(result["prior"][held], source)[
        ZERO : ZERO + len(result["prior"][held])
    ]
    np.testing.assert_allclose(forecasts["global_prediction"][0], expected, atol=1e-12)
    np.testing.assert_array_equal(
        forecasts["local_prediction"], forecasts["global_prediction"]
    )


def test_fit_known_interior_and_scalar_boundary_reference():
    global_prediction = np.array([[1, 0, 12], [2, 0, 42]])
    local_prediction = np.array([[0, 3, 29], [0, 7, 13]])
    mask = [True, True, False]
    observed = 0.2 * global_prediction + 0.65 * local_prediction
    result = fit_array_prediction_weights(
        observed, global_prediction, local_prediction, sample_mask=mask
    )
    np.testing.assert_allclose(
        [result["global_weight"], result["local_weight"]], [0.2, 0.65]
    )
    assert result["relative_squared_error"] < 1e-28

    observed = np.array([[8, 2], [3, 4]])
    g = global_prediction[:, :2]
    local = local_prediction[:, :2]
    # Resolve the active sum=1 edge with a scalar normal equation.
    energy = np.sum(observed**2, axis=1)
    direction = local - g
    weight = np.sum(np.sum((observed - g) * direction, axis=1) / energy)
    weight /= np.sum(np.sum(direction**2, axis=1) / energy)
    expected = (1 - weight) * g + weight * local
    result = fit_array_prediction_weights(observed, g, local)
    np.testing.assert_allclose(
        [result["global_weight"], result["local_weight"]], [1 - weight, weight]
    )
    np.testing.assert_allclose(
        result["relative_squared_error"],
        np.mean(np.sum((observed - expected) ** 2, axis=1) / energy),
    )


def test_zero_predictions_and_extreme_amplitude_scales():
    y = np.array([[1.0, -2.0], [2.0, 3.0]])
    zeros = np.zeros_like(y)
    assert fit_array_prediction_weights(y, zeros, zeros) == {
        "global_weight": 0,
        "local_weight": 0,
        "relative_squared_error": 1,
    }
    scales = np.array([1e-280, 1e280])[:, None]
    result = fit_array_prediction_weights(y * scales, 2 * y * scales, zeros)
    assert result == {
        "global_weight": 0.5,
        "local_weight": 0,
        "relative_squared_error": 0,
    }

    data = _event()
    expected = array_spectral_deconvolution(**data)
    scales = np.array([1e-280, 1e280, 3e250])[:, None]
    amplified = {key: data[key] * scales for key in ("observed", "noise", "wavelets")}
    actual = array_spectral_deconvolution(**(data | amplified))
    np.testing.assert_allclose(
        actual["receiver_functions"], expected["receiver_functions"], atol=1e-11
    )


@pytest.mark.parametrize(
    "field, value",
    [
        ("observed", np.ones((3, 801), dtype=bool)),
        ("wavelets", np.ones((3, 201))),
        ("wavelets", np.ones((3, 201), dtype=complex)),
        ("noise", np.ma.masked_all((3, 801))),
        ("noise", np.full((3, 801), np.inf)),
        ("noise", np.zeros((3, 100))),
        ("adjacency", np.eye(3)),
        ("adjacency", [[0, 0, 0], [0, 0, 1], [0, 0, 0]]),
        ("adjacency", [[0, 0, 0], [0, 0, -1], [0, -1, 0]]),
        ("quality_weights", [1, 0, 1]),
        ("comparison_times", [[2, 1], [1, 2], [1, 2]]),
        ("wavelet_zero", True),
        ("wavelet_zero", 3.0),
        ("lag0", 1e200),
        ("dt", -1),
        ("local_weight", 0.9),
        ("global_weight", False),
    ],
)
def test_invalid_deconvolution_inputs(field, value):
    with pytest.raises(ValueError):
        array_spectral_deconvolution(**(_event() | {field: value}))


@pytest.mark.parametrize(
    "mask", [[False, True], [1, 0], [True], np.ma.masked_all(2, dtype=bool)]
)
def test_invalid_fit_mask_or_energy(mask):
    y = np.array([[1, 0], [2, 1]])
    with pytest.raises(ValueError):
        fit_array_prediction_weights(y, y, y, sample_mask=mask)


def test_local_forecast_uses_neighbors_and_held_source():
    data = _event()
    train = [1, 2]
    held = data["wavelets"][[0]]
    times = data["comparison_times"]
    observed = data["observed"][train].copy()
    observed[1] *= -3
    args = (
        observed,
        data["wavelets"][train],
        data["noise"][train],
        DT,
        ZERO,
        LAG0,
        times[train],
    )
    regional = predict_array_waveforms(*args, held, times[[0]], [[1, 0]])
    assert not np.allclose(regional["global_prediction"], regional["local_prediction"])
    equivalent = predict_array_waveforms(
        observed[[0]],
        args[1][[0]],
        args[2][[0]],
        DT,
        ZERO,
        LAG0,
        times[[1]],
        held,
        times[[0]],
        [[0]],
    )
    np.testing.assert_allclose(
        regional["local_prediction"], equivalent["global_prediction"], atol=1e-13
    )
    inverted = predict_array_waveforms(*args, -2 * held, times[[0]], [[1, 0]])
    for key, forecast in regional.items():
        np.testing.assert_allclose(inverted[key], -2 * forecast, atol=1e-13)


def test_fit_when_longdouble_has_float64_range(monkeypatch):
    monkeypatch.setattr(np, "longdouble", np.float64)
    y = np.array([[1e-280, -2e-280, 0], [2e280, 3e280, 0]])
    g = 2 * y
    g[0, 2] = 1e280
    zero = np.zeros_like(y)
    result = fit_array_prediction_weights(y, g, zero, sample_mask=[True, True, False])
    assert result == {
        "global_weight": 0.5,
        "local_weight": 0,
        "relative_squared_error": 0,
    }
    y[0, 2] = 1e-280
    with pytest.raises(ValueError, match="normalized prediction moments"):
        fit_array_prediction_weights(y, g, zero)
