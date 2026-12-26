"""Test cross-fitted incident-P tail prediction calibration."""

import mspasspy.algorithms.rf_array_wavelet as wavelet
import numpy as np
import pytest

DT = 0.05
WINDOW = (10.0, 18.0)


def _event():
    rng = np.random.default_rng(21)
    folds = np.repeat(np.arange(5), 3)
    t0 = np.linspace(-5.022, -4.978, len(folds))
    time = t0[:, None] + DT * np.arange(501)
    pulse = (1 - 3 * time**2) * np.exp(-(time**2))
    tail = np.exp(-(((time - 12.8) / 1.3) ** 2)) * np.cos(2 * time)
    raw = pulse + tail * np.linspace(0.05, 0.25, len(folds))[:, None]
    noise = rng.normal(0, 0.02, (len(folds), 1002))
    return raw, noise, t0, folds


def _estimate(event, **kwargs):
    raw, noise, t0, folds = event
    return wavelet.estimate_array_wavelet_consensus(raw, noise, DT, t0, folds, **kwargs)


@pytest.fixture(scope="module")
def prediction():
    return _estimate(_event(), prediction_window=WINDOW)


def test_opt_in_keys_and_training_only_prediction(prediction):
    raw, noise, t0, folds = event = _event()
    default = _estimate(event)
    keys = {"prediction_scale", "prediction_count"}
    assert keys.isdisjoint(default)
    assert prediction.keys() == default.keys() | keys
    for name in default:
        np.testing.assert_array_equal(prediction[name], default[name])
    assert np.any(
        (0 < prediction["prediction_scale"]) & (prediction["prediction_scale"] < 1)
    )

    held = folds == 2
    time = t0[:, None] + DT * np.arange(raw.shape[1])
    changed = held[:, None] & (time >= WINDOW[0])
    modified = raw.copy()
    modified[changed] = 0.4 - 20 * raw[changed]
    altered = _estimate((modified, noise, t0, folds), prediction_window=WINDOW)
    for key in keys:
        np.testing.assert_array_equal(prediction[key][held], altered[key][held])
    assert np.any(
        prediction["prediction_scale"][~held] != altered["prediction_scale"][~held]
    )


def test_calibration_preserved_by_row_and_fold_permutation(prediction):
    raw, noise, t0, folds = _event()
    order = np.random.default_rng(18).permutation(len(folds))
    # Preserve exact labels where float would merge adjacent integers.
    names = np.array([2**64 - 1, 2**63 + 1, 2**63, 27, 0], dtype=np.uint64)
    after = _estimate(
        (raw[order], noise[order], t0[order], names[folds[order]]),
        prediction_window=WINDOW,
    )
    inverse = np.argsort(order)
    np.testing.assert_allclose(
        after["prediction_scale"][inverse], prediction["prediction_scale"], rtol=2e-10
    )
    np.testing.assert_array_equal(
        after["prediction_count"][inverse], prediction["prediction_count"]
    )


@pytest.mark.parametrize(
    ("window", "message"),
    [
        ((6, 10), "start after"),
        ((10, 10.1), "four native samples"),
        ((17, 20), "avoid the end taper"),
        ((18, 10), "increasing"),
    ],
)
def test_prediction_window_validation(window, message):
    with pytest.raises(ValueError, match=message):
        _estimate(_event(), prediction_window=window)


@pytest.mark.parametrize(
    ("scale_override", "expected_scale", "expected_count"),
    [(None, 26.5 / 71.25, 23), (0.5, 1.0, 27), (-1.0, 0.0, 27), (0.0, 0.0, 0)],
)
def test_hand_calculated_slope_and_support(
    monkeypatch, scale_override, expected_scale, expected_count
):
    raw, noise, t0, folds = _event()
    # Per-receiver unit changes make raw squares overflow or underflow.
    raw *= np.geomspace(1e-280, 1e280, len(raw))[:, None]
    time = t0[6] + DT * np.arange(raw.shape[1])
    raw[6, (time >= WINDOW[0]) & (time <= WINDOW[1])] = 0
    factors = {
        (1, 2): 2.0,
        (3, 4): 0.5,
        (1, 3): -1.0,
        (2, 4): 1.0,
        (1, 4): 0.0,
        (2, 3): 3.0,
    }
    calls = []

    def mocked(data, pre, dt, start, groups, **kwargs):
        calls.append(groups)
        pair = tuple(np.unique(folds[groups == 0]))
        factor = factors.get(pair, 1) if scale_override is None else scale_override
        return dict(
            shared=factor * data,
            robust=data.copy(),
            local=data.copy(),
            fallback=np.arange(len(data)) == 9,
            lag=np.where(np.arange(len(data)) == 12, 1.0, 0.0),
        )

    monkeypatch.setattr(wavelet, "estimate_array_wavelets", mocked)
    result = _estimate((raw, noise, t0, folds), prediction_window=WINDOW)
    assert len(calls) == 11
    held = folds == 0
    np.testing.assert_allclose(result["prediction_scale"][held], expected_scale)
    np.testing.assert_array_equal(result["prediction_count"][held], expected_count)
