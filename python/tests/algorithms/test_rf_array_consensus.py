"""Test the opt-in, raw-anchored split agreement wavelet estimate."""

import numpy as np
import pytest
import mspasspy.algorithms.rf_array_wavelet as wavelet
from mspasspy.algorithms.rf_array_wavelet import estimate_array_wavelet_consensus

DT = 0.05


def _event():
    rng = np.random.default_rng(44)
    n, m = 15, 501
    folds = np.repeat([-11, 0, 7, 44, 102], 3)
    t0 = -5 + rng.uniform(-0.021, 0.021, n)
    shifts = np.linspace(-0.16, 0.16, n)
    amplitude = np.linspace(0.6, 1.7, n)
    # Reverse a held station's polarity without changing its time grid.
    amplitude[-1] *= -1
    time = t0[:, None] + DT * np.arange(m) - shifts[:, None]
    pulse = np.exp(-0.5 * (time / 0.59) ** 2) * (
        np.cos(2 * np.pi * 0.43 * time) + 0.24 * np.sin(2 * np.pi * 0.81 * time)
    )
    return amplitude[:, None] * pulse, rng.normal(0, 0.03, (n, 1002)), t0, folds


def _estimate(event, **kwargs):
    raw, noise, t0, folds = event
    return estimate_array_wavelet_consensus(raw, noise, DT, t0, folds, **kwargs)


def test_exactly_five_distinct_integer_labels():
    raw, pre, t0, folds = _event()
    for invalid in (
        np.where(folds == 102, 44, folds),
        np.arange(len(folds)),
        folds.astype(float),
        np.zeros((len(folds), 1), dtype=int),
    ):
        with pytest.raises(ValueError, match="exactly five distinct integer"):
            _estimate((raw, pre, t0, invalid))
    result = _estimate((raw, pre, t0, folds))
    assert result["pair_agreement"].shape == (len(folds), 3)
    assert result["agreement"].shape == (len(folds),)
    assert result["consensus"].shape == raw.shape


@pytest.mark.parametrize("maximum", [0.0, 1.0, 1e-12])
def test_boundary_fallback_and_zero_shift_clock(monkeypatch, maximum):
    raw, noise, t0, folds = _event()
    raw[0, 0] = -0.0

    def mocked(waveforms, pre, dt, t0, groups, **options):
        return {
            "shared": raw.copy(),
            "local": raw.copy(),
            "robust": 2 * raw,
            "fallback": np.arange(len(folds)) == 0,
            "lag": np.full(len(folds), maximum),
        }

    monkeypatch.setattr(wavelet, "estimate_array_wavelets", mocked)
    result = _estimate((raw, noise, t0, folds), max_shift=maximum)
    expected = np.zeros(len(folds))
    if maximum == 0:
        expected[1:] = 1
    np.testing.assert_array_equal(result["agreement"], expected)
    assert result["consensus"][expected == 0].tobytes() == raw[expected == 0].tobytes()


def test_all_fallback_preserves_raw_bytes(monkeypatch):
    raw, pre, t0, folds = _event()
    raw[0, 0] = -0.0
    calls = []

    def mocked(data, pre, dt, t0, groups, **options):
        calls.append(np.array(groups))
        return {
            "shared": raw.copy(),
            "local": raw.copy(),
            "robust": raw.copy(),
            "fallback": np.ones(len(folds), dtype=bool),
            "lag": np.zeros(len(folds)),
        }

    monkeypatch.setattr(wavelet, "estimate_array_wavelets", mocked)
    result = _estimate((raw, pre, t0, folds))
    assert len(calls) == 11
    pairs = {tuple(np.unique(folds[c == 0])) for c in calls[1:]}
    assert len(pairs) == 10 and all(len(pair) == 2 for pair in pairs)
    assert not result["agreement"].any()
    assert not result["pair_agreement"].any()
    assert result["consensus"].tobytes() == raw.tobytes()


def test_station_permutation_and_fold_relabelling_preserve_consensus():
    event = _event()
    raw, noise, t0, folds = event
    actual = _estimate(event)
    order = np.random.default_rng(72).permutation(len(folds))
    relabel = dict(zip(np.unique(folds), [900, -123, 47, 2, 17], strict=True))
    renumbered = np.array([relabel[label] for label in folds])
    shuffled = _estimate((raw[order], noise[order], t0[order], renumbered[order]))
    inverse = np.argsort(order)
    for name in ("robust", "local", "shared", "consensus", "agreement"):
        np.testing.assert_allclose(
            shuffled[name][inverse], actual[name], atol=2e-9, rtol=2e-9
        )
    np.testing.assert_allclose(
        np.sort(shuffled["pair_agreement"][inverse], axis=1),
        np.sort(actual["pair_agreement"], axis=1),
        atol=2e-9,
        rtol=2e-9,
    )


def test_other_held_station_waveforms_cannot_change_consensus_target():
    raw, noise, t0, folds = _event()
    target = 0
    held_peers = (folds == folds[target]) & (np.arange(len(folds)) != target)
    a = _estimate((raw, noise, t0, folds))
    assert a["agreement"][target] > 0.9
    modified = raw.copy()
    modified[held_peers] = np.roll(raw[held_peers], 51, axis=1) * -23
    new_noise = noise.copy()
    new_noise[held_peers] *= 17
    b = _estimate((modified, new_noise, t0, folds))
    for name in ("pair_agreement", "agreement", "consensus"):
        np.testing.assert_array_equal(a[name][target], b[name][target])


def test_signed_gain_timing_and_unit_scaling():
    raw, noise, t0, folds = event = _event()
    result = _estimate(event)
    assert result["gain"][-1] < 0 and result["gain"][0] > 0
    assert result["agreement"][-1] > 0.8 and result["agreement"][0] > 0.8
    assert result["lag"][-1] > result["lag"][0]
    peak_sample = np.argmax(np.abs(result["consensus"]), axis=1)
    original_peak = np.argmax(np.abs(raw), axis=1)
    assert np.max(np.abs(peak_sample - original_peak)) <= 2
    assert np.sign(result["consensus"][-1, peak_sample[-1]]) == -1
    scaling = 7.3
    scaled = _estimate((scaling * raw, scaling * noise, t0, folds))
    np.testing.assert_allclose(
        scaled["consensus"], scaling * result["consensus"], atol=1e-8, rtol=1e-8
    )
    np.testing.assert_allclose(
        scaled["agreement"], result["agreement"], atol=1e-9, rtol=1e-9
    )


def test_uint64_labels_stay_distinct_across_signed_range():
    raw, noise, t0, folds = event = _event()
    expected = _estimate(event)
    exact_labels = np.array([0, 27, 2**63, 2**63 + 1, 2**64 - 1], dtype=np.uint64)
    large_labels = exact_labels[np.searchsorted(np.unique(folds), folds)]
    actual = _estimate((raw, noise, t0, large_labels))
    for key in ("pair_agreement", "agreement", "consensus"):
        np.testing.assert_array_equal(actual[key], expected[key])


def test_three_pair_scores_with_partial_failure_and_nontrivial_median(monkeypatch):
    raw, noise, t0, folds = _event()
    held = folds == -11
    signals = {
        (0, 7): (1.0, True),
        (44, 102): (1.0, False),
        (0, 44): (1.0, False),
        (7, 102): (2.0, False),
        (0, 102): (1.0, False),
        (7, 44): (3.0, False),
    }

    def mocked(data, pre, dt, t0, group, **options):
        fitted = {
            "shared": raw.copy(),
            "local": raw.copy(),
            "robust": 2 * raw,
            "fallback": np.zeros(len(raw), dtype=bool),
            "lag": np.zeros(len(raw)),
        }
        if len(np.unique(group)) == 2:
            key = tuple(np.unique(folds[group == 0]))
            scale, fail = signals.get(key, (1.0, False))
            fitted["shared"][held] *= scale
            fitted["fallback"][held] = fail
        return fitted

    monkeypatch.setattr(wavelet, "estimate_array_wavelets", mocked)
    result = _estimate((raw, noise, t0, folds))
    np.testing.assert_allclose(
        result["pair_agreement"][held],
        np.tile([0, 0.8, 0.6], (held.sum(), 1)),
        atol=1e-12,
    )
    np.testing.assert_allclose(result["agreement"][held], 0.6, atol=1e-12)
    np.testing.assert_allclose(result["consensus"][held], 1.6 * raw[held], atol=1e-12)
