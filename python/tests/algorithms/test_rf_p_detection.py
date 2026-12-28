import json
from dataclasses import FrozenInstanceError

import numpy as np
import pytest
from scipy.signal import butter, sosfiltfilt

from mspasspy.algorithms.rf_p_detection import PDetectionConfig, _p_detection


DT = 0.05
NOISE = slice(100, 2360)
PICK = slice(4000, 4161)
CONFIG = PDetectionConfig(target_band=(0.12, 0.35))
TIME = DT * np.arange(7000)


def _packet(center, frequency, width):
    relative = TIME - center
    return np.exp(-0.5 * (relative / width) ** 2) * np.cos(
        2 * np.pi * frequency * relative
    )


@pytest.mark.parametrize(
    "target,timing,decision", [(1, 1, "accept"), (0, 1, "review"), (0, 0, "reject")]
)
def test_detection_requires_both_bands_for_acceptance(target, timing, decision):
    samples = np.random.default_rng(12).normal(scale=0.025, size=TIME.size)
    samples += target * _packet(204.0, 0.21, 1.8)
    samples += timing * _packet(204.0, 1.4, 0.9)
    original = samples.copy()

    result = _p_detection(samples, DT, NOISE, PICK, CONFIG)

    assert result["decision"] == decision
    assert result["target"]["passed"] == bool(target)
    assert result["timing"]["passed"] == bool(timing)
    assert result["noise_blocks"] == 14
    json.dumps(result, allow_nan=False)
    np.testing.assert_array_equal(samples, original)


def test_same_length_background_blocks_bound_the_threshold():
    samples = np.random.default_rng(12).normal(scale=0.025, size=TIME.size)
    samples += _packet(204.0, 0.21, 1.8) + _packet(204.0, 1.4, 0.9)
    samples += 2 * _packet(49.0, 1.4, 0.9)
    detected = _p_detection(samples, DT, NOISE, PICK, CONFIG)
    assert detected["decision"] == "review"
    assert detected["target"]["passed"]
    assert not detected["timing"]["passed"]
    assert detected["timing"]["ratio"] > CONFIG.min_ratio

    filter_sos = butter(
        3, CONFIG.timing_band, btype="bandpass", output="sos", fs=1 / DT
    )
    filtered = sosfiltfilt(filter_sos, samples)
    p_rms = filtered[PICK].std()
    block_rms = np.asarray(
        [
            filtered[start : start + 161].std()
            for start in range(NOISE.start, NOISE.start + 161 * 14, 161)
        ]
    )
    assert detected["timing"]["ratio"] == pytest.approx(p_rms / np.median(block_rms))
    assert detected["timing"]["threshold"] == pytest.approx(
        np.max(block_rms) / np.median(block_rms)
    )


@pytest.mark.parametrize("scale", [1e-200, -1e180])
def test_detector_is_invariant_to_gain_and_polarity(scale):
    samples = np.random.default_rng(12).normal(scale=0.025, size=TIME.size)
    samples += _packet(204.0, 0.21, 1.8) + _packet(204.0, 1.4, 0.9)
    first = _p_detection(samples, DT, NOISE, PICK, CONFIG)
    second = _p_detection(scale * samples, DT, NOISE, PICK, CONFIG)
    assert first["decision"] == second["decision"] == "accept"
    for band in ("target", "timing"):
        assert first[band]["ratio"] == pytest.approx(second[band]["ratio"])


def test_unmeasurable_data_are_rejected():
    samples = _packet(204.0, 0.21, 1.8)
    samples[NOISE] = 0.0
    result = _p_detection(samples, DT, NOISE, PICK, CONFIG)
    assert result["decision"] == "reject"
    assert result["reason"] == "flat_noise"
    assert (
        _p_detection(samples, 0.25, NOISE, PICK, CONFIG)["reason"]
        == "unsupported_bandpass"
    )
    assert (
        _p_detection(samples, DT, slice(100, 100 + 6 * 161 - 1), PICK, CONFIG)["reason"]
        == "insufficient_noise_blocks"
    )
    samples[0] = np.nan
    assert _p_detection(samples, DT, NOISE, PICK, CONFIG)["reason"] == "invalid_samples"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"target_band": (1, 1)},
        {"target_band": (np.nan, 1)},
        {"target_band": (0, 1)},
        {"target_band": (0.5, 3.0)},
        {"target_band": (0.12, 0.35), "min_ratio": 1.0},
        {"target_band": (0.12, 0.35), "min_ratio": True},
        {"target_band": (0.12, 0.35), "include_review": 1},
    ],
)
def test_configuration_validation(kwargs):
    with pytest.raises((TypeError, ValueError)):
        PDetectionConfig(**kwargs)


def test_configuration_is_immutable():
    frequencies = [0.12, 0.35]
    config = PDetectionConfig(frequencies)
    frequencies[0] = 0.1
    assert config.target_band == (0.12, 0.35)
    with pytest.raises(FrozenInstanceError):
        config.min_ratio = 3
