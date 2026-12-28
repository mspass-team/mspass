"""Compare direct P energy with local background in two frequency bands."""

from dataclasses import dataclass
from math import isfinite
from numbers import Real

import numpy as np
from scipy.signal import butter, sosfiltfilt


def _finite_real(value):
    if not isinstance(value, Real) or isinstance(value, (bool, np.bool_)):
        return False
    try:
        return isfinite(value)
    except OverflowError:
        return False


def _band(value, name):
    try:
        low, high = value
    except (TypeError, ValueError):
        raise ValueError(f"{name} must contain two finite frequencies") from None
    if _finite_real(low) and _finite_real(high):
        band = (float(low), float(high))
        if 0 < band[0] < band[1]:
            return band
    raise ValueError(f"{name} must contain increasing positive frequencies")


@dataclass(frozen=True)
class PDetectionConfig:
    """Configure an optional two-band direct P screen.

    The caller chooses a target frequency band for analysis and a separate
    timing band. Both bands are in Hz and may overlap. min_ratio is an
    amplitude ratio. The noise window must contain at least six disjoint
    blocks of the same sample count as the P window. A band passes when the
    P RMS exceeds both min_ratio times the median background RMS and
    every background block RMS. include_review instructs the event
    adapter whether to keep records that pass only one band.

    The background comparison is sensitive to nonstationary noise and to
    the available noise duration. The bands can be correlated and the
    result carries no calibrated detection probability. The screen measures
    evidence for an energetic direct P arrival in the prescribed window.
    """

    target_band: tuple[float, float]
    timing_band: tuple[float, float] = (0.5, 3.0)
    min_ratio: float = 2.0
    include_review: bool = False

    def __post_init__(self):
        target = _band(self.target_band, "target_band")
        timing = _band(self.timing_band, "timing_band")
        if target == timing:
            raise ValueError("target_band and timing_band must differ")
        if not (_finite_real(self.min_ratio) and self.min_ratio > 1):
            raise ValueError("min_ratio must be finite and greater than 1")
        if not isinstance(self.include_review, bool):
            raise TypeError("include_review must be a bool")
        object.__setattr__(self, "target_band", target)
        object.__setattr__(self, "timing_band", timing)
        object.__setattr__(self, "min_ratio", float(self.min_ratio))


def _window_rms(windows):
    centered = windows - np.mean(windows, axis=-1, keepdims=True)
    # Scale each window to avoid arithmetic underflow for very quiet blocks.
    peaks = np.max(np.abs(centered), axis=-1, keepdims=True)
    scaled = np.divide(centered, peaks, out=np.zeros_like(centered), where=peaks > 0)
    return peaks[..., 0] * np.sqrt(np.mean(scaled**2, axis=-1))


def _p_detection(
    longitudinal, dt, noise_slice, pick_slice, config, *, noise_prefix=None
):
    """Detect P using the full trace for the pick and an optional noise prefix.

    For matched conditioning, noise_prefix is the independently detrended
    longitudinal record through the last noise sample.
    """
    result = {"decision": "reject"}

    def reject(reason):
        return dict(result, reason=reason)

    if not (_finite_real(dt) and dt > 0):
        return reject("invalid_sample_interval")
    sample_rate = 1.0 / dt
    if (
        not np.isfinite(sample_rate)
        or max(config.target_band[1], config.timing_band[1]) >= 0.5 * sample_rate
    ):
        return reject("unsupported_bandpass")

    samples = np.asanyarray(longitudinal)
    if (
        np.ma.isMaskedArray(samples)
        or samples.ndim != 1
        or samples.size < 2
        or samples.dtype.kind not in "iuf"
        or not np.isfinite(samples).all()
    ):
        return reject("invalid_samples")
    noise_count = samples[noise_slice].size
    samples_in_p = samples[pick_slice].size
    if samples_in_p < 2:
        return reject("insufficient_pick_samples")
    noise_blocks = noise_count // samples_in_p
    result["noise_blocks"] = int(noise_blocks)
    if noise_blocks < 6:
        return reject("insufficient_noise_blocks")

    samples = samples.astype(float, copy=False)
    peak = np.max(np.abs(samples))
    if peak == 0 or not np.isfinite(peak):
        return reject("invalid_samples")
    samples = samples / peak
    if noise_prefix is None:
        background_peak = peak
        background_samples = samples
    else:
        background_peak = np.max(np.abs(noise_prefix))
        if background_peak == 0 or not np.isfinite(background_peak):
            return reject("flat_noise")
        background_samples = noise_prefix / background_peak
    if not np.any(np.diff(background_samples[noise_slice])):
        return reject("flat_noise")
    for name, band in (("target", config.target_band), ("timing", config.timing_band)):
        try:
            sos = butter(3, band, btype="bandpass", fs=sample_rate, output="sos")
            filtered = sosfiltfilt(sos, samples)
            background = (
                filtered
                if noise_prefix is None
                else sosfiltfilt(sos, background_samples)
            )[noise_slice][: noise_blocks * samples_in_p]
        except (ValueError, FloatingPointError, OverflowError):
            return reject("unsupported_bandpass")
        if not np.isfinite(filtered).all() or not np.isfinite(background).all():
            return reject("nonfinite_bandpass")
        block_rms = _window_rms(background.reshape(noise_blocks, samples_in_p))
        noise_rms = np.median(block_rms)
        if not np.isfinite(noise_rms) or noise_rms <= 0:
            return reject("flat_noise")
        signal_rms = _window_rms(filtered[pick_slice])
        with np.errstate(over="ignore", invalid="ignore"):
            if noise_prefix is None:
                ratio = float(signal_rms / noise_rms)
            elif signal_rms == 0:
                ratio = 0.0
            else:
                log_ratio = np.log(signal_rms) - np.log(noise_rms)
                log_ratio += np.log(peak) - np.log(background_peak)
                ratio = float(np.exp(min(log_ratio, np.log(np.finfo(float).max))))
            largest_ratio = float(np.max(block_rms) / noise_rms)
        if not (np.isfinite(ratio) and np.isfinite(largest_ratio)):
            return reject("nonfinite_ratio")
        threshold = max(config.min_ratio, largest_ratio)
        result[name] = {
            "ratio": ratio,
            "threshold": threshold,
            "passed": ratio > threshold,
        }

    n_passed = int(result["target"]["passed"]) + int(result["timing"]["passed"])
    result["decision"] = ("reject", "review", "accept")[n_passed]
    return result
