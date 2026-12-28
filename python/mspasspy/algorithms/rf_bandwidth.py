"""Estimate a passband from longitudinal P and pre-P noise spectra."""

from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
from scipy.fft import rfft, rfftfreq
from scipy.signal import detrend
from scipy.signal.windows import tukey

from mspasspy.algorithms.rf_p_detection import _band, _finite_real


@dataclass(frozen=True)
class _EffectiveBand:
    mode: str = "measured"
    limits_hz: tuple[float, float] = (0.025, 0.35)
    signal_window: tuple[float, float] = (-4.0, 20.0)
    min_power_snr: float = 3.0
    min_bandwidth_hz: float | None = None

    def __post_init__(self):
        if self.mode not in ("measured", "fixed"):
            raise ValueError("effective_band mode must be measured or fixed")
        object.__setattr__(self, "limits_hz", _band(self.limits_hz, "limits_hz"))
        if not (_finite_real(self.min_power_snr) and self.min_power_snr > 1):
            raise ValueError("min_power_snr must be finite and greater than 1")
        if self.min_bandwidth_hz is not None and not (
            _finite_real(self.min_bandwidth_hz) and self.min_bandwidth_hz > 0
        ):
            raise ValueError("min_bandwidth_hz must be finite and positive")


def _effective_band_config(values):
    if values is None:
        return None
    if not isinstance(values, Mapping):
        raise TypeError("effective_band must be a mapping")
    return _EffectiveBand(**values)


def _band_report(config, dt):
    report = dict(mode=config.mode, limits_hz=list(config.limits_hz))
    if not (_finite_real(dt) and dt > 0 and config.limits_hz[1] < 0.5 / dt):
        return dict(report, status="unsupported_sample_interval")
    if config.mode == "fixed":
        low, high = config.limits_hz
        return dict(report, status="ok", low_hz=low, high_hz=high)
    return report


def estimate_rf_effective_band(
    pulse,
    noise,
    dt,
    *,
    limits_hz=(0.025, 0.35),
    min_power_snr=3.0,
    min_bandwidth_hz=None,
):
    """Return a contiguous power-supported band from one longitudinal trace.

    Use a P-centered pulse and a disjoint pre-event noise window in the
    same units and sample interval. Compare tapered power on the original
    Fourier grid, with no zero padding. The background is a mean of
    equal-length noise periodograms at half-window spacing. A candidate
    interval needs at least two neighboring qualifying Fourier bins at
    the requested P/noise power ratio and 1% of the peak source power in
    the search limits. Select the interval with the largest integrated
    positive P surplus. A short source window may provide too little
    resolution to identify a passband. The power ratio is a screening
    criterion and carries no detection probability.

    The report contains ``status`` and, on success, ``low_hz`` and
    ``high_hz`` for the passband. The cutoffs bound the selected bins
    within ``limits_hz``. An optional ``min_bandwidth_hz`` imposes an
    additional required width.
    """
    config = _EffectiveBand(
        limits_hz=limits_hz,
        min_power_snr=min_power_snr,
        min_bandwidth_hz=min_bandwidth_hz,
    )
    report = _band_report(config, dt)
    if "status" in report:
        return report
    report["min_power_snr"] = float(min_power_snr)
    pulse, noise = np.asarray(pulse, float), np.asarray(noise, float)
    if any(x.ndim != 1 or not np.isfinite(x).all() for x in (pulse, noise)):
        return dict(report, status="invalid_samples")
    n = len(pulse)
    if n < 8 or len(noise) < n:
        return dict(report, status="insufficient_spectral_samples")
    resolution = 1.0 / (n * dt)
    report["frequency_resolution_hz"] = resolution
    report["signal_samples"] = n
    backgrounds = np.lib.stride_tricks.sliding_window_view(noise, n)[:: n // 2]
    report["noise_windows"] = len(backgrounds)
    frequency = rfftfreq(n, dt)
    low, high = config.limits_hz
    scope = (frequency >= low) & (frequency <= high)
    if scope.sum() < 2:
        return dict(report, status="insufficient_spectral_resolution")

    scale = max(np.max(abs(pulse)), np.max(abs(noise)))
    if scale == 0 or np.all(noise == noise[0]):
        return dict(report, status="flat_noise")
    taper = tukey(n, alpha=0.25)

    def power(values):
        return abs(rfft(detrend(values / scale, axis=-1) * taper, axis=-1)) ** 2

    p = power(pulse)
    q = power(backgrounds).mean(axis=0)
    if q.max() == 0:
        return dict(report, status="flat_noise")
    floor = max(p.max(), q.max()) * np.finfo(float).eps
    ratio = p / np.maximum(q, floor)
    good = np.flatnonzero(
        scope & (ratio >= min_power_snr) & (p >= 0.01 * p[scope].max())
    )
    runs = np.split(good, np.flatnonzero(np.diff(good) != 1) + 1)
    best = None
    for run in runs:
        if len(run) < 2:
            continue
        a = max(low, frequency[run[0]] - 0.5 * resolution)
        b = min(high, frequency[run[-1]] + 0.5 * resolution)
        if config.min_bandwidth_hz is not None and b - a < config.min_bandwidth_hz:
            continue
        score = float((p[run] - q[run]).sum())
        if best is None or score > best[0]:
            best = (score, a, b, run)
    if best is None:
        return dict(report, status="insufficient_spectral_support")

    _, a, b, selection = best
    return dict(
        report,
        status="ok",
        low_hz=float(a),
        high_hz=float(b),
        reliable_bins=len(selection),
        band_power_snr=float(
            p[selection].sum() / np.maximum(q[selection], floor).sum()
        ),
    )
