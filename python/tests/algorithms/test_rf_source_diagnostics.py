import json

import numpy as np
import pytest

from mspasspy.algorithms.rf_quality import rf_quality, score_rf
from test_rf_quality import DT, T0, clean_rf, make_seismogram, pulse


KEYS = (
    "longitudinal_global_peak_lag_s",
    "longitudinal_p_to_global_peak",
    "longitudinal_global_peak_sign",
)


def diagnostics(report):
    json.dumps(report, allow_nan=False)
    return tuple(report["metrics"][key] for key in KEYS)


@pytest.mark.parametrize("sign", [1, -1])
def test_late_global_peak_reports_station_quality_without_changing_triage(sign):
    samples = clean_rf()
    baseline = score_rf(samples, DT, T0)
    samples[2] += sign * 4 * pulse(41.5)
    station = make_seismogram(samples, "TEST")
    scored = rf_quality(station)
    assert scored == score_rf(samples, DT, T0)
    assert diagnostics(scored) == (41.5, 0.25, sign)
    assert scored["metrics"]["longitudinal_p_lag_s"] == 0.0
    for key in ("score", "decision", "reasons"):
        assert scored[key] == baseline[key]


@pytest.mark.parametrize("first", [0, 10])
def test_self_response_on_exact_migration_window(first):
    migration_samples = clean_rf()
    full_samples = np.pad(migration_samples, ((0, 0), (0, 1400)))
    late_lag = 135.0
    late_index = round((late_lag - T0) / DT)
    full_samples[2, late_index] = -4.0

    full_report = score_rf(full_samples, DT, T0)
    migration_report = score_rf(
        full_samples[:, first : migration_samples.shape[1]], DT, T0 + first * DT
    )

    assert diagnostics(full_report) == (late_lag, 0.25, -1)
    assert diagnostics(migration_report) == (0.0, 1.0, 1)
    for report in (full_report, migration_report):
        assert report["metrics"]["longitudinal_p_lag_s"] == pytest.approx(0.0)
    for key in ("score", "decision", "reasons"):
        assert full_report[key] == migration_report[key]


def test_tied_global_peaks_use_nearest_zero():
    samples = clean_rf()
    samples[2, 80] = -3.0  # -6 s
    samples[2, 260] = 3.0  # +3 s
    samples[2, 400] = -3.0  # +10 s
    assert diagnostics(score_rf(samples, DT, T0)) == (3.0, 1 / 3, 1)
    samples[2, 160] = -3.0  # -2 s
    assert diagnostics(score_rf(samples, DT, T0)) == (-2.0, 1.0, -1)


def test_missing_p_window_peak_reports_zero_ratio():
    samples = clean_rf()
    samples[2] = 0.0
    samples[2, 400] = -1.0
    report = score_rf(samples, DT, T0)
    assert diagnostics(report) == (10.0, 0.0, -1)
    assert report["reasons"] == ["missing_p_peak"]


def test_global_peak_survives_unavailable_windows():
    samples = clean_rf()
    samples[2] -= 4 * pulse(41.5)
    samples = samples[:, 260:]
    report = score_rf(samples, DT, T0 + 260 * DT)
    assert diagnostics(report) == (41.5, None, -1)
    assert report["reasons"] == ["insufficient_time_support"]


@pytest.mark.parametrize("value", [np.nan, np.inf, -np.inf])
def test_nonfinite_waveform_leaves_diagnostics_unavailable(value):
    samples = clean_rf()
    samples[2, 400] = value
    report = score_rf(samples, DT, T0)
    assert diagnostics(report) == (None, None, None)
    assert report["reasons"] == ["nonfinite_waveform"]


def test_zero_longitudinal_and_invalid_grid_are_unavailable():
    samples = clean_rf()
    assert diagnostics(score_rf(samples, np.nan, T0)) == (None, None, None)
    samples[2] = 0.0
    report = score_rf(samples, DT, T0)
    assert diagnostics(report) == (None, None, None)
    assert report["reasons"] == ["zero_longitudinal"]


@pytest.mark.parametrize("gain", [1e-307, -1e-307, 2e307, -2e307])
def test_common_gain_in_extreme_range(gain):
    samples = clean_rf()
    samples[2] -= 4 * pulse(41.5)
    baseline = score_rf(samples, DT, T0)
    scaled = score_rf(gain * samples, DT, T0)
    assert diagnostics(scaled) == (41.5, 0.25, (-1 if gain > 0 else 1))
    assert scaled["score"] == pytest.approx(baseline["score"])
    assert scaled["decision"] == baseline["decision"]
    assert scaled["reasons"] == baseline["reasons"]
