"""Public receiver-function QC contract and physical invariance tests."""

import json
from fractions import Fraction
from pathlib import Path

import numpy as np
import pytest

from mspasspy.algorithms.RFdeconProcessor import RFdecon
from mspasspy.algorithms.rf_quality import (
    RFQualityConfig,
    rf_hk_phase_scores,
    rf_hk_station_stack,
    rf_probe_response,
    rf_perturbation_symmetry,
    rf_quality,
    rf_stability,
    rf_template_scores,
    score_rf,
    select_receiver_functions,
)
from mspasspy.ccore.seismic import (
    Seismogram,
    SeismogramEnsemble,
    TimeReferenceType,
    TimeSeries,
)
from test_TimeDomainGIDDecon import _make_external_wavelet_3c_data


DT = 0.05
T0 = -10.0
TIMES = T0 + DT * np.arange(2601)


def pulse(center, width=0.20):
    return np.exp(-(((TIMES - center) / width) ** 2))


def clean_rf():
    """With clear direct P and both polarities of radial crustal phases."""
    return np.vstack(
        (
            0.04 * pulse(5.5),
            0.36 * pulse(5) - 0.22 * pulse(13) + 0.003 * pulse(-4),
            pulse(0),
        )
    )


def make_seismogram(samples, station, tref=TimeReferenceType.Relative):
    seis = Seismogram(samples.shape[1])
    seis.set_t0(T0)
    seis.set_dt(DT)
    seis.set_live()
    seis.tref = tref
    seis["sta"] = station
    np.asarray(seis.data)[:] = samples
    return seis


def assert_serializable(result):
    json.dumps(result, allow_nan=False)
    assert 0.0 <= result["score"] <= 1.0


def _radial_series(samples):
    trace = TimeSeries(len(samples))
    trace.set_t0(T0)
    trace.set_dt(DT)
    trace.tref = TimeReferenceType.Relative
    np.asarray(trace.data)[:] = samples
    trace.set_live()
    return trace


def test_hk_phase_scores_uses_signed_radial_and_physical_normalization():
    radial = np.zeros_like(TIMES)
    radial[np.searchsorted(TIMES, [0, 2, 6, 8, 65])] = [4, 2, 1, -3, 40]
    seismogram = make_seismogram(np.stack([100 + radial, radial, -radial]), "TRZ")
    for datum in (_radial_series(radial), seismogram):
        before = np.array(datum.data, copy=True)
        result = rf_hk_phase_scores(datum, 0.0, 10.0, 2.0, vp_km_s=5.0)
        assert result == pytest.approx(
            dict(
                score=0.475,
                ps=0.5,
                ppps=0.25,
                ppss=0.75,
                ps_lag_s=2.0,
                ppps_lag_s=6.0,
                ppss_lag_s=8.0,
                scale=4.0,
            )
        )
        np.testing.assert_array_equal(datum.data, before)


def test_hk_phase_scores_broadcasts_and_interpolates_with_nonzero_slowness():
    samples = TIMES + 10.0
    trace = _radial_series(samples)
    h = np.array([[22.0], [42.0]])
    kappa = np.array([1.7, 1.8, 1.9])
    p, vp = 0.06, 6.3
    result = rf_hk_phase_scores(trace, p, h, kappa, phase_weights=(2.0, 1.0, 0.5))
    qp = np.sqrt(vp**-2 - p**2)
    qs = np.sqrt((kappa / vp) ** 2 - p**2)
    lags = (h * (qs - qp), h * (qs + qp), 2 * h * qs)
    for label, lag, sign in zip(("ps", "ppps", "ppss"), lags, (1, 1, -1), strict=True):
        np.testing.assert_allclose(result[label + "_lag_s"], lag)
        np.testing.assert_allclose(result[label], sign * (lag + 10) / 55)
    np.testing.assert_allclose(
        result["score"], 2 * result["ps"] + result["ppps"] + 0.5 * result["ppss"]
    )
    assert result["scale"] == 55.0


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        ({"ray_parameter_s_km": -0.01}, "nonnegative"),
        ({"ray_parameter_s_km": 1 / 6.3}, "critical"),
        ({"ray_parameter_s_km": np.nan}, "finite"),
        ({"ray_parameter_s_km": False}, "finite"),
        ({"vp_km_s": 0}, "positive"),
        ({"thickness_km": [30.0, np.inf]}, "finite"),
        ({"thickness_km": 0}, "positive"),
        ({"vp_vs": 1}, "greater"),
        ({"vp_vs": np.ma.array([1.8], mask=True)}, "finite"),
        ({"thickness_km": [25, 30], "vp_vs": [1.6, 1.7, 1.8]}, "broadcast"),
        ({"phase_weights": [1, -1, 1]}, "nonnegative"),
        ({"phase_weights": [0, 0, 0]}, "positive total"),
        ({"normalization_window": (-11, 45)}, "recorded support"),
        ({"normalization_window": (-5.03, -5.02)}, "no recorded samples"),
        ({"thickness_km": 250}, "phase lags"),
    ],
)
def test_hk_phase_scores_rejects_invalid_models_and_windows(kwargs, reason):
    model = dict(ray_parameter_s_km=0.06, thickness_km=40, vp_vs=1.8)
    with pytest.raises(ValueError, match=reason):
        rf_hk_phase_scores(_radial_series(TIMES + 10), **(model | kwargs))


def test_hk_phase_scores_rejects_dead_absolute_and_unusable_waveforms():
    timeseries = _radial_series(np.zeros_like(TIMES))
    with pytest.raises(ValueError, match="nonzero"):
        rf_hk_phase_scores(timeseries, 0.0, 30, 1.8)
    np.asarray(timeseries.data)[0] = np.nan
    with pytest.raises(ValueError, match="finite waveform samples"):
        rf_hk_phase_scores(timeseries, 0.0, 30, 1.8)
    timeseries.tref = TimeReferenceType.UTC
    with pytest.raises(ValueError, match="P-relative"):
        rf_hk_phase_scores(timeseries, 0.0, 30, 1.8)
    timeseries.tref = TimeReferenceType.Relative
    timeseries.kill()
    with pytest.raises(ValueError, match="live"):
        rf_hk_phase_scores(timeseries, 0.0, 30, 1.8)


def test_clean_rf_matches_archive_and_seismogram_paths():
    samples = clean_rf()
    result = score_rf(samples, DT, T0)
    assert result == rf_quality(make_seismogram(samples, "CLEAN"))
    assert result["decision"] == "accept"
    assert result["reasons"] == []
    assert result["metrics"]["longitudinal_p_lag_s"] == pytest.approx(0.0)
    assert result["metrics"]["sv_negative_energy_fraction"] < 0.001
    assert_serializable(result)


@pytest.mark.parametrize("factor", [-100.0, 0.001, -1e-180, 1e180])
def test_common_gain_and_polarity_invariance(factor):
    samples = clean_rf()
    expected = score_rf(samples, DT, T0)
    result = score_rf(samples * factor, DT, T0)
    assert result["decision"] == expected["decision"]
    assert result["reasons"] == expected["reasons"]
    assert result["score"] == pytest.approx(expected["score"])
    assert_serializable(result)


def test_crustal_multiples_do_not_raise_quality_score():
    samples = clean_rf()
    larger_multiples = samples.copy()
    larger_multiples[1] += 9 * pulse(11) - 14 * pulse(15)
    expected = score_rf(samples, DT, T0)
    result = score_rf(larger_multiples, DT, T0)
    assert result["score"] <= expected["score"] + 1e-12
    assert result["decision"] == expected["decision"]


def test_timing_failure_is_reviewable():
    samples = clean_rf()
    samples[2] = pulse(1.4)
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "review"
    assert "misaligned_p_peak" in result["reasons"]
    assert result["metrics"]["longitudinal_p_lag_s"] == pytest.approx(1.4)
    assert_serializable(result)


def test_prearrival_leakage_is_reviewable():
    samples = clean_rf()
    samples[1] += 15.0 * pulse(-4)
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "review"
    assert "pre_event_sv_leakage" in result["reasons"]
    assert result["metrics"]["sv_negative_energy_fraction"] > 0.9
    assert_serializable(result)


@pytest.mark.parametrize("value", [np.nan, np.inf, -np.inf])
def test_nonfinite_sample_is_rejected_even_late_in_record(value):
    samples = clean_rf()
    samples[0, -1] = value
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "reject"
    assert result["reasons"]
    assert_serializable(result)


def test_masked_sample_is_rejected_even_when_underlying_value_is_finite():
    samples = np.ma.array(clean_rf(), mask=False)
    samples.mask[2, 198] = True
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "reject"
    assert "masked_waveform" in result["reasons"]
    assert_serializable(result)


def test_unmasked_array_works_like_an_ordinary_array():
    samples = clean_rf()
    masked_view = np.ma.array(samples, mask=False)
    assert score_rf(masked_view, DT, T0) == score_rf(samples, DT, T0)


@pytest.mark.parametrize(
    "samples, dt, t0",
    [
        (np.zeros(50), DT, T0),
        (np.zeros((2, 251)), DT, T0),
        (np.empty((3, 0)), DT, T0),
        (np.full((3, 251), "missing"), DT, T0),
        (np.ones((3, 251), dtype=complex), DT, T0),
        (clean_rf(), 0, T0),
        (clean_rf(), -DT, T0),
        (clean_rf(), np.nan, T0),
        (clean_rf(), DT, np.nan),
        (clean_rf(), DT, 2.0),
    ],
)
def test_bad_shape_type_or_grid_returns_serializable_rejection(samples, dt, t0):
    result = score_rf(samples, dt, t0)
    assert result["decision"] == "reject"
    assert result["reasons"]
    assert_serializable(result)


def test_zero_radial_rejected_even_with_clear_direct_p():
    samples = clean_rf()
    samples[1] = 0
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "reject"
    assert "zero_radial" in result["reasons"]


def test_required_windows_use_sample_support():
    samples = clean_rf()
    start = np.flatnonzero(TIMES >= -7.0)[0]
    cropped = score_rf(samples[:, start:], DT, TIMES[start])
    assert cropped["decision"] == "reject"
    assert "insufficient_time_support" in cropped["reasons"]

    stop = np.flatnonzero(TIMES >= 1.5)[0]
    cropped = score_rf(samples[:, :stop], DT, T0)
    assert cropped["decision"] == "reject"
    assert "insufficient_time_support" in cropped["reasons"]


def test_thresholds_are_explicit_and_can_change_decision():
    samples = clean_rf()
    samples[2] = pulse(0.65)
    assert score_rf(samples, DT, T0)["decision"] == "accept"
    result = score_rf(samples, DT, T0, config=RFQualityConfig(p_lag_max_s=0.5))
    assert result["decision"] == "review"
    assert result["configuration"]["p_lag_max_s"] == 0.5


def test_default_pre_event_test_is_independent_of_late_radial_scale():
    samples = clean_rf()
    samples[1] += 15.0 * pulse(-4)
    expected = score_rf(samples, DT, T0)
    samples[1] += 80.0 * pulse(13)
    result = score_rf(samples, DT, T0)
    assert result["decision"] == expected["decision"] == "review"
    assert result["metrics"]["sv_pre_event_rms_over_p_peak"] == pytest.approx(
        expected["metrics"]["sv_pre_event_rms_over_p_peak"]
    )


@pytest.mark.parametrize("cap_reason", ["max_iterations", "iteration_cap"])
def test_native_solver_diagnostics_are_visible(cap_reason):
    metrics = {
        "residual_energy_fraction": 0.99,
        "ns_gid_stop_reason": cap_reason,
        "ns_gid_converged": False,
    }
    result = score_rf(clean_rf(), DT, T0, solver_qc=metrics)
    assert result["decision"] == "review"
    assert result["reasons"]
    assert result["metrics"]["residual_energy_fraction"] == pytest.approx(0.99)
    assert result["metrics"]["solver_stop_reason"] == cap_reason
    assert result["metrics"]["solver_converged"] is False
    assert_serializable(result)


def test_missing_residual_is_optional():
    expected = score_rf(clean_rf(), DT, T0)
    assert expected["metrics"]["residual_energy_fraction"] is None
    assert score_rf(clean_rf(), DT, T0, solver_qc={}) == expected


@pytest.mark.parametrize("residual", [np.nan, np.inf, -1, False, "unknown"])
def test_invalid_provided_residual_is_flagged_for_review(residual):
    bad_qc = {"residual_energy_final_fraction": residual}
    result = score_rf(clean_rf(), DT, T0, solver_qc=bad_qc)
    assert result["metrics"]["residual_energy_fraction"] is None
    assert result["decision"] == "review"
    assert "invalid_solver_residual" in result["reasons"]
    assert_serializable(result)


def test_residual_qc_can_be_disabled_explicitly():
    result = score_rf(
        clean_rf(),
        DT,
        T0,
        solver_qc={"residual_energy_final_fraction": np.nan},
        config=RFQualityConfig(max_residual_energy_fraction=None),
    )
    assert result["decision"] == "accept"
    assert result["metrics"]["residual_energy_fraction"] is None


def test_native_solver_keys_take_priority_over_archive_aliases():
    result = score_rf(
        clean_rf(),
        DT,
        T0,
        solver_qc={
            "gid_stop_reason": "max_iterations",
            "stop_reason": "candidate_not_significant",
            "gid_converged": False,
            "converged": True,
            "residual_energy_final_fraction": 0.94,
            "residual_energy_fraction": 0.6,
        },
    )
    assert result["decision"] == "review"
    assert "solver_nonconvergence" in result["reasons"]
    assert "high_solver_residual" in result["reasons"]
    assert result["metrics"]["solver_stop_reason"] == "max_iterations"


def test_custom_solver_metadata_key_and_config_are_passed_through():
    data = make_seismogram(clean_rf(), "CUSTOM")
    metrics = {"residual_energy_fraction": 0.97}
    data["custom_solver_qc"] = metrics
    explicit = RFQualityConfig()
    result = rf_quality(data, solver_qc_key="custom_solver_qc", config=explicit)
    assert result == score_rf(clean_rf(), DT, T0, solver_qc=metrics, config=explicit)
    assert "RF_quality" not in data
    assert rf_quality(data)["metrics"]["residual_energy_fraction"] is None


@pytest.mark.parametrize("algorithm", ["ns_gid", "group_sparse"])
def test_archive_and_native_solver_qc_produce_equivalent_decision(algorithm):
    data = make_seismogram(clean_rf(), "NATIVE")
    data["RFdecon_properties"] = {
        "deconvolution_type": algorithm,
        "gid_stop_reason": "max_iterations",
        "gid_converged": False,
        "residual_energy_final_fraction": 0.94,
    }
    result = rf_quality(data)
    archive = score_rf(
        clean_rf(),
        DT,
        T0,
        solver_qc={
            "stop_reason": "max_iterations",
            "converged": False,
            "residual_energy_fraction": 0.94,
        },
    )
    assert result["decision"] == archive["decision"] == "review"
    assert result["reasons"] == archive["reasons"]
    for metric in (
        "residual_energy_fraction",
        "solver_stop_reason",
        "solver_converged",
    ):
        assert result["metrics"][metric] == archive["metrics"][metric]


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_rfdecon_output_passes_through_the_qc_entry_point(mode):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.002)
    # The external-wavelet fixture has no longitudinal direct P by default.
    samples = np.asarray(data.data)
    direct_p_index = int(round(-data.t0 / data.dt))
    wavelet_start = int(round(wavelet.t0 / wavelet.dt)) + direct_p_index
    samples[2, wavelet_start : wavelet_start + wavelet.npts] += np.asarray(wavelet.data)
    config = RFQualityConfig(pre_event_window=(-4.8, -2.5))
    pf = Path(__file__).resolve().parents[3] / "data/pf/FrequencyDomainGIDDecon.pf"
    receiver_function = RFdecon(
        data,
        alg="FrequencyDomainGID",
        pf=str(pf),
        deconvolution_type=mode,
        wavelet=wavelet,
    )
    assert receiver_function.live, [
        e.message for e in receiver_function.elog.get_error_log()
    ]
    native_qc = receiver_function["RFdecon_properties"]
    expected = score_rf(
        np.asarray(receiver_function.data),
        receiver_function.dt,
        receiver_function.t0,
        solver_qc=native_qc,
        config=config,
    )
    actual = rf_quality(receiver_function, config=config)
    assert actual == expected
    assert actual["decision"] in {"accept", "review"}
    assert actual["metrics"]["solver_stop_reason"] == native_qc["gid_stop_reason"]
    assert actual["metrics"]["residual_energy_fraction"] == pytest.approx(
        native_qc["residual_energy_final_fraction"]
    )
    assert_serializable(actual)
    ensemble = SeismogramEnsemble()
    ensemble.member.append(receiver_function)
    ensemble.set_live()
    selected = select_receiver_functions(
        ensemble, include=(actual["decision"],), config=config
    )
    assert len(selected.member) == 1
    assert selected.member[0]["RF_quality"] == actual
    assert "RF_quality" not in ensemble.member[0]


def test_dead_and_absolute_time_handled():
    data = make_seismogram(clean_rf(), "ABSOLUTE", TimeReferenceType.UTC)
    result = rf_quality(data)
    assert result["decision"] == "reject"
    assert result["reasons"]
    data = make_seismogram(clean_rf(), "DEAD")
    data.kill()
    result = rf_quality(data)
    assert result["decision"] == "reject"
    assert result["reasons"]
    assert_serializable(result)


def test_ensemble_selection_preserves_input_metadata_order_and_samples():
    clean = clean_rf()
    late = clean.copy()
    late[2] = pulse(1.4)
    zero = clean.copy()
    zero[1] = 0
    ensemble = SeismogramEnsemble()
    for samples, station in [
        (clean, "A"),
        (late, "R"),
        (zero, "B"),
        (clean, "C"),
    ]:
        ensemble.member.append(make_seismogram(samples, station))
    ensemble["collection"] = "keep"
    ensemble.set_live()
    selected = select_receiver_functions(ensemble)
    assert selected["collection"] == "keep"
    assert [data["sta"] for data in selected.member] == ["A", "C"]
    assert selected.live
    assert all(data["RF_quality"]["decision"] == "accept" for data in selected.member)
    assert all("RF_quality" not in data and data.live for data in ensemble.member)
    np.testing.assert_array_equal(np.asarray(selected.member[0].data), clean)
    np.asarray(selected.member[0].data)[:] = 0
    np.testing.assert_array_equal(np.asarray(ensemble.member[0].data), clean)

    audited = select_receiver_functions(
        ensemble, include=("reject", "review"), output_key="alternate_qc"
    )
    assert [data["sta"] for data in audited.member] == ["R", "B"]
    assert [data["alternate_qc"]["decision"] for data in audited.member] == [
        "review",
        "reject",
    ]
    assert all("alternate_qc" not in data for data in ensemble.member)


def test_empty_selection_and_invalid_include():
    ensemble = SeismogramEnsemble()
    ensemble.member.append(make_seismogram(clean_rf(), "A"))
    ensemble.set_live()
    selected = select_receiver_functions(ensemble, include=("reject",))
    assert len(selected.member) == 0
    assert not selected.live
    with pytest.raises(ValueError):
        select_receiver_functions(ensemble, include=("bad_value",))


def test_empty_ensemble_still_validates_solver_metadata_key():
    with pytest.raises(ValueError, match="solver_qc_key"):
        select_receiver_functions(SeismogramEnsemble(), solver_qc_key="")


def test_dead_ensemble_stays_dead_when_retaining_live_members():
    ensemble = SeismogramEnsemble()
    ensemble.member.append(make_seismogram(clean_rf(), "A"))
    ensemble.kill()
    selected = select_receiver_functions(ensemble)
    assert not selected.live
    assert len(selected.member) == 1
    assert selected.member[0].live
    assert selected.member[0]["RF_quality"]["decision"] == "accept"
    assert len(ensemble.member) == 1
    assert ensemble.member[0].live


def test_stability_distance_matches_independent_formula_and_threshold():
    a = np.array([0.23, -1.12, 0.0, 0.16, 0.8])
    b = np.array([0.12, -0.9, 0.24, 0.0, 0.6])
    expected = np.linalg.norm(a - b) / np.sqrt(
        (np.linalg.norm(a) ** 2 + np.linalg.norm(b) ** 2) / 2
    )
    result = rf_stability(a, b, max_distance=float(expected) + 0.01)
    assert result["distance"] == pytest.approx(expected)
    assert result["decision"] == "pass"
    assert result["reason"] is None
    reversed_result = rf_stability(b, a, max_distance=float(expected) - 0.01)
    assert reversed_result["distance"] == pytest.approx(expected)
    assert reversed_result["decision"] == "review"
    assert reversed_result["reason"] == "unstable_replicates"
    json.dumps(result, allow_nan=False)


@pytest.mark.parametrize("gain", [-5, 1e180, 1e-180])
def test_stability_distance_is_invariant_under_common_gain(gain):
    a = np.array([1.0, -2.0, 2.5])
    b = np.array([-0.1, -0.7, 3.2])
    assert rf_stability(gain * a, gain * b)["distance"] == pytest.approx(
        rf_stability(a, b)["distance"]
    )


def test_stability_compares_signed_amplitudes_without_tracewise_normalization():
    a = np.array([1.0, -2.0, 1.0, 0.0])
    assert rf_stability(a, a, max_distance=0.0)["decision"] == "pass"
    inverted = rf_stability(a, -a)
    assert inverted["distance"] == pytest.approx(2.0)
    assert inverted["decision"] == "review"
    assert rf_stability(a, -a, max_distance=2.0)["decision"] == "pass"
    assert rf_stability(a, 3 * a)["distance"] == pytest.approx(2 / np.sqrt(5))
    assert rf_stability(a, np.roll(a, 1))["distance"] > 0


@pytest.mark.parametrize(
    "a, b, reason",
    [
        ([1, 2, 3], [1, 2], "replicate_length_mismatch"),
        ([[1, 2]], [1, 2], "invalid_replicate_shape"),
        ([], [], "invalid_replicate_shape"),
        ([1j, 2j], [1, 2], "invalid_replicate_shape"),
        ([1, 2], [np.nan, 1], "nonfinite_replicate"),
        ([1, np.inf], [1, 2], "nonfinite_replicate"),
        ([1, 2], [0, 0], "zero_replicate"),
        ([0, 0], [0, 0], "zero_replicate"),
        (
            np.ma.array([1, 2], mask=[False, True]),
            [1, 2],
            "masked_replicate",
        ),
    ],
)
def test_stability_mark_unavailable_replicates_for_review(a, b, reason):
    result = rf_stability(a, b)
    assert result["decision"] == "review"
    assert result["distance"] is None
    assert result["reason"] == reason
    json.dumps(result, allow_nan=False)


@pytest.mark.parametrize("threshold", [-0.1, 2.1, np.nan, np.inf, True])
def test_stability_threshold_requires_a_finite_number_between_zero_and_two(threshold):
    with pytest.raises(ValueError):
        rf_stability([1, 2], [1, 2], max_distance=threshold)


def test_stability_upgrades_clean_rf_to_review_without_changing_waveform_score():
    samples = clean_rf()
    a = samples[1]
    expected = score_rf(samples, DT, T0)
    assert "stability" not in expected
    array_qc = score_rf(samples, DT, T0, replicates=(a, -a))
    native_qc = rf_quality(make_seismogram(samples, "STABILITY"), replicates=(a, -a))
    assert array_qc == native_qc
    assert array_qc["decision"] == "review"
    assert "unstable_replicates" in array_qc["reasons"]
    assert array_qc["score"] == expected["score"]
    assert array_qc["stability"] == rf_stability(a, -a)
    pass_qc = rf_quality(
        make_seismogram(samples, "STABILITY"),
        replicates=(a, a),
        max_stability_distance=0.0,
    )
    assert pass_qc["decision"] == expected["decision"]
    assert pass_qc["stability"]["distance"] == 0.0


def test_stability_cannot_restore_a_structurally_invalid_receiver_function():
    samples = clean_rf()
    result = score_rf(samples[:2], DT, T0, replicates=(samples[1], samples[1]))
    assert result["decision"] == "reject"
    assert "invalid_shape" in result["reasons"]


def add_coda(samples, amplitude):
    angles = (2.0 * np.pi / 4.0) * TIMES
    samples += (
        np.vstack((0.18 * np.cos(angles), 0.22 * np.cos(angles), 0.05 * np.sin(angles)))
        * amplitude
    )
    return samples


def test_abrupt_internal_three_component_zero_fill_is_reviewable():
    has_coda = add_coda(clean_rf(), (TIMES > 6).astype(float))
    filled = has_coda.copy()
    filled[:, (48.0 < TIMES) & (TIMES < 52.0)] = 0.0
    assert "possible_zero_fill" not in score_rf(has_coda, DT, T0)["reasons"]
    result = score_rf(filled, DT, T0)
    assert result["decision"] == "review"
    assert "possible_zero_fill" in result["reasons"]


def test_smooth_taper_over_internal_zero_gap_is_not_flagged():
    lower = np.clip((48.0 - TIMES) / 3.0, 0, 1)
    upper = np.clip((TIMES - 52.0) / 3.0, 0, 1)
    ramp = (1.0 - np.cos(np.pi * np.maximum(lower, upper))) / 2.0
    smooth = add_coda(clean_rf(), ramp * (TIMES > 6.0))
    result = score_rf(smooth, DT, T0)
    assert "possible_zero_fill" not in result["reasons"]
    assert result["decision"] == "accept"


def test_zero_fill_check_requires_a_long_simultaneous_gap():
    has_coda = add_coda(clean_rf(), (TIMES > 6).astype(float))
    one_component = has_coda.copy()
    one_component[0, (48.0 < TIMES) & (TIMES < 52.0)] = 0.0
    short_gap = has_coda.copy()
    short_gap[:, (48.0 < TIMES) & (TIMES < 48.5)] = 0.0
    for samples in (one_component, short_gap):
        result = score_rf(samples, DT, T0)
        assert result["decision"] == "accept"
        assert "possible_zero_fill" not in result["reasons"]


def test_isolated_causal_pulses_and_outer_padding_are_not_flagged():
    clean = clean_rf()
    extra = (TIMES > 72.0) & (TIMES < 74.0)
    clean[1, extra] = 0.83 * np.sin(np.pi * (TIMES[extra] - 72.0) / 2.0)
    clean[:, TIMES > 74] = 0.0
    assert "possible_zero_fill" not in score_rf(clean, DT, T0)["reasons"]

    taper = add_coda(clean_rf(), (TIMES > 6).astype(float))
    taper[:, TIMES > 90.0] = 0.0
    taper = np.pad(taper, ((0, 0), (20, 20)))
    result = score_rf(taper, DT, T0 - 20 * DT)
    assert "possible_zero_fill" not in result["reasons"]
    assert result["decision"] == "accept"


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"p_search_s": 10**400}, "p_search_s"),
        ({"p_lag_max_s": 2.0}, "p_lag_max_s"),
        ({"p_energy_halfwidth_s": 2.0}, "p_energy_halfwidth_s"),
        ({"min_p_energy_fraction": 1.1}, "min_p_energy_fraction"),
        ({"max_pre_event_rms_over_p_peak": 0.0}, "max_pre_event_rms_over_p_peak"),
        ({"max_residual_energy_fraction": -0.2}, "max_residual_energy_fraction"),
        ({"review_solver_nonconvergence": 1}, "review_solver_nonconvergence"),
        ({"pre_event_window": -7}, "two times"),
        ({"pre_event_window": (-8, np.inf)}, "finite real numbers"),
        ({"pre_event_window": (-7, -1)}, "precede the P search window"),
    ],
)
def test_invalid_config_validates_taxonomy_inputs(kwargs, message):
    with pytest.raises(ValueError, match=message):
        RFQualityConfig(**kwargs)


def test_invalid_public_argument_types_have_clear_errors():
    with pytest.raises(TypeError, match="config"):
        score_rf(clean_rf(), DT, T0, config={"p_search_s": 2.0})
    with pytest.raises(TypeError, match="Seismogram"):
        rf_quality(clean_rf())
    with pytest.raises(TypeError, match="SeismogramEnsemble"):
        select_receiver_functions([])
    with pytest.raises(ValueError, match="output_key"):
        select_receiver_functions(SeismogramEnsemble(), output_key="")


def test_corrupt_array_or_grid_is_rejected_without_propagating_numpy_errors():
    ragged = [[1.0], [1.0, 2.0], []]
    assert score_rf(ragged, DT, T0)["reasons"] == ["invalid_shape"]
    assert rf_stability(ragged, [1.0, 2.0])["reason"] == "invalid_replicate_shape"
    assert score_rf(clean_rf(), 1e308, T0)["reasons"] == ["invalid_time_axis"]
    assert score_rf(clean_rf(), 1.0, T0)["reasons"] == ["insufficient_time_support"]


def test_missing_longitudinal_arrival_is_distinct_from_zero_channel():
    samples = clean_rf()
    samples[2] = 0.0
    assert score_rf(samples, DT, T0)["reasons"] == ["zero_longitudinal"]
    samples[2, 399] = 1.0
    assert score_rf(samples, DT, T0)["reasons"] == ["missing_p_peak"]


def test_constant_or_saturated_rf_reports_specific_artifacts():
    samples = clean_rf()
    samples[1:] = 1.0
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "review"
    assert set(result["reasons"]) >= {
        "flat_longitudinal",
        "flat_radial",
        "clipped_p_peak",
        "low_p_concentration",
    }


def test_malformed_and_unregistered_replicates_are_visible_on_clean_rf():
    samples = clean_rf()
    tail = samples[1, 1:]
    result = score_rf(samples, DT, T0, replicates=(tail, tail))
    assert result["decision"] == "review"
    assert result["stability"]["reason"] == "replicate_length_mismatch"
    result = score_rf(samples, DT, T0, replicates=(tail,))
    assert result["decision"] == "review"
    assert result["stability"]["reason"] == "invalid_replicate_shape"


def test_archive_solver_convergence_string_is_supported():
    result = score_rf(clean_rf(), DT, T0, solver_qc={"converged": " FALSE "})
    assert result["decision"] == "review"
    assert result["metrics"]["solver_converged"] is False
    assert "solver_nonconvergence" in result["reasons"]


def test_undefined_pre_event_rms_for_incompatible_component_units_is_reviewable():
    samples = clean_rf()
    samples[2] *= 1e-300
    samples[1, TIMES < -2.5] *= 1e308
    result = score_rf(samples, DT, T0)
    assert "pre_event_sv_leakage" in result["reasons"]
    assert result["metrics"]["sv_pre_event_rms_over_p_peak"] is None
    assert_serializable(result)


def test_quiet_preevent_window_produces_numeric_zero():
    samples = clean_rf()
    samples[1, TIMES < 0] = 0.0
    result = score_rf(samples, DT, T0)
    assert result["decision"] == "accept"
    assert result["metrics"]["sv_pre_event_rms_over_p_peak"] == 0.0


def test_inconsistent_scalar_sample_count_and_native_storage_is_rejected():
    data = make_seismogram(clean_rf(), "BAD")
    data.data = Seismogram(data.npts - 1).data
    result = rf_quality(data)
    assert result["decision"] == "reject"
    assert result["reasons"] == ["invalid_shape"]


_PROBE_T0 = -0.013


def _probe_trace(values, three_components=False):
    if three_components:
        samples = np.vstack((5 + values, values, 2 - values))
        trace = make_seismogram(samples, "PROBE")
    else:
        trace = TimeSeries(len(values))
        trace.dt = DT
        trace.tref = TimeReferenceType.Relative
        trace.set_live()
        np.asarray(trace.data)[:] = values
    trace.t0 = _PROBE_T0
    return trace


@pytest.mark.parametrize("three_components", [False, True])
@pytest.mark.parametrize("scale", [1e-200, 1.0, 1e200])
def test_perturbation_symmetry_uses_baseline_and_closed_sv_window(
    three_components, scale
):
    b = np.array([5.0, 1.0, 2.0, 3.0])
    odd = np.array([9.0, 3.0, -3.0, 0.0])
    even = np.array([0.0, 4.0, 4.0, 8.0])
    traces = [
        _probe_trace(scale * x, three_components)
        for x in (b, b + odd + even, b - odd + even)
    ]
    w = (_PROBE_T0 + DT, _PROBE_T0 + 2 * DT)
    result = rf_perturbation_symmetry(*traces, window=w)
    assert result["npts"] == 2
    assert result["odd_rms"] / scale == pytest.approx(3.0)
    assert result["even_rms"] / scale == pytest.approx(4.0)
    assert result["even_fraction"] == pytest.approx(16 / 25)
    swap = rf_perturbation_symmetry(traces[0], traces[2], traces[1], window=w)
    assert swap == pytest.approx(result)
    json.dumps(result, allow_nan=False)


def test_perturbation_symmetry_handles_silent_and_invalid_probes():
    a = _probe_trace(np.ones(4))
    w = (_PROBE_T0, _PROBE_T0 + 3 * DT)
    silent = rf_perturbation_symmetry(a, a, a, window=w)
    assert silent["even_fraction"] is None
    assert silent["odd_rms"] == silent["even_rms"] == 0
    b = _probe_trace(np.zeros(4))
    assert rf_perturbation_symmetry(a, b, b, window=w)["even_fraction"] == 1
    c = _probe_trace(2 * np.ones(4))
    assert rf_perturbation_symmetry(a, b, c, window=w)["even_fraction"] == 0
    with pytest.raises(TypeError, match="three"):
        rf_perturbation_symmetry(a, b, _probe_trace(np.zeros(4), True), window=w)
    c.t0 += DT
    with pytest.raises(ValueError, match="identical"):
        rf_perturbation_symmetry(a, b, c, window=w)
    c.t0 = a.t0
    c.kill()
    with pytest.raises(ValueError, match="live"):
        rf_perturbation_symmetry(a, b, c, window=w)


@pytest.mark.parametrize("three_components", [False, True])
def test_probe_signed_gain_shape_error_even_contamination_and_native_clock(
    three_components,
):
    amplitude = 0.02
    reference = np.array([0.0, 1.0, 2.0, 0.0, 0.0])
    orthogonal = np.array([0.0, 2.0, -1.0, 0.0, 0.0])
    baseline = np.array([0.06, 0.01, 0.02, 0.05, 0.1])
    odd = -0.5 * reference + 0.25 * orthogonal
    even = 0.125 * reference
    traces = (
        _probe_trace(baseline, three_components),
        _probe_trace(baseline + amplitude * (odd + even), three_components),
        _probe_trace(baseline + amplitude * (-odd + even), three_components),
        _probe_trace(reference),
    )
    snapshots = [
        (np.asarray(trace.data).copy(), trace.t0, trace.dt) for trace in traces
    ]
    lower = _PROBE_T0 + DT
    upper = _PROBE_T0 + 3 * DT
    result = rf_probe_response(*traces, amplitude=amplitude, window=(lower, upper))
    assert result == pytest.approx(
        {
            "gain": -0.5,
            "relative_error": np.hypot(1.5, 0.25),
            "relative_even": 0.125,
            "npts": 3,
        }
    )
    assert type(result["npts"]) is int
    assert all(
        type(result[key]) is float
        for key in ("gain", "relative_error", "relative_even")
    )
    json.dumps(result, allow_nan=False)
    for trace, (data, t0, dt) in zip(traces, snapshots, strict=True):
        np.testing.assert_array_equal(trace.data, data)
        assert (trace.t0, trace.dt, trace.live) == (t0, dt, True)
    swapped = rf_probe_response(
        traces[0],
        traces[2],
        traces[1],
        traces[3],
        amplitude=amplitude,
        window=(lower, upper),
    )
    assert swapped["gain"] == pytest.approx(0.5)
    assert swapped["relative_even"] == pytest.approx(result["relative_even"])


@pytest.mark.parametrize("three_components", [False, True])
def test_one_sided_probe_distinguishes_opposite_slopes(three_components):
    h = np.array([0.0, 1.0, -2.0, 0.0])
    # The central gain is one even though the negative injection reverses.
    data = [_probe_trace(c * h, three_components) for c in (0.5, 0.875, 0.625)]
    args = dict(amplitude=0.125, window=(_PROBE_T0, _PROBE_T0 + 3 * DT))
    q = rf_probe_response(*data, _probe_trace(h), **args, one_sided=True)
    assert q["gain"] == pytest.approx(1.0)
    assert q["positive_gain"] == pytest.approx(3.0)
    assert q["negative_gain"] == pytest.approx(-1.0)
    assert q["relative_even"] == pytest.approx(2.0)
    swapped = rf_probe_response(
        data[0], data[2], data[1], _probe_trace(h), **args, one_sided=True
    )
    assert swapped["negative_gain"] == pytest.approx(-q["positive_gain"])
    assert swapped["positive_gain"] == pytest.approx(-q["negative_gain"])
    with pytest.raises(TypeError, match="boolean"):
        rf_probe_response(*data, _probe_trace(h), **args, one_sided="False")


def test_small_probe_slope_survives_large_opposite_side():
    h = np.ones(4)
    traces = [_probe_trace(c * h) for c in (0.0, 1.0, -1e20, 1.0)]
    q = rf_probe_response(
        *traces, amplitude=1.0, window=(_PROBE_T0, _PROBE_T0 + 3 * DT), one_sided=True
    )
    assert q["positive_gain"] == 1.0
    assert q["negative_gain"] == 1e20


@pytest.mark.parametrize("scale", [1.0, 1.0e-200, 1.0e200])
def test_probe_perfect_response_and_amplitude_units(scale):
    raw = scale * np.array([4.0, 1.0, -2.0, 3.0])
    reference = scale * np.array([0.0, 2.0, -3.0, 0.0])
    amplitude = 0.125
    result = rf_probe_response(
        _probe_trace(raw),
        _probe_trace(raw + amplitude * reference),
        _probe_trace(raw - amplitude * reference),
        _probe_trace(reference),
        amplitude=amplitude,
        window=(_PROBE_T0, _PROBE_T0 + 3 * DT),
    )
    assert result == pytest.approx(
        {"gain": 1.0, "relative_error": 0.0, "relative_even": 0.0, "npts": 4}, abs=1e-14
    )


def _probe_inputs():
    return [_probe_trace(np.array([0.0, 1.0, -2.0, 0.0])) for _ in range(4)]


@pytest.mark.parametrize("amplitude", [0, -1, np.inf, np.nan, True, "0.02"])
def test_probe_rejects_invalid_amplitude(amplitude):
    with pytest.raises(ValueError, match="amplitude"):
        rf_probe_response(*_probe_inputs(), amplitude=amplitude, window=(0.0, 0.1))


@pytest.mark.parametrize(
    "window",
    [None, (0.0,), (0.1, 0.0), (np.nan, 0.02), (-0.02, 0.1), (0.1, 0.2), (0.0, 0.02)],
)
def test_probe_rejects_invalid_window(window):
    with pytest.raises(ValueError, match="window"):
        rf_probe_response(*_probe_inputs(), amplitude=0.02, window=window)


@pytest.mark.parametrize(
    "key,value", [("t0", _PROBE_T0 + 1e-4), ("dt", 0.06), ("npts", 3)]
)
def test_probe_rejects_mismatched_sample_grid(key, value):
    traces = _probe_inputs()
    setattr(traces[2], key, value)
    with pytest.raises(ValueError, match="identical"):
        rf_probe_response(*traces, amplitude=0.02, window=(0.0, 0.1))


def test_probe_rejects_mixed_waveform_types_and_seismogram_reference():
    baseline, p, m, h = _probe_inputs()
    seis = _probe_trace(np.ones(4), three_components=True)
    with pytest.raises(TypeError, match="share a waveform type"):
        rf_probe_response(baseline, seis, m, h, amplitude=0.02, window=(0.0, 0.1))
    with pytest.raises(TypeError, match="reference"):
        rf_probe_response(baseline, p, m, seis, amplitude=0.02, window=(0.0, 0.1))


def test_probe_rejects_dead_nonrelative_nonfinite_and_zero_reference():
    for change, explanation in (
        (lambda trace: trace.kill(), "live and P-relative"),
        (
            lambda trace: setattr(trace, "tref", TimeReferenceType.UTC),
            "live and P-relative",
        ),
        (lambda trace: np.asarray(trace.data).__setitem__(0, np.nan), "finite sample"),
        (lambda trace: np.asarray(trace.data).__setitem__(slice(1, 3), 0.0), "nonzero"),
    ):
        traces = _probe_inputs()
        change(traces[-1])
        with pytest.raises(ValueError, match=explanation):
            rf_probe_response(*traces, amplitude=0.02, window=(0.0, 0.1))


def test_probe_rejects_overflow_in_signed_response():
    traces = _probe_inputs()
    np.asarray(traces[1].data)[1] = np.finfo(float).max
    with pytest.raises(ValueError, match="overflow"):
        rf_probe_response(*traces, amplitude=0.02, window=(0.0, 0.1))


@pytest.mark.parametrize(
    "t0, dt, window, expected_npts",
    [
        (0.0, 0.1, (0.3, 0.3), 1),
        (0.0, 0.1, (0.1, 0.3), 3),
        (0.0, 0.1, (0.1, 0.3 - 1e-10), 2),
        (0.0, 0.1, (0.1 + 1e-10, 0.3), 2),
        (-0.3, 0.1, (0.0, 0.0), 1),
    ],
)
def test_probe_window_includes_only_closed_bounds_with_roundoff(
    t0, dt, window, expected_npts
):
    traces = [_probe_trace(np.ones(4)) for _ in range(4)]
    for trace in traces:
        trace.t0 = t0
        trace.dt = dt
    result = rf_probe_response(*traces, amplitude=Fraction(1, 50), window=window)
    assert result == pytest.approx(
        {
            "gain": 0.0,
            "relative_error": 1.0,
            "relative_even": 0.0,
            "npts": expected_npts,
        }
    )


def test_probe_window_tolerance_is_bounded_for_small_sample_intervals():
    traces = [_probe_trace(np.ones(4)) for _ in range(4)]
    for trace in traces:
        trace.t0 = 0.0
        trace.dt = 1e-12
    with pytest.raises(ValueError, match="window must contain a sample"):
        rf_probe_response(*traces, amplitude=0.02, window=(1.001e-12, 1.001e-12))


@pytest.mark.parametrize("three_components", [False, True])
@pytest.mark.parametrize("scale", [1.0e-200, 1.0, 1.0e200])
def test_fixed_template_contrast_sign_scale_and_clock(three_components, scale):
    wave = _probe_trace(scale * np.array([99.0, -3.0, 4.0, 99.0]), three_components)
    first = _probe_trace(scale * np.array([0.0, 1.0, 0.0, 0.0]))
    second = _probe_trace(scale * np.array([0.0, 0.0, 2.0, 0.0]))
    bounds = (_PROBE_T0 + DT, _PROBE_T0 + 2 * DT)
    original = np.array(wave.data)
    out = rf_template_scores(wave, first, second, window=bounds)
    assert out["npts"] == 2 and not out["zero_energy"]
    assert out["template_cosine"] == 0
    assert out["coefficients"] == pytest.approx([-3.0, 2.0])
    assert out["explained_fractions"] == pytest.approx([0.0, 0.64])
    assert out["contrast"] == pytest.approx(0.64)
    reverse = rf_template_scores(wave, second, first, window=bounds)
    assert reverse["contrast"] == pytest.approx(-0.64)
    np.testing.assert_array_equal(wave.data, original)
    json.dumps(out, allow_nan=False)


def test_perfect_paired_response_can_favor_wrong_single_rf_model():
    t = _PROBE_T0 + np.arange(301) * DT

    def shaped(delay):
        u = (np.pi * 0.125 * (t - delay)) ** 2
        return (1 - 2 * u) * np.exp(-u)

    a, b = shaped(7.0), shaped(8.0)
    # Common background cancels exactly in the paired change.
    background = 2 * a
    frames = [_probe_trace(background + v) for v in (a, b, 2 * a - b)]
    bounds = (0.0, 14.0)
    probe = rf_probe_response(
        *frames, _probe_trace(b - a), amplitude=1.0, window=bounds
    )
    assert probe["gain"] == pytest.approx(1.0)
    assert probe["relative_error"] < 1.0e-12
    result = rf_template_scores(
        frames[1], _probe_trace(a), _probe_trace(b), window=bounds
    )
    assert 0.5 < result["template_cosine"] < 0.8
    assert result["contrast"] < 0.0


def test_template_scores_silence_degeneracy_and_bad_inputs():
    y = _probe_trace(np.zeros(4))
    a = _probe_trace(np.ones(4))
    args = dict(window=(0.0, 0.1))
    result = rf_template_scores(y, a, a, **args)
    assert result["zero_energy"] and result["contrast"] == 0.0
    assert result["template_cosine"] == pytest.approx(1.0)
    assert result["explained_fractions"] == [0.0, 0.0]
    with pytest.raises(ValueError, match="nonzero"):
        rf_template_scores(a, a, y, **args)
    with pytest.raises(TypeError, match="TimeSeries"):
        rf_template_scores(a, a, _probe_trace(np.ones(4), True), **args)
    with pytest.raises(ValueError, match="support"):
        rf_template_scores(a, a, a, window=(-2.0, 2.0))
    y.t0 += 0.001
    with pytest.raises(ValueError, match="identical"):
        rf_template_scores(a, y, a, **args)
    y.kill()
    with pytest.raises(ValueError, match="live"):
        rf_template_scores(y, a, a, **args)


@pytest.mark.parametrize("three", [False, True])
def test_station_hk_holds_out_complete_families_before_sampling(three):
    from bson import ObjectId
    from mspasspy.ccore.seismic import TimeSeriesEnsemble

    ensemble = (SeismogramEnsemble if three else TimeSeriesEnsemble)(6)
    station = ObjectId()
    held = ObjectId()
    for i, family in enumerate(["a", "a", 2, held, held, "dead"]):
        x = pulse(0) + 0.4 * pulse(4 + i)
        trace = (
            make_seismogram(np.stack([x * 10, x, -x]), "A")
            if three
            else _radial_series(x)
        )
        trace["site_id"] = station
        trace["family"] = family
        if i < 3:
            trace["p"] = 0.05 + i * 0.001
        else:
            np.asarray(trace.data)[:] = np.nan
        if i == 5:
            trace.kill()
        ensemble.member.append(trace)
    ensemble.set_live()
    h = np.arange(25.0, 46.0)
    k = np.arange(1.6, 1.91, 0.01)
    q = rf_hk_station_stack(
        ensemble,
        h,
        k,
        station_key="site_id",
        family_key="family",
        ray_parameter_key="p",
        exclude_family=held,
    )
    parts = [
        rf_hk_phase_scores(
            ensemble.member[i], 0.05 + i * 0.001, h[:, None], k[None, :]
        )["score"]
        for i in range(3)
    ]
    np.testing.assert_allclose(
        q["score"], 0.25 * parts[0] + 0.25 * parts[1] + 0.5 * parts[2]
    )
    assert q["family_count"] == 2
    assert q["used_indices"] == [0, 1, 2] and q["excluded_indices"] == [3, 4]
    assert q["dead_indices"] == [5] and ensemble.member[5].dead()
    assert q["maximum"] == q["score"].max()
    assert np.isnan(
        ensemble.member[3].data[0, 0] if three else ensemble.member[3].data[0]
    )


def test_station_hk_flags_boundary_ties_and_checks_membership():
    ensemble = SeismogramEnsemble(2)
    for i in range(2):
        trace = make_seismogram(np.ones((3, len(TIMES))), "S")
        trace["family"] = i
        trace["p"] = 0.055
        ensemble.member.append(trace)
    ensemble.set_live()
    kw = dict(station_key="sta", family_key="family", ray_parameter_key="p")
    h = [30, 35, 40]
    k = [1.6, 1.7, 1.8]
    a = rf_hk_station_stack(ensemble, h, k, **kw)
    assert a["tied"] and a["boundary"]
    assert (a["thickness_km"], a["vp_vs"]) == (30, 1.6)
    with pytest.raises(ValueError, match="strictly increasing"):
        rf_hk_station_stack(ensemble, h[::-1], k, **kw)
    with pytest.raises(ValueError, match="did not match"):
        rf_hk_station_stack(ensemble, h, k, exclude_family="unknown", **kw)
    with pytest.raises(ValueError, match="two retained"):
        rf_hk_station_stack(ensemble, h, k, exclude_family=0, **kw)
    with pytest.raises(ValueError, match="missing ray parameter"):
        rf_hk_station_stack(ensemble, h, k, **(kw | {"ray_parameter_key": "missing"}))
    ensemble.member[1]["sta"] = "OTHER"
    with pytest.raises(ValueError, match="same station"):
        rf_hk_station_stack(ensemble, h, k, **kw)
    ensemble.kill()
    with pytest.raises(ValueError, match="live"):
        rf_hk_station_stack(ensemble, h, k, **kw)
