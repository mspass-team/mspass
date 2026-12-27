#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import pytest
import numpy as np
import pickle
import cloudpickle
from pathlib import Path

from mspasspy.ccore.algorithms.basic import TimeWindow
from mspasspy.ccore.algorithms.deconvolution import FrequencyDomainGIDDecon
from mspasspy.ccore.utility import ErrorSeverity, Metadata, MsPASSError, pfread
from mspasspy.ccore.seismic import DoubleVector, PowerSpectrum, Seismogram, TimeSeries
from mspasspy.algorithms.FrequencyDomainGIDDecon import FrequencyDomainGIDRFDecon
from mspasspy.algorithms.window import WindowData

from test_TimeDomainGIDDecon import (
    _assert_actual_and_output_shaping_are_distinct,
    _assert_external_wavelet_wrapper_error_contract,
    _assert_external_timeseries_time_coordinate_guards,
    _assert_auto_wavelet_window_rejection,
    _assert_gid_constructor_metadata_compatibility,
    _assert_gid_constructor_rejects_oversized_window_without_allocation,
    _assert_direct_gid_load_guards,
    _assert_zero_residual_is_rejected,
    _assert_nonfinite_analysis_residual_is_rejected,
    _assert_nonfinite_noise_inputs_are_rejected,
    _assert_nonfinite_noise_spectra_are_rejected,
    _assert_two_sample_analysis_candidate_exhaustion_control_flow,
    _assert_fd_zero_amplitude_candidates,
    _assert_timeseries_alias,
    _assert_cnr_resizes_for_external_inputs,
    _assert_group_sparse_disabled_qc,
    _assert_group_sparse_qc,
    _assert_group_sparse_explicit_lambda_normalized_domain,
    _assert_group_sparse_empirical_threshold_can_be_disabled,
    _assert_single_spike_recovery,
    _assert_single_penalty_footprint,
    _assert_valid_rf,
    _make_external_noise,
    _make_external_noise_spectrum,
    _make_external_wavelet_3c_data,
    _make_gid_test_data,
    _make_long_window_gid_data,
    _make_single_spike_convolution_data,
    _ns_gid_pf,
    _pf_with_short_decon_window,
    _long_window_gid_pf,
    _assert_shipped_default_long_window_result,
    _shipped_default_long_window_gid_pf,
    _assert_long_window_gid_result,
    _assert_generic_residual_rms_qc,
    _assert_least_square_raw_gain_damping_invariance,
    _assert_legacy_eq15_accepts_decreasing_before_global_stop,
    _assert_legacy_eq15_counter_skips_preceding_stop,
    _assert_legacy_eq15_does_not_scan_past_global_floor,
    _assert_legacy_eq15_strict_equality_boundary,
    _assert_unprocessed_residual_rms_fraction_is_undefined,
    _assert_candidate_significance_filter_contract,
    _assert_late_component_energy_does_not_change_auto_wavelet,
    _assert_late_sparse_support,
    _assert_all_leaf_physical_lag_alignment,
    _assert_controlled_external_alignment,
    _assert_group_sparse_boundary_support,
    _assert_shipped_default_recovers_weak_conversion,
    _assert_missing_peak_sigma_uses_shipped_fallback,
    _assert_quantized_nonzero_noise_uses_sigma_fallback,
    _assert_invalid_sigma_threshold_product_is_rejected,
    _assert_mantle_profile_weak_and_noise_control,
    _assert_internal_external_wavelet_equivalence,
    _assert_ridge_refit_reports_final_residual_state,
    _assert_terminal_refit_final_noise_floor_canonicalization,
    _assert_final_refit_audit_does_not_bypass_first_floor,
    _assert_final_refit_reopens_candidate_significance,
    _assert_ns_fractional_floor_uses_pre_refit_candidate,
    _assert_ns_default_ridge_candidate_trace,
    _assert_residual_rms_stop_is_noise_length_stable,
    _assert_ns_terminal_trace_controls,
    _assert_wavelet_start_invariant_sparse_timing,
    _pf_with_mode,
    _replace_gid_deconvolution_type,
)


def _distributed_roundtrip(obj):
    distributed_protocol = pytest.importorskip("distributed.protocol")
    header, frames = distributed_protocol.serialize(obj)
    return distributed_protocol.deserialize(header, frames)


def _run_frequency_gid(data, pf):
    engine = FrequencyDomainGIDDecon(pf)
    return FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        return_wavelet=True,
    )


def test_FrequencyDomainGIDDecon_binding_and_wrapper():
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)

    rf, actual_output, output_shaping_wavelet = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
        return_wavelet=True,
    )

    _assert_valid_rf(rf)
    assert isinstance(actual_output, TimeSeries)
    assert isinstance(output_shaping_wavelet, TimeSeries)
    # Exercise the bound C++ methods directly, rather than only the wrapper.
    direct_actual_output = engine.actual_output()
    direct_output_shaping_wavelet = engine.output_shaping_wavelet()
    direct_ideal_output = engine.ideal_output()
    direct_resolution_kernel = engine.resolution_kernel()
    assert isinstance(direct_actual_output, TimeSeries)
    assert isinstance(direct_output_shaping_wavelet, TimeSeries)
    assert isinstance(direct_ideal_output, TimeSeries)
    assert isinstance(direct_resolution_kernel, TimeSeries)
    _assert_timeseries_alias(direct_ideal_output, direct_output_shaping_wavelet)
    _assert_timeseries_alias(direct_resolution_kernel, direct_actual_output)
    for direct, wrapped in (
        (direct_actual_output, actual_output),
        (direct_output_shaping_wavelet, output_shaping_wavelet),
    ):
        assert direct.live
        assert direct.npts == wrapped.npts
        assert direct.t0 == pytest.approx(wrapped.t0)
        assert direct.dt == pytest.approx(wrapped.dt)
        assert direct.tref == wrapped.tref
        assert np.allclose(np.asarray(direct.data), np.asarray(wrapped.data))
    assert isinstance(
        WindowData(
            direct_actual_output,
            direct_actual_output.t0,
            direct_actual_output.endtime(),
        ),
        TimeSeries,
    )
    assert isinstance(
        WindowData(
            direct_output_shaping_wavelet,
            direct_output_shaping_wavelet.t0,
            direct_output_shaping_wavelet.endtime(),
        ),
        TimeSeries,
    )
    assert actual_output.live
    assert output_shaping_wavelet.live
    _assert_actual_and_output_shaping_are_distinct(
        actual_output, output_shaping_wavelet
    )
    assert rf.is_defined("FrequencyDomainGIDDecon_properties")
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["decon_operator"] == "FrequencyDomainGIDDecon"
    assert qc["decon_processed"]
    assert qc["gid_processed"]
    assert qc["gid_stop_reason"] in {
        "converged",
        "fractional_improvement_floor",
        "max_iterations",
        "no_acceptable_candidate",
        "no_valid_candidate",
        "residual_ratio_floor",
    }
    assert qc["gid_stop_reason"] != "post_refit_significant_candidate_remaining"
    assert qc["gid_penalty_function"] == "adaptive_memory"
    assert qc["gid_penalty_scale_factor"] == pytest.approx(0.35)
    assert qc["gid_penalty_width"] == 5
    assert qc["gid_penalty_effective_width"] >= 1
    assert qc["gid_adaptive_penalty_enabled"]
    assert qc["gid_penalty_last_immediate_strength"] == pytest.approx(
        qc["gid_penalty_last_confidence"]
    )
    assert qc["gid_penalty_last_decay_factor"] == pytest.approx(
        qc["gid_penalty_last_confidence"] * qc["gid_penalty_last_specificity"]
    )
    assert qc["iteration_count"] > 0
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]
    assert qc["gid_actual_o_fir_npts"] > 0
    assert 0 <= qc["gid_actual_o_fir_zero_lag_index"] < qc["gid_actual_o_fir_npts"]
    assert qc["gid_actual_o_fir_peak_normalized"]
    assert qc["gid_actual_o_fir_npts"] <= actual_output.npts
    lag_weights = np.asarray(engine.lag_weight_vector())
    assert lag_weights.size > 0
    assert np.isfinite(lag_weights).all()
    assert 0.0 <= lag_weights.min() <= lag_weights.max() <= 1.0
    assert qc["lag_weight_Linf_final"] == pytest.approx(float(np.max(lag_weights)))
    assert qc["lag_weight_L2_final"] == pytest.approx(
        float(np.linalg.norm(lag_weights))
    )


def test_FrequencyDomainGIDDecon_long_analysis_uses_short_wavelet_and_full_noise(
    tmp_path,
):
    """Regression for the historical long-noise FFT-buffer exception."""
    data = _make_long_window_gid_data()
    engine = FrequencyDomainGIDDecon(
        _long_window_gid_pf(
            tmp_path,
            "FrequencyDomainGIDDecon.pf",
        )
    )
    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    _assert_long_window_gid_result(rf, rf["FrequencyDomainGIDDecon_properties"])
    _assert_late_sparse_support(engine)


def test_FrequencyDomainGIDDecon_auto_wavelet_ignores_late_component_energy(
    tmp_path,
):
    _assert_late_component_energy_does_not_change_auto_wavelet(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_wavelet_start_preserves_sparse_arrival_times(
    tmp_path,
):
    _assert_wavelet_start_invariant_sparse_timing(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_residual_rms_stop_is_noise_length_stable(
    tmp_path,
):
    _assert_residual_rms_stop_is_noise_length_stable(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_ns_terminal_trace_controls(tmp_path):
    _assert_ns_terminal_trace_controls(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_all_leaves_preserve_physical_lag_support(
    tmp_path,
):
    _assert_all_leaf_physical_lag_alignment(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_controlled_external_source_alignment(tmp_path):
    _assert_controlled_external_alignment(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_group_sparse_boundary_support(tmp_path):
    _assert_group_sparse_boundary_support(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_FrequencyDomainGIDDecon_long_source_with_newly_observed_tail(tmp_path, mode):
    """A longer analysis window distinguishes a source replica from a conversion."""
    dt, start, output_end = 0.05, -40.0, 24.0
    short_end, conversion_lag, echo_delay = 15.0, 12.0, 7.0
    coefficient, echo_scale = -0.7, 0.45

    def wavelet(time):
        def pulse(x):
            return np.exp(-0.5 * (x / dt) ** 2)

        return pulse(time) + echo_scale * pulse(time - echo_delay)

    t = start + dt * np.arange(round((output_end - start) / dt) + 1)
    source_t0, source_end = -5.0, 10.0
    source_time = source_t0 + dt * np.arange(round((source_end - source_t0) / dt) + 1)
    source = TimeSeries(source_time.size)
    source.set_t0(source_t0)
    source.set_dt(dt)
    source.set_live()
    source.data = DoubleVector(wavelet(source_time))

    complete = Seismogram(t.size)
    complete.set_t0(start)
    complete.set_dt(dt)
    complete.set_live()
    samples = np.asarray(complete.data)
    pre = t < -7.0
    samples[:, pre] = np.random.default_rng(833).normal(0.0, 2e-4, (3, pre.sum()))
    samples[2, ~pre] = wavelet(t[~pre])
    samples[1, ~pre] = coefficient * wavelet(t[~pre] - conversion_lag)
    withheld = Seismogram(complete)
    np.asarray(withheld.data)[1, t > short_end] = 0.0

    pf_name = "FrequencyDomainGIDDecon.pf"
    branch = "frequency_domain_gid_deconvolution"
    base = _replace_gid_deconvolution_type(
        (Path("data/pf") / pf_name).read_text(), branch, mode
    )
    base = base.replace(
        "full_data_window_end 20.0", f"full_data_window_end {output_end}"
    )
    base = base.replace("wavelet_window_end 20.0", f"wavelet_window_end {source_end}")
    if mode == "group_sparse":
        base = base.replace(
            "group_sparse_output_mode refit", "group_sparse_output_mode penalized"
        )
        base = base.replace("group_sparse_lambda 0.0", "group_sparse_lambda 0.001")
        base = base.replace(
            "group_sparse_tolerance 1.0e-4", "group_sparse_tolerance 1.0e-8"
        )
    late_coefficients = {}
    for name, datum, end in (
        ("short", complete, short_end),
        ("withheld", withheld, output_end),
        ("observed", complete, output_end),
    ):
        path = tmp_path / f"{name}.pf"
        path.write_text(
            base.replace(
                "deconvolution_data_window_end 20.0",
                f"deconvolution_data_window_end {end}",
            )
        )
        engine = FrequencyDomainGIDDecon(pfread(str(path)))
        rf = FrequencyDomainGIDRFDecon(
            datum,
            engine,
            signal_window=TimeWindow(-8.0, output_end),
            noise_window=TimeWindow(-35.0, -7.0),
            external_wavelet=source,
        )
        assert rf.live
        qc = rf["FrequencyDomainGIDDecon_properties"]
        assert qc["gid_analysis_samples"] == round((end + 5) / dt) + 1
        assert qc["gid_wavelet_samples"] == source.npts
        if mode == "group_sparse":
            assert qc["group_sparse_output_mode"] == "penalized"

        sparse = engine.sparse_output()
        sv = np.asarray(sparse.data)[1]
        conversion = sparse.sample_number(conversion_lag)
        actual = conversion + np.argmax(np.abs(sv[conversion - 5 : conversion + 6])) - 5
        assert sparse.time(actual) == pytest.approx(conversion_lag, abs=dt / 2)
        assert sv[actual] == pytest.approx(coefficient, abs=0.12)
        late = sparse.sample_number(conversion_lag + echo_delay)
        neighborhood = sv[late - 4 : late + 5]
        late_coefficients[name] = neighborhood[np.argmax(np.abs(neighborhood))]

    # Only the full analysis admits a spike here. Zero observations require
    # a compensating positive spike, whereas the prescribed source accounts
    # for most of the observed negative replica without a second conversion.
    unmodeled_echo = abs(coefficient) * echo_scale
    assert late_coefficients["short"] == 0.0
    assert late_coefficients["withheld"] > 0.5 * unmodeled_echo
    assert abs(late_coefficients["observed"]) < unmodeled_echo / 3


def test_FrequencyDomainGIDDecon_shipped_defaults_recover_weak_conversion():
    _assert_shipped_default_recovers_weak_conversion(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
    )


def test_FrequencyDomainGIDDecon_missing_peak_sigma_uses_shipped_fallback(tmp_path):
    _assert_missing_peak_sigma_uses_shipped_fallback(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_quantized_nonzero_noise_uses_sigma_fallback(tmp_path):
    _assert_quantized_nonzero_noise_uses_sigma_fallback(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )


@pytest.mark.parametrize(
    "multiplier,empirical_enabled,noise_value",
    [
        ("1.0e-323", False, 0.01),
        ("1.0e308", True, 1.0e10),
    ],
)
def test_FrequencyDomainGIDDecon_invalid_sigma_threshold_product_is_rejected(
    tmp_path, multiplier, empirical_enabled, noise_value
):
    _assert_invalid_sigma_threshold_product_is_rejected(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        tmp_path,
        multiplier,
        empirical_enabled,
        noise_value,
    )


def test_FrequencyDomainGIDDecon_mantle_profile_weak_and_noise_control(tmp_path):
    _assert_mantle_profile_weak_and_noise_control(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_internal_and_external_wavelets_are_equivalent():
    _assert_internal_external_wavelet_equivalence(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
    )


def test_FrequencyDomainGIDDecon_ridge_refit_reports_final_residual_state(
    tmp_path,
):
    _assert_ridge_refit_reports_final_residual_state(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_terminal_refit_canonicalizes_final_noise_floor(
    tmp_path,
):
    _assert_terminal_refit_final_noise_floor_canonicalization(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_final_refit_audit_does_not_bypass_first_floor(
    tmp_path,
):
    _assert_final_refit_audit_does_not_bypass_first_floor(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )

    # Run the same adversarial fixture with the complete scan. A lower-ranked
    # trial can justify another epoch, and the final refit must exhaust all
    # eligible trials before reporting a fractional-floor stop.
    path = tmp_path / "FrequencyDomainGIDDecon.pf"
    path.write_text(
        path.read_text().replace(
            "ns_gid_candidate_scan_policy first_decreasing",
            "ns_gid_candidate_scan_policy all_significant",
        )
    )
    engine = FrequencyDomainGIDDecon(pfread(str(path)))
    rf = FrequencyDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["ns_gid_refit_resume_count"] > 0
    assert qc["ns_gid_final_refit_applied"]
    assert qc["ns_gid_final_scan_significant_candidate_count"] > 0
    assert qc["ns_gid_stop_reason"] == "fractional_improvement_floor"
    assert qc["ns_gid_final_scan_decision"] == "fractional_improvement_floor"
    assert not qc["ns_gid_final_scan_acceptable_candidate_remaining"]
    assert qc["ns_gid_final_scan_global_acceptable_candidate_count"] == 0
    assert qc["ns_gid_final_scan_best_trial_fractional_improvement"] <= 0.003


def test_FrequencyDomainGIDDecon_final_refit_reopens_candidate_significance(
    tmp_path,
):
    _assert_final_refit_reopens_candidate_significance(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_shipped_defaults_recover_long_window_phases(
    tmp_path,
):
    _assert_shipped_default_long_window_result(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
        expected_spikes=3,
        # The fourth, statistically significant trial has fractional
        # improvement below the shipped floor.  Commit-before gating rejects
        # it instead of briefly adding a false fourth spike.
        # The final FD refit scan has no off-support raw-significant lag, so
        # the final-state classification is candidate-not-significant.
        expected_stop="candidate_not_significant",
    )


def test_FrequencyDomainGIDDecon_fractional_floor_uses_pre_refit_candidate(
    tmp_path,
):
    _assert_ns_fractional_floor_uses_pre_refit_candidate(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_default_ridge_candidate_trace(tmp_path):
    _assert_ns_default_ridge_candidate_trace(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_legacy_wavelet_window_defaults_to_analysis(tmp_path):
    text = Path("./data/pf/FrequencyDomainGIDDecon.pf").read_text()
    text = text.replace("        wavelet_window_start -5.0\n", "")
    text = text.replace("        wavelet_window_end 20.0\n", "")
    path = tmp_path / "FrequencyDomainGIDDecon_legacy_wavelet_window.pf"
    path.write_text(text)
    engine = FrequencyDomainGIDDecon(pfread(str(path)))
    assert engine.wavelet_window_start() == pytest.approx(-5.0)
    assert engine.wavelet_window_end() == pytest.approx(20.0)


def test_FrequencyDomainGIDDecon_constructor_metadata_compatibility(tmp_path):
    _assert_gid_constructor_metadata_compatibility(
        FrequencyDomainGIDDecon, "FrequencyDomainGIDDecon.pf", tmp_path
    )


def test_FrequencyDomainGIDDecon_constructor_rejects_oversized_window_without_allocation(
    tmp_path,
):
    _assert_gid_constructor_rejects_oversized_window_without_allocation(
        FrequencyDomainGIDDecon, "FrequencyDomainGIDDecon.pf", tmp_path
    )


def test_FrequencyDomainGIDRFDecon_rejects_missing_automatic_wavelet_window(tmp_path):
    _assert_auto_wavelet_window_rejection(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_direct_load_guards_and_auto_source():
    _assert_direct_gid_load_guards(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        _make_gid_test_data(None),
    )


def test_FrequencyDomainGIDDecon_two_sample_analysis_exhausts_ns_candidates(
    tmp_path,
):
    _assert_two_sample_analysis_candidate_exhaustion_control_flow(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
        # With a two-sample analysis window the only possible support is
        # excluded after selection; no off-support candidate is significant.
        (("ns_gid", "candidate_not_significant", True),),
    )


def test_FrequencyDomainGIDDecon_rejects_edge_only_zero_amplitude_candidates(
    tmp_path,
):
    _assert_fd_zero_amplitude_candidates(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_cnr_resizes_for_external_inputs(tmp_path):
    _assert_cnr_resizes_for_external_inputs(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_resizes_for_external_wavelet_and_noise():
    data = _make_long_window_gid_data()
    wavelet = TimeSeries(3001)
    wavelet.set_t0(-5.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for i in range(wavelet.npts):
        wavelet.data[i] = np.exp(-(((i - 100) / 5.0) ** 2))
    noise = TimeSeries(6001)
    noise.set_t0(-200.0)
    noise.set_dt(0.05)
    noise.set_live()
    for i in range(noise.npts):
        noise.data[i] = 0.01 * np.sin(0.1 * i)
    engine = FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf"))
    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-200.0, -10.0),
        external_wavelet=wavelet,
        external_noise=noise,
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert rf.live
    assert qc["gid_noise_samples_loaded"] == qc["gid_noise_samples_used"] == 3801
    assert not qc["gid_noise_truncated"]
    assert qc["gid_inverse_operator_nfft"] >= 16384


def test_FrequencyDomainGIDDecon_short_analysis_resizes_for_runtime_long_noise():
    engine = FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf"))
    rf = FrequencyDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert rf.live
    assert qc["gid_noise_samples_loaded"] == qc["gid_noise_samples_used"] == 3801
    assert not qc["gid_noise_truncated"]
    assert qc["gid_inverse_operator_nfft"] >= 8192


def test_FrequencyDomainGIDDecon_uses_configured_output_window_when_signal_is_omitted(
    tmp_path,
):
    engine = FrequencyDomainGIDDecon(
        _long_window_gid_pf(tmp_path, "FrequencyDomainGIDDecon.pf")
    )
    rf = FrequencyDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert rf.live
    assert rf.t0 == pytest.approx(-10.0)
    assert rf.endtime() == pytest.approx(160.0)
    assert qc["decon_window_start"] == pytest.approx(-10.0)
    assert qc["decon_window_end"] == pytest.approx(160.0)


def test_FrequencyDomainGIDDecon_rejects_wavelet_window_changeparameter():
    engine = FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf"))
    with pytest.raises(MsPASSError, match="wavelet_window_end"):
        engine.changeparameter(Metadata({"wavelet_window_end": 21.0}))


def test_FrequencyDomainGIDDecon_rejects_signal_window_missing_configured_output():
    data = _make_gid_test_data(noise_level=None)
    engine = FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf"))
    assert engine.load(data, TimeWindow(-5.0, 20.0)) == 1
    rf = FrequencyDomainGIDRFDecon(
        data,
        FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf")),
        signal_window=TimeWindow(-5.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert not rf.live


def test_FrequencyDomainGIDDecon_allows_wavelet_window_outside_output_window(
    tmp_path,
):
    engine = FrequencyDomainGIDDecon(
        _long_window_gid_pf(
            tmp_path,
            "FrequencyDomainGIDDecon.pf",
            wavelet_window_start=-20.0,
            wavelet_window_end=-5.0,
        )
    )
    rf = FrequencyDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-20.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    assert rf.live
    assert rf.t0 == pytest.approx(-10.0)


def test_FrequencyDomainGIDDecon_external_wavelet_does_not_require_auto_window(
    tmp_path,
):
    wavelet = TimeSeries(101)
    wavelet.set_t0(-2.5)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for i in range(wavelet.npts):
        wavelet.data[i] = np.exp(-(((i - 50) / 5.0) ** 2))
    engine = FrequencyDomainGIDDecon(
        _long_window_gid_pf(
            tmp_path,
            "FrequencyDomainGIDDecon.pf",
            wavelet_window_start=-20.0,
            wavelet_window_end=-5.0,
        )
    )
    rf = FrequencyDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
        external_wavelet=wavelet,
    )
    assert rf.live
    assert rf["FrequencyDomainGIDDecon_properties"]["gid_external_wavelet_used"]


def test_FrequencyDomainGIDRFDecon_external_wavelet_wrapper_error_contract():
    _assert_external_wavelet_wrapper_error_contract(
        FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf")),
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon_properties",
    )


@pytest.mark.parametrize(
    ("mode", "leaf_uses_external_noise"),
    [("ns_gid", True), ("cnr", True), ("least_square", False)],
)
def test_FrequencyDomainGIDDecon_noise_qc_is_outer_consistent_and_leaf_specific(
    tmp_path, mode, leaf_uses_external_noise
):
    data = _make_gid_test_data(noise_level=None)
    engine = FrequencyDomainGIDDecon(
        _pf_with_mode(
            tmp_path,
            "FrequencyDomainGIDDecon.pf",
            "frequency_domain_gid_deconvolution",
            mode,
        )
    )
    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        external_noise=_make_external_noise(),
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    # The GID-level counts always describe the -35:-5 residual/stopping
    # window (601 samples at 0.05 s), not optional leaf regularization data.
    assert qc["gid_noise_samples_loaded"] == 601
    assert qc["gid_noise_samples_used"] == 601
    assert not qc["gid_noise_truncated"]
    assert not qc["gid_residual_external_noise_used"]
    if leaf_uses_external_noise:
        assert qc["gid_leaf_noise_samples_loaded"] == 300
        assert qc["gid_leaf_noise_samples_used"] == 300
        assert qc["gid_leaf_external_noise_used"]
        assert qc["gid_external_noise_used"]
    else:
        assert qc["gid_leaf_noise_samples_loaded"] == 0
        assert qc["gid_leaf_noise_samples_used"] == 0
        assert not qc["gid_leaf_external_noise_used"]
        assert not qc["gid_external_noise_used"]


@pytest.mark.parametrize(
    ("mode", "leaf_uses_external_noise"),
    [("least_square", False), ("ns_gid", True), ("cnr", True)],
)
def test_FrequencyDomainGIDDecon_direct_external_noise_reports_residual_provenance(
    tmp_path, mode, leaf_uses_external_noise
):
    data = _make_gid_test_data(noise_level=None)
    external_noise = _make_external_noise()
    engine = FrequencyDomainGIDDecon(
        _pf_with_mode(
            tmp_path,
            "FrequencyDomainGIDDecon.pf",
            "frequency_domain_gid_deconvolution",
            mode,
        )
    )
    assert engine.loadnoise(external_noise) == 0
    assert engine.load(data, TimeWindow(-8.0, 20.0)) == 0
    engine.process()
    qc = dict(engine.QCMetrics())

    assert qc["gid_noise_samples_loaded"] == external_noise.npts
    assert qc["gid_noise_samples_used"] == external_noise.npts
    assert qc["gid_residual_external_noise_used"]
    assert qc["gid_external_noise_used"]
    assert qc["gid_leaf_external_noise_used"] == leaf_uses_external_noise
    if leaf_uses_external_noise:
        assert qc["gid_leaf_noise_samples_loaded"] == external_noise.npts
        assert qc["gid_leaf_noise_samples_used"] == external_noise.npts
    else:
        assert qc["gid_leaf_noise_samples_loaded"] == 0
        assert qc["gid_leaf_noise_samples_used"] == 0


def test_FrequencyDomainGIDDecon_penalty_reduces_multispike_residual(tmp_path):
    np.random.seed(13)
    data = _make_gid_test_data(noise_level=None)
    signal_window = TimeWindow(-8.0, 20.0)
    noise_window = TimeWindow(-25.0, -8.0)

    penalty_pf = tmp_path / "FrequencyDomainGIDDecon_penalty.pf"
    no_penalty_pf = tmp_path / "FrequencyDomainGIDDecon_no_penalty.pf"
    text = Path("./data/pf/FrequencyDomainGIDDecon.pf").read_text()
    text = _replace_gid_deconvolution_type(
        text, "frequency_domain_gid_deconvolution", "least_square"
    )
    penalty_pf.write_text(text)
    no_penalty_pf.write_text(
        text.replace(
            "lag_weight_penalty_function adaptive_memory",
            "lag_weight_penalty_function none",
        )
    )

    penalty_rf = FrequencyDomainGIDRFDecon(
        data,
        FrequencyDomainGIDDecon(pfread(str(penalty_pf))),
        signal_window=signal_window,
        noise_window=noise_window,
    )
    no_penalty_rf = FrequencyDomainGIDRFDecon(
        data,
        FrequencyDomainGIDDecon(pfread(str(no_penalty_pf))),
        signal_window=signal_window,
        noise_window=noise_window,
    )

    penalty_qc = penalty_rf["FrequencyDomainGIDDecon_properties"]
    no_penalty_qc = no_penalty_rf["FrequencyDomainGIDDecon_properties"]
    assert penalty_qc["gid_penalty_function"] == "adaptive_memory"
    assert penalty_qc["gid_penalty_effective_width"] >= 1
    assert no_penalty_qc["gid_penalty_function"] == "none"
    assert no_penalty_qc["gid_penalty_scale_factor"] == pytest.approx(0.35)
    assert no_penalty_qc["gid_penalty_width"] == 5
    assert no_penalty_qc["gid_penalty_effective_width"] == 1
    assert penalty_qc["iteration_count"] > no_penalty_qc["iteration_count"]
    assert penalty_qc["residual_L2_final"] < no_penalty_qc["residual_L2_final"]
    assert penalty_qc["lag_weight_L2_final"] < no_penalty_qc["lag_weight_L2_final"]


@pytest.mark.parametrize(
    "penalty_function", ["shaping_wavelet", "resolution_kernel", "adaptive_memory"]
)
def test_FrequencyDomainGIDDecon_kernel_penalty_modes_are_adaptive(
    tmp_path, penalty_function
):
    data = _make_gid_test_data(noise_level=None)
    signal_window = TimeWindow(-8.0, 20.0)
    noise_window = TimeWindow(-25.0, -8.0)

    pf = tmp_path / f"FrequencyDomainGIDDecon_{penalty_function}.pf"
    text = Path("./data/pf/FrequencyDomainGIDDecon.pf").read_text()
    text = _replace_gid_deconvolution_type(
        text, "frequency_domain_gid_deconvolution", "least_square"
    )
    text = text.replace(
        "lag_weight_penalty_function adaptive_memory",
        f"lag_weight_penalty_function {penalty_function}",
    )
    text = text.replace("lag_weight_function_width 5", "lag_weight_function_width 101")
    text = text.replace("maximum_iterations 100", "maximum_iterations 1")
    pf.write_text(text)

    engine = FrequencyDomainGIDDecon(pfread(str(pf)))
    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=signal_window,
        noise_window=noise_window,
    )

    assert rf.live
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["gid_penalty_function"] == penalty_function
    assert qc["gid_penalty_width"] == 101
    assert qc["gid_penalty_effective_width"] != qc["gid_penalty_width"]
    assert qc["gid_adaptive_penalty_enabled"] == (penalty_function == "adaptive_memory")
    assert 0.0 <= qc["gid_penalty_last_confidence"] < 1.0
    assert 0.0 <= qc["gid_penalty_last_immediate_strength"] < 1.0
    assert 0.0 <= qc["gid_penalty_last_specificity"] <= 1.0
    assert 0.0 <= qc["gid_penalty_last_decay_factor"] < 1.0
    assert qc["gid_penalty_valid_lags"] > 0
    if penalty_function == "adaptive_memory":
        assert qc["gid_penalty_effective_width"] >= 1
        assert qc["gid_penalty_noise_amplitude"] > 0.0
        assert qc["gid_penalty_memory_Linf_final"] > 0.0
        assert qc["gid_penalty_memory_L2_final"] > 0.0
    else:
        assert qc["gid_penalty_effective_width"] > 1
        assert qc["gid_penalty_memory_Linf_final"] == pytest.approx(0.0)
        assert qc["gid_penalty_memory_L2_final"] == pytest.approx(0.0)
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]
    lag_weights = np.asarray(engine.lag_weight_vector())
    assert lag_weights.size > 0
    assert np.isfinite(lag_weights).all()
    assert 0.0 <= lag_weights.min() <= lag_weights.max() <= 1.0
    assert qc["lag_weight_L2_final"] == pytest.approx(
        float(np.linalg.norm(lag_weights))
    )
    _assert_single_penalty_footprint(lag_weights, qc["gid_penalty_effective_width"])


def test_FrequencyDomainGIDDecon_iteration_cap_returns_best_result(tmp_path):
    data = _make_gid_test_data(noise_level=None)
    capped_pf = tmp_path / "FrequencyDomainGIDDecon_capped.pf"
    text = Path("./data/pf/FrequencyDomainGIDDecon.pf").read_text()
    capped_pf.write_text(text.replace("maximum_iterations 100", "maximum_iterations 1"))
    engine = FrequencyDomainGIDDecon(pfread(str(capped_pf)))

    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )

    assert rf.live
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["iteration_count"] == 1
    assert qc["gid_iterations"] == 1
    assert qc["gid_stop_reason"] == "max_iterations"
    assert not qc["gid_converged"]
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]


def test_FrequencyDomainGIDRFDecon_uses_custom_algorithm_name_in_qc():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)

    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        alg_name="CustomFrequencyGID",
    )

    assert rf.live
    assert rf["FrequencyDomainGIDDecon_properties"]["algorithm"] == "CustomFrequencyGID"


def test_FrequencyDomainGIDDecon_engine_is_pickleable_for_wrapper_use():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    restored = pickle.loads(pickle.dumps(engine))

    rf1 = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    rf2 = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        restored,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    assert rf1.live
    assert rf2.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf2.data))

    restored_after_use = pickle.loads(pickle.dumps(engine))
    rf3 = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        restored_after_use,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf3.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf3.data))

    restored_cloudpickle = cloudpickle.loads(cloudpickle.dumps(engine))
    rf4 = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        restored_cloudpickle,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf4.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf4.data))

    changed = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["damping_factor"] = 100.0
    changed.changeparameter(leaf_md)
    rf_changed = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        changed,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    for restored_changed in (
        pickle.loads(pickle.dumps(changed)),
        cloudpickle.loads(cloudpickle.dumps(changed)),
    ):
        rf_restored = FrequencyDomainGIDRFDecon(
            Seismogram(data),
            restored_changed,
            signal_window=TimeWindow(-10.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
        )
        assert rf_restored.live
        assert np.allclose(np.asarray(rf_changed.data), np.asarray(rf_restored.data))


def test_FrequencyDomainGIDDecon_engine_is_dask_serializable_for_wrapper_use():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)

    rf1 = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    restored_dask = _distributed_roundtrip(engine)
    rf2 = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        restored_dask,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    assert rf1.live
    assert rf2.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf2.data))

    changed = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["damping_factor"] = 100.0
    changed.changeparameter(leaf_md)
    rf_changed = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        changed,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    restored_changed = _distributed_roundtrip(changed)
    rf_restored = FrequencyDomainGIDRFDecon(
        Seismogram(data),
        restored_changed,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf_restored.live
    assert np.allclose(np.asarray(rf_changed.data), np.asarray(rf_restored.data))


def test_FrequencyDomainGIDDecon_pickle_preserves_external_wavelet_and_noise(tmp_path):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=2.0e-4)
    noise = _make_external_noise()
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    engine.loadwavelet(wavelet)
    engine.loadnoise(noise)
    restored = pickle.loads(pickle.dumps(engine))

    rf = FrequencyDomainGIDRFDecon(
        data,
        restored,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )

    assert rf.live
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["ns_gid_external_wavelet_used"]
    assert qc["ns_gid_external_noise_used"]

    spectrum_engine = FrequencyDomainGIDDecon(pf)
    spectrum_engine.loadwavelet(wavelet)
    spectrum_engine.loadnoise(
        PowerSpectrum(
            Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
        )
    )
    restored_spectrum = pickle.loads(pickle.dumps(spectrum_engine))
    rf_spectrum = FrequencyDomainGIDRFDecon(
        data,
        restored_spectrum,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    assert rf_spectrum.live
    qc_spectrum = rf_spectrum["FrequencyDomainGIDDecon_properties"]
    assert qc_spectrum["ns_gid_external_wavelet_used"]
    assert qc_spectrum["ns_gid_external_noise_spectrum_used"]


def test_FrequencyDomainGIDDecon_group_sparse_honors_external_noise_spectrum(tmp_path):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=2.0e-4)
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "group_sparse",
    )

    def run_with_spectrum(power):
        engine = FrequencyDomainGIDDecon(pf)
        engine.loadwavelet(wavelet)
        engine.loadnoise(_make_external_noise_spectrum(power))
        rf = FrequencyDomainGIDRFDecon(
            data,
            engine,
            signal_window=TimeWindow(-8.0, 22.0),
            noise_window=TimeWindow(-35.0, -8.0),
        )
        assert rf.live
        return rf["FrequencyDomainGIDDecon_properties"]

    low_qc = run_with_spectrum(1.0e-8)
    high_qc = run_with_spectrum(1.0e6)

    assert low_qc["group_sparse_inverse_external_wavelet_used"]
    assert high_qc["group_sparse_inverse_external_wavelet_used"]
    assert low_qc["group_sparse_inverse_external_noise_spectrum_used"]
    assert high_qc["group_sparse_inverse_external_noise_spectrum_used"]
    for qc in (low_qc, high_qc):
        assert qc["group_sparse_noise_threshold"] == pytest.approx(
            qc["group_sparse_noise_threshold_normalized_inverse_domain"]
        )
        assert qc["group_sparse_noise_threshold"] == pytest.approx(
            qc["group_sparse_noise_threshold_raw_inverse_domain"]
            * qc["gid_inverse_domain_amplitude_scale"]
        )
        assert qc["group_sparse_lambda_used"] == pytest.approx(
            qc["group_sparse_lambda_scale"] * qc["group_sparse_noise_threshold"]
        )
        assert qc["group_sparse_noise_threshold_raw_inverse_domain"] > 0.0
    assert high_qc["group_sparse_inverse_noise_amplification"] != pytest.approx(
        low_qc["group_sparse_inverse_noise_amplification"]
    )


def test_FrequencyDomainGIDDecon_clear_external_state_drops_pickle_payload(
    tmp_path,
):
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    baseline_size = len(pickle.dumps(engine))

    large_wavelet = _make_external_noise(npts=50000)
    engine.loadwavelet(large_wavelet)
    loaded_wavelet_size = len(pickle.dumps(engine))
    assert loaded_wavelet_size > baseline_size + 100000

    engine.clear_external_wavelet()
    cleared_wavelet_size = len(pickle.dumps(engine))
    assert cleared_wavelet_size < baseline_size * 2

    large_noise = _make_external_noise(npts=50000)
    engine.loadnoise(large_noise)
    loaded_noise_size = len(pickle.dumps(engine))
    assert loaded_noise_size > baseline_size + 100000

    engine.clear_external_noise()
    cleared_noise_size = len(pickle.dumps(engine))
    assert cleared_noise_size < baseline_size * 2


def test_FrequencyDomainGIDDecon_switching_external_noise_drops_inactive_payload(
    tmp_path,
):
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    baseline_size = len(pickle.dumps(engine))

    engine.loadnoise(_make_external_noise(npts=50000))
    loaded_timeseries_size = len(pickle.dumps(engine))
    assert loaded_timeseries_size > baseline_size + 100000

    engine.loadnoise(
        PowerSpectrum(
            Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
        )
    )
    spectrum_size = len(pickle.dumps(engine))
    assert spectrum_size < baseline_size * 2


def test_FrequencyDomainGIDDecon_powerspectrum_noise_still_requires_residual_noise(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    engine.loadnoise(
        PowerSpectrum(
            Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
        )
    )
    assert engine.load(data, TimeWindow(-10.0, 20.0)) == 0
    with pytest.raises(MsPASSError, match="valid noise window has not been loaded"):
        engine.process()


def test_FrequencyDomainGIDDecon_validates_single_spike_recovery():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")

    rf, actual_output, output_shaping_wavelet = _run_frequency_gid(data, pf)

    _assert_valid_rf(rf)
    assert actual_output.live
    assert output_shaping_wavelet.live
    _assert_actual_and_output_shaping_are_distinct(
        actual_output, output_shaping_wavelet
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["iteration_count"] > 0
    assert qc["residual_Linf_final"] < qc["residual_Linf_initial"]
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]

    _assert_single_spike_recovery(rf, ratio_tolerance=5.0e-2)


def test_FrequencyDomainGIDDecon_rejects_leaf_window_drift(tmp_path):
    with open("data/pf/FrequencyDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    text = _replace_gid_deconvolution_type(
        text, "frequency_domain_gid_deconvolution", "least_square"
    )
    text = text.replace(
        "least_square &Arr{\n        target_sample_interval 0.05\n        operator_nfft 512\n        deconvolution_data_window_start -5.0",
        "least_square &Arr{\n        target_sample_interval 0.05\n        operator_nfft 512\n        deconvolution_data_window_start -4.0",
    )
    pfname = tmp_path / "FrequencyDomainGIDDecon_bad_leaf.pf"
    pfname.write_text(text)

    with pytest.raises(MsPASSError, match="not consistent with GID parameters"):
        FrequencyDomainGIDDecon(pfread(str(pfname)))


def test_FrequencyDomainNSGID_uses_external_wavelet_and_gain_cap(tmp_path):
    data, wavelet, spike_times = _make_external_wavelet_3c_data(noise_level=2.0e-4)
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        gain_max=30.0,
    )
    engine = FrequencyDomainGIDDecon(pf)
    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )

    _assert_valid_rf(rf)
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["ns_gid_enabled"]
    assert qc["ns_gid_external_wavelet_used"]
    assert qc["ns_gid_gain_max_actual"] <= 30.0 * (1.0 + 1.0e-10)
    assert qc["ns_gid_number_spikes"] <= 2 * len(spike_times)
    support = np.where(np.linalg.norm(np.asarray(rf.data), axis=0) > 1.0e-8)[0]
    picked_times = [rf.time(int(i)) for i in support]
    assert picked_times
    # The RF sparse output is now expressed in the physical analysis-time
    # coordinate.  An external wavelet's start time must not translate it.
    expected_times = spike_times[:2]
    for t in expected_times:
        assert min(abs(t - p) for p in picked_times) < 0.15


def test_FrequencyDomainGIDRFDecon_preserves_engine_external_state_between_calls(
    tmp_path,
):
    data = _make_gid_test_data(noise_level=1.0e-4)
    from decon_data_generators import make_simulation_wavelet

    external_wavelet = make_simulation_wavelet()
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)

    rf_external = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
        external_wavelet=external_wavelet,
    )
    assert rf_external.live
    assert rf_external["FrequencyDomainGIDDecon_properties"][
        "ns_gid_external_wavelet_used"
    ]

    rf_internal = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )
    assert rf_internal.live
    assert rf_internal["FrequencyDomainGIDDecon_properties"][
        "ns_gid_external_wavelet_used"
    ]


def test_FrequencyDomainGIDDecon_rejects_empty_external_noise(tmp_path):
    from mspasspy.ccore.seismic import TimeSeries

    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    empty_noise = TimeSeries(0)
    empty_noise.set_live()

    with pytest.raises(MsPASSError, match="external noise is empty"):
        engine.loadnoise(empty_noise)


def test_FrequencyDomainGIDDecon_rejects_invalid_external_noise_spectrum(tmp_path):
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    dead_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0]), 1.0, "dead", 0.0, 1.0, 1
    )
    dead_spectrum.kill()
    live_empty_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([]), 1.0, "empty", 0.0, 1.0, 0
    )
    one_bin_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0]), 1.0, "one_bin", 0.0, 1.0, 1
    )
    missing_dc_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0]), 1.0, "missing_dc", 1.0, 1.0, 2
    )
    below_dc_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0]), 1.0, "below_dc", -10.0, 1.0, 2
    )
    dc_at_last_bin_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0]), 1.0, "dc_at_last", -1.0, 1.0, 2
    )

    with pytest.raises(MsPASSError, match="PowerSpectrum is marked dead"):
        engine.loadnoise(dead_spectrum)
    with pytest.raises(MsPASSError, match="at least two frequency bins"):
        engine.loadnoise(live_empty_spectrum)
    with pytest.raises(MsPASSError, match="at least two frequency bins"):
        engine.loadnoise(one_bin_spectrum)
    with pytest.raises(MsPASSError, match="cover DC"):
        engine.loadnoise(missing_dc_spectrum)
    with pytest.raises(MsPASSError, match="cover DC"):
        engine.loadnoise(below_dc_spectrum)
    with pytest.raises(MsPASSError, match="cover DC"):
        engine.loadnoise(dc_at_last_bin_spectrum)


@pytest.mark.parametrize("mode", ["multi_taper", "least_square", "water_level", "cnr"])
def test_FrequencyDomainGIDDecon_rejects_power_spectrum_noise_without_ns_inverse(
    tmp_path, mode
):
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        mode,
    )
    engine = FrequencyDomainGIDDecon(pf)
    spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
    )

    with pytest.raises(MsPASSError, match="only supported for ns_gid and group_sparse"):
        engine.loadnoise(spectrum)


def test_FrequencyDomainGIDDecon_rejects_dead_external_wavelet_and_noise(tmp_path):
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    dead_wavelet = TimeSeries(8)
    dead_wavelet.kill()
    dead_noise = TimeSeries(8)
    dead_noise.kill()

    with pytest.raises(MsPASSError, match="external wavelet is marked dead"):
        engine.loadwavelet(dead_wavelet)
    with pytest.raises(MsPASSError, match="external noise is marked dead"):
        engine.loadnoise(dead_noise)


def test_FrequencyDomainGIDDecon_rejects_external_timeseries_dt_mismatch(tmp_path):
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    engine = FrequencyDomainGIDDecon(pf)
    wavelet = TimeSeries(8)
    wavelet.set_live()
    wavelet.set_dt(0.2)
    noise = TimeSeries(8)
    noise.set_live()
    noise.set_dt(0.2)

    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.loadwavelet(wavelet)
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.loadnoise(noise)


def test_FrequencyDomainGIDDecon_rejects_invalid_external_time_coordinates(tmp_path):
    _assert_external_timeseries_time_coordinate_guards(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )


@pytest.mark.parametrize(
    "mode", ["least_square", "water_level", "multi_taper", "cnr", "group_sparse"]
)
def test_FrequencyDomainGIDDecon_inverse_modes_are_valid(tmp_path, mode):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        mode,
    )

    rf, actual_output, output_shaping_wavelet = _run_frequency_gid(data, pf)

    _assert_valid_rf(rf)
    assert actual_output.live
    assert output_shaping_wavelet.live
    _assert_actual_and_output_shaping_are_distinct(
        actual_output, output_shaping_wavelet
    )
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["iteration_count"] > 0
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]
    if mode == "group_sparse":
        _assert_group_sparse_qc(qc)
    else:
        _assert_group_sparse_disabled_qc(qc)
    _assert_single_spike_recovery(rf, ratio_tolerance=5.0e-2)


def test_FrequencyDomainGIDDecon_cnr_honors_external_noise(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "cnr",
    )

    outputs = []
    for scale in (0.1, 100.0):
        engine = FrequencyDomainGIDDecon(pf)
        rf = FrequencyDomainGIDRFDecon(
            Seismogram(data),
            engine,
            signal_window=TimeWindow(-10.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
            external_noise=_make_external_noise(npts=600, scale=scale),
        )
        _assert_valid_rf(rf)
        outputs.append(np.asarray(rf.data, dtype=np.float64))

    difference_norm = np.linalg.norm(outputs[0] - outputs[1])
    assert difference_norm / np.linalg.norm(outputs[0]) > 1.0e-3


def test_FrequencyDomainGIDDecon_cnr_penalty_qc_tracks_residual_noise(
    tmp_path,
):
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "cnr",
    )

    qc_noise_amplitudes = []
    for scale in (0.001, 0.1):
        np.random.seed(37)
        data = _make_gid_test_data(noise_level=scale)
        engine = FrequencyDomainGIDDecon(pf)
        rf = FrequencyDomainGIDRFDecon(
            data,
            engine,
            signal_window=TimeWindow(-8.0, 20.0),
            noise_window=TimeWindow(-25.0, -8.0),
        )
        _assert_valid_rf(rf)
        qc = rf["FrequencyDomainGIDDecon_properties"]
        qc_noise_amplitudes.append(qc["gid_penalty_noise_amplitude"])

    assert qc_noise_amplitudes[1] > 5.0 * qc_noise_amplitudes[0]


def test_FrequencyDomainGIDDecon_short_kernel_crop_is_bounded(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_short_decon_window(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "least_square",
    )

    rf, actual_output, output_shaping_wavelet = _run_frequency_gid(data, pf)

    _assert_valid_rf(rf)
    assert actual_output.live
    assert output_shaping_wavelet.live
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["gid_actual_o_fir_npts"] <= rf.npts


def test_FrequencyDomainGIDDecon_changeparameter_rejects_gid_level_metadata():
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    gid_md = pf.get_branch("deconvolution_operator_type").get_branch(
        "frequency_domain_gid_deconvolution"
    )

    with pytest.raises(MsPASSError, match="GID-level") as excinfo:
        engine.changeparameter(gid_md)
    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_FrequencyDomainGIDDecon_changeparameter_handles_cnr_mode(tmp_path):
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "cnr",
    )
    engine = FrequencyDomainGIDDecon(pf)
    cnr_md = pf.get_branch("deconvolution_operator_type").get_branch("cnr")

    engine.changeparameter(cnr_md)


def test_FrequencyDomainGIDDecon_QCMetrics_rejects_unsupported_changed_leaf_metadata():
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("ns_gid")
    leaf_md["diagnostic_object"] = [1, 2, 3]
    engine.changeparameter(leaf_md)

    with pytest.raises(
        MsPASSError, match="unsupported Metadata type.*diagnostic_object"
    ):
        engine.QCMetrics()


def test_FrequencyDomainGIDDecon_preprocess_outputs_are_guarded():
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    qc = dict(engine.QCMetrics())

    assert qc["gid_processed"] is False
    assert qc["iteration_count"] == 0
    assert qc["residual_Linf_final"] == 0.0
    assert qc["residual_L2_final"] == 0.0
    for method in (
        engine.getresult,
        engine.sparse_output,
        engine.actual_output,
        engine.inverse_wavelet,
    ):
        with pytest.raises(MsPASSError, match="process must be called first"):
            method()


def test_FrequencyDomainGIDDecon_changeparameter_invalidates_outer_state():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    engine.changeparameter(leaf_md)

    qc = dict(engine.QCMetrics())
    assert qc["gid_processed"] is False
    assert qc["iteration_count"] == 0
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.actual_output()


def test_FrequencyDomainGIDDecon_failed_changeparameter_invalidates_without_poisoning_leaf(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "least_square",
    )
    engine = FrequencyDomainGIDDecon(pf)
    FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["damping_factor"] = -1.0
    with pytest.raises(MsPASSError, match="damping_factor"):
        engine.changeparameter(leaf_md)

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    engine.process()
    assert dict(engine.QCMetrics())["gid_processed"] is True


def test_FrequencyDomainGIDDecon_load_invalidates_outer_state():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    assert engine.load(data, TimeWindow(-10.0, 20.0)) == 0

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()


def test_FrequencyDomainGIDDecon_failed_load_invalidates_and_clears_old_data():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    assert engine.load(data, TimeWindow(30.0, 40.0)) == 1

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    with pytest.raises(MsPASSError, match="valid data window"):
        engine.process()


def test_FrequencyDomainGIDDecon_failed_combined_load_invalidates_old_output():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    assert engine.load(data, TimeWindow(30.0, 40.0), TimeWindow(-35.0, -5.0)) == 1

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    with pytest.raises(MsPASSError, match="valid data window"):
        engine.process()


def test_FrequencyDomainGIDDecon_combined_load_preserves_external_noise_until_clear(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        gain_max=20.0,
    )
    dwin = TimeWindow(-10.0, 20.0)
    nwin = TimeWindow(-35.0, -5.0)
    external_noise = TimeSeries(300)
    external_noise.set_t0(-35.0)
    external_noise.set_dt(0.05)
    external_noise.set_live()
    for i in range(external_noise.npts):
        external_noise.data[i] = 100.0 * np.sin(0.11 * i)

    windowed_engine = FrequencyDomainGIDDecon(pf)
    assert windowed_engine.load(data, dwin, nwin) == 0
    windowed_engine.process()

    switched_engine = FrequencyDomainGIDDecon(pf)
    switched_engine.loadnoise(external_noise)
    assert switched_engine.load(data, dwin, nwin) == 0
    switched_engine.process()
    switched_qc = dict(switched_engine.QCMetrics())
    assert switched_qc["ns_gid_external_noise_used"]

    switched_engine.clear_external_noise()
    assert switched_engine.load(data, dwin, nwin) == 0
    switched_engine.process()

    windowed_qc = dict(windowed_engine.QCMetrics())
    switched_qc = dict(switched_engine.QCMetrics())
    assert not switched_qc["ns_gid_external_noise_used"]
    assert np.isclose(
        switched_qc["ns_gid_noise_amplification"],
        windowed_qc["ns_gid_noise_amplification"],
    )
    assert np.isclose(
        switched_qc["ns_gid_gain_max_actual"],
        windowed_qc["ns_gid_gain_max_actual"],
    )
    assert np.allclose(
        np.asarray(switched_engine.getresult().data),
        np.asarray(windowed_engine.getresult().data),
    )


def test_FrequencyDomainGIDDecon_replacing_external_noise_refreshes_threshold(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    dwin = TimeWindow(-10.0, 20.0)
    low_noise = _make_external_noise(scale=1.0)
    high_noise = _make_external_noise(scale=1000.0)

    engine = FrequencyDomainGIDDecon(pf)
    engine.loadnoise(low_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    low_threshold = dict(engine.QCMetrics())["ns_gid_peak_threshold"]

    engine.loadnoise(high_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    high_threshold = dict(engine.QCMetrics())["ns_gid_peak_threshold"]

    assert high_threshold > 10.0 * low_threshold


def test_FrequencyDomainGIDDecon_group_sparse_external_noise_sets_lambda(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "group_sparse",
    )
    dwin = TimeWindow(-10.0, 20.0)
    low_noise = _make_external_noise(scale=1.0)
    high_noise = _make_external_noise(scale=1000.0)

    engine = FrequencyDomainGIDDecon(pf)
    engine.loadnoise(low_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    low_qc = dict(engine.QCMetrics())

    engine.loadnoise(high_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    high_qc = dict(engine.QCMetrics())

    assert low_qc["group_sparse_inverse_external_noise_used"]
    assert high_qc["group_sparse_inverse_external_noise_used"]
    assert high_qc["group_sparse_noise_threshold"] > (
        10.0 * low_qc["group_sparse_noise_threshold"]
    )
    assert high_qc["group_sparse_lambda_used"] > (
        10.0 * low_qc["group_sparse_lambda_used"]
    )
    for qc in (low_qc, high_qc):
        assert qc["group_sparse_noise_threshold"] == pytest.approx(
            max(
                qc["group_sparse_peak_threshold_empirical"],
                qc["group_sparse_peak_threshold_sigma"],
            )
        )
        assert qc["group_sparse_lambda_used"] == pytest.approx(
            qc["group_sparse_lambda_scale"] * qc["group_sparse_noise_threshold"]
        )


def test_FrequencyDomainGIDDecon_failed_external_noise_replacement_invalidates_state(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
    )
    dwin = TimeWindow(-10.0, 20.0)
    noise = _make_external_noise(scale=2.0)

    engine = FrequencyDomainGIDDecon(pf)
    engine.loadnoise(noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    original_qc = dict(engine.QCMetrics())

    bad_noise = TimeSeries(noise)
    bad_noise.set_dt(noise.dt * 2.0)
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.loadnoise(bad_noise)

    assert not dict(engine.QCMetrics())["decon_processed"]
    assert engine.load(data, dwin) == 0
    with pytest.raises(MsPASSError, match="valid noise window"):
        engine.process()
    engine.loadnoise(noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    recovered_qc = dict(engine.QCMetrics())
    assert recovered_qc["ns_gid_external_noise_used"]
    assert np.isclose(
        recovered_qc["ns_gid_peak_threshold"],
        original_qc["ns_gid_peak_threshold"],
    )


def test_FrequencyDomainGIDDecon_changeparameter_rejects_leaf_window_drift():
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["deconvolution_data_window_start"] = (
        leaf_md.get_double("deconvolution_data_window_start") + 1.0
    )

    with pytest.raises(MsPASSError, match="does not match"):
        engine.changeparameter(leaf_md)


def test_FrequencyDomainGIDDecon_changeparameter_rejects_leaf_dt_drift():
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["target_sample_interval"] = 0.1

    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.changeparameter(leaf_md)


def test_FrequencyDomainGIDDecon_changeparameter_rejects_leaf_shaping_dt_drift():
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["shaping_wavelet_dt"] = 0.1

    with pytest.raises(MsPASSError, match="shaping_wavelet_dt"):
        engine.changeparameter(leaf_md)


@pytest.mark.parametrize(
    ("key", "match"),
    [
        ("target_sample_interval", "leaf target_sample_interval"),
        ("shaping_wavelet_dt", "leaf shaping_wavelet_dt"),
    ],
)
def test_FrequencyDomainGIDDecon_constructor_rejects_selected_leaf_dt_drift(
    tmp_path, key, match
):
    text = Path("data/pf/FrequencyDomainGIDDecon.pf").read_text()
    text = _replace_gid_deconvolution_type(
        text, "frequency_domain_gid_deconvolution", "least_square"
    )
    prefix, leaf = text.split("least_square &Arr{", maxsplit=1)
    old = f"{key} 0.05"
    assert leaf.count(old) >= 1
    text = prefix + "least_square &Arr{" + leaf.replace(old, f"{key} 0.1", 1)
    pf = tmp_path / f"FrequencyDomainGIDDecon_bad_leaf_{key}.pf"
    pf.write_text(text)

    with pytest.raises(MsPASSError, match=match):
        FrequencyDomainGIDDecon(pfread(str(pf)))


def test_FrequencyDomainGIDDecon_constructor_accepts_matching_selected_leaf_metadata():
    FrequencyDomainGIDDecon(pfread("data/pf/FrequencyDomainGIDDecon.pf"))


def test_FrequencyDomainGIDDecon_constructor_rejects_outer_shaping_dt_drift(
    tmp_path,
):
    text = Path("data/pf/FrequencyDomainGIDDecon.pf").read_text()
    assert text.count("shaping_wavelet_dt 0.05") >= 1
    text = text.replace("shaping_wavelet_dt 0.05", "shaping_wavelet_dt 0.1", 1)
    pf = tmp_path / "FrequencyDomainGIDDecon_bad_outer_shaping_dt.pf"
    pf.write_text(text)

    with pytest.raises(MsPASSError, match="shaping_wavelet_dt must match"):
        FrequencyDomainGIDDecon(pfread(str(pf)))


@pytest.mark.parametrize(
    "old,new,match",
    [
        (
            "ns_gid_peak_probability_threshold 0.995",
            "ns_gid_peak_probability_threshold 2.0",
            "ns_gid_peak_probability_threshold",
        ),
        (
            "lag_weight_function_width 5",
            "lag_weight_function_width -3",
            "lag_weight_function_width",
        ),
        (
            "lag_weight_penalty_scale_factor 0.35",
            "lag_weight_penalty_scale_factor 0.0",
            "lag_weight_penalty_scale_factor",
        ),
        (
            "lag_weight_penalty_function adaptive_memory",
            "lag_weight_penalty_function invalid_penalty",
            "lag_weight_penalty_function",
        ),
        (
            "group_sparse_lambda 0.0",
            "group_sparse_lambda -1.0",
            "group_sparse_lambda",
        ),
        (
            "group_sparse_lambda_scale 1.0",
            "group_sparse_lambda_scale -1.0",
            "group_sparse_lambda_scale",
        ),
        (
            "group_sparse_tolerance 1.0e-4",
            "group_sparse_tolerance 0.0",
            "group_sparse_tolerance",
        ),
        (
            "group_sparse_max_iterations 200",
            "group_sparse_max_iterations 0",
            "group_sparse_max_iterations",
        ),
        (
            "group_sparse_active_threshold 0.02",
            "group_sparse_active_threshold -0.01",
            "group_sparse_active_threshold",
        ),
        (
            "group_sparse_active_threshold_scale 1.0",
            "group_sparse_active_threshold_scale -0.01",
            "group_sparse_active_threshold_scale",
        ),
        (
            "group_sparse_active_threshold_quantile 0.90",
            "group_sparse_active_threshold_quantile 1.5",
            "group_sparse_active_threshold_quantile",
        ),
        (
            "maximum_iterations 100",
            "maximum_iterations 0",
            "maximum_iterations",
        ),
        (
            "maximum_iterations 100",
            "maximum_iterations -1",
            "maximum_iterations",
        ),
        (
            "noise_component 2",
            "noise_component 3",
            "noise_component",
        ),
        (
            "noise_component 2",
            "noise_component -1",
            "noise_component",
        ),
        (
            "full_data_window_start -8.0\n        full_data_window_end 20.0",
            "full_data_window_start 20.0\n        full_data_window_end -8.0",
            "full_data_window",
        ),
        (
            "deconvolution_data_window_start -5.0\n        deconvolution_data_window_end 20.0",
            "deconvolution_data_window_start 10.0\n        deconvolution_data_window_end 0.0",
            "deconvolution_data_window",
        ),
        (
            "noise_window_start -35.0\n        noise_window_end -5.0",
            "noise_window_start 0.0\n        noise_window_end -10.0",
            "noise_window",
        ),
    ],
)
def test_FrequencyDomainGIDDecon_rejects_invalid_top_level_parameters(
    tmp_path, old, new, match
):
    with open("data/pf/FrequencyDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    pf = tmp_path / "FrequencyDomainGIDDecon.pf"
    pf.write_text(text.replace(old, new))

    with pytest.raises(MsPASSError, match=match) as excinfo:
        FrequencyDomainGIDDecon(pfread(str(pf)))
    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_FrequencyDomainGIDDecon_defaults_missing_lag_penalty_function_to_none(
    tmp_path,
):
    with open("data/pf/FrequencyDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    text = text.replace("        lag_weight_penalty_function adaptive_memory\n", "")
    pf = tmp_path / "FrequencyDomainGIDDecon_legacy_no_penalty_function.pf"
    pf.write_text(text)

    data = _make_gid_test_data(noise_level=None)
    engine = FrequencyDomainGIDDecon(pfread(str(pf)))
    rf = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )

    _assert_valid_rf(rf)
    qc = rf["FrequencyDomainGIDDecon_properties"]
    assert qc["gid_penalty_function"] == "none"
    assert qc["gid_penalty_effective_width"] == 1


def test_FrequencyDomainGIDDecon_reports_missing_fixed_penalty_width(tmp_path):
    with open("data/pf/FrequencyDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    text = text.replace(
        "lag_weight_penalty_function adaptive_memory",
        "lag_weight_penalty_function cosine_taper",
    )
    text = text.replace("        lag_weight_function_width 5\n", "")
    pf = tmp_path / "FrequencyDomainGIDDecon_missing_penalty_width.pf"
    pf.write_text(text)

    with pytest.raises(MsPASSError, match="lag_weight_function_width") as excinfo:
        FrequencyDomainGIDDecon(pfread(str(pf)))
    assert excinfo.value.severity == ErrorSeverity.Fatal


@pytest.mark.parametrize(
    "key,value",
    [
        ("residual_fractional_improvement_floor", 1.0e-3),
        ("ns_gid_refit_interval", 2),
        ("lag_weight_penalty_scale_factor", 0.5),
        ("lag_weight_function_width", 5),
        ("group_sparse_lambda_scale", 1.0),
        ("noise_window_start", -30.0),
        ("noise_window_end", -3.0),
    ],
)
def test_FrequencyDomainGIDDecon_changeparameter_rejects_gid_keys_on_leaf(key, value):
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md[key] = value

    with pytest.raises(MsPASSError, match=key) as excinfo:
        engine.changeparameter(leaf_md)
    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_FrequencyDomainGIDRFDecon_argument_validation():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)
    impl = FrequencyDomainGIDRFDecon.__wrapped__

    with pytest.raises(TypeError):
        impl("not a seismogram", engine)
    with pytest.raises(TypeError):
        impl(data, object())
    with pytest.raises(TypeError):
        impl(data, engine, signal_window=(-8.0, 20.0))
    with pytest.raises(TypeError):
        impl(data, engine, noise_window=(-25.0, -8.0))

    dead = data
    dead.kill()
    assert impl(dead, engine).dead()
    dead_result = impl(dead, engine, return_wavelet=True)
    assert dead_result[0].dead()
    assert dead_result[1] is None
    assert dead_result[2] is None


def test_FrequencyDomainGIDRFDecon_error_return_and_optional_qc():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")

    zero_data = Seismogram(data)
    zero_data.data[:, :] = 0.0
    engine = FrequencyDomainGIDDecon(pf)
    bad_result = FrequencyDomainGIDRFDecon(
        zero_data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        return_wavelet=True,
    )
    assert bad_result[0].dead()
    assert bad_result[1] is None
    assert bad_result[2] is None
    assert bad_result[0].elog.size() > 0

    engine = FrequencyDomainGIDDecon(pf)
    bad_window_result = FrequencyDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-2.0, 2.0),
        noise_window=TimeWindow(-35.0, -5.0),
        return_wavelet=True,
    )
    assert bad_window_result[0].dead()
    assert bad_window_result[1] is None
    assert bad_window_result[2] is None
    assert bad_window_result[0].elog.size() > 0

    engine = FrequencyDomainGIDDecon(pf)
    rf = FrequencyDomainGIDRFDecon(data, engine, QCdata_key=None)
    _assert_valid_rf(rf)
    assert not rf.is_defined("FrequencyDomainGIDDecon_properties")


@pytest.mark.parametrize("accessor", ["actual_output", "output_shaping_wavelet"])
def test_FrequencyDomainGIDRFDecon_diagnostic_failure_returns_dead_triplet(
    monkeypatch, accessor
):
    """Recoverable diagnostic failures retain the documented list contract."""
    data = _make_gid_test_data(noise_level=None)
    engine = FrequencyDomainGIDDecon(pfread("./data/pf/FrequencyDomainGIDDecon.pf"))

    def raise_diagnostic_error(_self):
        raise RuntimeError("synthetic diagnostic accessor failure")

    monkeypatch.setattr(type(engine), accessor, raise_diagnostic_error)
    result = FrequencyDomainGIDRFDecon.__wrapped__(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
        return_wavelet=True,
    )
    assert isinstance(result, list)
    assert result[0].dead()
    assert result[1] is None
    assert result[2] is None
    assert result[0].elog.size() > 0


def test_FrequencyDomainGIDDecon_rejects_invalid_runtime_noise_window():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)

    with pytest.raises(MsPASSError, match="noise_window") as excinfo:
        engine.load(data, TimeWindow(-10.0, 20.0), TimeWindow(0.0, -10.0))

    assert excinfo.value.severity == ErrorSeverity.Fatal

    engine = FrequencyDomainGIDDecon(pf)
    with pytest.raises(MsPASSError, match="noise_window") as excinfo:
        engine.loadnoise(data, TimeWindow(0.0, -10.0))

    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_FrequencyDomainGIDDecon_rejects_invalid_runtime_signal_window():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    engine = FrequencyDomainGIDDecon(pf)

    with pytest.raises(MsPASSError, match="signal_window") as excinfo:
        engine.load(data, TimeWindow(20.0, -10.0), TimeWindow(-35.0, -5.0))

    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_FrequencyDomainGIDDecon_generic_residual_rms_qc_non_ns(tmp_path):
    _assert_generic_residual_rms_qc(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_group_sparse_explicit_lambda_normalized_domain(
    tmp_path,
):
    _assert_group_sparse_explicit_lambda_normalized_domain(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_group_sparse_empirical_threshold_can_be_disabled(
    tmp_path,
):
    _assert_group_sparse_empirical_threshold_can_be_disabled(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_least_square_raw_gain_damping_invariance(
    tmp_path,
):
    _assert_least_square_raw_gain_damping_invariance(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_legacy_eq15_accepts_decreasing_before_global_stop(
    tmp_path,
):
    _assert_legacy_eq15_accepts_decreasing_before_global_stop(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_legacy_eq15_does_not_scan_past_global_floor(
    tmp_path,
):
    _assert_legacy_eq15_does_not_scan_past_global_floor(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_legacy_eq15_counter_skips_residual_ratio_stop(
    tmp_path,
):
    _assert_legacy_eq15_counter_skips_preceding_stop(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_legacy_eq15_stops_after_accepted_boundary(tmp_path):
    _assert_legacy_eq15_strict_equality_boundary(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_unprocessed_residual_fraction_is_undefined(
    tmp_path,
):
    _assert_unprocessed_residual_rms_fraction_is_undefined(
        FrequencyDomainGIDDecon, pfread("./data/pf/FrequencyDomainGIDDecon.pf")
    )


def test_FrequencyDomainGIDDecon_candidate_significance_filter_contract(tmp_path):
    _assert_candidate_significance_filter_contract(
        FrequencyDomainGIDDecon,
        FrequencyDomainGIDRFDecon,
        "FrequencyDomainGIDDecon.pf",
        "FrequencyDomainGIDDecon_properties",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_zero_residual_is_rejected(tmp_path):
    _assert_zero_residual_is_rejected(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_nonfinite_analysis_residual_is_rejected(tmp_path):
    _assert_nonfinite_analysis_residual_is_rejected(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )


def test_FrequencyDomainGIDDecon_nonfinite_noise_inputs_are_rejected(tmp_path):
    _assert_nonfinite_noise_inputs_are_rejected(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )
    _assert_nonfinite_noise_spectra_are_rejected(
        FrequencyDomainGIDDecon,
        "FrequencyDomainGIDDecon.pf",
        "frequency_domain_gid_deconvolution",
        tmp_path,
    )


def test_FrequencyDomainNSGID_scan_all_significant_weak_conversions(tmp_path):
    """A sub-floor high-ranked candidate can hide later admissible lags."""
    from scipy.signal import butter, sosfiltfilt
    from mspasspy.algorithms.RFdeconProcessor import RFdecon, RFdeconProcessor
    from mspasspy.ccore.seismic import TimeReferenceType

    pf_name = "FrequencyDomainGIDDecon.pf"
    _shipped_default_long_window_gid_pf(tmp_path, pf_name)
    baseline = tmp_path / pf_name
    text = baseline.read_text().replace(
        "wavelet_window_end 20.0", "wavelet_window_end 40.0"
    )
    assert "residual_fractional_improvement_floor 0.0001" in text
    baseline.write_text(text)

    dt = 0.05
    t0 = -200.0
    t = t0 + dt * np.arange(7201)
    arg = (np.pi * 0.35 * t) ** 2
    source = (1 - 2 * arg) * np.exp(-arg)
    source *= np.cos(np.pi * np.clip(t / 20, -0.5, 0.5)) ** 4
    source = sosfiltfilt(butter(4, 0.04, fs=20, btype="highpass", output="sos"), source)
    colored_noise = sosfiltfilt(
        butter(4, (0.06, 1.0), fs=20, btype="bandpass", output="sos"),
        np.random.default_rng(11).standard_normal((3, t.size)),
    )
    colored_noise *= 0.00015 / colored_noise.std()

    def solve(mode, amplitude):
        d = Seismogram(t.size)
        d.dt, d.t0, d.tref = dt, t0, TimeReferenceType.Relative
        d.set_live()
        samples = np.asarray(d.data)
        samples[:] = colored_noise
        samples[2] += source
        samples[1] += amplitude * (np.roll(source, 880) - np.roll(source, 1426))
        engine = RFdeconProcessor(
            alg="FrequencyDomainGID",
            pf=str(baseline),
            deconvolution_type="ns_gid",
            gid_parameters={"ns_gid_candidate_scan_policy": mode},
        )
        rf = RFdecon(d, engine=engine)
        assert rf.live
        times = rf.t0 + dt * np.arange(rf.npts)
        values = np.asarray(rf.data)
        direct_p = np.max(np.abs(values[2, np.abs(times) <= 0.25]))
        assert direct_p > 0
        conversions = np.array(
            [values[1, np.abs(times - lag).argmin()] for lag in (44, 71.3)]
        )
        return conversions / direct_p, rf["RFdecon_properties"]

    old, _ = solve("first_decreasing", 0.012)
    weak, qc = solve("all_significant", 0.012)
    null, _ = solve("all_significant", 0)
    assert np.max(np.abs(old)) < 1e-3
    assert np.max(np.abs(null)) < 1e-3
    assert weak[0] > 0.005 and weak[1] < -0.005
    assert qc["ns_gid_candidate_scan_policy"] == "all_significant"
    trials = []
    for key in qc.keys():
        if key.startswith("ns_gid_iteration_") and key.endswith("_accepted"):
            trials.append(int(key.split("_")[3]))
    saw_subfloor = False
    continued = False
    for i in sorted(trials):
        prefix = f"ns_gid_iteration_{i}_"
        decision = qc[prefix + "stop_condition"]
        if decision == "fractional_improvement_floor_rejected":
            assert not qc[prefix + "accepted"]
            assert 0.0 < qc[prefix + "candidate_fractional_improvement"] <= 0.0001
            saw_subfloor = True
        if qc[prefix + "accepted"]:
            assert qc[prefix + "significance"] >= 1.0
            assert qc[prefix + "candidate_fractional_improvement"] > 0.0001
            continued |= saw_subfloor
    assert continued


def test_FrequencyDomainNSGID_signed_support_recovers_weak_sv_pair(tmp_path):
    from mspasspy.ccore.seismic import TimeReferenceType

    name = "RFdeconGIDMTZNSMatched.pf"
    pf = tmp_path / name
    pf.write_text(
        (Path("data/pf") / name)
        .read_text()
        .replace("0.050000000000000003", "0.5")
        .replace("-30.05", "-30.5")
    )
    engine = FrequencyDomainGIDDecon(pfread(str(pf)))
    dt = 0.5
    lag = np.arange(-30.0, 120.5, dt)
    time = np.arange(-200.0, 120.5, dt)

    def pulse(t):
        return np.cos(2 * np.pi * 0.092 * t) * np.exp(-0.5 * (t / 5.5) ** 2)

    wavelet = TimeSeries(len(lag))
    wavelet.t0, wavelet.dt, wavelet.tref = lag[0], dt, TimeReferenceType.Relative
    wavelet.data = DoubleVector(pulse(lag))
    wavelet.set_live()
    trace = Seismogram(len(time))
    trace.t0, trace.dt, trace.tref = time[0], dt, TimeReferenceType.Relative
    trace.set_live()
    values = np.asarray(trace.data)
    pre = time < lag[0]
    values[:, pre] = np.random.default_rng(325).normal(0, 0.02, (3, pre.sum()))
    values[1, ~pre] = 0.045 * (pulse(lag - 40.0) - pulse(lag - 60.0))
    values[2, ~pre] = pulse(lag)
    engine.loadwavelet(wavelet)
    assert engine.load(trace, TimeWindow(-30.0, 120.0), TimeWindow(-200.0, -30.5)) == 0
    engine.process()
    baseline = np.asarray(engine.sparse_output().data).copy()

    clock = np.asarray(engine.ns_gid_lag_times())
    evidence = np.zeros_like(clock)
    evidence[clock == 40.0] = 0.65
    evidence[clock == 60.0] = -0.65
    peaks = np.flatnonzero(evidence)
    assert peaks.size == 2 and not baseline[1, peaks].any()
    engine.process_ns_gid_with_signed_support(-evidence)
    assert engine.QCMetrics()["ns_gid_assisted_number_spikes"] == 0
    np.testing.assert_array_equal(engine.sparse_output().data, baseline)

    engine.process_ns_gid_with_signed_support(evidence)
    rf = np.asarray(engine.sparse_output().data)
    qc = engine.QCMetrics()
    assert qc["ns_gid_assisted_number_spikes"] == 2
    np.testing.assert_allclose(rf[1, peaks], [0.045, -0.045], atol=0.004)
    for i in range(2):
        key = f"ns_gid_assisted_{i}_"
        assert (
            qc[key + "threshold"]
            <= abs(qc[key + "amplitude"])
            < qc["ns_gid_peak_threshold"]
        )
        assert qc[key + "sv_post_refit_l2"] < qc[key + "sv_l2_before"]
