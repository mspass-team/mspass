"""Receiver-function array weighting and migration-aperture regressions."""

from dataclasses import replace

import numpy as np
import pytest

from mspasspy.algorithms.rf_array_weights import (
    RFArrayWeightConfig,
    combine_aperture_weights,
    rf_array_weights,
)


DT = 0.1
T0 = -10.0
TIMES = T0 + DT * np.arange(1201)
CONFIG = RFArrayWeightConfig(window=(30.0, 100.0))


def waveform(times=TIMES):
    return np.sin(2.0 * np.pi * 0.2 * times) + 0.4 * np.cos(2.0 * np.pi * 0.31 * times)


def score(values, **kwargs):
    nrows = len(values)
    parameters = {
        "dt": DT,
        "t0": T0,
        "latitudes": np.zeros(nrows),
        "longitudes": np.zeros(nrows),
        "illumination": np.full(nrows, 1.0),
        "config": CONFIG,
    }
    parameters.update(kwargs)
    return rf_array_weights(values, **parameters)


def test_signed_coherence_agrees_with_leave_one_out_reference():
    times = np.arange(30.0, 100.05, DT)
    sv = np.stack(
        [
            waveform(),
            3 * waveform(),
            -waveform(),
            np.cos(2 * np.pi * 0.27 * TIMES),
        ]
    )
    result = score(sv)
    samples = np.stack(
        [
            waveform(times),
            3 * waveform(times),
            -waveform(times),
            np.cos(2 * np.pi * 0.27 * times),
        ]
    )
    samples -= samples.mean(axis=1, keepdims=True)
    samples /= np.linalg.norm(samples, axis=1, keepdims=True)
    dots = samples @ samples.T
    expected = (dots.sum(axis=1) - 1) / (len(sv) - 1)
    expected_shrunk = expected * (len(sv) - 1) / (len(sv) - 1 + CONFIG.shrinkage)
    np.testing.assert_allclose(result["coherence"], expected, atol=2e-11)
    np.testing.assert_allclose(result["shrunk_coherence"], expected_shrunk, atol=2e-11)
    np.testing.assert_allclose(result["effective_neighbors"], 3)
    np.testing.assert_allclose(
        result["coherence_factor"],
        np.exp(CONFIG.coherence_strength * expected_shrunk),
        atol=2e-11,
    )
    assert result["weights"][2] < result["weights"][0]
    assert result["coda_valid"].all()


def test_outside_window_amplitude_does_not_change_well_supported_coherence():
    sv = np.stack([waveform(), waveform(), -waveform()])
    expected = score(sv)
    changed = sv.copy()
    changed[1, TIMES < 10.0] *= 1e4
    changed[2, TIMES > 105.0] *= 1e4
    actual = score(changed)
    for key in ("weights", "coherence", "shrunk_coherence", "effective_neighbors"):
        np.testing.assert_allclose(actual[key], expected[key])


def test_relative_floor_neutralizes_roundoff_coda_and_preserves_coverage():
    direct = waveform()
    floor_case = direct.copy()
    floor_case[(TIMES >= 30) & (TIMES <= 100)] *= 1e-13
    sv = np.stack([direct, floor_case, -direct])
    kwargs = {"illumination": [1.0, 4.0, 1.0]}
    result = score(sv, **kwargs)
    legacy = score(sv, **kwargs, config=replace(CONFIG, min_coda_relative_rms=0.0))
    assert result["coda_valid"].tolist() == [True, False, True]
    assert legacy["coda_valid"].all()
    assert result["valid"].all()
    assert result["coverage"].all()
    assert result["coherence_factor"][1] == pytest.approx(1.0)
    assert result["weights"][1] == pytest.approx(result["illumination_factor"][1])
    np.testing.assert_allclose(result["effective_neighbors"], [1.0, 0.0, 1.0])
    np.testing.assert_allclose(legacy["effective_neighbors"], [2.0, 2.0, 2.0])
    np.testing.assert_array_equal(
        result["illumination_factor"], legacy["illumination_factor"]
    )
    rescaled = score(sv * np.array([1e-100, 1e100, 1e-50])[:, None], **kwargs)
    for field in ("weights", "coherence", "coda_valid"):
        np.testing.assert_allclose(rescaled[field], result[field])


def test_full_trace_reference_neutralizes_tiny_coda_that_crop_would_amplify():
    template = waveform()
    full = np.zeros((3, TIMES.size))
    pre_coda = TIMES < 30.0
    in_coda = (TIMES >= 30.0) & (TIMES <= 100.0)
    full[:, pre_coda] = template[pre_coda]
    full[:, in_coda] = 1e-13 * template[in_coda]

    complete = score(full)
    cropped = score(
        full[:, in_coda],
        t0=30.0,
        config=CONFIG,
    )

    assert complete["valid"].all()
    assert complete["coverage"].all()
    assert not complete["coda_valid"].any()
    np.testing.assert_allclose(complete["coherence_factor"], 1.0)
    np.testing.assert_allclose(complete["effective_neighbors"], 0.0)

    assert cropped["coda_valid"].all()
    assert cropped["coherence"].min() > 0.99
    assert cropped["coherence_factor"].min() > 3.0


def test_relative_floor_uses_sparsity_safe_reference():
    tiny_coda = np.zeros_like(TIMES)
    tiny_coda[np.isclose(TIMES, 0.0)] = 1.0
    tiny_coda[np.isclose(TIMES, 0.1)] = -1.0
    tiny_coda[np.isclose(TIMES, 42.0)] = 1e-12
    appreciable_coda = tiny_coda.copy()
    appreciable_coda[np.isclose(TIMES, 42.0)] = 0.2
    result = score(np.stack([tiny_coda, appreciable_coda]))
    assert result["coda_valid"].tolist() == [False, True]
    assert np.all(result["coverage"])


def test_geometry_uses_short_arc_across_international_date_line():
    trace = waveform()
    result = score(
        np.stack([trace, trace, trace]),
        latitudes=np.array([0.0, 0.0, 0.0]),
        longitudes=np.array([179.7, -179.7, 0.0]),
    )
    np.testing.assert_allclose(result["effective_neighbors"], [1.0, 1.0, 0.0])
    np.testing.assert_allclose(result["coherence"], [1.0, 1.0, 0.0])
    assert result["weights"][0] > result["weights"][2]


def test_signed_and_unsigned_longitudes_agree_while_invalid_sentinels_are_excluded():
    trace = waveform()
    result = score(
        np.stack([trace, trace, trace, trace]),
        longitudes=np.array([-179.7, 180.3, -999.0, 999.0]),
    )
    assert result["valid"].tolist() == [True, True, False, False]
    np.testing.assert_allclose(result["effective_neighbors"], [1.0, 1.0, 0.0, 0.0])
    np.testing.assert_allclose(result["coherence"], [1.0, 1.0, 0.0, 0.0])


def test_geometry_uses_great_circle_distance_at_high_latitude():
    trace = waveform()
    result = score(
        np.stack([trace, trace]),
        latitudes=[89.5, 89.5],
        longitudes=[-55.0, 55.0],
    )
    np.testing.assert_allclose(result["effective_neighbors"], 1.0)
    np.testing.assert_allclose(result["coherence"], 1.0)


def test_block_size_input_order_and_common_gain_leave_weights_invariant():
    sv = np.stack([waveform(), waveform() + 0.2, -waveform(), 0.8 * waveform()])
    latitude = np.array([44.0, 44.1, 44.4, 43.9])
    longitude = np.array([-123.0, -123.1, -123.3, -122.6])
    illumination = np.array([6.0, 5.0, 1.0, 4.0])
    params = {
        "latitudes": latitude,
        "longitudes": longitude,
        "illumination": illumination,
    }
    initial = score(sv, **params)
    order = [3, 0, 1, 2]
    permuted = score(
        -1e150 * sv[order],
        **{k: v[order] for k, v in params.items()},
        config=replace(CONFIG, block_size=1),
    )
    for key in ("weights", "coherence", "shrunk_coherence", "illumination_factor"):
        np.testing.assert_allclose(permuted[key], initial[key][order], atol=5e-14)


def test_fractional_time_reference_interpolates_p_aligned_samples():
    direct = waveform()
    shifted = waveform(TIMES + 0.25 * DT)
    result = score(np.stack([direct, shifted]), t0=[T0, T0 + 0.25 * DT], dt=[DT, DT])
    assert result["common_dt"] == pytest.approx(DT)
    assert result["common_t0"] == pytest.approx(30.0)
    assert result["common_npts"] == 701
    np.testing.assert_allclose(result["coherence"], [1, 1], atol=3e-5)
    assert np.all(result["coverage"])


def test_native_grid_endpoint_ignores_very_large_next_sample():
    trace = waveform()
    original = score(np.stack([trace, -trace]))
    changed = -trace.copy()
    changed[1101] = np.finfo(float).max
    output = score(np.stack([trace, changed]))
    np.testing.assert_allclose(output["coherence"], original["coherence"])
    np.testing.assert_allclose(output["weights"], original["weights"])


def test_geometry_fallback_prefers_lower_density_and_keeps_isolated_neutral():
    samples = np.stack([waveform()] * 5)
    latitude = [0.0] * 5
    longitude = [0.0, 0.0, 0.0, 1.3, 50.0]
    result = score(
        samples,
        latitudes=latitude,
        longitudes=longitude,
        illumination=None,
        config=replace(CONFIG, coherence_strength=0.0),
    )
    assert result["illumination"][0] > result["illumination"][3]
    assert result["illumination_factor"][0] < result["illumination_factor"][3]
    assert result["illumination_factor"][4] == pytest.approx(1.0)
    assert result["weights"][4] > 0


def test_explicit_illumination_correction_is_clipped_and_zero_is_uncovered():
    samples = np.stack([waveform()] * 4)
    result = score(
        samples,
        illumination=[0.0001, 1.0, 1000.0, 0.0],
        config=replace(CONFIG, coherence_strength=0.0),
    )
    np.testing.assert_allclose(result["illumination_factor"][:3], [2.0, 1.0, 0.5])
    assert result["coverage"].tolist() == [True, True, True, False]
    assert result["weights"][-1] == 0


def test_zero_and_nonfinite_rows_excluded_but_quiet_coda_is_neutral():
    quiet = np.zeros_like(TIMES)
    quiet[TIMES == 5.0] = 1
    malformed = waveform()
    malformed[-5] = np.nan
    samples = np.stack([waveform(), quiet, np.zeros_like(TIMES), malformed])
    result = score(samples)
    assert result["valid"].tolist() == [True, True, False, False]
    assert result["coda_valid"].tolist() == [True, False, False, False]
    assert result["effective_neighbors"][0] == 0
    assert result["coherence_factor"][1] == 1
    assert result["weights"][1] > 0
    np.testing.assert_array_equal(result["weights"][2:], 0.0)


def test_different_sample_intervals_require_external_resampling():
    with pytest.raises(ValueError, match="resample"):
        score(np.stack([waveform(), waveform()]), dt=[DT, 2 * DT])


def test_truncated_coda_is_not_extrapolated_and_gets_neutral_coherence():
    result = score(np.stack([waveform(), waveform()]), t0=[T0, 31.0])
    assert result["valid"].tolist() == [True, True]
    assert result["coda_valid"].tolist() == [True, False]
    assert result["coverage"].tolist() == [True, True]
    np.testing.assert_array_equal(result["weights"], 1.0)


@pytest.mark.parametrize(
    "updates",
    [
        {"window": (100.0, 30.0)},
        {"window": (30.0,)},
        {"window": ("30", "100")},
        {"window": (False, True)},
        {"bandwidth_km": np.inf},
        {"bandwidth_km": 10**400},
        {"bandwidth_km": 0.0},
        {"radius_km": -1.0},
        {"shrinkage": -1.0},
        {"coherence_strength": -1.0},
        {"min_illumination_factor": 1.5, "max_illumination_factor": 0.5},
        {"min_illumination_factor": 0.0},
        {"block_size": 0},
        {"block_size": True},
        {"max_grid_samples": 0},
        {"max_illumination_factor": 1e308},
    ],
)
def test_invalid_weight_config_rejected(updates):
    with pytest.raises((TypeError, ValueError)):
        replace(CONFIG, **updates)


@pytest.mark.parametrize(
    "updates",
    [
        {"dt": [DT, DT, DT]},
        {"t0": [T0, T0, T0]},
        {"latitudes": [0.0, 0.0, 0.0]},
        {"longitudes": 0.0},
        {"illumination": [1.0, 1.0, 1.0]},
        {"config": "unsupported"},
    ],
)
def test_bad_vector_shapes_rejected(updates):
    with pytest.raises((TypeError, ValueError)):
        score(np.stack([waveform(), waveform()]), **updates)


def test_neutral_quality_preserves_native_aperture_and_effective_fold():
    aperture = np.array([[0.0, 0.0, 0.0], [1.0, 1.0, 1.0], [0.0, 2.0, 3.0]])
    output = combine_aperture_weights(aperture, np.ones(3))
    np.testing.assert_array_equal(output["weights"], aperture)
    np.testing.assert_array_equal(output["native_sum"], [0.0, 3.0, 5.0])
    np.testing.assert_allclose(output["effective_fold"], [0.0, 3.0, 25.0 / 13.0])
    np.testing.assert_allclose(
        output["native_effective_fold"], output["effective_fold"]
    )


def test_aperture_preserves_bin_mass_and_fold_along_the_selected_axis():
    aperture = np.array([[2, 0, 3], [0, 2, 0], [1, 5, 2], [1, 1, 0]], dtype=float)
    quality = np.array([0.25, 0.5, 1.5, 3.5])
    product = aperture * quality[:, None]
    normalization = aperture.sum(axis=0) / product.sum(axis=0)
    expected = product * normalization
    weighted = combine_aperture_weights(aperture, quality, axis=0)
    np.testing.assert_allclose(weighted["weights"], expected)
    np.testing.assert_allclose(weighted["weights"].sum(axis=0), aperture.sum(axis=0))
    np.testing.assert_allclose(
        weighted["effective_fold"],
        np.sum(expected, axis=0) ** 2 / np.sum(expected**2, axis=0),
    )
    transposed = combine_aperture_weights(aperture.T, quality)
    np.testing.assert_allclose(transposed["weights"].T, weighted["weights"])
    np.testing.assert_allclose(transposed["normalization"], weighted["normalization"])
    np.testing.assert_allclose(weighted["normalization"], product.sum(axis=0))
    np.testing.assert_allclose(weighted["weight_sum"], expected.sum(axis=0))


@pytest.mark.parametrize("event_scale", [0.07, 19.0])
def test_common_event_scale_cancels_in_aperture_weighting(event_scale):
    aperture = np.array(
        [
            [1.0, 2.0, 0.0, 3.0],
            [0.0, 2.0, 5.0, 0.0],
            [0.0, 0.0, 0.0, 0.0],
            [0.0, 0.0, 0.0, 4.0],
        ]
    )
    quality = np.array([0.2, 0.5, 4.0, 0.0])
    reference = combine_aperture_weights(aperture, quality)
    scaled = combine_aperture_weights(aperture, quality * event_scale)
    for key in (
        "weights",
        "weight_sum",
        "effective_fold",
        "native_sum",
        "native_effective_fold",
    ):
        np.testing.assert_allclose(scaled[key], reference[key], rtol=1e-14, atol=0)
    np.testing.assert_allclose(
        scaled["normalization"],
        event_scale * reference["normalization"],
        rtol=1e-14,
        atol=0,
    )


def test_hard_gate_precedes_aperture_normalization_for_matched_stacks():
    taper = np.array([[1.0, 6.0, 3.0], [0.0, 4.0, 0.0]])
    accepted = np.array([True, False, True])
    factors = np.array([3.0, 2.0, 1.0])
    common = np.where(accepted, taper, 0.0)
    control = combine_aperture_weights(common, np.ones_like(factors))
    candidate = combine_aperture_weights(common, factors)
    np.testing.assert_array_equal(control["weights"], common)
    np.testing.assert_allclose(candidate["weights"], [[2, 0, 2], [0, 0, 0]])
    np.testing.assert_allclose(candidate["weight_sum"], control["weight_sum"])
    np.testing.assert_allclose(candidate["effective_fold"], [2, 0])

    # The same nonzero stations can still carry different total weight.
    full = combine_aperture_weights(taper, factors * accepted)
    np.testing.assert_array_equal(full["weights"] > 0, candidate["weights"] > 0)
    np.testing.assert_allclose(full["weight_sum"], [10, 0])


def test_aperture_with_no_eligible_records_reports_zero_effective_fold():
    aperture = np.array([[3.0, 4.0], [0.0, 5.0], [0.0, 0.0]])
    weighted = combine_aperture_weights(aperture, np.array([2.0, 0.0]))
    np.testing.assert_allclose(weighted["weights"], [[7, 0], [0, 0], [0, 0]])
    np.testing.assert_allclose(weighted["effective_fold"], [1, 0, 0])
    np.testing.assert_allclose(weighted["native_sum"], [7, 5, 0])


@pytest.mark.parametrize(
    "aperture, quality, axis",
    [
        (np.eye(2), [1.0], -1),
        (np.eye(2), [1.0, 2.0], 2),
        (np.eye(2), [1.0, 2.0], True),
        (1.0, [1.0], -1),
        (np.eye(2), [1.0, -1.0], -1),
        (np.eye(2), [1.0, np.inf], -1),
        ([-1.0, 1.0], [1.0, 2.0], -1),
        ([1.0, np.nan], [1.0, 2.0], -1),
    ],
)
def test_invalid_aperture_or_quality_rejected(aperture, quality, axis):
    with pytest.raises((TypeError, ValueError, IndexError)):
        combine_aperture_weights(aperture, quality, axis=axis)


def test_gaussian_distance_and_effective_neighbors_match_independent_formula():
    degrees = np.array([0, 0.6, 1.5])
    trace = waveform()
    result = score(np.stack([trace, trace, -trace]), longitudes=degrees)
    # All three stations are on the equator, so 1 degree is about 111.2 km.
    distance = degrees[1:] * 111.195
    kernel = np.exp(-0.5 * (distance / CONFIG.bandwidth_km) ** 2)
    expected = (kernel[0] - kernel[1]) / sum(kernel)
    expected_fold = sum(kernel) ** 2 / sum(kernel**2)
    assert result["coherence"][0] == pytest.approx(expected, abs=1e-6)
    assert result["effective_neighbors"][0] == pytest.approx(expected_fold, abs=1e-6)


def test_explicit_illumination_has_no_effect_on_coherence():
    sv = np.stack([waveform(), waveform(), -waveform()])
    first = score(sv, illumination=[1.0, 1.0, 1.0])
    second = score(sv, illumination=[1.0, 0.25, 15.0])
    np.testing.assert_allclose(first["coherence"], second["coherence"])
    np.testing.assert_allclose(
        first["effective_neighbors"], second["effective_neighbors"]
    )
    assert not np.allclose(first["weights"], second["weights"])


def test_weighting_a_padded_aperture_preserves_nonzero_bin_total():
    quality = score(
        np.stack([waveform(), waveform(), -waveform(), waveform()]),
        longitudes=[0.0, 0.15, 0.1, -0.95],
        illumination=[2.0, 2.0, 3.0, 0.25],
    )["weights"]
    aperture = np.array(
        [
            [[0.0, 2.0, 0.0, 1.0], [3.0, 0.0, 4.0, 1.0]],
            [[2.0, 1.0, 1.0, 1.0], [0.0] * 4],
        ]
    )
    result = combine_aperture_weights(aperture, quality)
    np.testing.assert_allclose(result["weights"].sum(axis=-1), aperture.sum(axis=-1))
    assert np.all(result["weights"][aperture == 0] == 0.0)
    assert result["effective_fold"][-1, -1] == 0.0
    assert 0 < result["effective_fold"][0, 1] <= 3


def test_grid_bound_protects_against_unreasonable_output_allocation():
    with pytest.raises(ValueError):
        score(
            np.stack([waveform(), waveform()]),
            config=replace(CONFIG, max_grid_samples=50),
        )
    with pytest.raises(ValueError, match="max_grid_samples"):
        score(
            np.stack([waveform(), waveform()]),
            dt=np.nextafter(DT, np.inf),
            config=replace(CONFIG, max_grid_samples=700),
        )


def test_omitted_config_agrees_with_explicit_defaults():
    samples = np.stack([waveform(), waveform()])
    automatic = score(samples, config=None)
    explicit = score(samples, config=RFArrayWeightConfig())
    assert automatic["configuration"] == explicit["configuration"]
    np.testing.assert_allclose(automatic["weights"], explicit["weights"])


def test_timing_arguments_and_minimum_grid_size_are_checked():
    samples = np.stack([waveform(), waveform()])
    with pytest.raises(ValueError, match="scalar dt"):
        score(samples, dt=0.0)
    with pytest.raises(ValueError, match="scalar t0"):
        score(samples, t0=np.inf)
    with pytest.raises(ValueError, match="at least three samples"):
        score(samples, config=replace(CONFIG, window=(30, 30.15)))


def test_masked_data_are_excluded_without_unmasking_underlying_sample():
    samples = np.ma.array(np.stack([waveform(), waveform()]), mask=False)
    samples.mask[-1, -1] = True
    score_output = score(samples)
    assert score_output["valid"].tolist() == [True, False]
    np.testing.assert_allclose(score_output["weights"], [1.0, 0.0])


def test_masked_complex_data_are_rejected_instead_of_losing_phase():
    complex_samples = np.ma.array(np.stack([1j * waveform()]), mask=False)
    with pytest.raises(ValueError, match="real"):
        score(complex_samples)


@pytest.mark.parametrize(
    "aperture, quality",
    [([1e308, 1e308], [1, 1]), ([1e200, 1], [1e200, 1])],
)
def test_out_of_range_aperture_mass_raises(aperture, quality):
    with pytest.raises(ValueError, match="range"):
        combine_aperture_weights(aperture, quality)


def test_array_rejects_nonmatrix_samples():
    with pytest.raises((TypeError, ValueError)):
        score(waveform())
    with pytest.raises((TypeError, ValueError)):
        score(np.stack([1j * waveform()]))


def test_all_unusable_rows_give_zero_weights():
    samples = np.stack([waveform(), np.zeros_like(TIMES), waveform()])
    result = score(
        samples,
        latitudes=[np.nan, 0.0, 91.0],
        illumination=None,
    )
    np.testing.assert_array_equal(result["weights"], 0.0)
    assert not np.any(result["valid"])
    assert not np.any(result["coverage"])


def test_quality_and_aperture_arrays_remain_unchanged():
    quality = np.array([1.0, 2.0, 0.4])
    aperture = np.array([1.5, 0.1, 0.0])
    quality.setflags(write=False)
    aperture.setflags(write=False)
    result = combine_aperture_weights(aperture, quality)
    np.testing.assert_allclose(aperture, [1.5, 0.1, 0.0])
    np.testing.assert_allclose(quality, [1.0, 2.0, 0.4])
    assert not np.shares_memory(aperture, result["weights"])


def test_modeled_times_recover_shifted_signed_waveforms():
    # Different incidence geometries move conversions across native samples.
    # A broad comparison grid covers both pulses after the imposed moveout.
    grid = np.linspace(20.0, 95.0, 701)
    shifts = np.array([0.0, 3.123, 7.425, 12.750])
    intervals = DT * (1 + np.array([0.0, 2e-7, 4e-7, 6e-7]))
    starts = T0 + np.array([0.0, 0.021, 0.037, 0.051])
    native_time = starts[:, None] + intervals[:, None] * np.arange(TIMES.size)
    reference_time = native_time - shifts[:, None]
    sv = np.exp(-0.5 * ((reference_time - 42.0) / 0.9) ** 2)
    sv -= 0.8 * np.exp(-0.5 * ((reference_time - 69.0) / 1.1) ** 2)
    sv[-1] *= -1.0
    inputs = sv.copy()
    options = {
        "dt": intervals,
        "t0": starts,
        "config": replace(CONFIG, window=(1.0, 1.01)),
    }
    result = score(sv, comparison_times=grid + shifts[:, None], **options)
    assert result["coda_valid"].all()
    np.testing.assert_allclose(
        result["coherence"], [1 / 3, 1 / 3, 1 / 3, -1], atol=2e-5
    )
    assert np.all(result["weights"][:3] > 1.0)
    assert result["weights"][3] < 1.0
    np.testing.assert_array_equal(sv, inputs)
    assert result["comparison_grid_source"] == "modeled"
    assert result["comparison_npts"] == len(grid)
    assert result["comparison_time_valid"].all()
    assert result["common_dt"] is None
    assert result["common_t0"] is None
    assert result["common_npts"] == 0

    order = np.array([3, 1, 0, 2])
    permuted = score(
        sv[order],
        dt=intervals[order],
        t0=starts[order],
        config=options["config"],
        comparison_times=grid + shifts[order, None],
    )
    np.testing.assert_allclose(
        permuted["weights"], result["weights"][order], atol=1e-14
    )


def test_modeled_times_repeat_common_grid_and_follow_trace_permutation():
    sv = np.stack([waveform(), -waveform(), waveform() * 2, waveform(TIMES + 0.3)])
    grid = CONFIG.window[0] + DT * np.arange(701)
    modeled = np.broadcast_to(grid, (len(sv), len(grid)))
    coordinates = np.array([0.0, 0.2, 0.5, 0.9])
    common = score(sv, longitudes=coordinates, illumination=None)
    assert common["comparison_grid_source"] == "common_time"
    assert common["comparison_time_valid"] is None
    assert common["comparison_npts"] == common["common_npts"] == len(grid)

    order = np.array([3, 1, 0, 2])
    moved = score(
        sv[order],
        longitudes=coordinates[order],
        illumination=None,
        comparison_times=modeled[order],
    )
    for key in (
        "weights",
        "coherence",
        "shrunk_coherence",
        "effective_neighbors",
        "illumination",
        "illumination_factor",
        "valid",
        "coda_valid",
        "coverage",
    ):
        np.testing.assert_allclose(moved[key], common[key][order], atol=1e-14)


@pytest.mark.parametrize("illumination", [[1.0, 2.0, 3.0, 4.0, 5.0], None])
def test_incomplete_and_out_of_range_modeled_predictions_do_not_vote(illumination):
    sv = np.stack([waveform(), waveform(), -waveform(), -waveform(), -waveform()])
    grid = np.ma.array(np.tile([30.0, 31.0, 33.0, 40.0], (len(sv), 1)), mask=False)
    grid.mask[2, 1] = True
    grid[3, 2] = np.inf
    grid[4, -1] = 120.0
    result = score(sv, comparison_times=grid, illumination=illumination)
    common = score(sv, illumination=illumination)
    assert result["comparison_time_valid"].tolist() == [True, True, False, False, True]
    assert result["coda_valid"].tolist() == [True, True, False, False, False]
    assert result["valid"].all()
    assert result["coverage"].all()
    np.testing.assert_allclose(result["coherence"], [1, 1, 0, 0, 0])
    np.testing.assert_array_equal(result["effective_neighbors"], [1, 1, 0, 0, 0])
    np.testing.assert_array_equal(
        result["illumination_factor"], common["illumination_factor"]
    )
    np.testing.assert_array_equal(
        result["weights"][2:], result["illumination_factor"][2:]
    )


@pytest.mark.parametrize(
    ("grid", "message"),
    [
        ([1, 2, 3], "trace-by-grid"),
        ([[1, 2, 3]], "trace-by-grid"),
        ([[1, 2], [1, 2]], "3 to max_grid_samples"),
        ([[1, 2, 3, 4, 5]] * 2, "3 to max_grid_samples"),
        ([[1, 3, 2], [1, 2, 3]], "row 0"),
        ([[1, 2, 3], [1, 2, 2]], "row 1"),
        ([[-0.1, 2, 3], [1, 2, 3]], "row 0"),
        ([[1 + 2j, 2, 3], [1, 2, 3]], "real numbers"),
    ],
)
def test_invalid_modeled_grid_is_rejected(grid, message):
    with pytest.raises(ValueError, match=message):
        score(
            np.stack([waveform(), waveform()]),
            comparison_times=grid,
            config=replace(CONFIG, max_grid_samples=4),
        )


def test_common_time_full_source_support_preserves_illumination_and_neutralizes_peers():
    trace = waveform()
    values = np.stack([trace, trace, -trace, -trace, -trace])
    light = [1.0, 2.0, 4.0, 8.0, 16.0]
    original = score(values, illumination=light)
    result = score(
        values,
        illumination=light,
        full_source_lag_ranges=[
            (30.0, 100.0),
            (29.0, 101.0),
            None,
            (30.0, 99.99),
            (30.0, np.nan),
        ],
    )
    assert original["full_source_supported"] is None
    assert result["full_source_supported"].tolist() == [True, True, False, False, False]
    assert result["comparison_time_valid"] is None
    assert result["coda_valid"].tolist() == [True, True, False, False, False]
    np.testing.assert_array_equal(result["effective_neighbors"], [1, 1, 0, 0, 0])
    np.testing.assert_allclose(result["coherence"], [1, 1, 0, 0, 0])
    np.testing.assert_array_equal(
        result["weights"][2:], result["illumination_factor"][2:]
    )
    for key in ("valid", "coverage", "illumination", "illumination_factor"):
        np.testing.assert_array_equal(result[key], original[key])


def test_modeled_full_source_support_uses_row_bounds_with_fractional_clocks():
    trace = waveform()
    values = np.stack([trace, trace, -trace, -trace, -trace])
    grid = np.tile([30.037, 31.037, 37.437], (len(values), 1))
    grid[2] += 0.137
    grid[4, 1] = np.nan
    limits = np.ma.array(
        [
            [30.037, 37.437],
            [np.nextafter(30.037, np.inf), np.nextafter(37.437, -np.inf)],
            [30.037, 37.437],
            [30.037, 37.437],
            [30.037, 37.437],
        ],
        mask=False,
    )
    limits.mask[3, 1] = True
    result = score(
        values,
        t0=T0 + 0.037,
        comparison_times=grid,
        full_source_lag_ranges=limits,
    )
    assert result["comparison_time_valid"].tolist() == [True, True, True, True, False]
    assert result["full_source_supported"].tolist() == [True, True, False, False, False]
    assert result["coda_valid"].tolist() == [True, True, False, False, False]
    np.testing.assert_array_equal(result["effective_neighbors"], [1, 1, 0, 0, 0])
    np.testing.assert_allclose(result["coherence"], [1, 1, 0, 0, 0])
    assert result["coverage"].all()


def test_source_support_no_eligible_traces_keeps_illumination_weights():
    trace = waveform()
    result = score(
        np.stack([trace, -trace]),
        illumination=[1.0, 3.0],
        full_source_lag_ranges=[None, (60.0, 60.0)],
    )
    assert not result["full_source_supported"].any()
    assert not result["coda_valid"].any()
    assert result["coverage"].all()
    np.testing.assert_array_equal(result["weights"], result["illumination_factor"])


def test_source_range_support_is_independent_of_waveform_validity():
    trace = waveform()
    result = score(
        np.stack([trace, np.zeros_like(trace)]),
        full_source_lag_ranges=np.array([[30.0, 100.0], [30.0, 100.0]]),
    )
    assert result["full_source_supported"].tolist() == [True, True]
    assert result["valid"].tolist() == [True, False]
    assert result["coda_valid"].tolist() == [True, False]
    np.testing.assert_array_equal(result["weights"], [1.0, 0.0])


def test_source_range_support_does_not_change_zero_illumination_peer_policy():
    trace = waveform()
    result = score(
        np.stack([trace, -trace]),
        illumination=[1.0, 0.0],
        full_source_lag_ranges=[(30.0, 100.0), (30.0, 100.0)],
    )
    assert result["coverage"].tolist() == [True, False]
    assert result["coda_valid"].tolist() == [True, True]
    np.testing.assert_allclose(result["coherence"], [-1.0, -1.0])
    assert result["weights"][1] == 0


@pytest.mark.parametrize(
    ("ranges", "message"),
    [
        ([(30.0, 100.0)], "inclusive pair"),
        ([(30.0, 100.0), (31.0,)], "inclusive pair"),
        ([(30.0, 100.0), 31.0], "inclusive pair"),
        (np.ones((2, 3)), "inclusive pair"),
        ({(30.0, 100.0): 0, (31.0, 100.0): 1}, "inclusive pair"),
        ([(30.0, 100.0), ("31", "100")], "real numbers"),
        ([(30.0, 100.0), (True, 100.0)], "real numbers"),
        (np.ones((2, 2), dtype=complex), "real numbers"),
        ([(30.0, 100.0), (100.0, 30.0)], "ordered"),
    ],
)
def test_invalid_full_source_ranges_are_rejected(ranges, message):
    with pytest.raises(ValueError, match=f"full_source_lag_ranges.*{message}"):
        score(np.stack([waveform(), waveform()]), full_source_lag_ranges=ranges)


@pytest.mark.parametrize("predicted", [False, True])
@pytest.mark.parametrize("modeled", [False, True])
def test_station_mask_matches_running_on_the_retained_rows(predicted, modeled):
    trace = waveform()
    values = np.stack([trace, -trace, 2 * trace, trace, np.zeros_like(trace)])
    mask = np.array([True, False, True, False, True])
    parameters = {
        "dt": np.array([DT, 0.7, DT, 0.5, DT]),
        "t0": np.full(len(values), T0),
        "latitudes": np.zeros(len(values)),
        "longitudes": np.array([0.0, 0.1, 0.6, 0.2, 0.3]),
        "full_source_lag_ranges": np.array(
            [[30.0, 100.0], [31.0, 99.0], [30.0, 100.0], [30.0, 100.0], [31.0, 99.0]]
        ),
    }
    if predicted:
        parameters["illumination"] = np.array([1.0, 0.125, 4.0, 32.0, 2.0])
    if modeled:
        parameters["comparison_times"] = np.tile([30.0, 60.0, 100.0], (len(values), 1))
        parameters["comparison_times"][3, 1] = np.nan

    result = score(values, station_mask=mask, **parameters)
    subset = score(
        values[mask], **{key: value[mask] for key, value in parameters.items()}
    )
    np.testing.assert_array_equal(result["valid"], [True, True, True, True, False])
    for key, reference in subset.items():
        if isinstance(reference, np.ndarray):
            np.testing.assert_array_equal(result[key][mask], reference, err_msg=key)
        else:
            assert result[key] == reference, key
    for key in (
        "weights",
        "illumination",
        "coverage",
        "coda_valid",
        "effective_neighbors",
    ):
        assert not np.any(result[key][~mask]), key
    returned = result["station_mask"]
    assert not np.shares_memory(returned, mask)
    mask[:] = False
    np.testing.assert_array_equal(returned, [True, False, True, False, True])


@pytest.mark.parametrize("illumination", [None, [1.0, 2.0, 4.0, 8.0]])
def test_excluding_stations_changes_neighbor_votes_before_masking_weights(illumination):
    trace = waveform()
    values = np.stack([trace, trace, -trace, -trace])
    mask = np.array([True, True, False, False])
    initial = score(values, illumination=illumination)
    screened = score(values, illumination=illumination, station_mask=mask)
    after_voting = np.where(mask, initial["weights"], 0.0)

    np.testing.assert_array_equal(initial["station_mask"], True)
    assert np.all(initial["coherence"][mask] < 0)
    np.testing.assert_allclose(screened["coherence"][mask], 1.0)
    assert np.all(screened["weights"][mask] > after_voting[mask])


@pytest.mark.parametrize("modeled", [False, True])
@pytest.mark.parametrize("illumination", [None, [1.0, 2.0]])
def test_all_false_station_mask_preserves_row_identity(modeled, illumination):
    trace = waveform()
    delays = [[30.0, 50.0, 90.0]] * 2 if modeled else None
    result = score(
        np.stack([trace, -trace]),
        dt=[DT, 0.5],
        illumination=illumination,
        comparison_times=delays,
        full_source_lag_ranges=[(30.0, 100.0)] * 2,
        station_mask=[False, False],
    )
    np.testing.assert_array_equal(result["valid"], True)
    for key in ("station_mask", "coverage", "coda_valid", "weights", "illumination"):
        np.testing.assert_array_equal(result[key], np.zeros(2), err_msg=key)
    np.testing.assert_array_equal(result["full_source_supported"], modeled)
    assert result["common_dt"] is None
    assert result["comparison_npts"] == (3 if modeled else 0)


@pytest.mark.parametrize(
    "invalid",
    [
        False,
        [True],
        [True, True, False],
        [[True, True]],
        [True, 1],
        [1, 0],
        [1.0, 0.0],
        [True, None],
        [False, np.nan],
        ["yes", "no"],
        np.ma.array([True, False], mask=[False, True]),
    ],
)
def test_station_mask_requires_one_present_boolean_per_trace(invalid):
    with pytest.raises(ValueError, match="station_mask.*Boolean"):
        score(np.stack([waveform(), waveform()]), station_mask=invalid)
