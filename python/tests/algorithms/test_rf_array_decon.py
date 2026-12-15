"""Synthetic regressions for the shared conversion-domain inverse."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_array_decon import (
    RFArrayOperator,
    array_deconvolution,
    estimate_array_penalties,
)


def _identity_problem(data, **kwargs):
    data = np.asarray(data, dtype=float)
    times = np.broadcast_to(np.arange(data.shape[1]), data.shape)
    return array_deconvolution(
        data, np.ones((len(data), 1)), 1.0, 0.0, 0, times, **kwargs
    )


@pytest.mark.parametrize("wavelet_zero", [0, 2, 4])
def test_fft_operator_matches_direct_cropped_convolution_and_adjoint(wavelet_zero):
    rng = np.random.default_rng(51)
    wavelets = rng.normal(size=(3, 5))
    starts = np.array([-0.75, -0.6, -0.9])
    dt, n_samples = 0.25, 8
    times = starts[:, None] + dt * np.array(
        [
            [-1.0, 0.0, 1.2, 1.5, 7.0],
            [0.1, 2.0, 3.6, 5.0, 8.0],
            [-0.1, 2.0, 3.0, 5.2, 6.9],
        ]
    )
    operator = RFArrayOperator(wavelets, dt, starts, wavelet_zero, times, n_samples)
    model = rng.normal(size=times.shape)
    native = operator.scatter(model)
    data = rng.normal(size=(len(times), n_samples))
    direct = np.stack(
        [
            np.convolve(samples, wavelet / norm)[
                wavelet_zero : wavelet_zero + n_samples
            ]
            for samples, wavelet, norm in zip(native, wavelets, operator.wavelet_norms)
        ]
    )
    forward = operator.forward(model)
    np.testing.assert_allclose(forward, direct, atol=2e-14)
    np.testing.assert_allclose(
        np.vdot(forward, data), np.vdot(model, operator.adjoint(data)), atol=2e-14
    )
    for index, row in enumerate(times):
        assert np.isclose(
            native[index].sum(), model[index, operator.support[index]].sum()
        )
        column = np.zeros_like(model)
        for sample in range(model.shape[1]):
            column[index, sample] = 1.0
            response = operator.forward(column)
            assert (
                np.linalg.norm(response) ** 2
                <= operator.station_lipschitz_bounds[index] + 1e-12
            )
            column[index, sample] = 0.0


def test_no_alias_in_forward_or_adjoint_at_opposite_boundary():
    operator = RFArrayOperator([[1.0, 2.0, 4.0]], 1.0, 0.0, 1, [[0.0, 7.0, 8.0]], 8)
    impulse = np.array([[0.0, 2.0, 3.0]])
    expected = np.zeros((1, 8))
    expected[0, 6:] = [2.0, 4.0]
    np.testing.assert_allclose(
        operator.forward(impulse), expected / np.sqrt(21.0), atol=1e-15
    )
    impulse_first_data = np.zeros_like(expected)
    impulse_first_data[0, 0] = 1.0
    np.testing.assert_allclose(
        operator.adjoint(impulse_first_data), [[2 / np.sqrt(21), 0, 0]], atol=1e-15
    )


def test_sparse_group_proximal_closed_form_and_local_phases():
    sv = np.array(
        [[0.65, 0.0, 3.0, 0.2], [0.60, 0.0, 0.1, -0.3], [0.65, 0.0, 0.0, -0.2]]
    )
    group, sparse = 0.70, 0.20
    output = _identity_problem(sv, group_penalty=group, sparsity_penalty=sparse)
    soft = np.maximum(np.abs(sv) - sparse, 0) * np.sign(sv)
    norms = np.linalg.norm(soft, axis=0)
    shrink = np.zeros_like(norms)
    supported = norms > group
    shrink[supported] = 1 - group / norms[supported]
    expected = soft * shrink
    assert output["converged"]
    np.testing.assert_allclose(output["reflectivity"], expected, atol=1e-12)
    np.testing.assert_array_equal(output["support"], [3, 0, 1, 0])
    np.testing.assert_array_equal(output["available_support"], 3)
    np.testing.assert_array_equal(output["coherence"], [1, 0, 1, 0])
    assert all(np.abs(sv[:, 0]) < group + sparse)
    alone = _identity_problem(sv[:1], group_penalty=group, sparsity_penalty=sparse)
    assert alone["reflectivity"][0, 0] == 0.0
    # Every station has its own support decision within a selected group.
    assert output["reflectivity"][0, 2] > 0
    assert np.count_nonzero(output["reflectivity"][1:, 2]) == 0


def test_weighted_graph_ridge_matches_linear_system():
    sv = np.array([[0.1, 0.8, 2.5], [2.0, -1.0, 2.4], [4.0, 3.0, -0.1]])
    edges = np.array([[0.0, 1.0, 0.0], [1.0, 0.0, 2.0], [0.0, 2.0, 0.0]])
    weights = np.array([1.0, 2.0, 4.0])
    q = weights / weights.mean()
    degree = edges.sum(axis=0)
    laplacian = (np.diag(degree) - edges) / degree.max()
    gamma = 0.8
    output = _identity_problem(
        sv,
        group_penalty=0,
        spatial_penalty=gamma,
        adjacency=edges,
        quality_weights=10.0 * weights,
        max_iterations=250,
        tolerance=1e-10,
    )
    expected = np.linalg.solve(np.diag(q) + gamma * laplacian, q[:, None] * sv)
    np.testing.assert_allclose(output["reflectivity"], expected, rtol=4e-8, atol=4e-9)
    assert np.all(np.diff(output["objective_history"]) <= 1e-13)
    assert output["converged"]
    objective = 0.5 * q @ np.sum((expected - sv) ** 2, axis=1)
    objective += 0.5 * gamma * np.sum(expected * (laplacian @ expected))
    assert output["objective"] == pytest.approx(objective, abs=1e-12)


def test_fractional_moveout_recovers_signed_reflectivity_in_original_grid():
    wavelets = np.array([[0.1, 0.4, 1.0, -0.2, 0.1], [0.0, 0.3, 1.2, -0.1, -0.2]])
    conversion_times = np.array([[0.2, 2.15, 4.15], [0.4, 2.55, 4.55]])
    starts = [-0.15, 0.05]
    dt, n = 0.25, 21
    operator = RFArrayOperator(wavelets, dt, starts, 2, conversion_times, n)
    truth = np.array([[0.5, -1.0, 0.02], [-0.2, -0.8, 0.1]])
    observations = operator.forward(truth) * operator.wavelet_norms[:, None]
    output = array_deconvolution(
        observations,
        wavelets,
        dt,
        starts,
        2,
        conversion_times,
        group_penalty=0,
        tolerance=1e-10,
        max_iterations=300,
    )
    assert output["converged"]
    np.testing.assert_allclose(output["reflectivity"], truth, atol=1e-8)
    np.testing.assert_allclose(
        output["receiver_functions"], operator.scatter(truth), atol=1e-8
    )
    np.testing.assert_allclose(output["predicted"], observations, atol=1e-8)
    np.testing.assert_allclose(output["residual"], observations - output["predicted"])
    np.testing.assert_allclose(output["coherence"], [3 / 7, 1.0, 1.0], atol=1e-7)
    np.testing.assert_allclose(
        output["receiver_functions"][0, 1:3], [0.3, 0.2], atol=1e-8
    )


def test_order_signed_inputs_and_rescaling_preserve_objective_geometry():
    rng = np.random.default_rng(418)
    n = 71
    starts = np.array([-1.2, -1.1, -1.0, -0.9])
    wavelets = rng.normal(size=(4, 7))
    times = (
        np.linspace(0.0, 4.5, 25)[None, :] + np.array([0.1, 0.0, 0.25, 0.4])[:, None]
    )
    sv = rng.normal(size=(4, n))
    q = np.array([0.9, 0.5, 0.8, 1.3])
    edges = np.array(
        [[0.0, 1.0, 0, 0], [1.0, 0, 2.0, 0], [0.0, 2.0, 0, 1.0], [0.0, 0, 1.0, 0]]
    )

    def solve(sv, wavelets, order):
        return array_deconvolution(
            sv[order],
            wavelets[order],
            0.1,
            starts[order],
            3,
            times[order],
            group_penalty=0.15,
            sparsity_penalty=0.08,
            spatial_penalty=0.6,
            adjacency=edges[np.ix_(order, order)],
            quality_weights=q[order],
            tolerance=1e-9,
            max_iterations=300,
        )

    order = np.array([2, 0, 3, 1])
    base = solve(sv, wavelets, np.arange(4))
    source_scale = np.array([1.0, -4.0, 2.0, -3.0])[:, None]
    transformed = solve(sv * source_scale, wavelets * source_scale, order)
    reversed_sv = solve(-sv, wavelets, order)
    for result in (base, transformed, reversed_sv):
        assert result["converged"]
    for result, sign in ((transformed, 1), (reversed_sv, -1)):
        np.testing.assert_allclose(
            result["reflectivity"], sign * base["reflectivity"][order], atol=2e-9
        )
        np.testing.assert_allclose(result["coherence"], base["coherence"], atol=1e-8)
        assert result["objective"] == pytest.approx(base["objective"], abs=1e-12)
    np.testing.assert_allclose(
        transformed["residual"], (base["residual"] * source_scale)[order], atol=2e-9
    )


def test_missing_native_support_is_constrained_even_with_graph_coupling():
    sv = np.ones((2, 4))
    output = array_deconvolution(
        sv,
        [[1], [1]],
        1.0,
        0.0,
        0,
        [[0, 1, 9], [-1, 1, 2]],
        group_penalty=0,
        spatial_penalty=0.5,
        adjacency=[[0, 1], [1, 0]],
    )
    assert output["converged"]
    np.testing.assert_array_equal(output["available_support"], [1, 2, 1])
    np.testing.assert_array_equal(output["support"], [1, 2, 1])
    # The singly supported columns have no smoothing edge. Their supported
    # station must retain unit amplitude, as in the jointly supported column.
    np.testing.assert_allclose(
        output["reflectivity"], [[1, 1, 0], [0, 1, 1]], atol=2e-5
    )
    assert np.count_nonzero(output["receiver_functions"]) == 4


def test_zero_observations_and_completely_unsupported_grid():
    null = _identity_problem(np.zeros((2, 5)), group_penalty=0.1, sparsity_penalty=0.3)
    assert null["converged"] and null["iterations"] == 1
    assert null["zero_model"]
    assert null["objective"] == 0.0
    np.testing.assert_array_equal(null["coherence"], 0)
    sv = np.ones((2, 5))
    unsupported = array_deconvolution(
        sv, [[1], [1]], 1.0, 0, 0, [[10, 11], [10, 18]], group_penalty=0.0
    )
    assert unsupported["converged"]
    assert unsupported["objective"] == 5.0
    np.testing.assert_array_equal(unsupported["reflectivity"], 0)
    np.testing.assert_array_equal(unsupported["residual"], sv)


def test_group_only_and_lasso_only_selected_signs():
    sv = np.array([[0.9, 0.0, -1.0], [-0.9, 0.0, -1.0]])
    result = _identity_problem(sv, group_penalty=0.15)
    np.testing.assert_allclose(result["coherence"], [0, 0, 1], atol=1e-14)
    result = _identity_problem(sv, group_penalty=0.0, sparsity_penalty=0.4)
    np.testing.assert_allclose(
        result["reflectivity"], [[0.5, 0, -0.6], [-0.5, 0, -0.6]]
    )


def test_reports_iteration_limit_under_ill_conditioned_operators():
    result = array_deconvolution(
        [[2.5, 3.0, 1.0, 1.0]],
        [[1.0, 1.0]],
        1.0,
        0.0,
        0,
        [[0, 1, 2]],
        group_penalty=0.0,
        max_iterations=1,
        tolerance=1e-12,
    )
    assert not result["converged"]
    assert result["iterations"] == 1
    assert result["optimality"] > 1e-12
    assert result["objective"] < result["objective_history"][0]


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"sv": [1.0, 2.0]}, "station-by-sample"),
        ({"sv": np.ma.array([[2, 1], [1, 2]], mask=[[0, 1], [0, 0]])}, "unmasked"),
        ({"wavelets": [[0.0], [1.0]]}, "nonzero source wavelet"),
        ({"wavelets": [[1.0]]}, "station-by-conversion"),
        ({"dt": 0.0}, "dt must be positive"),
        ({"t0": [0.0]}, "one value per station"),
        ({"wavelet_zero": 1}, "within the source wavelet"),
        ({"comparison_times": [[0, 1], [1, 1]]}, "strictly increasing"),
        ({"comparison_times": [[0, 1], [1, np.nan]]}, "finite"),
        ({"comparison_times": [[0, 1]]}, "station-by-conversion"),
        ({"group_penalty": -1}, "group_penalty"),
        ({"sparsity_penalty": np.inf}, "sparsity_penalty"),
        ({"spatial_penalty": 1.0}, "requires adjacency"),
        ({"adjacency": [[0, 1], [0, 0]]}, "symmetric"),
        ({"adjacency": [[0, -1], [-1, 0]]}, "nonnegative"),
        ({"adjacency": [[1, 0], [0, 0]]}, "zero diagonal"),
        ({"quality_weights": [0, 1]}, "one positive value"),
        ({"max_iterations": True}, "integer"),
        ({"tolerance": 0.0}, "positive"),
    ],
)
def test_invalid_inputs(overrides, message):
    params = dict(
        sv=[[1, 2], [1, 1]],
        wavelets=[[1], [1]],
        dt=1.0,
        t0=0.0,
        wavelet_zero=0,
        comparison_times=[[0, 1], [0, 1]],
        group_penalty=0.1,
    )
    params.update(overrides)
    with pytest.raises(ValueError, match=message):
        array_deconvolution(**params)


def test_noise_calibration_uses_only_complete_atoms_and_weighted_normalized_data():
    wavelets = np.array([[1, 3, -2], [5, -2, 1]], dtype=float)
    noise = np.array(
        [[0.2, 1.0, 0.4, 2.0, -1.0, 2.3], [0.4, 1.5, -0.8, 0.2, -0.3, 1.0]]
    )
    times = [[0.0, 1.0, 2.3, 4.0, 4.8], [1.0, 1.0 + 0.5, 2.0, 4.0, 5.0]]
    q = np.array([0.8, 1.6])

    result = estimate_array_penalties(
        noise,
        wavelets,
        1.0,
        0.0,
        1,
        times,
        quality_weights=q,
        group_quantile=0.8,
    )
    projection = np.zeros((2, 3))
    for station, wavelet in enumerate(wavelets):
        for offset, position in enumerate(times[station][1:4]):
            impulse = np.zeros(noise.shape[1])
            left = int(position)
            impulse[left] = 1.0 - (position - left)
            impulse[left + 1] = position - left
            kernel = np.convolve(impulse, wavelet)[1:7]
            projection[station, offset] = (
                np.dot(kernel, noise[station])
                / np.dot(wavelet, wavelet)
                * (q[station] / q.mean())
            )
    abs_projection = np.abs(projection)
    sparsity = 0.25 * np.median(abs_projection) / 0.67449
    assert result["sparsity_penalty"] == pytest.approx(sparsity)
    assert result["group_penalty"] == pytest.approx(
        np.quantile(
            np.linalg.norm(np.maximum(abs_projection - sparsity, 0), axis=0), 0.8
        )
    )
    assert result["scalar_sparsity_penalty"] == pytest.approx(
        np.quantile(abs_projection, 0.8)
    )
    assert result["calibrated_lag_columns"] == 3
    assert result["calibrated_full_atoms"] == 6

    rescaled = estimate_array_penalties(
        noise * 1e-3,
        wavelets * 1e-3,
        1.0,
        0.0,
        1,
        times,
        quality_weights=q * 10,
        group_quantile=0.8,
    )
    expected_share = np.sum(projection**2, axis=1) / np.sum(projection**2)
    np.testing.assert_allclose(result["station_projected_noise_share"], expected_share)
    np.testing.assert_allclose(
        rescaled["station_projected_noise_share"], expected_share
    )
    for key in result.keys() - {"station_projected_noise_share"}:
        assert rescaled[key] == pytest.approx(result[key])


def test_noise_share_identifies_a_dominant_station_using_complete_columns():
    pre_p = np.array([[1.0, 1.0, 1.0, 1e5], [10.0, 10.0, 10.0, 0.0]])
    preserved = pre_p.copy()
    times = np.array([[0, 1, 2, 3], [0, 1, 2, 4]])
    shares = estimate_array_penalties(pre_p, [[1], [1]], 1.0, 0.0, 0, times)
    np.testing.assert_allclose(
        shares["station_projected_noise_share"], [1 / 101, 100 / 101]
    )
    assert shares["calibrated_lag_columns"] == 3
    clean = estimate_array_penalties(
        np.ones_like(pre_p), [[1], [1]], 1.0, 0.0, 0, times
    )
    assert shares["group_penalty"] > clean["group_penalty"]
    np.testing.assert_array_equal(pre_p, preserved)


def test_noise_calibration_reports_no_complete_or_nonzero_noise():
    wavelet = [[1.0, 1.0, 1.0]]
    with pytest.raises(ValueError, match="complete"):
        estimate_array_penalties([[1.0, 1.0, 1.0]], wavelet, 1.0, 0.0, 1, [[0.0, 2.0]])
    with pytest.raises(ValueError, match="nonzero"):
        estimate_array_penalties([[0.0, 0.0, 0.0]], wavelet, 1.0, 0.0, 1, [[1.0]])
    with pytest.raises(ValueError, match="quantile"):
        estimate_array_penalties(
            [[1.0, 1.0, 1.0]], wavelet, 1.0, 0.0, 1, [[1.0]], group_quantile=1.01
        )


def test_noise_calibration_allows_pure_group_penalty():
    result = estimate_array_penalties(
        [[1.0, 2.0, 3.0]],
        [[1.0]],
        1.0,
        0.0,
        0,
        [[0.0, 1.0, 2.0]],
        group_quantile=1.0,
        sparsity_scale=0.0,
    )
    assert result["sparsity_penalty"] == 0.0
    assert (
        result["group_penalty"]
        == result["scalar_sparsity_penalty"]
        == pytest.approx(3.0)
    )


def test_tiny_signal_has_finite_diagnostics_and_retains_group_amplitude():
    amplitude = 1.0e-200
    result = _identity_problem(
        [[amplitude, 0], [amplitude, 0]], group_penalty=amplitude / np.sqrt(2)
    )
    assert result["converged"]
    assert np.isfinite(result["optimality"])
    np.testing.assert_allclose(result["reflectivity"][:, 0] / amplitude, [0.5, 0.5])
    np.testing.assert_array_equal(result["coherence"], [1.0, 0.0])


def test_objective_overflow_is_reported():
    with pytest.raises(ValueError, match="objective exceeds"):
        _identity_problem([[1.0e200, 1.0e200]], group_penalty=1.0e200)


def test_zero_model_satisfies_sparse_group_kkt_threshold_precision():
    sv = np.array([[0.75, 0.0, 0.25], [-0.95, 0.0, -0.25]])
    sparsity = 0.25
    projected = np.maximum(np.abs(sv) - sparsity, 0.0)
    threshold = np.linalg.norm(projected, axis=0).max()
    above = _identity_problem(
        sv,
        group_penalty=threshold + 1e-9,
        sparsity_penalty=sparsity,
        tolerance=1e-12,
    )
    assert above["converged"] and above["zero_model"]
    assert above["optimality"] == 0.0
    np.testing.assert_allclose(above["objective"], 0.5 * np.sum(sv**2))
    below = _identity_problem(
        sv,
        group_penalty=threshold - 1e-7,
        sparsity_penalty=sparsity,
        tolerance=1e-12,
    )
    assert below["converged"] and not below["zero_model"]
    np.testing.assert_allclose(
        np.linalg.norm(below["reflectivity"][:, 0]), 1e-7, atol=1e-14
    )
