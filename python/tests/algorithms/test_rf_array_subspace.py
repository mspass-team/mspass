"""Synthetic checks of weighted, masked subspace inversion."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_array_decon import RFArrayOperator
from mspasspy.algorithms.rf_array_subspace import (
    SubspaceOperator,
    array_subspace_deconvolution,
)


def problem():
    rng = np.random.default_rng(184)
    stations, samples = 4, 37
    dt, zero = 0.3, 2
    t0 = np.array([-1.22, -1.04, -1.41, -1.6])
    wavelets = rng.normal(size=(stations, 5))
    times = rng.uniform(0.0, 0.5, size=(stations, 1)) + [0.3, 1.7, 6.2, 8.01, 11.8]
    mask = np.ones(times.shape, dtype=bool)
    mask[-1, 1] = False
    mask[:, -2] = False
    q = np.array([0.2, 0.7, 1.2, 2.8])
    basis = np.linalg.qr(rng.normal(size=(stations, 2)))[0]
    native = RFArrayOperator(wavelets, dt, t0, zero, times, samples)
    observed = rng.normal(size=(stations, samples))
    return native, observed, wavelets, dt, t0, zero, times, basis, mask, q


def test_exact_adjoint_dense_ridge_and_partial_support():
    native, observed, wavelets, dt, t0, zero, times, basis, mask, q = problem()
    op = SubspaceOperator(native, basis, mask, q)
    rng = np.random.default_rng(18)
    x = rng.normal(size=op.shape[1])
    y = rng.normal(size=op.shape[0])
    assert (op @ x) @ y == pytest.approx(x @ (op.T @ y), abs=4e-14)
    dense = np.column_stack([op @ eye for eye in np.eye(op.shape[1])])
    target = (
        np.sqrt(q / q.mean())[:, None] * observed / native.wavelet_norms[:, None]
    ).ravel()
    ridge = 0.36
    solution = np.linalg.solve(
        dense.T @ dense + ridge * np.eye(dense.shape[1]), dense.T @ target
    )
    result = array_subspace_deconvolution(
        observed,
        wavelets,
        dt,
        t0,
        zero,
        times,
        basis,
        ridge=ridge,
        physical_mask=mask,
        quality_weights=q,
        tolerance=1e-12,
    )
    np.testing.assert_allclose(
        result["latent_coefficients"].ravel(), solution, atol=2e-11
    )
    np.testing.assert_allclose(
        result["reflectivity"], op.expand(solution.reshape(op.latent_shape)), atol=2e-11
    )
    np.testing.assert_allclose(result["predicted"] + result["residual"], observed)
    np.testing.assert_array_equal(result["available_support"], [4, 3, 4, 0, 0])
    assert np.all(result["reflectivity"][~result["atom_support"]] == 0)
    assert np.all(result["latent_coefficients"][:, -2:] == 0)
    objective = 0.5 * (
        np.linalg.norm(dense @ solution - target) ** 2
        + ridge * np.linalg.norm(solution) ** 2
    )
    assert result["objective"] == pytest.approx(objective, abs=1e-12)
    assert result["converged"] and result["optimality"] < 1e-10


def test_station_and_orthogonal_basis_symmetries():
    _, observed, waves, dt, t0, zero, times, basis, mask, q = problem()
    angle = 1.23
    rot = np.array([[np.cos(angle), np.sin(angle)], [-np.sin(angle), np.cos(angle)]])
    order = np.array([3, 1, 0, 2])

    def run(order, basis):
        return array_subspace_deconvolution(
            observed[order],
            waves[order],
            dt,
            t0[order],
            zero,
            times[order],
            basis[order],
            ridge=0.36,
            physical_mask=mask[order],
            quality_weights=q[order],
            tolerance=1e-12,
        )

    base = run(np.arange(4), basis)
    turned = run(order, basis @ rot)
    for key in ("reflectivity", "receiver_functions", "predicted", "residual"):
        np.testing.assert_allclose(turned[key], base[key][order], atol=1e-12)
    np.testing.assert_allclose(
        turned["latent_coefficients"], rot.T @ base["latent_coefficients"], atol=1e-12
    )
    assert turned["objective"] == pytest.approx(base["objective"], abs=1e-12)


def test_weak_broad_conversion_recovered_and_local_phase_attenuated():
    stations, samples = 8, 10
    broad, local = 0.12, -0.64
    waves = np.ones((stations, 1))
    observed = np.zeros((stations, samples))
    observed[:, 2] = broad
    observed[3, 5] = local
    basis = np.full((stations, 1), 1 / np.sqrt(stations))
    times = np.broadcast_to([2.0, 5.0], (stations, 2))
    ridge = 0.06
    subspace = array_subspace_deconvolution(
        observed, waves, 1.0, 0.0, 0, times, basis, ridge=ridge
    )
    full = array_subspace_deconvolution(
        observed, waves, 1.0, 0.0, 0, times, np.eye(stations), ridge=ridge
    )
    np.testing.assert_allclose(subspace["reflectivity"][:, 0], broad / (1 + ridge))
    np.testing.assert_allclose(
        subspace["reflectivity"][:, 1], local / (stations * (1 + ridge))
    )
    assert np.count_nonzero(full["reflectivity"][:, 1]) == 1
    assert full["reflectivity"][3, 1] == pytest.approx(local / (1 + ridge))


def test_null_and_all_masked_objectives_and_iteration_limit():
    _, observed, waves, dt, t0, zero, times, basis, mask, q = problem()
    null = array_subspace_deconvolution(
        observed * 0, waves, dt, t0, zero, times, basis, ridge=0.5
    )
    assert null["converged"] and null["zero_model"] and null["objective"] == 0
    unsupported = array_subspace_deconvolution(
        observed,
        waves,
        dt,
        t0,
        zero,
        times,
        basis,
        ridge=0.5,
        physical_mask=mask & False,
    )
    assert unsupported["converged"] and unsupported["zero_model"]
    assert unsupported["objective"] > 0 and unsupported["optimality"] == 0
    np.testing.assert_array_equal(unsupported["residual"], observed)
    limited = array_subspace_deconvolution(
        observed,
        waves,
        dt,
        t0,
        zero,
        times,
        basis,
        ridge=0.0001,
        max_iterations=1,
        tolerance=1e-13,
        physical_mask=mask,
        quality_weights=q,
    )
    assert not limited["converged"] and limited["stop_code"] == 7
    assert limited["stop_reason"] == "iteration_limit"
    assert null["stop_code"] == 0 and null["stop_reason"] == "zero_initial_solution"


@pytest.mark.parametrize(
    "case", ["ridge", "mask", "basis", "scale", "weights", "tolerance"]
)
def test_invalid_inputs(case):
    _, observed, waves, dt, t0, zero, times, basis, mask, q = problem()
    options = dict(basis=basis, ridge=0.3, physical_mask=mask, quality_weights=q)
    if case == "ridge":
        options["ridge"] = 0
    elif case == "mask":
        options["physical_mask"] = mask.astype(int)
    elif case == "basis":
        options["basis"] = np.empty((4, 0))
    elif case == "scale":
        options["basis"] = basis * 2
    elif case == "weights":
        options["quality_weights"] = np.zeros(4)
    else:
        options["tolerance"] = 1
    with pytest.raises(ValueError):
        array_subspace_deconvolution(observed, waves, dt, t0, zero, times, **options)


def test_heldout_station_waveform_does_not_influence_fit():
    _, observed, waves, dt, t0, zero, times, basis, mask, q = problem()
    mask[1] = False

    def solve(sv):
        return array_subspace_deconvolution(
            sv,
            waves,
            dt,
            t0,
            zero,
            times,
            basis,
            ridge=0.15,
            physical_mask=mask,
            quality_weights=q,
        )

    reference = solve(observed)
    held_out = observed.copy()
    held_out[1] *= 1e100
    perturbed = solve(held_out)
    np.testing.assert_array_equal(
        perturbed["latent_coefficients"], reference["latent_coefficients"]
    )
    np.testing.assert_array_equal(
        perturbed["receiver_functions"], reference["receiver_functions"]
    )
    np.testing.assert_array_equal(perturbed["residual"][1], held_out[1])
    assert perturbed["objective"] > reference["objective"]


def test_nonfinite_ranges_are_reported():
    times = [[0.0, 1.0]]
    with pytest.raises(ValueError, match="orthonormal"):
        array_subspace_deconvolution(
            [[1, 1]], [[1]], 1.0, 0.0, 0, times, [[1e200]], ridge=1.0
        )
    with pytest.raises(ValueError, match="floating point range"):
        array_subspace_deconvolution(
            [[1e200, 1e200]], [[1]], 1.0, 0.0, 0, times, [[1.0]], ridge=1.0
        )
