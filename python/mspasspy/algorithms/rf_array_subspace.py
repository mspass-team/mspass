"""Experimental damped array inversion in a supplied station subspace."""

import numpy as np
from scipy.linalg import norm
from scipy.sparse.linalg import LinearOperator, lsmr

from mspasspy.algorithms.rf_array_decon import (
    RFArrayOperator,
    _integer,
    _qualities,
    _real_array,
    _scalar,
)


__all__ = ["array_subspace_deconvolution"]


_STOP_REASONS = (
    "zero_initial_solution",
    "compatible_residual",
    "least_squares_residual",
    "condition_limit",
    "compatible_residual_at_machine_precision",
    "least_squares_residual_at_machine_precision",
    "condition_limit_at_machine_precision",
    "iteration_limit",
)


class SubspaceOperator(LinearOperator):
    """Weighted native waveforms from signed spatial mode coefficients."""

    def __init__(self, native, basis, physical_mask=None, quality_weights=None):
        n_stations, n_coordinates = native.model_shape
        basis = _real_array(basis, "basis")
        if (
            basis.ndim != 2
            or basis.shape[0] != n_stations
            or not 1 <= basis.shape[1] <= n_stations
        ):
            raise ValueError("basis must be a station-by-mode array")
        with np.errstate(over="ignore", invalid="ignore"):
            gram = basis.T @ basis
        if not np.allclose(gram, np.eye(basis.shape[1]), rtol=0, atol=2e-10):
            raise ValueError("basis columns must be orthonormal")

        support = native.support.copy()
        if physical_mask is not None:
            physical_mask = np.asanyarray(physical_mask)
            if (
                physical_mask.shape != native.model_shape
                or physical_mask.dtype.kind != "b"
                or np.ma.is_masked(physical_mask)
            ):
                raise ValueError(
                    "physical_mask must be a Boolean station-by-coordinate array"
                )
            support &= physical_mask

        self.native = native
        self.basis = basis
        self.support = support
        self.latent_shape = (basis.shape[1], n_coordinates)
        self.root_quality = np.sqrt(_qualities(quality_weights, n_stations))[:, None]
        super().__init__(
            dtype=np.dtype(float),
            shape=(int(np.prod(native.data_shape)), int(np.prod(self.latent_shape))),
        )

    def expand(self, latent):
        """Map signed mode coefficients to the supported station coordinates."""
        return np.where(self.support, self.basis @ latent, 0.0)

    def _matvec(self, vector):
        reflectivity = self.expand(vector.reshape(self.latent_shape))
        return (self.root_quality * self.native.forward(reflectivity)).ravel()

    def _rmatvec(self, vector):
        samples = vector.reshape(self.native.data_shape)
        projected = self.native.adjoint(self.root_quality * samples)
        return (self.basis.T @ np.where(self.support, projected, 0.0)).ravel()


def array_subspace_deconvolution(
    sv,
    wavelets,
    dt,
    t0,
    wavelet_zero,
    comparison_times,
    basis,
    *,
    ridge,
    physical_mask=None,
    quality_weights=None,
    max_iterations=500,
    tolerance=1e-8,
):
    """Fit a single event without thresholding in a specified station subspace.

    Rows of `sv`, `wavelets`, `comparison_times`, and `basis` refer to
    the same ordered stations. The time origin and modeled coordinate
    definitions follow RFArrayOperator. The station model at each coordinate
    equals `basis @ latent_coefficients` where native and optional physical
    support permit it. The matrix-free inverse minimizes half the wavelet
    L2-normalized squared SV error, weighted by mean-one station weights,
    plus `ridge / 2` times the squared norm of the latent coefficients.

    Native receiver functions are unshaped. Predictions and residuals
    have original SV units. Support counts describe nonzero coefficients
    and available stations, and coherence measures absolute polarity
    agreement (zero in empty columns). Small nonzero coefficients are
    expected. LSMR exit code and the relative norm of the normal-equation
    residual describe numerical convergence. `stop_code` and `stop_reason`
    report complementary numeric and named stopping criteria. The default
    tolerance controls the LSMR residual tests, while `optimality` gives
    the final normal-equation residual relative to the zero start.
    """
    sv = _real_array(sv, "sv")
    if sv.ndim != 2 or not all(sv.shape):
        raise ValueError("sv must be a nonempty station-by-sample array")
    ridge = _scalar(ridge, "ridge", 0.0)
    if ridge == 0:
        raise ValueError("ridge must be positive")
    tolerance = _scalar(tolerance, "tolerance", 0.0)
    if not 0 < tolerance < 1:
        raise ValueError("tolerance must be in (0, 1)")
    max_iterations = _integer(max_iterations, "max_iterations", 1)
    native = RFArrayOperator(
        wavelets, dt, t0, wavelet_zero, comparison_times, sv.shape[1]
    )
    if native.data_shape != sv.shape:
        raise ValueError("sv and wavelets must have the same station count")
    operator = SubspaceOperator(native, basis, physical_mask, quality_weights)

    with np.errstate(over="ignore", invalid="ignore"):
        observed = (
            operator.root_quality * (sv / native.wavelet_norms[:, None])
        ).ravel()
    if not np.isfinite(observed).all() or norm(observed) > np.sqrt(np.finfo(float).max):
        raise ValueError("normalized SV objective exceeds the floating point range")
    # Completely excluded stations contribute a constant to the data loss.
    # Keep that constant in the reported objective, but exclude it from
    # the relative stopping criterion so withheld data cannot affect the fit.
    fitted_stations = np.any(operator.support, axis=1) & np.any(operator.basis, axis=1)
    fitted_data = np.where(
        fitted_stations[:, None], observed.reshape(native.data_shape), 0.0
    ).ravel()
    coefficients, code, iterations, *_ = lsmr(
        operator,
        fitted_data,
        damp=np.sqrt(ridge),
        atol=tolerance,
        btol=tolerance,
        conlim=0.0,
        maxiter=max_iterations,
    )
    fitted_prediction = operator @ coefficients
    weighted_residual = fitted_prediction - observed
    gradient = operator.rmatvec(fitted_prediction - fitted_data) + ridge * coefficients
    reference = norm(operator.rmatvec(fitted_data)) or 1.0
    optimality = float(norm(gradient) / reference)
    objective = 0.5 * (
        np.dot(weighted_residual, weighted_residual)
        + ridge * np.dot(coefficients, coefficients)
    )
    latent = coefficients.reshape(operator.latent_shape)
    reflectivity = operator.expand(latent)
    with np.errstate(over="ignore", invalid="ignore"):
        predicted = native.forward(reflectivity) * native.wavelet_norms[:, None]
        residual = sv - predicted
    if (
        not np.isfinite([objective, optimality]).all()
        or not np.isfinite(predicted).all()
        or not np.isfinite(residual).all()
    ):
        raise ValueError("solution or diagnostics exceed the floating point range")
    totals = np.abs(reflectivity).sum(axis=0)
    return {
        "latent_coefficients": latent,
        "reflectivity": reflectivity,
        "receiver_functions": native.scatter(reflectivity),
        "predicted": predicted,
        "residual": residual,
        "atom_support": operator.support,
        "available_support": np.count_nonzero(operator.support, axis=0),
        "support": np.count_nonzero(reflectivity, axis=0),
        "coherence": np.divide(
            np.abs(reflectivity.sum(axis=0)),
            totals,
            out=np.zeros_like(totals),
            where=totals > 0,
        ),
        "objective": float(objective),
        "optimality": optimality,
        "iterations": int(iterations),
        "stop_code": int(code),
        "stop_reason": _STOP_REASONS[code],
        "converged": code in (0, 1, 2, 4, 5),
        "zero_model": not np.any(reflectivity),
    }
