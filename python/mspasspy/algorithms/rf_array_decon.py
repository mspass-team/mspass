"""Experimental single-event array deconvolution with modeled delays."""

from numbers import Integral, Real

import numpy as np
from scipy.fft import irfft, next_fast_len, rfft
from scipy.linalg import norm as euclidean_norm
from scipy.sparse import csr_matrix, diags


__all__ = ["RFArrayOperator", "array_deconvolution", "estimate_array_penalties"]


def _real_array(values, name):
    array = np.asanyarray(values)
    if (
        np.ma.is_masked(array)
        or array.dtype.kind not in "fiu"
        or not np.isfinite(array).all()
    ):
        raise ValueError(f"{name} must contain finite, unmasked real values")
    with np.errstate(over="ignore"):
        array = np.asarray(array, dtype=float)
    if not np.isfinite(array).all():
        raise ValueError(f"{name} exceeds the floating point range")
    return array


def _scalar(value, name, minimum):
    array = _real_array(value, name)
    if array.ndim != 0 or not isinstance(value, Real) or array < minimum:
        raise ValueError(f"{name} must be a real scalar of at least {minimum}")
    return float(array)


def _integer(value, name, minimum):
    if (
        not isinstance(value, Integral)
        or isinstance(value, (bool, np.bool_))
        or value < minimum
    ):
        raise ValueError(f"{name} must be an integer of at least {minimum}")
    return int(value)


class RFArrayOperator:
    """Apply the per-station forward model and its Euclidean adjoint.

    Wavelets are normalized independently by their L2 norms. Native data
    must be divided by `wavelet_norms[:, None]` before applying the adjoint
    in normalized data units. `support` identifies fractional impulses
    wholly within the native RF grid. The forward model crops ordinary
    linear convolution to the observed sample range. `wavelet_zero`
    is the common integer index of time zero within the source wavelets.
    `complete_support` requires the entire convolved atom
    to fit inside the recording.
    """

    def __init__(self, wavelets, dt, t0, wavelet_zero, comparison_times, n_samples):
        wavelets = _real_array(wavelets, "wavelets")
        if wavelets.ndim != 2 or not all(wavelets.shape):
            raise ValueError("wavelets must be a nonempty station-by-sample array")
        n_stations, n_wavelet = wavelets.shape
        dt = _scalar(dt, "dt", 0.0)
        if dt == 0:
            raise ValueError("dt must be positive")
        n_samples = _integer(n_samples, "n_samples", 1)
        wavelet_zero = _integer(wavelet_zero, "wavelet_zero", 0)
        if wavelet_zero >= n_wavelet:
            raise ValueError("wavelet_zero must be within the source wavelet")
        starts = _real_array(t0, "t0")
        if starts.ndim == 0:
            starts = np.full(n_stations, starts)
        elif starts.shape != (n_stations,):
            raise ValueError("t0 must be scalar or have one value per station")
        times = _real_array(comparison_times, "comparison_times")
        if times.ndim != 2 or times.shape[0] != n_stations or not times.shape[1]:
            raise ValueError("comparison_times must be a station-by-conversion array")
        if np.any(times[:, 1:] <= times[:, :-1]):
            raise ValueError("comparison_times rows must be strictly increasing")

        peak = np.max(np.abs(wavelets), axis=1)
        if np.any(peak == 0):
            raise ValueError("each station must have a nonzero source wavelet")
        normalized = wavelets / peak[:, None]
        relative_norm = np.linalg.norm(normalized, axis=1)
        with np.errstate(over="ignore"):
            self.wavelet_norms = peak * relative_norm
        if not np.isfinite(self.wavelet_norms).all():
            raise ValueError("source wavelet norms exceed the floating point range")
        normalized /= relative_norm[:, None]

        with np.errstate(over="ignore"):
            positions = (times - starts[:, None]) / dt
        last = n_samples - 1
        rounding_tolerance = 16 * np.finfo(float).eps * n_samples
        self.support = (positions >= -rounding_tolerance) & (
            positions <= last + rounding_tolerance
        )
        self.complete_support = (
            self.support
            & (positions - wavelet_zero >= -1e-9)
            & (positions + (n_wavelet - 1 - wavelet_zero) <= last + 1e-9)
        )
        positions = np.clip(positions, 0.0, last)
        nearest = np.rint(positions)
        positions = np.where(
            np.abs(positions - nearest) <= rounding_tolerance, nearest, positions
        )
        left = np.floor(positions).astype(np.intp)
        right = np.minimum(left + 1, last)
        self._right_weight = self.support * (positions - left)
        self._left_weight = self.support - self._right_weight
        offsets = n_samples * np.arange(n_stations, dtype=np.intp)[:, None]
        self._left = left + offsets
        self._right = right + offsets

        self.model_shape = times.shape
        self.data_shape = (n_stations, n_samples)
        self._window = slice(wavelet_zero, wavelet_zero + n_samples)
        self._fft_size = next_fast_len(n_samples + n_wavelet - 1, real=True)
        self._spectrum = rfft(normalized, n=self._fft_size)
        self._adjoint_spectrum = self._spectrum.conj()

        # Each supported scatter column sums to one. Its squared spectral
        # norm is bounded by the maximum absolute row sum (trace by trace).
        # Cropping convolution cannot increase its spectral norm.
        row_mass = self._scatter(np.ones(self.model_shape))
        scatter_bound = np.max(row_mass, axis=1)
        convolution_bound = np.max(np.abs(self._spectrum) ** 2, axis=1)
        self.station_lipschitz_bounds = scatter_bound * convolution_bound
        self.lipschitz_bound = float(np.max(self.station_lipschitz_bounds))

    def _coerce(self, values, shape, name):
        values = _real_array(values, name)
        if values.shape != shape:
            raise ValueError(f"{name} must have shape {shape}")
        return values

    def _scatter(self, reflectivity):
        size = int(np.prod(self.data_shape))
        left = np.bincount(
            self._left.ravel(),
            weights=(reflectivity * self._left_weight).ravel(),
            minlength=size,
        )
        right = np.bincount(
            self._right.ravel(),
            weights=(reflectivity * self._right_weight).ravel(),
            minlength=size,
        )
        return (left + right).reshape(self.data_shape)

    def scatter(self, reflectivity):
        """Place unshaped signed impulses on the original native RF time grid."""
        return self._scatter(
            self._coerce(reflectivity, self.model_shape, "reflectivity")
        )

    def _forward(self, reflectivity):
        native = self._scatter(reflectivity)
        modeled = irfft(
            rfft(native, n=self._fft_size) * self._spectrum, n=self._fft_size
        )
        return modeled[:, self._window]

    def forward(self, reflectivity):
        """Return predicted SV in normalized data units."""
        return self._forward(
            self._coerce(reflectivity, self.model_shape, "reflectivity")
        )

    def _adjoint(self, data):
        padded = np.zeros((self.data_shape[0], self._fft_size))
        padded[:, self._window] = data
        native = irfft(rfft(padded) * self._adjoint_spectrum, n=self._fft_size)
        native = np.ascontiguousarray(native[:, : self.data_shape[1]]).ravel()
        return (
            self._left_weight * native[self._left]
            + self._right_weight * native[self._right]
        )

    def adjoint(self, data):
        """Map data in normalized units to the shared conversion coordinates."""
        return self._adjoint(self._coerce(data, self.data_shape, "data"))


def _laplacian(adjacency, count, strength):
    if adjacency is None:
        if strength:
            raise ValueError("positive spatial_penalty requires adjacency")
        return None, 0.0
    edges = _real_array(adjacency, "adjacency")
    if (
        edges.shape != (count, count)
        or np.any(edges < 0)
        or np.any(np.diag(edges) != 0)
        or not np.array_equal(edges, edges.T)
    ):
        raise ValueError(
            "adjacency must be a symmetric, nonnegative matrix with zero diagonal"
        )
    scale = np.max(edges)
    if strength == 0 or scale == 0:
        return None, 0.0
    edges = edges / scale
    degree = np.sum(edges, axis=1)
    return (
        strength * (diags(degree) - csr_matrix(edges)) / np.max(degree),
        2.0 * strength,
    )


def _qualities(quality_weights, count):
    if quality_weights is None:
        return np.ones(count)
    weights = _real_array(quality_weights, "quality_weights")
    if weights.shape != (count,) or np.any(weights <= 0):
        raise ValueError("quality_weights must have one positive value per station")
    weights = weights / np.max(weights)
    if np.any(weights == 0):
        raise ValueError("quality_weights exceed the representable positive range")
    return weights / np.mean(weights)


def _column_norms(values):
    # Use the fast usual norm. Recompute only columns whose squares overflow
    # or underflow while the original amplitudes remain representable.
    with np.errstate(over="ignore", under="ignore", invalid="ignore"):
        norms = np.linalg.norm(values, axis=0)
    unstable = ~np.isfinite(norms) | (
        (norms > 0) & (norms < np.sqrt(np.finfo(float).tiny))
    )
    # Zero columns are common after thresholding. The inexpensive nonzero
    # check avoids applying the stable reduction to empty groups.
    unstable |= (norms == 0) & np.any(values != 0, axis=0)
    if np.any(unstable):
        norms[unstable] = np.hypot.reduce(values[:, unstable], axis=0)
    return norms


def estimate_array_penalties(
    noise,
    wavelets,
    dt,
    t0,
    wavelet_zero,
    comparison_times,
    *,
    quality_weights=None,
    group_quantile=0.95,
    sparsity_scale=0.25,
):
    """Estimate objective penalties from pre-event noise in original SV units.

    Provide one noise segment per station of the same sample count and
    interval as the target SV. The operator's `t0` and comparison delays
    are those of the target RF grid. A noise segment contributes by sample
    index, without requiring a P-relative arrival time for the noise itself.
    Use independent pre-event segments with processing comparable to SV.

    The weighted adjoint projects noise divided by the source wavelet
    norms. Only columns whose convolved atoms fit fully in every recording
    enter calibration. The L1 scale is `sparsity_scale` times the median
    absolute projection divided by the standard normal median factor
    0.67449. The group penalty is the `group_quantile` of column norms after
    soft-thresholding by this L1 scale. The scalar-only comparison penalty
    is the same quantile of absolute projections pooled over all stations
    and columns. These are empirical scales for the stated inverse.
    `station_projected_noise_share` reports each station's fraction of
    the total squared, weighted projection on the complete columns. The
    shares diagnose the distribution of calibration noise across stations.
    """
    noise = _real_array(noise, "noise")
    if noise.ndim != 2 or not all(noise.shape):
        raise ValueError("noise must be a nonempty station-by-sample array")
    quantile = _scalar(group_quantile, "group_quantile", 0.0)
    if quantile > 1:
        raise ValueError("group_quantile must be in [0, 1]")
    sparsity_scale = _scalar(sparsity_scale, "sparsity_scale", 0.0)
    count, samples = noise.shape
    operator = RFArrayOperator(
        wavelets, dt, t0, wavelet_zero, comparison_times, samples
    )
    if noise.shape != operator.data_shape:
        raise ValueError("noise and wavelets must have the same station count")
    quality = _qualities(quality_weights, count)
    complete = np.all(operator.complete_support, axis=0)
    if not np.any(complete):
        raise ValueError("no complete event-wide column for noise calibration")
    with np.errstate(over="ignore", invalid="ignore"):
        projected = quality[:, None] * operator.adjoint(
            noise / operator.wavelet_norms[:, None]
        )
        magnitude = np.abs(projected[:, complete])
        scale = float(np.median(magnitude) / 0.67449)
        sparsity = sparsity_scale * scale
        column_norms = _column_norms(np.maximum(magnitude - sparsity, 0))
        group = float(np.quantile(column_norms, quantile))
        scalar = float(np.quantile(magnitude, quantile))
    if not np.isfinite([sparsity, scale, group, scalar]).all():
        raise ValueError("projected noise scale exceeds the floating point range")
    if min(scale, group, scalar) <= 0:
        raise ValueError("no nonzero projected noise scale")
    # A common scale cancels in the energy shares and avoids overflowing
    # the square of a large but finite projected amplitude.
    scaled = magnitude / np.max(magnitude)
    station_energy = np.einsum("ij,ij->i", scaled, scaled)
    return {
        "station_projected_noise_share": station_energy / np.sum(station_energy),
        "sparsity_penalty": sparsity,
        "group_penalty": group,
        "scalar_sparsity_penalty": scalar,
        "calibrated_full_atoms": int(magnitude.size),
        "calibrated_lag_columns": int(np.count_nonzero(complete)),
    }


def _prox(values, step_l1, step_group, support):
    soft = np.maximum(np.abs(values) - step_l1, 0.0)
    soft *= support
    if step_group:
        norm = _column_norms(soft)
        shrink = np.divide(
            step_group, norm, out=np.ones_like(norm), where=norm > step_group
        )
        soft *= 1.0 - shrink
    return np.copysign(soft, values)


def array_deconvolution(
    sv,
    wavelets,
    dt,
    t0,
    wavelet_zero,
    comparison_times,
    *,
    group_penalty,
    sparsity_penalty=0.0,
    spatial_penalty=0.0,
    adjacency=None,
    quality_weights=None,
    max_iterations=200,
    tolerance=1e-5,
):
    """Jointly estimate station RFs for one event.

    `sv` and `wavelets` are station-by-sample arrays. Samples are uniformly
    spaced by `dt` seconds. `t0` specifies each SV row's P-relative start
    time. `wavelet_zero` is the common integer index for time zero within
    the station source wavelets.
    Each column of `comparison_times` gives predicted P-relative delays
    in seconds for the same conversion coordinate across stations. Times
    must be finite and strictly increasing along each row. Input masks
    must be resolved before inversion. Times outside a native recording
    simply have zero model support for that station.

    The smooth objective is half the squared data error after dividing
    each residual by its wavelet L2 norm and weighting by optional positive
    `quality_weights` normalized to mean one. An optional graph penalty is
    half `spatial_penalty` times the Laplacian quadratic form, normalized
    by maximum graph degree. Each column only uses edges between stations
    that support its conversion time. The nonsmooth objective adds `group_penalty`
    times the sum of column L2 norms and `sparsity_penalty` times the
    coefficient L1 norm. A column can be shared across the array while its
    amplitudes and signs vary by station. The L1 term also allows local
    phases. All penalties are in the stated objective units.

    Returns station-by-conversion `reflectivity`, native unshaped
    `receiver_functions`, `predicted` and `residual` in original data
    units, and per-column `support` (nonzero coefficients),
    `available_support`, and `coherence` (absolute signed sum divided
    by sum of absolute coefficients, zero for empty columns). The
    objective history includes the initial zero model and is nonincreasing
    up to floating point rounding. Convergence is measured by the
    relative norm of the proximal-gradient mapping. `zero_model` flags
    an entirely zero reflectivity estimate. A converged zero model is
    possible when the calibration penalties exceed the supported signal.
    """
    sv = _real_array(sv, "sv")
    if sv.ndim != 2 or not all(sv.shape):
        raise ValueError("sv must be a nonempty station-by-sample array")
    group_penalty = _scalar(group_penalty, "group_penalty", 0.0)
    sparsity_penalty = _scalar(sparsity_penalty, "sparsity_penalty", 0.0)
    spatial_penalty = _scalar(spatial_penalty, "spatial_penalty", 0.0)
    tolerance = _scalar(tolerance, "tolerance", 0.0)
    if tolerance == 0:
        raise ValueError("tolerance must be positive")
    max_iterations = _integer(max_iterations, "max_iterations", 1)

    count, samples = sv.shape
    operator = RFArrayOperator(
        wavelets, dt, t0, wavelet_zero, comparison_times, samples
    )
    if operator.data_shape != sv.shape:
        raise ValueError("sv and wavelets must have the same station count")
    quality = _qualities(quality_weights, count)
    graph, graph_bound = _laplacian(adjacency, count, spatial_penalty)
    # Restrict the graph per conversion coordinate without building one
    # matrix per column. A missing neighbor removes its contribution to
    # the supported station's diagonal as well as its off-diagonal entry.
    degree_removed = None if graph is None else graph @ operator.support.astype(float)
    with np.errstate(over="ignore"):
        observed = sv / operator.wavelet_norms[:, None]
    if not np.isfinite(observed).all():
        raise ValueError("normalized sv exceeds the floating point range")

    def smooth_gradient(model, residual):
        gradient = operator._adjoint(quality[:, None] * residual)
        if graph is not None:
            gradient += graph @ model - degree_removed * model
        return gradient

    def objective(model, residual):
        data_term = 0.5 * np.dot(quality, np.einsum("ij,ij->i", residual, residual))
        graph_term = (
            0
            if graph is None
            else 0.5 * np.sum(model * (graph @ model - degree_removed * model))
        )
        group_term = (
            group_penalty * np.sum(_column_norms(model)) if group_penalty else 0.0
        )
        sparse_term = (
            sparsity_penalty * np.sum(np.abs(model)) if sparsity_penalty else 0.0
        )
        return float(data_term + graph_term + group_term + sparse_term)

    # Apply a small rounding margin to the analytical upper bound.
    bound = float(np.max(quality * operator.station_lipschitz_bounds)) + graph_bound
    if not np.isfinite(bound):
        raise ValueError("combined gradient bound exceeds the floating point range")
    step = 1.0 / max(bound * (1 + 32 * np.finfo(float).eps), np.finfo(float).eps)
    step_l1, step_group = step * sparsity_penalty, step * group_penalty
    if not np.isfinite(step_l1) or not np.isfinite(step_group):
        raise ValueError("combined penalty step exceeds the floating point range")

    model = np.zeros(operator.model_shape)
    residual = -observed
    history = [objective(model, residual)]
    if not np.isfinite(history[0]):
        raise ValueError("initial objective exceeds the floating point range")
    initial_gradient = smooth_gradient(model, residual)
    reference = euclidean_norm(initial_gradient[operator.support]) * step
    if not np.isfinite(reference):
        raise ValueError("initial gradient exceeds the floating point range")
    extrapolated, extrapolated_residual, momentum = model, residual, 1.0
    extrapolated_gradient = initial_gradient
    restarts = 0
    converged = False

    for iteration in range(1, max_iterations + 1):
        candidate = _prox(
            extrapolated - step * extrapolated_gradient,
            step_l1,
            step_group,
            operator.support,
        )
        candidate_residual = operator._forward(candidate) - observed
        candidate_objective = objective(candidate, candidate_residual)
        rounding = 32 * np.finfo(float).eps * abs(history[-1])
        if candidate_objective - history[-1] > rounding and momentum != 1.0:
            # Restart from the last accepted iterate and its true residual.
            restarts += 1
            momentum = 1.0
            extrapolated, extrapolated_residual = model, residual
            extrapolated_gradient = smooth_gradient(model, residual)
            candidate = _prox(
                model - step * extrapolated_gradient,
                step_l1,
                step_group,
                operator.support,
            )
            candidate_residual = operator._forward(candidate) - observed
            candidate_objective = objective(candidate, candidate_residual)
        if not np.isfinite(candidate_objective):
            raise ValueError("solver objective exceeds the floating point range")
        if candidate_objective - history[-1] > rounding:
            # A nonaccelerated step can cross the floating point objective
            # floor. Keep the accepted point and check stationarity there.
            candidate, candidate_residual, candidate_objective = (
                model,
                residual,
                history[-1],
            )
        history.append(candidate_objective)

        scale = max(reference, euclidean_norm(candidate.ravel())) or 1.0
        if not np.isfinite(scale):
            raise ValueError("iterate norm exceeds the floating point range")
        if (
            euclidean_norm((candidate - extrapolated).ravel()) <= tolerance * scale
            or iteration == max_iterations
        ):
            gradient = smooth_gradient(candidate, candidate_residual)
            trial = _prox(
                candidate - step * gradient, step_l1, step_group, operator.support
            )
            optimality = float(euclidean_norm((candidate - trial).ravel()) / scale)
            if not np.isfinite(optimality):
                raise ValueError("relative optimality exceeds the floating point range")
            converged = optimality <= tolerance
            if converged or iteration == max_iterations:
                model, residual = candidate, candidate_residual
                break

        next_momentum = 0.5 * (1.0 + np.sqrt(1.0 + 4.0 * momentum**2))
        acceleration = (momentum - 1.0) / next_momentum
        extrapolated = candidate + acceleration * (candidate - model)
        extrapolated_residual = candidate_residual + acceleration * (
            candidate_residual - residual
        )
        extrapolated_gradient = smooth_gradient(extrapolated, extrapolated_residual)
        model, residual, momentum = candidate, candidate_residual, next_momentum

    totals = np.sum(np.abs(model), axis=0)
    coherence = np.divide(
        np.abs(np.sum(model, axis=0)),
        totals,
        out=np.zeros_like(totals),
        where=totals > 0,
    )
    with np.errstate(over="ignore", invalid="ignore"):
        predicted = operator._forward(model) * operator.wavelet_norms[:, None]
        data_residual = sv - predicted
    if not np.isfinite(coherence).all():
        raise ValueError("coherence exceeds the floating point range")
    if not np.isfinite(predicted).all() or not np.isfinite(data_residual).all():
        raise ValueError("predicted data or residual exceeds the floating point range")
    return {
        "reflectivity": model,
        "receiver_functions": operator._scatter(model),
        "predicted": predicted,
        "residual": data_residual,
        "support": np.count_nonzero(model, axis=0),
        "available_support": np.count_nonzero(operator.support, axis=0),
        "coherence": coherence,
        "objective": history[-1],
        "objective_history": np.asarray(history),
        "iterations": iteration,
        "converged": converged,
        "zero_model": not np.any(totals),
        "optimality": optimality,
        "restarts": restarts,
    }
