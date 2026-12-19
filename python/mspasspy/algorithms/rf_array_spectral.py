"""Experimental spectral receiver functions with held-out array priors."""

from numbers import Integral, Real

import numpy as np
from scipy.fft import irfft, next_fast_len, rfft, rfftfreq
from scipy.ndimage import uniform_filter1d
from scipy.signal import butter, fftconvolve, sosfiltfilt
from scipy.signal.windows import tukey

from .rf_array_decon import _real_array


__all__ = [
    "array_spectral_deconvolution",
    "fit_array_prediction_weights",
    "predict_array_waveforms",
]


def _scalar(value, name):
    array = _real_array(value, name)
    if not isinstance(value, Real):
        raise ValueError(f"{name} must be a real scalar")
    return float(array)


def _source(wavelets, zero, n):
    wavelets = _real_array(wavelets, "wavelets")
    if wavelets.ndim != 2 or wavelets.shape[0] != n or wavelets.shape[1] < 3:
        raise ValueError("wavelets must have at least three samples per station")
    if (
        not isinstance(zero, Integral)
        or isinstance(zero, (bool, np.bool_))
        or not 0 <= zero < wavelets.shape[1]
    ):
        raise ValueError("wavelet_zero must be an integer index into the wavelets")
    if np.any(np.all(wavelets == wavelets[:, :1], axis=1)):
        raise ValueError("each source wavelet must be nonconstant")
    return wavelets


def _comparison(values, n):
    times = _real_array(values, "comparison_times")
    with np.errstate(over="ignore"):
        steps = np.diff(times, axis=1) if times.ndim == 2 else np.empty(0)
    if (
        times.ndim != 2
        or times.shape[0] != n
        or times.shape[1] < 2
        or not np.isfinite(steps).all()
        or np.any(steps <= 0)
    ):
        raise ValueError(
            "comparison_times needs finite increasing lags for each station"
        )
    return times


def _quality(values, n):
    weights = np.ones(n) if values is None else _real_array(values, "quality_weights")
    if weights.shape != (n,) or np.any(weights <= 0):
        raise ValueError(
            "quality_weights must contain one positive weight per training station"
        )
    return weights


def _edges(values, shape):
    edges = _real_array(values, "adjacency")
    if edges.shape != shape or np.any(edges < 0):
        raise ValueError(f"adjacency must be nonnegative with shape {shape}")
    return edges


def _taper(rows):
    return (rows - rows.mean(axis=1, keepdims=True)) * tukey(rows.shape[1], alpha=0.1)


def _features(observed, wavelets, noise, dt, zero, lag0, comparison_times):
    observed = _real_array(observed, "observed")
    noise = _real_array(noise, "noise")
    dt = _scalar(dt, "dt")
    lag0 = _scalar(lag0, "lag0")
    if not np.finfo(float).tiny <= dt < 0.5 / 0.35:
        raise ValueError(
            "dt must be positive with the reliability passband below Nyquist"
        )
    if (
        observed.ndim != 2
        or not len(observed)
        or observed.shape[1] < 2
        or observed.shape != noise.shape
    ):
        raise ValueError(
            "observed and noise need matching nonempty station-by-sample shapes"
        )
    n, m = observed.shape
    wavelets = _source(wavelets, zero, n)
    comparison = _comparison(comparison_times, n)
    with np.errstate(over="ignore"):
        native_times = lag0 + dt * np.arange(m)
    if not np.isfinite(native_times).all() or np.any(np.diff(native_times) <= 0):
        raise ValueError("the native time grid must be finite and strictly increasing")

    k = wavelets.shape[1]
    nfft = next_fast_len(2 * m + k)
    # The common per-row scale cancels from the RF and prior gain.
    scale = np.maximum(np.abs(wavelets).max(axis=1), np.abs(noise).max(axis=1))
    wave = rfft(_taper(wavelets / scale[:, None]), n=nfft)
    wave *= np.exp(2j * np.pi * rfftfreq(nfft) * zero)
    noise_fft = rfft(_taper(noise / scale[:, None]), n=nfft)
    power = np.abs(wave) ** 2
    peak = power.max(axis=1, keepdims=True)
    if np.any(peak == 0):
        raise ValueError("each tapered source must have nonzero spectral power")
    width = max(1, 2 * round((0.04 * nfft * dt - 1) / 2) + 1)
    noise_power = uniform_filter1d(np.abs(noise_fft) ** 2, size=width, axis=1)
    stabilizer = 0.01 * peak + noise_power.clip(min=0) * (k / m)
    denominator = power + stabilizer
    with np.errstate(over="ignore", divide="ignore", invalid="ignore"):
        transfer = wave.conj() / denominator
        gain = stabilizer / denominator
        observed_fft = rfft(_taper(observed / scale[:, None]), n=nfft)
        individual = irfft(transfer * observed_fft, n=nfft)[:, :m].copy()
        noise_rf = irfft(transfer * noise_fft, n=nfft)[:, :m]
    if not np.isfinite(individual).all() or not np.isfinite(noise_rf).all():
        raise ValueError("spectral RF exceeds the floating point range")

    sos = butter(4, [0.04, 0.35], btype="bandpass", fs=1 / dt, output="sos")
    filtered_noise = sosfiltfilt(sos, noise_rf, axis=1, padlen=min(m - 1, 27))
    amplitude = np.abs(filtered_noise).max(axis=1)
    scaled = filtered_noise / np.where(amplitude > 0, amplitude, 1)[:, None]
    rms = amplitude * np.sqrt(np.mean(scaled**2, axis=1))
    reliability = 1 / np.maximum(rms, np.sqrt(np.finfo(float).tiny))

    with np.errstate(over="ignore", divide="ignore"):
        cutoff = np.minimum(0.4 / np.diff(comparison, axis=1).max(axis=1), 0.475 / dt)
    mass = np.empty_like(comparison)
    for row in range(n):
        sos = butter(6, cutoff[row], fs=1 / dt, output="sos")
        filtered = sosfiltfilt(sos, individual[row], padlen=min(m - 1, 21))
        mass[row] = np.interp(comparison[row], native_times, filtered, left=0, right=0)
    with np.errstate(over="ignore", invalid="ignore"):
        mass *= np.gradient(comparison, axis=1) / dt
    if not np.isfinite(mass).all() or not np.isfinite(reliability).all():
        raise ValueError(
            "comparison mass or reliability exceeds the floating point range"
        )
    return individual, mass, reliability, gain, nfft


def _average(mass, log_weights):
    weight = np.exp(log_weights - log_weights.max())
    return (weight / weight.sum()) @ mass


def _templates(mass, reliability, quality, adjacency):
    relative = reliability / np.median(reliability)
    log_weight = np.log(np.clip(relative, 0.25, 4)) + np.log(quality)
    global_mass = _average(mass, log_weight)
    local_mass = np.broadcast_to(global_mass, (len(adjacency), len(global_mass))).copy()
    for row, edges in enumerate(adjacency):
        neighbors = edges > 0
        if np.any(neighbors):
            local_mass[row] = _average(
                mass[neighbors], log_weight[neighbors] + np.log(edges[neighbors])
            )
    return global_mass, local_mass


def _scatter(mass, times, lag0, dt, m):
    with np.errstate(over="ignore"):
        position = (times - lag0) / dt
    row, col = np.nonzero((position > -1) & (position < m))
    position = position[row, col]
    left = np.floor(position).astype(np.intp)
    fraction = position - left
    values = mass[row, col]
    native = np.zeros((len(times), m))
    use = left >= 0
    np.add.at(native, (row[use], left[use]), values[use] * (1 - fraction[use]))
    use = left + 1 < m
    np.add.at(native, (row[use], left[use] + 1), values[use] * fraction[use])
    return native


def array_spectral_deconvolution(
    observed,
    wavelets,
    noise,
    dt,
    wavelet_zero,
    lag0,
    comparison_times,
    adjacency,
    *,
    global_weight,
    local_weight,
    quality_weights=None,
):
    """Estimate unshaped RFs for one event on the grid lag0 + dt * arange(m).

    Observed SV and pre-event noise have shape (stations, m). The source
    wavelets share an integer zero index. Comparison-time columns represent
    corresponding conversions. The symmetric, nonnegative adjacency has a
    zero diagonal. All time values are in seconds relative to a common origin.

    Each prior excludes the target station and averages signed, anti-aliased
    training mass with clipped inverse pre-event RF RMS and optional positive
    quality weights. The local template falls back to the global template for
    isolated stations. Supply nonnegative prior coefficients with sum at most
    one. A spectral ridge gain controls how much of the prior enters the RF.

    Returns receiver_functions, individual and prior on the native grid,
    reliability and local_neighbor_count per station, prior_gain on the
    one-sided frequency grid, and nfft. Tapering, stationary noise and FFT
    padding approximate the finite-window convolution model near its edges.
    """
    a = _scalar(global_weight, "global_weight")
    b = _scalar(local_weight, "local_weight")
    if min(a, b) < 0 or a + b > 1:
        raise ValueError("prior weights must be nonnegative and sum to at most one")
    individual, mass, reliability, gain, nfft = _features(
        observed,
        wavelets,
        noise,
        dt,
        wavelet_zero,
        lag0,
        comparison_times,
    )
    n, m = individual.shape
    edges = _edges(adjacency, (n, n))
    if n < 2 or np.any(np.diag(edges) != 0) or not np.array_equal(edges, edges.T):
        raise ValueError(
            "provide at least two stations and symmetric adjacency with zero diagonal"
        )
    quality = _quality(quality_weights, n)
    stations = np.arange(n)
    combined = np.zeros_like(mass)
    if a or b:
        for target in stations:
            train = stations != target
            global_mass, local_mass = _templates(
                mass[train],
                reliability[train],
                quality[train],
                edges[target : target + 1, train],
            )
            combined[target] = a * global_mass + b * local_mass[0]
    prior = _scatter(combined, np.asarray(comparison_times, dtype=float), lag0, dt, m)
    receiver_functions = individual + irfft(gain * rfft(prior, n=nfft), n=nfft)[:, :m]
    if not np.isfinite(receiver_functions).all():
        raise ValueError("updated RF exceeds the floating point range")
    return {
        "receiver_functions": receiver_functions,
        "individual": individual,
        "prior": prior,
        "reliability": reliability,
        "local_neighbor_count": np.count_nonzero(edges, axis=1),
        "prior_gain": gain,
        "nfft": nfft,
    }


def predict_array_waveforms(
    observed,
    wavelets,
    noise,
    dt,
    wavelet_zero,
    lag0,
    comparison_times,
    held_wavelets,
    held_comparison_times,
    adjacency,
    *,
    quality_weights=None,
):
    """Predict held-out SV in its native units from separate training rows.

    Inputs before held_wavelets are training observations, sources, noise and
    timing. Held-out inputs consist of direct source wavelets and comparison
    times, plus a nonnegative (held stations, training stations) adjacency.
    The caller is responsible for disjoint training and held-out stations.
    Quality weights apply to training only. Each synthesized template is
    linearly convolved with centered, tapered held direct L and cropped at
    wavelet_zero to the training trace length. Return global_prediction and
    local_prediction, both on the native time grid. Isolated held stations
    use the global template for their local prediction.
    """
    individual, mass, reliability, _, _ = _features(
        observed,
        wavelets,
        noise,
        dt,
        wavelet_zero,
        lag0,
        comparison_times,
    )
    n, m = individual.shape
    held_wavelets = _real_array(held_wavelets, "held_wavelets")
    if held_wavelets.ndim != 2 or not len(held_wavelets):
        raise ValueError("held_wavelets must contain at least one station")
    n_held = len(held_wavelets)
    held_wavelets = _source(held_wavelets, wavelet_zero, n_held)
    times = _comparison(held_comparison_times, n_held)
    if times.shape[1] != mass.shape[1]:
        raise ValueError("training and held-out comparison columns must correspond")
    edges = _edges(adjacency, (n_held, n))
    global_mass, local_mass = _templates(
        mass, reliability, _quality(quality_weights, n), edges
    )
    scale = np.abs(held_wavelets).max(axis=1, keepdims=True)
    source = _taper(held_wavelets / scale)
    if np.any(~source.any(axis=1)):
        raise ValueError("each tapered held source must be nonzero")
    predictions = {}
    for name, template in (
        ("global_prediction", np.broadcast_to(global_mass, times.shape)),
        ("local_prediction", local_mass),
    ):
        response = _scatter(template, times, lag0, dt, m)
        convolved = fftconvolve(response, source, mode="full", axes=1)
        with np.errstate(over="ignore", invalid="ignore"):
            predicted = convolved[:, wavelet_zero : wavelet_zero + m] * scale
        if not np.isfinite(predicted).all():
            raise ValueError("predicted SV exceeds the floating point range")
        predictions[name] = predicted
    return predictions


def fit_array_prediction_weights(
    observed,
    global_prediction,
    local_prediction,
    *,
    sample_mask=None,
):
    """Fit two nonnegative coefficients with sum at most one.

    Supply independently held-out predictions on the same (rows, samples)
    grid as observed. A boolean mask may select samples across all rows or
    independently per row. Each row contributes equally to squared error
    divided by observed energy and must have positive selected energy.
    Returns global_weight, local_weight and relative_squared_error.
    """
    observed = _real_array(observed, "observed")
    global_prediction = _real_array(global_prediction, "global_prediction")
    local_prediction = _real_array(local_prediction, "local_prediction")
    if (
        observed.ndim != 2
        or not all(observed.shape)
        or global_prediction.shape != observed.shape
        or local_prediction.shape != observed.shape
    ):
        raise ValueError(
            "observed and both predictions must share shape (rows, samples)"
        )
    if sample_mask is None:
        mask = np.ones(observed.shape, dtype=bool)
    else:
        mask = np.asanyarray(sample_mask)
        if (
            np.ma.is_masked(mask)
            or mask.dtype.kind != "b"
            or mask.shape not in (observed.shape, observed.shape[1:])
        ):
            raise ValueError(
                "sample_mask must be boolean and match samples or rows by samples"
            )
        mask = np.broadcast_to(mask, observed.shape)

    # Scale before forming energies, including on platforms where longdouble
    # has the same exponent range as float64.
    reference = np.where(mask, observed, 0).astype(np.longdouble)
    peak = np.max(np.abs(reference), axis=1, keepdims=True)
    if np.any(peak == 0):
        raise ValueError("each row must have positive selected observed energy")
    reference /= peak
    norm = np.sqrt(np.sum(reference * reference, axis=1, keepdims=True))
    y = (reference / norm)[mask]
    with np.errstate(over="ignore", invalid="ignore"):
        g = (
            (np.where(mask, global_prediction, 0).astype(np.longdouble) / peak) / norm
        )[mask]
        local = (
            (np.where(mask, local_prediction, 0).astype(np.longdouble) / peak) / norm
        )[mask]
        edges = (
            (y, g, (0, 0), (1, 0)),
            (y, local, (0, 0), (0, 1)),
            (y - g, local - g, (1, 0), (-1, 1)),
        )

    candidates = [(0.0, 0.0), (1.0, 0.0), (0.0, 1.0)]
    for target, direction, base, step in edges:
        with np.errstate(over="ignore", invalid="ignore"):
            energy = direction @ direction
            cross = direction @ target
        if not np.isfinite(energy) or not np.isfinite(cross):
            raise ValueError(
                "normalized prediction moments exceed the floating point range"
            )
        if energy > 0:
            with np.errstate(over="ignore"):
                t = float(np.clip(cross / energy, 0, 1))
            candidates.append((base[0] + step[0] * t, base[1] + step[1] * t))

    # The orthogonal interior solve avoids subtracting nearly equal Gram
    # determinants. The edge candidates cover rank-deficient predictors.
    first, second = (g, local) if g @ g >= local @ local else (local, g)
    length2 = first @ first
    if length2 > 0:
        projection = (first @ second) / length2
        orthogonal = second - projection * first
        remaining = orthogonal @ orthogonal
        if remaining > np.finfo(np.longdouble).eps ** 2 * (second @ second):
            b = (orthogonal @ y) / remaining
            a = (first @ y) / length2 - projection * b
            if min(a, b) >= 0 and a + b <= 1:
                weights = (float(a), float(b))
                candidates.append(weights if first is g else weights[::-1])

    def objective(weights):
        a, b = weights
        residual = y - a * g - b * local
        return residual @ residual / len(observed)

    best = min(candidates, key=objective)
    return {
        "global_weight": best[0],
        "local_weight": best[1],
        "relative_squared_error": float(objective(best)),
    }
