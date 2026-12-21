"""Estimate cross-fitted incident-P source wavelets for receiver functions."""

from itertools import combinations
from numbers import Real

import numpy as np
from scipy.fft import irfft, next_fast_len, rfft
from scipy.ndimage import uniform_filter1d
from scipy.signal import butter, sosfiltfilt
from scipy.signal.windows import tukey

from .rf_array_decon import _real_array


__all__ = ["estimate_array_wavelets", "estimate_array_wavelet_consensus"]


_ITERATIONS = 3
_MIN_COHERENCE = 0.2


def _pair(value, name):
    limits = _real_array(value, name)
    if limits.shape != (2,) or limits[0] >= limits[1]:
        raise ValueError(f"{name} must be two increasing real values")
    return limits


def _demean_and_taper(rows):
    return (rows - rows.mean(axis=-1, keepdims=True)) * tukey(rows.shape[-1], alpha=0.1)


def _scaled(rows):
    peak = np.abs(rows).max(axis=-1, keepdims=True)
    return rows / np.where(peak > 0, peak, 1), peak


def _resample(row, source_time, target_time):
    return np.interp(target_time, source_time, row, left=0.0, right=0.0)


def _rms(array, axis=-1):
    return np.sqrt(np.mean(array**2, axis=axis))


def _centered_rms(array):
    residual = array - array[0]
    return _rms(residual - residual.mean())


def _window_filter(rows, sos):
    if sos is None:
        return rows
    centered = rows - rows.mean(axis=-1, keepdims=True)
    return sosfiltfilt(sos, centered, padlen=min(rows.shape[-1] - 1, 27))


def _shift_candidates(template, times, source, shifts, sos):
    candidates = _resample(template, times, (source[None] - shifts[:, None]).ravel())
    candidates = _window_filter(candidates.reshape(len(shifts), len(source)), sos)
    return candidates, np.sqrt(np.einsum("ij,ij->i", candidates, candidates))


def _align(template, trace, times, source, shifts, candidates, lengths, sos=None):
    """Return lag, signed correlation and gain relative to the template."""
    target = _window_filter(trace, sos)
    target_norm = np.linalg.norm(target)
    if target_norm == 0:
        return 0.0, 0.0, 0.0
    correlation = np.divide(
        candidates @ target,
        lengths * target_norm,
        out=np.zeros(len(shifts)),
        where=lengths > 0,
    )
    absolute = np.abs(correlation)
    best = int(np.argmax(absolute))
    lag = shifts[best]
    fitted = candidates[best]
    if 0 < best < len(shifts) - 1:
        before, center, after = absolute[best - 1 : best + 2]
        left, right = lag - shifts[best - 1], shifts[best + 1] - lag
        slope_left, slope_right = (center - before) / left, (after - center) / right
        quadratic = (slope_right - slope_left) / (left + right)
        if quadratic < 0:
            linear = slope_left + left * quadratic
            offset = np.clip(-linear / (2 * quadratic), -left / 2, right / 2)
            refined = lag + offset
            trial = _window_filter(_resample(template, times, source - refined), sos)
            trial_norm = np.linalg.norm(trial)
            if (
                trial_norm
                and abs(trial @ target) / (trial_norm * target_norm) >= absolute[best]
            ):
                lag, fitted = refined, trial
    length = np.linalg.norm(fitted)
    if length == 0:
        return float(lag), 0.0, 0.0
    cross = fitted @ target
    return (
        float(lag),
        float(np.clip(cross / (length * target_norm), -1, 1)),
        float(cross / length**2),
    )


def _reliability(snr):
    ordered = np.sort(snr)
    middle = np.logaddexp(ordered[(len(ordered) - 1) // 2], ordered[len(ordered) // 2])
    return np.exp(np.clip(snr - (middle - np.log(2)), -np.log(4), np.log(4)))


def _beam(rows, band_rows, times, fit, shifts, snr, quality, sos):
    """Train one deterministic robust array stack without held input."""
    strength = _rms(band_rows[:, fit])
    good = strength > np.sqrt(np.finfo(float).tiny)
    if not good.any():
        return None, None, 0.0
    rows, band_rows, strength = rows[good], band_rows[good], strength[good]
    snr, quality = snr[good], quality[good]
    reliability = _reliability(snr)
    quality = quality / quality.max()
    trace = band_rows[:, fit]
    unit = trace / np.linalg.norm(trace, axis=1, keepdims=True)
    # Keep the exact all-station medoid while bounding matrix workspace.
    score = np.empty(len(unit))
    block = max(1, 1_048_576 // len(unit))
    for start in range(0, len(unit), block):
        section = slice(start, start + block)
        similarities = unit[section] @ unit.T
        np.abs(similarities, out=similarities)
        score[section] = similarities.sum(axis=1)
    best = np.flatnonzero(np.isclose(score, score.max(), rtol=1e-13, atol=1e-13))
    best = best[snr[best] == snr[best].max()]
    if len(best) > 1:
        # Canonical orientation and lexicographic tie-break avoid row-order dependence.
        direct = trace[best] / strength[best, None]
        peak = np.argmax(np.abs(direct), axis=1)
        direct *= np.sign(
            direct[
                np.arange(len(best)),
                peak,
            ]
        )[..., None]
        best = best[np.lexsort(direct.T[::-1])[:1]]
    candidate = int(best[0])
    orient = np.sign(trace[candidate, np.argmax(np.abs(trace[candidate]))])
    template = orient * rows[candidate] / strength[candidate]
    band = orient * band_rows[candidate] / strength[candidate]
    ess = 1.0
    fit_time = times[fit]
    for _ in range(_ITERATIONS):
        aligned, residual, weight = [], [], []
        candidates, lengths = _shift_candidates(band, times, fit_time, shifts, None)
        for row, filtered, rel, q in zip(rows, band_rows, reliability, quality):
            lag, corr, gain = _align(
                band, filtered[fit], times, fit_time, shifts, candidates, lengths
            )
            if abs(corr) < _MIN_COHERENCE or gain == 0:
                continue
            change = _resample(row, times, times + lag) / gain
            filtered_change = _resample(filtered, times, fit_time + lag) / gain
            aligned.append(change)
            residual.append(_rms(filtered_change - band[fit]))
            weight.append(rel * q)
        if not aligned:
            break
        residual = np.asarray(residual)
        cutoff = max(0.15, 1.5 * np.median(residual))
        weight = np.asarray(weight) * cutoff / np.maximum(cutoff, residual)
        if not np.any(weight):
            break
        weight /= weight.sum()
        update = weight @ np.asarray(aligned)
        update_band = sosfiltfilt(sos, update, padlen=min(len(times) - 1, 27))
        norm = _rms(update_band[fit])
        if norm == 0 or not np.isfinite(norm):
            break
        template, band = update / norm, update_band / norm
        ess = float(1 / np.sum(weight**2))
    return template, band, ess


def _blend(local, shared, noise, local_scale, noise_scale, coherence, dt):
    """Estimate the share of the common source at each padded FFT frequency."""
    m = len(local)
    if coherence < _MIN_COHERENCE or noise_scale == 0:
        return local.copy(), 0.0
    nfft = next_fast_len(3 * m)
    width = max(1, 2 * round((0.08 * nfft * dt - 1) / 2) + 1)

    def smooth(power):
        return uniform_filter1d(power, size=width).clip(min=0)

    difference = rfft(shared - local, n=nfft)
    residual_power = smooth(np.abs(difference) ** 2)
    noise_power = smooth(np.mean(np.abs(rfft(noise, n=nfft)) ** 2, axis=0))
    # Compute the power ratio in log space without materializing raw squared amplitudes.
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = np.log(noise_power) - np.log(residual_power)
    ratio += 2 * (np.log(noise_scale) - np.log(local_scale))
    fraction = np.exp(np.minimum(ratio, 0)) * coherence**2
    fraction[noise_power == 0] = 0.0
    result = local + irfft(fraction * difference, n=nfft)[:m]
    power = np.abs(rfft(local, n=nfft)) ** 2
    return result, float((power @ fraction) / power.sum())


def estimate_array_wavelets(
    wavelets,
    noise,
    dt,
    t0,
    folds,
    *,
    fit_window=(-2.0, 6.0),
    max_shift=1.0,
    alignment_band=(0.05, 1.0),
    quality_weights=None,
):
    """Estimate incident-P source wavelets on each receiver's native grid.

    Parameters
    ----------
    wavelets : array_like, shape (n_stations, n_samples)
        Direct-P windows for one event, in common physical units. Supply
        longitudinal L or already aligned vertical traces. Component rotation,
        response removal and the initial P alignment are caller responsibilities.
    noise : array_like, shape (n_stations, n_noise)
        Pre-event noise in the same component, units and sample interval,
        aligned by station. At least one complete source-length window is
        required per receiver.
    dt : float
        Common sample interval in seconds.
    t0 : float or array_like, shape (n_stations,)
        Actual time of the first source sample, in seconds relative to the
        initial P pick. Fractional offsets are preserved. Every returned
        source wavelet has the same sample times as its input row,
        `t0[i] + dt * arange(n_samples)`.
    folds : array_like of int, shape (n_stations,)
        Station-disjoint fold labels. Supply at least two distinct labels.
        Every receiver in a held fold is excluded from that fold's training.
    fit_window : pair of float, optional
        Early-P interval in seconds relative to the P pick. Its intersection
        with the station grids must contain enough shared samples to align.
    max_shift : float, optional
        Maximum absolute residual lag in seconds. Use a small physically
        plausible bound and an early P window. Maximizing absolute correlation
        can still choose an adjacent cycle of a narrowband pulse.
    alignment_band : pair of float, optional
        Lower and upper alignment frequencies in Hz, strictly below Nyquist.
    quality_weights : array_like, shape (n_stations,), optional
        Positive relative training weights. The default gives all stations
        equal quality before noise and residual reweighting.

    Returns
    -------
    dict
        Waveforms `robust`, `shared`, `mean`, and `local` each have shape
        (n_stations, n_samples) and retain native units and timing:

        - `robust` blends the preprocessed receiver wavelet and the aligned
          array template using the frequency-dependent shared fraction.
        - `shared` places the training template on the held receiver's grid
          with the signed gain and residual lag estimated in its early window.
        - `mean` is the signed arithmetic mean of the unit-RMS training
          traces on the common P grid. Scale the full template by the ratio
          of centered RMS amplitudes of the raw receiver and the resampled
          template over their common early samples. The diagnostic uses
          the original grid and polarity. A flat early trace, a flat
          template or insufficient common support returns zeros.
        - `local` is the receiver's centered, end-tapered input.

        The per-station diagnostics are `lag` in seconds (positive means
        the receiver is later), `correlation` (signed, clipped to [-1, 1]),
        `gain` (signed, in input amplitude units per unit RMS of the
        band-limited training template), `shared_fraction` (weighted by the
        local source spectral energy), `training_ess` (effective training
        count), and boolean `fallback`. Unavailable templates or absolute
        correlations below 0.2 give `fallback=True` and return `local` for
        `shared` and `robust`. Exclude these rows from held-template scoring.

    Notes
    -----
    Independently subtract each direct or pre-event window's mean and apply
    a Tukey window with alpha 0.1. For each held fold, interpolate the
    training receivers onto a common physical-time grid. Start from the
    band-limited medoid and run up to three rounds of signed normalized
    cross-correlation with parabolic lag refinement and robust residual
    downweighting. Clip the training signal-to-noise weights relative to
    their median to [0.25, 4]. Time interpolation uses zero extension.
    For held alignment, scale the raw early samples separately and
    apply the bandpass and centering only within the fit window. The
    held fit uses no end taper.

    For a fitted receiver, the shared weight in each padded FFT bin is
    `rho**2 * min(1, noise_power / residual_power)`, where `rho` is the
    alignment correlation. Noise power comes from disjoint source-length
    pre-event windows. Residual power comes from the difference between
    the local and shared wavelets. Smooth both powers in frequency. Zero
    measured noise gives zero shrinkage. Padding reduces periodic leakage
    from the frequency-domain blend. The fit to each held receiver's
    early P window and the use of its local noise make this a conditional
    source estimate, not an independent prediction of its direct P.
    """
    wavelets = _real_array(wavelets, "wavelets")
    noise = _real_array(noise, "noise")
    if not isinstance(dt, Real) or not isinstance(max_shift, Real):
        raise ValueError("dt and max_shift must be real scalars")
    dt = float(_real_array(dt, "dt"))
    max_shift = float(_real_array(max_shift, "max_shift"))
    if dt <= 0 or max_shift < 0:
        raise ValueError("dt must be positive and max_shift nonnegative")
    if wavelets.ndim != 2 or min(wavelets.shape) < 2:
        raise ValueError("wavelets must have multiple station rows and samples")
    n, m = wavelets.shape
    if noise.ndim != 2 or len(noise) != n or noise.shape[1] < m:
        raise ValueError(
            "noise needs one row per station and at least one source-length window"
        )
    labels = np.asanyarray(folds)
    if (
        labels.shape != (n,)
        or np.ma.is_masked(labels)
        or labels.dtype.kind not in "iu"
        or len(np.unique(labels)) < 2
    ):
        raise ValueError(
            "folds must contain at least two distinct integer station groups"
        )
    starts = _real_array(t0, "t0")
    if starts.ndim == 0:
        starts = np.full(n, starts)
    if starts.shape != (n,):
        raise ValueError("t0 must be scalar or one value per station")
    time = starts[:, None] + dt * np.arange(m)
    if not np.isfinite(time).all() or np.any(np.diff(time, axis=1) <= 0):
        raise ValueError("native time grids must be finite and strictly increasing")
    window = _pair(fit_window, "fit_window")
    band = _pair(alignment_band, "alignment_band")
    if band[0] <= 0 or band[1] >= 0.5 / dt:
        raise ValueError("alignment_band must lie strictly between zero and Nyquist")
    if max_shift > (m - 1) * dt:
        raise ValueError("max_shift cannot exceed the source trace duration")
    quality = (
        np.ones(n)
        if quality_weights is None
        else _real_array(quality_weights, "quality_weights")
    )
    if quality.shape != (n,) or np.any(quality <= 0):
        raise ValueError("quality_weights must be positive and align with stations")
    native_fit = (time >= window[0]) & (time <= window[1])
    if np.any(native_fit.sum(axis=1) < 4):
        raise ValueError(
            "fit_window needs at least four samples in every native source row"
        )
    common_low = max(window[0], starts.max())
    common_high = min(window[1], time[:, -1].min())
    if common_high - common_low < 4 * dt:
        raise ValueError(
            "fit_window needs four overlapping samples across station grids"
        )
    shifts = dt * np.arange(-int(max_shift / dt), int(max_shift / dt) + 1)
    if shifts[-1] < max_shift - 1e-10:
        shifts = np.r_[-max_shift, shifts, max_shift]
    shifts = np.clip(shifts, -max_shift, max_shift)
    sos = butter(4, band, btype="bandpass", fs=1 / dt, output="sos")

    source, local_scale = _scaled(wavelets)
    source = _demean_and_taper(source)
    if np.any(np.max(np.abs(source), axis=1) == 0):
        raise ValueError("every target source must have nonzero tapered energy")
    local_scale = local_scale[:, 0]
    noise_rows, noise_scale = _scaled(noise)
    noise_scale = noise_scale[:, 0]
    count = noise.shape[1] // m
    pre = _demean_and_taper(noise_rows[:, : count * m].reshape(n, count, m))
    noise_rms = _rms(pre.reshape(n, -1))
    local_rms = np.array([_rms(row[use]) for row, use in zip(source, native_fit)])
    with np.errstate(divide="ignore"):
        pre_log = np.log(noise_rms) + np.log(noise_scale)
        snr = (
            np.log(local_rms)
            + np.log(local_scale)
            - np.maximum(pre_log, np.log(np.finfo(float).tiny))
        )
    snr = np.maximum(snr, -1e4)

    result = {key: source.copy() for key in ("robust", "shared", "local")}
    result["mean"] = np.zeros_like(source)
    result["shared"] *= local_scale[:, None]
    result["fallback"] = np.ones(n, dtype=bool)
    result.update(
        {
            key: np.zeros(n)
            for key in ("lag", "correlation", "gain", "shared_fraction", "training_ess")
        }
    )
    for fold in np.unique(labels):
        train = np.flatnonzero(labels != fold)
        held = np.flatnonzero(labels == fold)
        # Pick the grid using only training rows, so held timing cannot
        # influence the initialized or iteratively refined training beam.
        common = starts[train].min() + dt * np.arange(m)
        fit = (common >= max(window[0], starts[train].max())) & (
            common <= min(window[1], time[train, -1].min())
        )
        aligned = np.stack([_resample(source[i], time[i], common) for i in train])
        filtered = sosfiltfilt(sos, aligned, axis=1, padlen=min(m - 1, 27))
        shared, _, ess = _beam(
            aligned,
            filtered,
            common,
            fit,
            shifts,
            snr[train],
            quality[train],
            sos,
        )
        norm = _rms(aligned[:, fit])
        use = norm > 0
        simple = (aligned[use] / norm[use, None]).mean(axis=0) if use.any() else None
        cached_fit = None
        for i in held:
            if simple is not None:
                mean = _resample(simple, common, time[i])
                mean_fit = (
                    native_fit[i] & (time[i] >= common[0]) & (time[i] <= common[-1])
                )
                if np.count_nonzero(mean_fit) >= 4:
                    target, scale = _scaled(wavelets[i, mean_fit])
                    target_rms = _centered_rms(target)
                    template_rms = _centered_rms(mean[mean_fit])
                    if target_rms > 0 and template_rms > 0:
                        result["mean"][i] = (
                            mean * (target_rms / template_rms) * scale.item()
                        )
            result["training_ess"][i] = ess
            if shared is None:
                continue
            # Prepare the held target independently of the full-row
            # centering, taper and amplitude scale used by the local source.
            early = native_fit[i]
            early_time = time[i, early]
            target_fit = fit & (common >= early_time[0]) & (common <= early_time[-1])
            if np.count_nonzero(target_fit) < 4:
                continue
            early_samples, early_scale = _scaled(wavelets[i, early])
            fit_time = common[target_fit]
            fit_samples = _resample(early_samples, early_time, fit_time)
            # Neighboring targets usually have identical fit support.
            # Keep only the last candidate bank so workspace stays bounded.
            fit_bounds = (fit_time[0], fit_time[-1])
            if fit_bounds != cached_fit:
                candidates, lengths = _shift_candidates(
                    shared, common, fit_time, shifts, sos
                )
                cached_fit = fit_bounds
            lag, corr, gain = _align(
                shared,
                fit_samples - fit_samples[0],
                common,
                fit_time,
                shifts,
                candidates,
                lengths,
                sos,
            )
            result["lag"][i] = lag
            result["correlation"][i] = corr
            physical_gain = gain * early_scale.item()
            result["gain"][i] = physical_gain
            if abs(corr) < _MIN_COHERENCE:
                continue
            aligned_shared = _resample(shared, common, time[i] - lag)
            normalized_gain = gain * (early_scale.item() / local_scale[i])
            predicted = normalized_gain * aligned_shared
            result["fallback"][i] = False
            result["shared"][i] = physical_gain * aligned_shared
            result["robust"][i], result["shared_fraction"][i] = _blend(
                source[i],
                predicted,
                pre[i],
                local_scale[i],
                noise_scale[i],
                abs(corr),
                dt,
            )
    for key in ("robust", "local"):
        result[key] *= local_scale[:, None]
    if any(not np.isfinite(values).all() for values in result.values()):
        raise ValueError("estimated source wavelets exceed the floating point range")
    return result


def _consensus_support(result, max_shift):
    supported = ~result["fallback"]
    if max_shift > 0:
        tolerance = min(1e-10, max_shift * 0.01)
        supported = supported & (np.abs(result["lag"]) < max_shift - tolerance)
    return supported


def _pair_agreement(left, right, supported):
    left_peak = np.max(np.abs(left), axis=1)
    right_peak = np.max(np.abs(right), axis=1)
    use = supported & (left_peak > 0) & (right_peak > 0)
    scale = np.maximum(left_peak[use], right_peak[use])[:, None]
    a, b = left[use] / scale, right[use] / scale
    result = np.zeros(len(left))
    result[use] = np.clip(2 * (a * b).sum(axis=1) / (a**2 + b**2).sum(axis=1), 0, 1)
    return result


def _prediction_rows(wavelets, dt, t0, fit_window, prediction_window):
    late = _pair(prediction_window, "prediction_window")
    early = _pair(fit_window, "fit_window")
    if late[0] <= early[1]:
        raise ValueError("prediction_window must start after fit_window")
    start = np.broadcast_to(_real_array(t0, "t0"), (len(wavelets),))
    clock = start[:, None] + dt * np.arange(wavelets.shape[1])
    fit = (clock >= early[0]) & (clock <= early[1])
    select = (clock >= late[0]) & (clock <= late[1])
    if np.any(select.sum(axis=1) < 4):
        raise ValueError("prediction_window needs four native samples in every row")
    untapered = tukey(wavelets.shape[1], alpha=0.1) == 1
    if np.any((fit | select) & ~untapered):
        raise ValueError("fit_window and prediction_window must avoid the end taper")
    observed, peak = _scaled(np.where(select, wavelets, 0))
    return select, observed, peak[:, 0], np.sum(observed**2, axis=1)


def _prediction_moments(rows, prediction, supported):
    select, observed, observed_peak, power = rows
    predicted, peak = _scaled(np.where(select, prediction, 0))
    peak = peak[:, 0]
    use = supported & (peak > 0) & (observed_peak > 0)
    x, y = predicted[use], observed[use]
    x_fraction, x_exponent = np.frexp(peak[use])
    y_fraction, y_exponent = np.frexp(observed_peak[use])
    # Retain the forecast-to-observation amplitude ratio without dividing
    # the original amplitudes or squaring their potentially extreme scales.
    index = np.flatnonzero(use)
    return (
        index,
        x_fraction / y_fraction,
        x_exponent - y_exponent,
        np.sum(x * y, axis=1) / power[use],
        np.sum(x**2, axis=1) / power[use],
    )


def _prediction_coefficient(items):
    fraction, exponent, linear, squared = (
        np.concatenate(component) for component in zip(*items)
    )
    if not len(exponent):
        return 0.0, 0
    reference = np.max(exponent)
    ratio = np.ldexp(fraction, exponent - reference)
    numerator = np.dot(ratio, linear)
    if numerator <= 0:
        return 0.0, len(exponent)
    denominator = np.dot(ratio**2, squared)
    with np.errstate(over="ignore", under="ignore"):
        coefficient = np.ldexp(numerator / denominator, -reference)
    return float(np.clip(coefficient, 0, 1)), len(exponent)


def estimate_array_wavelet_consensus(
    wavelets,
    noise,
    dt,
    t0,
    folds,
    *,
    fit_window=(-2.0, 6.0),
    max_shift=1.0,
    alignment_band=(0.05, 1.0),
    quality_weights=None,
    prediction_window=None,
):
    """Estimate a raw-anchored incident-P wavelet using split agreement.

    Inputs follow :func:`estimate_array_wavelets`, with exactly five
    distinct integer station-fold labels. Direct-P wavelets and disjoint
    pre-event noise must be in common native units. The caller supplies the
    actual fractional P-relative start of each wavelet and the fold labels.
    The source estimate remains on each receiver's unchanged input grid.

    For each held fold, partition the other four folds into two groups of
    two in each of the three possible ways. Run the same beam estimator
    for each of the ten distinct training pairs, retaining predictions
    only for stations outside that training pair. For a pair of predictions
    u and v, agreement is max(0, 2 dot(u, v) / (dot(u, u) + dot(v, v))).
    Zero-energy predictions and fallbacks give zero. Positive shift limits
    also exclude estimates at the boundary. With max_shift=0, the clock
    is fixed and there is no boundary exclusion.

    Returns the original four-fold estimator dictionary plus `consensus`
    (n_stations, n_samples), `agreement` (n_stations,) and
    `pair_agreement` (n_stations, 3). The three columns are ordered by the
    sorted label paired with the smallest of the four training labels.
    Relabelling folds can permute these columns. The final agreement is
    their median, set to zero if the four-fold estimate falls back or hits
    the shift boundary. Consensus equals the raw input plus agreement
    times (robust minus local). At agreement zero it exactly preserves the
    original wavelet values in the working precision.

    With `prediction_window=(start, stop)` in P-relative seconds, also
    return `prediction_scale` (n_stations,) and `prediction_count`
    (n_stations,). Both windows require at least four actual samples per
    row, within the flat part of the input Tukey taper. The prediction
    window starts after the fit window. For each held fold, each of the
    three two-against-two partitions of the other four folds supplies
    forecasts in both directions on recipient native clocks. Fit a
    through-zero slope to the observed raw L in the prediction window,
    giving each forecast inverse observed window energy as weight.
    Include forecasts with nonzero observed and predicted window energy
    and exclude fallbacks and shift-boundary fits. Clip the slope to
    [0, 1] and return zero without support. Count eligible forecasts,
    including repeated recipients across partitions. Both diagnostics
    are constant within a held fold. They use no late samples from that
    held fold and do not modify any returned wavelet.

    Both predictions in each pair fit gain and lag on the same held
    receiver's early P. Their training stations are disjoint, but their
    seismic paths and noise can be correlated. Agreement measures
    reproducibility of the fitted shared predictions and cannot establish
    ground-truth source recovery. This method makes eleven estimator calls
    per event, including the original four-fold estimate.
    """
    labels = np.asanyarray(folds)
    if (
        labels.ndim != 1
        or np.ma.is_masked(labels)
        or labels.dtype.kind not in "iu"
        or len(np.unique(labels)) != 5
    ):
        raise ValueError(
            "folds must contain exactly five distinct integer station groups"
        )

    wavelets = _real_array(wavelets, "wavelets")
    options = dict(
        fit_window=fit_window,
        max_shift=max_shift,
        alignment_band=alignment_band,
        quality_weights=quality_weights,
    )
    original = estimate_array_wavelets(wavelets, noise, dt, t0, labels, **options)

    forecast_rows = (
        None
        if prediction_window is None
        else _prediction_rows(wavelets, dt, t0, fit_window, prediction_window)
    )
    unique = np.unique(labels).tolist()
    predictions = {}
    moments = {}
    for pair in combinations(unique, 2):
        training = np.isin(labels, np.asarray(pair, dtype=labels.dtype))
        binary = (~training).astype(int)
        result = estimate_array_wavelets(wavelets, noise, dt, t0, binary, **options)
        supported = ~training & _consensus_support(result, max_shift)
        predictions[pair] = (result["shared"], supported)
        if forecast_rows is not None:
            moments[pair] = _prediction_moments(
                forecast_rows, result["shared"], supported
            )
    if forecast_rows is not None:
        prediction_scale = np.zeros(len(labels))
        prediction_count = np.zeros(len(labels), dtype=np.intp)

    pair_agreement = np.zeros((len(labels), 3))
    for held in unique:
        other = [label for label in unique if label != held]
        target = labels == held
        calibration = []
        for column, partner in enumerate(other[1:]):
            a = (other[0], partner)
            b = tuple(label for label in other if label not in a)
            u, valid_u = predictions[a]
            v, valid_v = predictions[b]
            pair_agreement[target, column] = _pair_agreement(
                u[target], v[target], (valid_u & valid_v)[target]
            )
            if forecast_rows is not None:
                for pair, recipient in ((a, b), (b, a)):
                    ind, *stats = moments[pair]
                    use = np.isin(
                        labels[ind], np.asarray(recipient, dtype=labels.dtype)
                    )
                    calibration.append(tuple(value[use] for value in stats))
        if forecast_rows is not None:
            prediction_scale[target], prediction_count[target] = (
                _prediction_coefficient(calibration)
            )
    agreement = np.where(
        _consensus_support(original, max_shift), np.median(pair_agreement, axis=1), 0.0
    )
    consensus = wavelets.copy()
    use = agreement > 0
    with np.errstate(over="ignore", invalid="ignore"):
        consensus[use] += agreement[use, None] * (
            original["robust"][use] - original["local"][use]
        )
    if not np.isfinite(consensus).all():
        raise ValueError("consensus wavelets exceed the floating point range")
    original.update(
        consensus=consensus, agreement=agreement, pair_agreement=pair_agreement
    )
    if forecast_rows is not None:
        original.update(
            prediction_scale=prediction_scale, prediction_count=prediction_count
        )
    return original
