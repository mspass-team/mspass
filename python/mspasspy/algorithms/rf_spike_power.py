"""Amplitude-preserving RF spike moments and conditional width diagnostics."""

from collections.abc import Mapping

import numpy as np
from scipy.optimize import least_squares


def _real(values, label):
    a = np.asarray(values)
    if a.dtype.kind not in "fiu":
        raise ValueError(f"{label} must be real-valued")
    return a.astype(float, copy=False)


def _finite(values, label):
    a = _real(values, label)
    if not np.isfinite(a).all():
        raise ValueError(f"{label} must be finite")
    return a


def _spectrum(values, shape, label):
    a = np.asarray(values)
    if a.shape != shape or a.dtype.kind not in "fciu" or not np.isfinite(a).all():
        raise ValueError(f"{label} must be finite with shape {shape}")
    return a


def spike_power(attributes, arrivals, positions, distance_edges, *, noise=None):
    """Project stabilized RFs onto arrival-aligned band amplitudes.

    Use the uniform full rFFT frequency grid and the station-by-frequency
    `transfer` and real `resolution` from RFdecon_spikes(return_spectra=True).
    `arrivals` gives one P-relative lag in seconds per station. `positions`
    stores two piercing-point coordinates in km per station. Frequency bands
    in `attributes["bands"]` are ordered, disjoint, and left-closed,
    right-open. Distance bins are left-closed and
    right-open, except that the final bin includes its upper edge.

    Project transfer T with reference resolution H as
    sum(H * T * exp(2j*pi*f*arrival)) / sum(H**2) over each band.
    A band with zero reference support excludes that station. Optional
    `noise` gives independently measured, comparably stabilized noise as
    a transfer array or mapping with a transfer key. The same projection
    and clock alignment are used to subtract noise auto- and cross-powers.

    Return station_power and pair_power, the number of stations and pairs
    contributing in each band, geometry-only pair counts and mean separation
    in each distance bin, and band-center frequencies. Self pairs are
    excluded. Empty moments are NaN. Noise-subtracted powers retain their
    sign. Pair reductions hold only one station row in memory at a time.

    For multiple events, compute moments within each event using common
    bins. Pool the means using station_counts and pair_counts for per-station
    and per-pair weighting, or average valid event means for equal event
    weighting. Cross-event station pairs can mix unrelated incident wavefields.
    """
    f = _finite(attributes["frequency_hz"], "frequency_hz")
    if f.ndim != 1 or len(f) < 2 or f[0] != 0:
        raise ValueError("frequency_hz must be the full rFFT grid starting at zero")
    df = np.diff(f)
    if df[0] <= 0 or not np.allclose(df, df[0], rtol=1e-9, atol=0):
        raise ValueError("frequency_hz must be uniformly increasing")
    arrivals = _finite(arrivals, "arrivals")
    positions = _finite(positions, "positions")
    if arrivals.ndim != 1 or not len(arrivals) or positions.shape != (len(arrivals), 2):
        raise ValueError("provide one arrival and two coordinates per station")
    shape = (len(arrivals), len(f))
    transfer = _spectrum(attributes["transfer"], shape, "transfer")
    resolution = _finite(attributes["resolution"], "resolution")
    if resolution.shape != shape:
        raise ValueError(f"resolution must have shape {shape}")
    if noise is not None:
        noise = _spectrum(
            noise["transfer"] if isinstance(noise, Mapping) else noise, shape, "noise"
        )
    bands = _finite(attributes["bands"], "bands")
    if (
        bands.ndim != 2
        or bands.shape[1] != 2
        or not len(bands)
        or np.any(bands[:, 0] <= 0)
        or np.any(bands[:, 1] > f[-1] + 0.5 * df[0])
        or np.any(bands[:, 0] >= bands[:, 1])
        or np.any(bands[1:, 0] < bands[:-1, 1])
    ):
        raise ValueError(
            "bands must be positive, ordered and disjoint within the sampled bandwidth"
        )
    edges = _real(distance_edges, "distance_edges")
    if (
        edges.ndim != 1
        or len(edges) < 2
        or not np.isfinite(edges[:-1]).all()
        or edges[0] < 0
        or not np.all(edges[:-1] < edges[1:])
    ):
        raise ValueError("distance_edges must be strictly increasing and nonnegative")

    nband, ndist = len(bands), len(edges) - 1
    amplitudes = np.zeros((nband, len(arrivals)), complex)
    supported = np.zeros(amplitudes.shape, bool)
    noise_amplitudes = np.zeros_like(amplitudes) if noise is not None else None
    for k, (lo, hi) in enumerate(bands):
        band = (f >= lo) & (f < hi)
        if not band.any():
            raise ValueError(f"band {k} contains no Fourier samples")
        H = resolution[:, band]
        denominator = np.sum(H * H, axis=1)
        supported[k] = denominator > 0
        kernel = H * np.exp(2j * np.pi * arrivals[:, None] * f[band])
        kernel = np.divide(
            kernel,
            denominator[:, None],
            out=np.zeros_like(kernel),
            where=supported[k, :, None],
        )
        amplitudes[k] = np.sum(kernel * transfer[:, band], axis=1)
        if noise is not None:
            noise_amplitudes[k] = np.sum(kernel * noise[:, band], axis=1)

    auto = abs(amplitudes) ** 2
    if noise is not None:
        auto -= abs(noise_amplitudes) ** 2
    counts = np.zeros(ndist, dtype=int)
    distance_sum = np.zeros(ndist)
    pair_counts = np.zeros((nband, ndist), dtype=int)
    pair_sum = np.zeros_like(pair_counts, dtype=float)
    for j, pos in enumerate(positions[:-1]):
        distance = np.linalg.norm(positions[j + 1 :] - pos, axis=1)
        bin_id = np.searchsorted(edges, distance, side="right") - 1
        bin_id[distance == edges[-1]] = ndist - 1
        in_range = (bin_id >= 0) & (bin_id < ndist)
        counts += np.bincount(bin_id[in_range], minlength=ndist)
        distance_sum += np.bincount(
            bin_id[in_range], weights=distance[in_range], minlength=ndist
        )
        for k in np.flatnonzero(supported[:, j]):
            use = np.flatnonzero(in_range & supported[k, j + 1 :])
            pairs = (amplitudes[k, j] * amplitudes[k, j + 1 + use].conj()).real
            if noise is not None:
                pairs -= (
                    noise_amplitudes[k, j] * noise_amplitudes[k, j + 1 + use].conj()
                ).real
            pair_counts[k] += np.bincount(bin_id[use], minlength=ndist)
            pair_sum[k] += np.bincount(bin_id[use], weights=pairs, minlength=ndist)

    def mean(values, count):
        return np.divide(
            values, count, out=np.full(values.shape, np.nan), where=count > 0
        )

    station_counts = supported.sum(axis=1)
    return dict(
        station_power=mean(auto.sum(axis=1), station_counts),
        pair_power=mean(pair_sum, pair_counts),
        frequency_hz=bands.mean(axis=1),
        distance_km=mean(distance_sum, counts),
        station_counts=station_counts,
        counts=counts,
        pair_counts=pair_counts,
    )


def _relative_power(power, reference):
    reference = _real(reference, "flat reference power")
    if reference.shape != power.shape or np.isinf(reference).any():
        raise ValueError("flat reference powers must match the summary shapes")
    floor = np.sqrt(np.finfo(float).eps) * np.max(
        np.abs(reference[np.isfinite(reference)]), initial=0.0
    )
    return np.divide(
        power, reference, out=np.full_like(power, np.nan), where=reference > floor
    )


def fit_spike_power(summary, flat_reference=None):
    r"""Fit a conditional weak-scattering Gaussian model to RF spike moments.

    Fit the station powers as :math:`P_0\exp(-\omega^2 w^2)`. With that
    envelope fixed, fit the pair powers as
    :math:`P\exp[-\omega^2(j^2+l^2(1-\exp(-r^2/(2s^2))))]`.
    This assumes stationary Gaussian lag variation, an isotropic Gaussian
    correlation, matched bandwidths, and band centers representative of
    each projected moment. Least squares uses a common power scale.
    Negative measurements are retained. NaN marks an empty moment.
    Common source, path, or processing biases can survive both pooling and
    noise subtraction. Residual timing errors can contribute to spectral
    width when they reduce coherence within a band, and to fitted jitter
    when they vary among stations. Use independently checked arrival picks
    and comparable wavelets before interpreting either estimate.

    Optional `flat_reference` is a flat-model summary from the same
    frequencies, geometry, and processing. Divide each observed station or
    pair power by its matched reference power before fitting, assuming the
    background enters multiplicatively. Drop missing, nonpositive, or
    numerically small denominators and retain signed numerators. Predictions
    and residuals are in relative power units with the reference supplied.
    Matching only the grids is insufficient if acquisition or illumination
    differs between the observation and the reference.

    Return spectral width `width_s`, jitter `jitter_s`, lateral lag
    variation `lateral_s`, and spatial correlation scale `scale_km`.
    These are conditional waveform parameters. Conversion to physical layer
    thickness requires a separately qualified forward model. If the sampled
    distances cannot distinguish spatial decorrelation from constant jitter,
    the fit reports an effective distance-independent jitter and leaves
    unresolved parameters NaN. The diagnostics include model curves and fit
    residuals. Local sensitivity is a diagnostic, rather than an uncertainty
    estimate for correlated station pairs. The scale status describes
    whether a turnover fits the moments, with or without a flat control.
    Physical interpretation requires separate validation.
    """
    f = _finite(summary["frequency_hz"], "frequency_hz")
    r = _real(summary["distance_km"], "distance_km")
    P = _real(summary["station_power"], "station_power")
    C = _real(summary["pair_power"], "pair_power")
    if f.ndim != 1 or np.any(f <= 0) or r.ndim != 1:
        raise ValueError("provide positive band centers and a distance vector")
    if P.shape != f.shape or C.shape != (len(f), len(r)):
        raise ValueError("power arrays must match the frequency and distance grids")
    if np.isinf(P).any() or np.isinf(C).any() or np.isinf(r).any() or np.any(r < 0):
        raise ValueError("moments and distances must be finite or NaN")
    if flat_reference is not None:
        for key, grid in (("frequency_hz", f), ("distance_km", r)):
            reference_grid = _real(flat_reference[key], f"flat reference {key}")
            if reference_grid.shape != grid.shape or not np.allclose(
                reference_grid, grid, rtol=1e-9, atol=0.0, equal_nan=True
            ):
                raise ValueError(f"flat reference {key} must match the summary grid")
        P = _relative_power(P, flat_reference["station_power"])
        C = _relative_power(C, flat_reference["pair_power"])
    station = np.isfinite(P)
    pair = np.isfinite(C) & np.isfinite(r[None, :])
    if flat_reference is not None and (
        len(np.unique(f[station])) < 2 or not np.any(P[station] > 0)
    ):
        return dict(
            width_s=np.nan,
            jitter_s=np.nan,
            lateral_s=np.nan,
            scale_km=np.nan,
            effective_jitter_s=np.nan,
            P0=np.nan,
            diagnostics=dict(
                station_prediction=np.full_like(P, np.nan),
                pair_prediction=np.full_like(C, np.nan),
                station_rms=np.nan,
                pair_rms=np.nan,
                scale_status="insufficient_reference_power",
                scale_log_sensitivity=np.nan,
                scale_log_se=np.nan,
            ),
        )
    if len(np.unique(f[station])) < 2:
        raise ValueError("at least two distinct bands with station power are required")
    power_scale = np.max(abs(P[station]))
    if power_scale == 0 or np.max(P[station]) <= 0:
        raise ValueError("station moments do not constrain positive power")

    # Work in frequency units near one, and solve for squared time scales.
    angular_scale = 2 * np.pi * np.median(f[station])
    omega2 = (2 * np.pi * f / angular_scale) ** 2
    station_obs = P[station] / power_scale
    station_fit = least_squares(
        lambda x: x[0] * np.exp(-omega2[station] * x[1]) - station_obs,
        (1.0, 0.1),
        bounds=(0.0, np.inf),
    )
    amplitude, width2 = station_fit.x
    station_residual = station_fit.fun
    zero_width_amplitude = max(0.0, np.mean(station_obs))
    zero_width_residual = zero_width_amplitude - station_obs
    if np.linalg.norm(zero_width_residual) <= np.linalg.norm(station_residual):
        amplitude, width2 = zero_width_amplitude, 0.0
        station_residual = zero_width_residual
    envelope = amplitude * np.exp(-omega2 * width2)
    obs = C[pair] / power_scale
    i, j = np.nonzero(pair)
    pair_envelope = envelope[i]
    result = dict(
        width_s=float(np.sqrt(width2) / angular_scale),
        jitter_s=np.nan,
        lateral_s=np.nan,
        scale_km=np.nan,
        effective_jitter_s=np.nan,
        P0=float(amplitude * power_scale),
    )
    diagnostics = dict(
        station_prediction=envelope * power_scale,
        pair_prediction=np.full_like(C, np.nan),
        station_rms=float(np.sqrt(np.mean(station_residual**2)) * power_scale),
        pair_rms=np.nan,
        scale_status="no_pair_power",
        scale_log_sensitivity=np.nan,
        scale_log_se=np.nan,
    )
    result["diagnostics"] = diagnostics
    if not len(obs):
        return result

    def attenuation(jitter2, lateral2=0.0, decorrelation=0.0):
        return pair_envelope * np.exp(-omega2[i] * (jitter2 + lateral2 * decorrelation))

    simple = least_squares(
        lambda x: attenuation(x[0]) - obs, (0.1,), bounds=(0, np.inf)
    )
    effective = simple.x[0]
    pair_residual = simple.fun
    zero_jitter_residual = attenuation(0.0) - obs
    if np.linalg.norm(zero_jitter_residual) <= np.linalg.norm(pair_residual):
        effective = 0.0
        pair_residual = zero_jitter_residual
    result["effective_jitter_s"] = float(np.sqrt(effective) / angular_scale)
    diagnostics["pair_prediction"][pair] = attenuation(effective) * power_scale
    diagnostics["pair_rms"] = float(np.sqrt(np.mean(pair_residual**2)) * power_scale)
    diagnostics["scale_status"] = "insufficient_distances"
    distance = np.unique(r[j])
    positive = distance[distance > 0]
    if len(distance) < 3 or len(positive) < 2 or len(obs) <= 3:
        return result
    if flat_reference is not None and np.allclose(obs, obs[0], rtol=1e-10, atol=0.0):
        diagnostics["scale_status"] = "no_relative_turnover"
        return result

    center = np.median(positive)
    log_min = np.log(positive[0] / center) - np.log(4.0)
    log_max = np.log(positive[-1] / center) + np.log(4.0)
    ratios = r[j] / center

    def residual(x):
        decorrelation = -np.expm1(-0.5 * (ratios / np.exp(x[2])) ** 2)
        return attenuation(x[0], x[1], decorrelation) - obs

    fit = min(
        (
            least_squares(
                residual,
                (effective / 2, max(effective, 0.01), log_scale),
                bounds=([0.0, 0.0, log_min], [np.inf, np.inf, log_max]),
                ftol=1e-10,
                xtol=1e-10,
                gtol=1e-10,
            )
            for log_scale in np.linspace(log_min, log_max, 7)[1:-1]
        ),
        key=lambda candidate: candidate.cost,
    )
    jitter2, lateral2, log_scale = fit.x
    scale_km = center * np.exp(log_scale)
    # Eliminate the two time-scale sensitivities to test the independent
    # local leverage on log(range). Poor leverage is common for flat or
    # unresolved turnovers.
    nuisance = fit.jac[:, :2]
    effect = fit.jac[:, 2]
    independent = effect - nuisance @ np.linalg.lstsq(nuisance, effect, rcond=None)[0]
    sensitivity = np.linalg.norm(independent)
    error = np.sqrt(2 * fit.cost / (len(obs) - 3))
    log_se = error / sensitivity if sensitivity > 0 else np.inf
    diagnostics.update(
        scale_log_sensitivity=float(sensitivity),
        scale_log_se=float(log_se),
        scale_status="unresolved_turnover",
    )
    if (
        fit.success
        and positive[0] / 2 <= scale_km <= positive[-1]
        and sensitivity > 1e-6 * np.linalg.norm(pair_envelope)
        and log_se < np.log(3.0)
    ):
        result.update(
            jitter_s=float(np.sqrt(jitter2) / angular_scale),
            lateral_s=float(np.sqrt(lateral2) / angular_scale),
            scale_km=float(scale_km),
        )
        diagnostics["pair_prediction"][pair] = (fit.fun + obs) * power_scale
        diagnostics["pair_rms"] = float(np.sqrt(np.mean(fit.fun**2)) * power_scale)
        diagnostics["scale_status"] = (
            "turnover_fit" if flat_reference is None else "relative_turnover_fit"
        )
    return result
