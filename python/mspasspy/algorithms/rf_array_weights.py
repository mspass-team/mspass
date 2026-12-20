"""Soft quality weights for spatially distributed P-relative receiver functions."""

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from math import isfinite
from numbers import Integral, Real

import numpy as np
from scipy.spatial import cKDTree

_EARTH_RADIUS_KM = 6371.0
_DT_RELATIVE_TOLERANCE = 1e-6


def _finite_real(value):
    if not isinstance(value, Real) or isinstance(value, (bool, np.bool_)):
        return False
    try:
        return isfinite(value)
    except OverflowError:
        return False


@dataclass(frozen=True)
class RFArrayWeightConfig:
    """Specify the broad coda window, spatial kernel, and soft weight limits.

    The window is P relative in seconds. The Gaussian bandwidth and search
    radius are in kilometers. Blocks limit the number of receiver queries
    and waveforms processed together. Geometry uses a spherical Earth.
    """

    window: tuple = (30.0, 100.0)
    bandwidth_km: float = 105.0
    radius_km: float = 205.0
    shrinkage: float = 3.0
    coherence_strength: float = 3.0
    min_illumination_factor: float = 0.5
    max_illumination_factor: float = 2.0
    block_size: int = 128
    max_grid_samples: int = 20000
    min_coda_relative_rms: float = 1e-8

    def __post_init__(self):
        try:
            first, last = self.window
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("window must contain two finite times") from exc
        if not (_finite_real(first) and _finite_real(last) and 0 <= first < last):
            raise ValueError("window must be finite, increasing, and post-P")
        object.__setattr__(self, "window", (float(first), float(last)))
        for name in (
            "bandwidth_km",
            "radius_km",
            "shrinkage",
            "coherence_strength",
            "min_illumination_factor",
            "max_illumination_factor",
            "min_coda_relative_rms",
        ):
            value = getattr(self, name)
            if not _finite_real(value):
                raise ValueError(f"{name} must be a finite number")
            object.__setattr__(self, name, float(value))
        if self.bandwidth_km <= 0 or not 0 < self.radius_km <= np.pi * _EARTH_RADIUS_KM:
            raise ValueError(
                "spatial bandwidth and radius must be positive within the sphere"
            )
        if self.shrinkage < 0 or not 0 <= self.coherence_strength <= 50:
            raise ValueError(
                "require nonnegative shrinkage and coherence_strength in [0, 50]"
            )
        if not 0 < self.min_illumination_factor <= 1 <= self.max_illumination_factor:
            raise ValueError(
                "illumination factor limits must enclose 1 and be positive"
            )
        if not 0 <= self.min_coda_relative_rms <= 1:
            raise ValueError("min_coda_relative_rms must lie in [0, 1]")
        for name, minimum in (("block_size", 1), ("max_grid_samples", 3)):
            value = getattr(self, name)
            if (
                not isinstance(value, Integral)
                or isinstance(value, (bool, np.bool_))
                or value < minimum
            ):
                raise ValueError(f"{name} must be an integer of at least {minimum}")
            object.__setattr__(self, name, int(value))
        if self.max_illumination_factor > np.finfo(float).max / np.exp(
            self.coherence_strength
        ):
            raise ValueError("combined weight bound exceeds floating point range")


def _array(values, name):
    array = np.asanyarray(values)
    if array.dtype.kind not in "fiu":
        raise ValueError(f"{name} must contain real numbers")
    with np.errstate(over="ignore", invalid="ignore"):
        normalized = array.astype(float, copy=False)
    if np.ma.isMaskedArray(normalized):
        normalized = normalized.filled(np.nan)
    return np.asarray(normalized)


def _vector(values, count, name, allow_scalar=False):
    array = _array(values, name)
    if allow_scalar and array.ndim == 0:
        if not np.isfinite(array) or (name == "dt" and array <= 0):
            raise ValueError(
                f"scalar {name} must be finite"
                + (" and positive" if name == "dt" else "")
            )
        return np.full(count, array)
    if array.shape != (count,):
        raise ValueError(f"{name} must have one value per trace")
    return array


def _matching_interval(sample_intervals):
    if not sample_intervals.size:
        return None
    interval = float(np.max(sample_intervals))
    if np.any(np.abs(sample_intervals / interval - 1.0) > _DT_RELATIVE_TOLERANCE):
        raise ValueError(
            "sample intervals differ; filter and resample the gather first"
        )
    return interval


def _common_grid(config, interval):
    if interval is None:
        return None
    first, last = config.window
    sample_span = (last - first) / interval
    if not isfinite(sample_span) or sample_span >= config.max_grid_samples:
        raise ValueError("common coda grid exceeds max_grid_samples")
    count = int(np.floor(sample_span + 8 * np.finfo(float).eps * sample_span)) + 1
    if count < 3:
        raise ValueError("common coda grid requires at least three samples")
    if count > config.max_grid_samples:
        raise ValueError("common coda grid exceeds max_grid_samples")
    return first + interval * np.arange(count)


def _modeled_grid(comparison_times, trace_count, config):
    grid = _array(comparison_times, "comparison_times")
    if grid.ndim != 2 or grid.shape[0] != trace_count:
        raise ValueError("comparison_times must be a trace-by-grid array")
    if not 3 <= grid.shape[1] <= config.max_grid_samples:
        raise ValueError("comparison_times requires 3 to max_grid_samples columns")
    time_valid = np.isfinite(grid).all(axis=1)
    for index in np.flatnonzero(time_valid):
        row = grid[index]
        if row[0] < 0 or np.any(row[1:] <= row[:-1]):
            raise ValueError(
                f"comparison_times row {index} must be nonnegative and strictly increasing"
            )
    return grid, time_valid


def _source_lag_ranges(values, count):
    name = "full_source_lag_ranges"
    shape_error = f"{name} must have one inclusive pair or None per trace"
    if isinstance(values, Mapping):
        raise ValueError(shape_error)
    if isinstance(values, np.ndarray):
        limits = _array(values, name)
        if limits.shape != (count, 2):
            raise ValueError(shape_error)
    else:
        try:
            rows = list(values)
        except TypeError as exc:
            raise ValueError(shape_error) from exc
        if len(rows) != count:
            raise ValueError(shape_error)
        limits = np.full((count, 2), np.nan)
        for i, row in enumerate(rows):
            if row is None or row is np.ma.masked:
                continue
            if isinstance(row, Mapping):
                raise ValueError(shape_error)
            try:
                pair = tuple(row)
            except TypeError as exc:
                raise ValueError(shape_error) from exc
            if len(pair) != 2:
                raise ValueError(shape_error)
            if any(
                item is not np.ma.masked
                and (not isinstance(item, Real) or isinstance(item, (bool, np.bool_)))
                for item in pair
            ):
                raise ValueError(f"{name} must contain real numbers")
            if not any(item is np.ma.masked for item in pair):
                limits[i] = _array(pair, name)
    finite = np.isfinite(limits).all(axis=1)
    if np.any(finite & (limits[:, 0] > limits[:, 1])):
        raise ValueError(f"{name} requires ordered lower and upper endpoints")
    return limits, finite


def _full_source_support(values, count, grid, time_valid):
    limits, finite = _source_lag_ranges(values, count)
    supported = np.zeros(count, dtype=bool)
    if grid is not None:
        rows = finite & time_valid
        bounds = limits[rows]
        times = grid[:, [0, -1]][rows]
        tolerance = (
            8
            * np.finfo(float).eps
            * np.maximum(1.0, np.maximum(np.abs(bounds), np.abs(times)))
        )
        with np.errstate(over="ignore"):
            supported[rows] = ((bounds[:, 0] - times[:, 0]) <= tolerance[:, 0]) & (
                (times[:, 1] - bounds[:, 1]) <= tolerance[:, 1]
            )
    return supported


def _reference_amplitude(trace):
    """Return a robust positive full-trace scale for a nonzero SV trace."""
    amplitude = np.abs(trace)
    if amplitude.size < 2:
        return float(amplitude[0])
    second_largest = amplitude.size - 2
    rank_95 = (95 * amplitude.size + 99) // 100 - 1
    rank = min(second_largest, rank_95)
    partitioned = np.partition(amplitude, (rank, second_largest))
    # Sparse traces can have a zero 95th percentile. Retain a positive
    # scale while ignoring a single extreme sample whenever possible.
    return float(
        partitioned[rank] or partitioned[second_largest] or np.max(partitioned)
    )


def _normalized_codas(
    sv, active_indices, starts, intervals, grid, time_valid, min_relative_rms
):
    sample_count = grid.shape[1]
    codas = np.zeros((active_indices.size, sample_count))
    have_coda = np.zeros(active_indices.size, dtype=bool)
    tolerance = 32 * np.finfo(float).eps * max(1, sv.shape[1])
    root_sample_count = np.sqrt(sample_count)
    minimum_norm = 64 * np.finfo(float).eps * root_sample_count
    for local, index in enumerate(active_indices):
        if not time_valid[index]:
            continue
        with np.errstate(over="ignore"):
            position = (grid[index] - starts[index]) / intervals[index]
        if position[0] < -tolerance or position[-1] > sv.shape[1] - 1 + tolerance:
            continue
        position = np.clip(position, 0, sv.shape[1] - 1)
        nearest = np.rint(position)
        position = np.where(np.abs(position - nearest) <= tolerance, nearest, position)
        left = np.floor(position).astype(np.intp)
        right = np.ceil(position).astype(np.intp)
        before, after = sv[index, left], sv[index, right]
        scale = max(float(np.max(np.abs(before))), float(np.max(np.abs(after))))
        if scale == 0:
            continue
        before = before / scale
        coda = before + (position - left) * (after / scale - before)
        coda -= np.mean(coda)
        norm = np.linalg.norm(coda)
        if norm <= minimum_norm:
            continue
        if min_relative_rms:
            reference = _reference_amplitude(sv[index])
            # Compare normalized quantities to avoid squaring tiny amplitudes.
            common_scale = max(reference, scale)
            coda_rms = (norm / root_sample_count) * (scale / common_scale)
            floor = min_relative_rms * (reference / common_scale)
            if coda_rms < floor:
                continue
        codas[local] = coda / norm
        have_coda[local] = True
    return codas, have_coda


def _unit_xyz(latitudes, longitudes):
    latitude = np.deg2rad(latitudes)
    longitude = np.deg2rad(np.remainder(longitudes, 360.0))
    radius = np.cos(latitude)
    return np.column_stack(
        (radius * np.cos(longitude), radius * np.sin(longitude), np.sin(latitude))
    )


def _spatial_statistics(xyz, codas, coda_valid, config):
    tree = cKDTree(xyz)
    chord_radius = 2 * np.sin(config.radius_km / (2 * _EARTH_RADIUS_KM))
    query_radius = np.nextafter(chord_radius, np.inf)
    count = xyz.shape[0]
    density = np.ones(count)
    coherence = np.zeros(count)
    effective_neighbors = np.zeros(count)
    for lo in range(0, count, config.block_size):
        hi = min(lo + config.block_size, count)
        neighborhoods = tree.query_ball_point(
            xyz[lo:hi], query_radius, return_sorted=True
        )
        for index, neighbors in enumerate(neighborhoods, start=lo):
            ids = np.asarray(neighbors, dtype=np.intp)
            ids = ids[ids != index]
            if not ids.size:
                continue
            chord = np.linalg.norm(xyz[ids] - xyz[index], axis=1)
            arc = 2 * _EARTH_RADIUS_KM * np.arcsin(np.minimum(1.0, 0.5 * chord))
            with np.errstate(over="ignore", under="ignore"):
                kernel = np.exp(-0.5 * np.square(arc / config.bandwidth_km))
            density[index] += np.sum(kernel)
            if not coda_valid[index]:
                continue
            usable = coda_valid[ids] & (kernel > 0)
            ids = ids[usable]
            kernel = kernel[usable]
            if not ids.size:
                continue

            # Normalize within the neighborhood before squaring for effective
            # neighbor count, which also handles very small kernel values.
            kernel /= np.max(kernel)
            mass = float(np.sum(kernel))
            effective_neighbors[index] = mass**2 / np.dot(kernel, kernel)
            weighted_dot = 0.0
            for first in range(0, ids.size, config.block_size):
                block = slice(first, first + config.block_size)
                weighted_dot += np.dot(kernel[block], codas[ids[block]] @ codas[index])
            coherence[index] = np.clip(weighted_dot / mass, -1.0, 1.0)
    return density, coherence, effective_neighbors


def _illumination_correction(illumination, coverage, config, proxy=False):
    factor = np.ones(illumination.size)
    if not np.any(coverage):
        return factor
    density = illumination[coverage]
    center = density.size // 2
    common = np.partition(density, (max(0, center - 1), center))
    median = common[center]
    if density.size % 2 == 0:
        median = common[center - 1] + 0.5 * (median - common[center - 1])
    log_ratio = (np.log(median) - np.log(density)) / 2.0
    correction = np.exp(
        np.clip(
            log_ratio,
            np.log(config.min_illumination_factor),
            np.log(config.max_illumination_factor),
        )
    )
    if proxy:
        correction = 1.0 + (correction - 1.0) * ((density - 1.0) / density)
    factor[coverage] = correction
    return factor


def rf_array_weights(
    sv,
    dt,
    t0,
    latitudes,
    longitudes,
    *,
    illumination=None,
    config=None,
    comparison_times=None,
    full_source_lag_ranges=None,
    station_mask=None,
):
    """Compute soft weights on SV receiver functions of one earthquake.

    Estimating coherence from the same samples used in a stack can
    increase its power even for random station polarities. Check the
    result against independent weights and held-out events before
    interpreting an amplitude increase as signal recovery.

    Supply a real trace-by-sample array, one station latitude and longitude
    per trace in degrees (longitudes in [-180, 360]), and sample intervals
    dt and P-relative start times
    t0 in seconds. dt and t0 may be scalar or per trace. Intervals must agree
    to 1 ppm. Resample with an antialias filter beforehand if needed. A trace
    without full coda-grid support receives neutral coherence and can still
    contribute to migration. The same applies when coda RMS is below
    min_coda_relative_rms times a robust amplitude of the full SV trace.
    Invalid traces receive zero weight.

    Supply an optional one-dimensional Boolean `station_mask` in the
    input station order. False rows remain in the output but take no part
    in interval matching, neighbor comparisons, station density or the
    illumination adjustment. Those rows have zero weight, with
    `coda_valid` and `coverage` false. Missing mask entries are invalid.
    All rows are selected when the mask is omitted.

    Optionally supply `comparison_times` as a trace-by-grid array of modeled
    P-relative delays in seconds. Each column must represent the same ordered
    depth sample across traces. Use at least three columns and at most
    `max_grid_samples`. Fully specified rows must be nonnegative and strictly
    increasing. A masked or nonfinite entry neutralizes coherence for the whole
    row and excludes it from its neighbors' comparisons. A row whose predicted
    samples extend outside its recorded time span is also ineligible. These
    times replace `config.window` for similarity and leave coverage, illumination,
    and the input waveforms unchanged.

    Optionally supply inclusive `full_source_lag_ranges` in seconds, one
    (first, last) pair per input trace. For native GID output these can
    come from the aligned station diagnostics of `RFdecon_event`.
    The full common or per-trace modeled comparison grid must fit within
    the supplied range for the row to participate in coherence. A None
    row or a pair with masked or nonfinite endpoints has no full source
    support. Missing support gives a neutral coherence factor and excludes
    the row from peer comparisons. Waveform validity, predicted-time
    validity and illumination coverage are evaluated separately.

    Optionally supply depth-integrated predicted illumination per trace.
    Nonfinite or nonpositive predicted illumination indicates no migration
    coverage. Those rows can still contribute to spatial coherence if
    they meet the waveform and comparison support criteria.
    Without a prediction, the illumination proxy is the summed Gaussian
    station density within the same radius, including a unit self term.

    Return a dict of trace-aligned diagnostics and unnormalized weights.
    `valid` identifies usable waveform and geometry inputs independently
    of the returned Boolean `station_mask`. `coda_valid`
    identifies traces eligible for comparisons, and `coverage` indicates
    usable positive illumination. `comparison_grid_source` identifies
    `common_time` or `modeled`, and `comparison_npts` gives the number of grid
    samples. For a modeled grid, `comparison_time_valid` marks complete rows
    of predictions, independent of waveform support. `full_source_supported`
    marks rows whose comparison grid fits the supplied full source range,
    or is None when no ranges were supplied. The common time-grid
    diagnostics are unset for a modeled grid. The coherence weight is
    exponential in a signed, distance-weighted similarity, shrunk according to
    the effective number of coda neighbors. All calculations use the supplied
    order and preserve waveform samples and polarity.
    """
    if config is None:
        config = RFArrayWeightConfig()
    if not isinstance(config, RFArrayWeightConfig):
        raise TypeError("config must be an RFArrayWeightConfig")
    sv = _array(sv, "sv")
    if sv.ndim != 2 or sv.shape[1] == 0:
        raise ValueError("sv must be a trace-by-sample array")
    count, npts = sv.shape
    if station_mask is None:
        selected = np.ones(count, dtype=bool)
    else:
        mask = np.asanyarray(station_mask)
        if mask.shape != (count,) or mask.dtype.kind != "b" or np.ma.is_masked(mask):
            raise ValueError("station_mask must have one Boolean value per trace")
        selected = np.array(mask, dtype=bool, copy=True)
    intervals = _vector(dt, count, "dt", allow_scalar=True)
    starts = _vector(t0, count, "t0", allow_scalar=True)
    lats = _vector(latitudes, count, "latitudes")
    lons = _vector(longitudes, count, "longitudes")
    with np.errstate(over="ignore", invalid="ignore"):
        ends = starts + (npts - 1) * intervals
    valid = (
        np.isfinite(intervals)
        & (intervals > 0)
        & np.isfinite(starts)
        & np.isfinite(ends)
        & np.isfinite(lats)
        & (np.abs(lats) <= 90)
        & np.isfinite(lons)
        & (lons >= -180)
        & (lons <= 360)
        & np.isfinite(sv).all(axis=1)
        & np.any(sv != 0, axis=1)
    )
    eligible = valid & selected
    active = np.flatnonzero(eligible)
    interval = _matching_interval(intervals[active])
    if comparison_times is None:
        common_grid = _common_grid(config, interval)
        common_npts = common_grid.size if common_grid is not None else 0
        grid = (
            np.broadcast_to(common_grid, (count, common_npts)) if common_npts else None
        )
        time_valid = np.ones(count, dtype=bool)
    else:
        grid, time_valid = _modeled_grid(comparison_times, count, config)
        common_npts = 0
    source_supported = (
        None
        if full_source_lag_ranges is None
        else _full_source_support(full_source_lag_ranges, count, grid, time_valid)
    )
    coherence_time_valid = (
        time_valid if source_supported is None else time_valid & source_supported
    )
    proxy = illumination is None
    illumination_value = (
        np.zeros(count)
        if proxy
        else _vector(illumination, count, "illumination").copy()
    )
    coherent_coda = np.zeros(count, dtype=bool)
    coherence = np.zeros(count)
    neighbors = np.zeros(count)
    if active.size:
        codas, coherent_coda[active] = _normalized_codas(
            sv,
            active,
            starts,
            intervals,
            grid,
            coherence_time_valid,
            config.min_coda_relative_rms,
        )
        xyz = _unit_xyz(lats[active], lons[active])
        density, coherence[active], neighbors[active] = _spatial_statistics(
            xyz, codas, coherent_coda[active], config
        )
        if proxy:
            illumination_value[active] = density
    coverage = eligible & (illumination_value > 0) & np.isfinite(illumination_value)
    illumination_value[~coverage] = 0
    factor = _illumination_correction(illumination_value, coverage, config, proxy)
    shrink = np.divide(
        neighbors,
        neighbors + config.shrinkage,
        out=np.zeros(count),
        where=neighbors > 0,
    )
    shrunk = coherence * shrink
    coherence_factor = np.exp(config.coherence_strength * shrunk)
    return {
        "weights": np.where(coverage, coherence_factor * factor, 0.0),
        "coherence": coherence,
        "shrunk_coherence": shrunk,
        "coherence_factor": coherence_factor,
        "effective_neighbors": neighbors,
        "illumination": illumination_value,
        "illumination_factor": factor,
        "valid": valid,
        "station_mask": selected,
        "coda_valid": coherent_coda,
        "coverage": coverage,
        "configuration": asdict(config),
        "illumination_source": "station_density" if proxy else "predicted",
        "comparison_grid_source": (
            "common_time" if comparison_times is None else "modeled"
        ),
        "comparison_npts": grid.shape[1] if grid is not None else 0,
        "comparison_time_valid": None if comparison_times is None else time_valid,
        "full_source_supported": source_supported,
        "common_dt": interval if comparison_times is None else None,
        "common_t0": config.window[0] if common_npts else None,
        "common_npts": common_npts,
    }


def _shares_and_fold(weights, axis):
    sums = np.sum(weights, axis=axis, keepdims=True)
    if not np.isfinite(sums).all():
        raise ValueError("weight sum exceeds floating point range")
    shares = np.divide(weights, sums, out=np.zeros_like(weights), where=sums > 0)
    concentration = np.sum(np.square(shares), axis=axis)
    fold = np.divide(
        1.0,
        concentration,
        out=np.zeros_like(concentration),
        where=concentration > 0,
    )
    return shares, sums, fold


def combine_aperture_weights(aperture_weights, quality_weights, *, axis=-1):
    """Apply per-trace quality weights while preserving native aperture sum.

    The aperture array must be finite nonnegative, with its trace dimension
    given by axis. Multiply by the nonnegative trace weights and renormalize
    independently for every remaining coordinate. Bins with no positive
    product keep zero contribution. The returned normalization is the raw
    product sum, weight_sum is the rescaled sum, and effective_fold is
    (sum(w)**2 / sum(w**2)). The native diagnostics use unmodified aperture
    weights. Empty support has effective fold zero.
    """
    aperture = _array(aperture_weights, "aperture_weights")
    if aperture.ndim == 0:
        raise ValueError("aperture_weights must have a trace dimension")
    if (
        not isinstance(axis, Integral)
        or isinstance(axis, (bool, np.bool_))
        or not -aperture.ndim <= axis < aperture.ndim
    ):
        raise ValueError("axis must identify the trace dimension")
    axis %= aperture.ndim
    quality = _vector(quality_weights, aperture.shape[axis], "quality_weights")
    if not np.isfinite(aperture).all() or np.any(aperture < 0):
        raise ValueError("aperture_weights must be finite and nonnegative")
    if not np.isfinite(quality).all() or np.any(quality < 0):
        raise ValueError("quality_weights must be finite and nonnegative")
    shape = [1] * aperture.ndim
    shape[axis] = quality.size
    with np.errstate(over="ignore", invalid="ignore"):
        _, native_sum, native_fold = _shares_and_fold(aperture, axis)
        product = aperture * quality.reshape(shape)
        shares, normalization, fold = _shares_and_fold(product, axis)
    weights = shares * native_sum
    return {
        "weights": weights,
        "normalization": np.squeeze(normalization, axis=axis),
        "weight_sum": np.sum(weights, axis=axis),
        "effective_fold": fold,
        "native_sum": np.squeeze(native_sum, axis=axis),
        "native_effective_fold": native_fold,
    }


def limit_weight_concentration(reference, proposed, *, min_effective_fraction, axis=0):
    """Blend proposed and reference shares to preserve effective fold.

    Both inputs must have matching shapes and positive support. The
    `axis` dimension contains the contributions being combined, such as
    source-family masses at each grid cell. Normalize each input
    independently along that axis. Then move as far from the reference
    shares toward the proposed shares as the fold constraint permits.
    Set `min_effective_fraction` in (0, 1] to specify the fraction of the
    reference effective fold to preserve. For normalized shares, fold
    equals the reciprocal of the sum of squared shares.

    The dict contains `shares` of the input shape, and `mixing_fraction`,
    `effective_fold`, `reference_effective_fold`, and
    `proposed_effective_fold` with `axis` removed. A mixing fraction of
    one uses the proposed shares. Empty bins have zero shares and zero
    fold, with mixing fraction one. Input masses remain unchanged.
    """

    def validated_mass(values, name):
        if np.ma.isMaskedArray(values):
            raise ValueError(f"{name} must be unmasked")
        mass = _array(values, name)
        if not np.isfinite(mass).all() or (mass < 0).any():
            raise ValueError(f"{name} must contain finite nonnegative weights")
        if np.any((np.asarray(values) != 0) & (mass == 0)):
            raise ValueError(f"{name} exceeds the representable weight range")
        return mass

    reference = validated_mass(reference, "reference")
    proposed = validated_mass(proposed, "proposed")
    if reference.shape != proposed.shape:
        raise ValueError("reference and proposed must have identical shapes")
    if (
        not isinstance(axis, Integral)
        or isinstance(axis, (bool, np.bool_))
        or not -reference.ndim <= axis < reference.ndim
    ):
        raise ValueError("axis must identify a contribution dimension")
    axis %= reference.ndim
    if not reference.shape[axis]:
        raise ValueError("the contribution dimension cannot be empty")
    if (
        not _finite_real(min_effective_fraction)
        or not 0 < float(min_effective_fraction) <= 1
        or min_effective_fraction > 1
    ):
        raise ValueError("min_effective_fraction must be in (0, 1]")
    fraction = float(min_effective_fraction)
    support = reference > 0
    if not np.array_equal(support, proposed > 0):
        raise ValueError("reference and proposed must have identical positive support")

    def normalize(mass):
        peak = mass.max(axis=axis, keepdims=True)
        with np.errstate(under="ignore"):
            scaled = np.divide(mass, peak, out=np.zeros_like(mass), where=peak > 0)
            shares, _, fold = _shares_and_fold(scaled, axis)
        if np.any(support & (shares == 0)):
            raise ValueError("normalization underflows positive weight shares")
        return shares, fold

    base, reference_fold = normalize(reference)
    target, proposed_fold = normalize(proposed)
    # The quadratic concentration along the interpolation path is convex.
    # Only bins whose proposed concentration exceeds the budget need a root.
    with np.errstate(under="ignore"):
        base_concentration = np.sum(base**2, axis=axis)
        target_concentration = np.sum(target**2, axis=axis)
        delta = target - base
        curvature = np.sum(delta**2, axis=axis)
        slope = np.sum(base * delta, axis=axis)
        exceeds = (target_concentration * fraction > base_concentration) & (
            curvature > 0
        )
        # Compute the allowance only where bounded by the proposed
        # concentration. This avoids overflow for small fold fractions.
        allowance = np.zeros_like(base_concentration)
        np.divide(
            base_concentration * (1 - fraction),
            fraction,
            out=allowance,
            where=exceeds,
        )
        root = np.sqrt(slope**2 + curvature * allowance)
        mixing = np.ones_like(base_concentration)
        np.divide(allowance, root + slope, out=mixing, where=exceeds & (slope > 0))
        np.divide(root - slope, curvature, out=mixing, where=exceeds & (slope <= 0))
        mixing = np.clip(mixing, 0, 1)
        step = np.expand_dims(mixing, axis=axis)
        shares, fold = normalize((1 - step) * base + step * target)

    return {
        "shares": shares,
        "mixing_fraction": mixing,
        "effective_fold": fold,
        "reference_effective_fold": reference_fold,
        "proposed_effective_fold": proposed_fold,
    }


def rf_moveout_resolution(delays, shaping_wavelet, dt, aperture_weights):
    """Return the dimensionless moveout resolution of a common pulse.

    Parameters
    ----------
    delays : array_like
        Physical relative delays in seconds, shaped (n_stations, n_positions).
        Supply modeled differential delays, with the grid used in imaging.
        Absolute pick epochs can lose precision in the delay differences.
    shaping_wavelet : array_like
        Finite real samples of the same pulse used to shape the receiver
        functions. The samples must have nonzero energy.
    dt : float
        Positive sampling interval of the shaping wavelet, in seconds.
    aperture_weights : array_like
        Nonnegative weights shaped (n_apertures, n_stations). Each row is
        normalized independently and must have some positive weight. Set
        excluded station weights explicitly. No holdout mask is inferred.

    Returns
    -------
    numpy.ndarray
        Shape (n_apertures, n_positions). Each entry is the fraction of
        weighted pulse energy remaining after subtracting the weighted common
        trace. It is 1 minus the aperture-weighted mean of the normalized
        wavelet autocorrelation at all station-pair delay differences.
        Correlation is aperiodic. Linear interpolation approximates
        correlation at fractional sample lags. Correlation vanishes outside
        the zero-padded support.
        Identical delays give zero. No resolution threshold is applied.
    """
    times = _array(delays, "delays")
    signal = _array(shaping_wavelet, "shaping_wavelet")
    weights = _array(aperture_weights, "aperture_weights")
    if times.ndim != 2 or not times.size or not np.isfinite(times).all():
        raise ValueError("delays must be a nonempty finite station-by-position matrix")
    if signal.ndim != 1 or not signal.size or not np.isfinite(signal).all():
        raise ValueError("shaping_wavelet must be a nonempty finite vector")
    if not _finite_real(dt) or not 0 < dt <= np.finfo(float).max:
        raise ValueError("dt must be finite and positive")
    dt = float(dt)
    if dt == 0:
        raise ValueError("dt is too small for floating point")
    if (
        weights.ndim != 2
        or not weights.size
        or weights.shape[1] != times.shape[0]
        or not np.isfinite(weights).all()
        or np.any(weights < 0)
    ):
        raise ValueError(
            "aperture_weights must be a finite nonnegative aperture-by-station matrix"
        )
    row_scale = weights.max(axis=1, keepdims=True)
    if np.any(row_scale == 0):
        raise ValueError("each aperture must have positive weight")
    weights = weights / row_scale
    weights /= weights.sum(axis=1, keepdims=True)
    scale = np.max(np.abs(signal))
    if scale == 0:
        raise ValueError("shaping_wavelet must have nonzero energy")
    signal = signal / scale
    energy = np.dot(signal, signal)
    count = len(signal)
    correlation = np.correlate(signal, signal, mode="full")[count - 1 :]
    deficit = np.r_[1.0 - correlation / energy, 1.0]
    deficit[0] = 0
    # The zero-padded squared difference avoids cancellation when the
    # autocorrelation is very close to one.
    for lag in np.flatnonzero(deficit[1:-1] < 1.0e-4) + 1:
        difference = signal[lag:] - signal[:-lag]
        deficit[lag] = (
            np.dot(difference, difference)
            + np.dot(signal[:lag], signal[:lag])
            + np.dot(signal[-lag:], signal[-lag:])
        ) / (2 * energy)
    sample_lags = np.arange(count + 1)
    stations = times.shape[0]
    row_offsets = np.r_[0, np.cumsum(np.arange(stations - 1, 0, -1))]
    result = np.zeros((len(weights), times.shape[1]))
    max_float = np.finfo(float).max
    # Bound both the aperture coefficients and the delay workspace without
    # storing the upper triangle of receiver pairs.
    pair_block = max(1, min(8192, 1_048_576 // len(weights)))
    for pair_start in range(0, row_offsets[-1], pair_block):
        pairs = np.arange(pair_start, min(pair_start + pair_block, row_offsets[-1]))
        left = np.searchsorted(row_offsets, pairs, side="right") - 1
        right = pairs - row_offsets[left] + left + 1
        pair_weights = 2 * weights[:, left] * weights[:, right]
        for start in range(0, times.shape[1], 32):
            section = slice(start, start + 32)
            first, second = times[left, section], times[right, section]
            hi, lo = np.maximum(first, second), np.minimum(first, second)
            # Use half units when a difference might exceed float range.
            wide = (lo < 0) & (hi >= max_float + np.minimum(lo, 0.0))
            distance = np.subtract(hi, lo, out=np.zeros_like(hi), where=~wide)
            distance[wide] = hi[wide] * 0.5 - lo[wide] * 0.5
            interval = np.where(wide, dt * 0.5, dt)
            # Saturate outside pulse support before dividing by dt.
            cutoff = np.full_like(interval, np.inf)
            finite_cutoff = interval <= max_float / count
            np.multiply(interval, count, out=cutoff, where=finite_cutoff)
            lag = np.divide(
                distance,
                interval,
                out=np.full_like(distance, count),
                where=(distance < cutoff) & (interval > 0),
            )
            result[:, section] += pair_weights @ np.interp(lag, sample_lags, deficit)
    return np.clip(result, 0.0, 1.0)


def _log_depth_box(values, radius):
    """Depth-window log sums via disjoint prefix/suffix blocks."""
    n = values.shape[-1]
    width = 2 * radius + 1
    extra = (-n - 2 * radius) % width
    pad = [(0, 0)] * (values.ndim - 1) + [(radius, radius + extra)]
    padded = np.pad(values, pad, constant_values=-np.inf)
    blocks = padded.reshape(*values.shape[:-1], -1, width)
    with np.errstate(under="ignore"):
        prefix = np.logaddexp.accumulate(blocks, axis=-1).reshape(padded.shape)
        suffix = np.logaddexp.accumulate(blocks[..., ::-1], axis=-1)[..., ::-1]
        suffix = suffix.reshape(padded.shape)
        start = np.arange(n)
        end = start + width - 1
        return np.where(
            start % width,
            np.logaddexp(suffix[..., start], prefix[..., end]),
            prefix[..., end],
        )


def rf_migration_noise_weights(
    noise_images, illumination, support, *, rms_floor, half_width_samples
):
    """Estimate relative per-event migration weights from signed noise images.

    Parameters
    ----------
    noise_images : array_like
        One or more normalized signed noise-probe images with shape
        `(n_probes, *illumination.shape)`. All probes use the same grid,
        support and amplitude units. The images can be derived from paired
        signed solves. The routine uses their squared amplitudes.
    illumination : array_like
        Nonnegative original migration denominator on the same grid, with
        a positive value at every supported cell. The last axis is depth.
    support : array_like of bool
        Fixed event footprint. The shape matches `illumination` exactly.
        Samples outside this footprint do not participate.
    rms_floor : float
        Positive finite reference RMS in the same units as `noise_images`.
    half_width_samples : int
        Nonnegative half width of the inclusive depth window. Windows are
        truncated at boundaries and use only supported samples in their
        lateral column. No spacing or interpolation is inferred.

    Returns
    -------
    dict
        Event-grid arrays `weights` (illumination factor times relative
        precision), `relative_precision`, `illumination_factor`,
        `zero_response` (boolean), and `depth_count` (integer). All
        are zero or false outside support. `depth_count` counts depth
        samples, separately from the number of probes.

    Notes
    -----
    Let v be the mean squared probe response over probes and eligible
    samples in the depth window. Relative precision is
    `1 / (1 + v / rms_floor**2)` for nonzero v, and 0.5 when all
    eligible responses in the window are zero. With d denoting the
    denominator and m its supported event median, the illumination factor
    is `sqrt(2*d / (d+m))`. Each supported weight must be representable
    as a positive float. Otherwise the routine raises ValueError.
    These are relative weights for a single event and do not estimate
    absolute observational variance.
    """
    if not _finite_real(rms_floor) or rms_floor <= 0 or float(rms_floor) == 0:
        raise ValueError("rms_floor must be positive, finite and representable")
    if (
        not isinstance(half_width_samples, Integral)
        or isinstance(half_width_samples, (bool, np.bool_))
        or half_width_samples < 0
    ):
        raise ValueError("half_width_samples must be a nonnegative integer")
    if any(np.ma.isMaskedArray(item) for item in (noise_images, illumination, support)):
        raise ValueError("noise_images, illumination and support must be unmasked")
    images = _array(noise_images, "noise_images")
    density = _array(illumination, "illumination")
    valid = np.asarray(support)
    if (
        density.ndim < 1
        or density.shape[-1] < 1
        or valid.dtype.kind != "b"
        or valid.shape != density.shape
        or images.ndim != density.ndim + 1
        or images.shape[0] < 1
        or images.shape[1:] != density.shape
    ):
        raise ValueError(
            "require probe images on the illumination and boolean support grid"
        )
    if (
        not np.isfinite(images).all()
        or not np.isfinite(density).all()
        or np.any(density < 0)
    ):
        raise ValueError(
            "probe samples and illumination must be finite, with nonnegative illumination"
        )
    if np.any(density[valid] <= 0):
        raise ValueError("supported illumination must be positive")

    result = dict(
        weights=np.zeros_like(density),
        relative_precision=np.zeros_like(density),
        illumination_factor=np.zeros_like(density),
        zero_response=np.zeros_like(valid),
        depth_count=np.zeros(density.shape, dtype=np.intp),
    )
    if not valid.any():
        return result
    n = density.shape[-1]
    radius = min(int(half_width_samples), n - 1)
    index = np.arange(n)
    count = np.pad(np.cumsum(valid, axis=-1), [(0, 0)] * (density.ndim - 1) + [(1, 0)])
    count = (
        count[..., np.minimum(index + radius + 1, n)]
        - count[..., np.maximum(index - radius, 0)]
    )
    result["depth_count"][valid] = count[valid]

    with np.errstate(divide="ignore", under="ignore"):
        log_response = 2 * (np.log(np.abs(images)) - np.log(float(rms_floor)))
        log_response = np.where(valid, log_response, -np.inf)
        log_power = _log_depth_box(np.logaddexp.reduce(log_response, axis=0), radius)
        scaled_power = log_power[valid] - np.log(count[valid]) - np.log(images.shape[0])
        zero = np.isneginf(scaled_power)
        p = np.where(zero, 0.5, np.exp(-np.logaddexp(0, scaled_power)))

        d = density[valid]
        middle = (len(d) - 1) // 2
        median_pair = np.partition(d, (middle, len(d) // 2))[[middle, len(d) // 2]]
        # Compute the root of the median directly without overflowing the
        # middle-value sum or rounding a midpoint below normal precision.
        root_median = np.hypot(*np.sqrt(median_pair)) / np.sqrt(2.0)
        root = np.sqrt(d)
        q = np.sqrt(2.0) * (root / np.hypot(root, root_median))
        weights = p * q
    if np.any(weights <= 0):
        raise ValueError(
            "supported weights fall below the positive floating point range"
        )
    result["weights"][valid] = weights
    result["relative_precision"][valid] = p
    result["illumination_factor"][valid] = q
    result["zero_response"][valid] = zero
    return result
