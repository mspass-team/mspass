"""Select Ps spikes with local wavelets and frequency-dependent Fresnel support."""

import numpy as np
from scipy import fft, signal
from scipy.spatial import cKDTree

from mspasspy.algorithms._rf_spatial_sparse import spatial_sparse_row


def fresnel_radius(depth_km, frequency_hz, shear_speed_km_s=5.0):
    """Half-cycle Fresnel radius for plane-wave incidence and a receiver leg.

    The receiving-leg path length is approximated by the depth supplied
    here. For a slant path, pass its length in km instead. The radius
    follows sqrt((L + wavelength/2)**2 - L**2). This circular footprint
    is the homogeneous receiving-leg approximation in the local tangent
    plane. It expresses locality in the selector, not migrated resolution.
    """
    length, frequency, speed = np.broadcast_arrays(
        np.asarray(depth_km, dtype=float),
        np.asarray(frequency_hz, dtype=float),
        np.asarray(shear_speed_km_s, dtype=float),
    )
    if any(not np.all(np.isfinite(x) & (x > 0)) for x in (length, frequency, speed)):
        raise ValueError("Fresnel length, frequency, and shear speed must be positive")
    wavelength = speed / frequency
    return np.sqrt(wavelength * (length + wavelength / 4.0))


def _filtered(values, filters):
    return np.stack(
        [
            signal.sosfiltfilt(
                sos, values, axis=-1, padlen=min(24, values.shape[-1] - 1)
            )
            for sos in filters
        ],
        axis=1,
    )


def _source_window_support(wavelet, lags, dt, data_t0, wavelet_t0, data_n):
    """Return correlation sample coordinates and the 80% source-energy mask."""
    indices = (lags - data_t0 + wavelet_t0) / dt + wavelet.shape[-1] - 1
    positions = np.arange(wavelet.shape[-1])
    cumulative = np.cumsum(wavelet**2, axis=1)
    # Require most of the source energy to be contained on the target clock.
    left = wavelet.shape[-1] - 1 - indices
    right = left + data_n - 1
    usable = np.stack(
        [
            np.interp(right, positions, c, left=0.0)
            - np.interp(left - 1, positions, c, left=0.0)
            >= 0.8 * c[-1]
            for c in cumulative
        ]
    ) & np.isfinite(indices)
    usable &= cumulative[:, -1:] > 0.0
    return indices, usable


def _matched(row, wavelet, noise, lags, dt, data_t0, wavelet_t0):
    """Return signed matched-filter evidence, scales, and a reusable correlator."""
    length = row.shape[-1] + wavelet.shape[-1] - 1
    size = fft.next_fast_len(length, real=True)
    spectrum = fft.rfft(wavelet[:, ::-1], size)
    indices, usable = _source_window_support(
        wavelet, lags, dt, data_t0, wavelet_t0, row.shape[-1]
    )
    slots = np.arange(length)

    # Circular alignment on the noise window estimates the variance of
    # projecting stationary colored noise onto the band-limited wavelet.
    noise_n = noise.shape[-1]
    pad = (-wavelet.shape[-1]) % noise_n
    periodized = (
        np.pad(wavelet, ((0, 0), (0, pad)))
        .reshape(wavelet.shape[0], -1, noise_n)
        .sum(axis=1)
    )
    noise_cc = fft.irfft(
        fft.rfft(noise, axis=1) * fft.rfft(periodized, axis=1).conj(),
        n=noise_n,
        axis=1,
    )
    noise_scale = np.sqrt(np.mean(noise_cc**2, axis=1))
    noise_floor = (
        np.linalg.norm(wavelet, axis=1) * np.sqrt(np.mean(row**2, axis=1)) * 1e-8
    )
    scale = np.maximum(noise_scale, np.maximum(noise_floor, np.finfo(float).tiny))

    def correlate(residual):
        projections = fft.irfft(fft.rfft(residual, size) * spectrum, n=size)[:, :length]
        return np.stack(
            [
                np.interp(indices, slots, projection, left=0.0, right=0.0) / s
                for projection, s in zip(projections, scale, strict=True)
            ]
        ).clip(-1e8, 1e8)

    def scores(residual):
        return np.where(usable, correlate(residual), np.nan)

    return scores, scale


def _other_event_scores(
    evidence, lat, lon, depths, events, radius, weights, *, donor_folds=None
):
    """Aggregate per-event means with the target event always excluded.

    When fold labels are supplied, count only signed votes from eligible
    events in the same split and a different direction and source family.
    """
    n, bands, nz = evidence.shape
    result = np.full_like(evidence, np.nan)
    counts = np.zeros((n, bands, nz), np.int32)
    event_rows = [np.flatnonzero(events == event) for event in np.unique(events)]
    for z, depth in enumerate(depths):
        ix = np.flatnonzero(
            np.isfinite(lat[:, z])
            & np.isfinite(lon[:, z])
            & np.isfinite(evidence[:, :, z]).any(axis=1)
            & (weights > 0)
        )
        if len(ix) == 0:
            continue
        a, b = np.deg2rad(lat[ix, z]), np.deg2rad(lon[ix, z])
        xyz = (6371.0 - depth) * np.column_stack(
            (np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a))
        )
        numerator = np.zeros((len(ix), bands))
        norm_square = np.zeros_like(numerator)
        nr_groups = np.zeros(numerator.shape, np.int32)
        body = np.zeros(n, bool)
        body[ix] = True
        row_to_local = np.zeros(n, np.intp)
        row_to_local[ix] = np.arange(len(ix))
        rz = radius[ix, :, z]
        for source in event_rows:
            source = source[body[source]]
            if len(source) == 0:
                continue
            event = events[source[0]]
            eligible = events[ix] != event
            if donor_folds is not None:
                direction, family, split = donor_folds
                eligible &= (
                    (direction[events[ix]] != direction[event])
                    & (family[events[ix]] != family[event])
                    & (split[events[ix]] == split[event])
                )
            target = np.flatnonzero(eligible)
            if not len(target):
                continue
            # Limit the influence of a very dense station cluster within
            # one event. Different events still contribute independently.
            tree = cKDTree(xyz[row_to_local[source]])
            k = min(4, len(source))
            distances, nearest = tree.query(
                xyz[target], k=list(range(1, k + 1)), distance_upper_bound=rz.max()
            )
            donors = source[np.minimum(nearest, len(source) - 1)]
            score = evidence[donors, :, z]
            ratio = distances[:, :, None] / rz[target, None, :]
            w = np.where(
                (ratio <= 1.0) & np.isfinite(score),
                np.exp(-2.0 * ratio**2) * weights[donors, None],
                0.0,
            )
            total = w.sum(axis=1)
            event_mean = np.divide(
                np.sum(w * np.clip(np.nan_to_num(score), -8.0, 8.0), axis=1),
                total,
                out=np.zeros_like(total),
                where=total > 0,
            )
            event_weight = w.max(axis=1)
            numerator[target] += event_weight * event_mean
            norm_square[target] += event_weight**2
            voting = event_weight > 0
            if donor_folds is not None:
                voting &= event_mean * evidence[ix[target], :, z] > 0
            nr_groups[target] += voting
        result[ix, :, z] = np.divide(
            numerator,
            np.sqrt(norm_square),
            out=np.full_like(numerator, np.nan),
            where=norm_square > 0,
        )
        counts[ix, :, z] = nr_groups
    return result, counts


def _pursuit(
    data,
    wavelet,
    lags,
    dt,
    data_t0,
    wavelet_t0,
    score,
    support,
    threshold,
    local_threshold,
    max_spikes,
    band_noise,
):
    output = np.zeros(len(lags))
    selected = []
    target = (data / band_noise[:, None]).ravel()
    residual = data.copy()
    length = data.shape[-1]
    sample = np.arange(length) * dt + data_t0 - wavelet_t0
    source_sample = np.arange(-1, wavelet.shape[-1] + 1) * dt
    source = np.pad(wavelet, ((0, 0), (1, 1))) / band_noise[:, None]
    orthogonal = np.empty((len(target), max_spikes))
    triangular = np.zeros((max_spikes, max_spikes))
    rhs = np.empty(max_spikes)
    excluded = np.zeros(len(lags), bool)
    while len(selected) < max_spikes:
        local = score(residual)
        # The other events provide a frozen proposal. Each accepted spike
        # also requires signed support in this trace's current residual.
        joint = (np.sign(local) * support >= threshold) & (abs(local) >= 2.0)
        priority = np.where(
            joint,
            np.hypot(local, support),
            np.where(abs(local) >= local_threshold, abs(local), -np.inf),
        )
        priority[~np.isfinite(priority) | excluded[None, :]] = -np.inf
        band, column = np.unravel_index(priority.argmax(), priority.shape)
        if priority[band, column] == -np.inf:
            break
        excluded[column] = True
        atom = np.concatenate(
            [
                np.interp(sample - lags[column], source_sample, s, left=0.0, right=0.0)
                for s in source
            ]
        )
        m = len(selected)
        q = orthogonal[:, :m]
        dot = q.T @ atom
        v = atom - q @ dot
        correction = q.T @ v
        v -= q @ correction
        norm = np.linalg.norm(v)
        if norm <= 1e-5 * np.linalg.norm(atom) or norm == 0.0:
            continue
        orthogonal[:, m] = v / norm
        triangular[:m, m] = dot + correction
        triangular[m, m] = norm
        rhs[m] = np.dot(orthogonal[:, m], target)
        selected.append(column)
        model = orthogonal[:, : m + 1] @ rhs[: m + 1]
        residual = (target - model).reshape(data.shape) * band_noise[:, None]
    if selected:
        m = len(selected)
        output[selected] = np.linalg.solve(triangular[:m, :m], rhs[:m])
    return output


def _clock(value, n):
    clock = np.broadcast_to(np.asarray(value, dtype=float), (n,))
    if not np.isfinite(clock).all():
        raise ValueError("waveform clocks must be finite")
    return clock


def fresnel_deconvolve(
    data,
    wavelets,
    dt,
    data_t0,
    wavelet_t0,
    noise,
    times,
    latitude,
    longitude,
    depths,
    event_ids,
    *,
    bands=((0.025, 0.06), (0.06, 0.12), (0.12, 0.22)),
    shear_speed_km_s=5.0,
    min_events=3,
    threshold=3.0,
    local_threshold=5.0,
    max_spikes=16,
    weights=None,
    polarity=None,
    path_length_km=None,
    band_support=None,
    solver="pursuit",
    coherence_strength=0.5,
    sparse_lambda=2.0,
    sparse_iterations=1500,
    sparse_tolerance=1e-5,
):
    """Estimate signed station-specific reflectivity on a common trial-depth grid.

    Each row uses its own longitudinal wavelet and pre-P SV noise. Supply
    finite (trace, sample) arrays, one common sample interval in seconds,
    and P-relative start clocks as scalars or vectors. ``times`` are Ps
    lags in seconds and ``latitude`` and ``longitude`` are 3-D piercing
    coordinates in degrees, all shaped (trace, depth). Set unavailable
    times to NaN. ``depths`` is the increasing trial grid in km and
    ``event_ids`` identifies the independent source assigned each row.
    A caller can group related sources under the same ID to avoid treating
    them as independent.

    ``bands`` are increasing positive edge pairs in Hz. Use bands supported
    by the input data before selecting or shaping any reflectivity.
    Each band applies its Fresnel radius at the geometric center frequency.
    An optional boolean band_support array (trace, band) selects measured
    or otherwise vetted usable bands. Unsupported bands are excluded from
    both the donor evidence and the inversion.
    For pooling only, optional ``polarity`` values are +1 or -1 at each
    valid ray, and optional nonnegative ``weights`` scale individual traces.
    ``path_length_km`` substitutes the receiving-leg length for depth in the
    Fresnel radius.

    ``min_events`` counts other events in a footprint. Both the local and
    joint arms use the same residual updates and amplitude refits.
    ``local_threshold`` is the minimum absolute matched-filter score for
    independent picks. The joint arm also permits a pick where another
    event stack reaches ``threshold`` in the same sign and frequency band
    and the target residual has an absolute score of at least 2. These
    values are screening thresholds in estimated noise units. Multiple
    search trials, correlated frequency bands, and coherent signal in
    the noise preclude treating them as formal p-values.

    Supported candidates are ranked by the Euclidean norm of local and
    other-event scores. Strong local-only candidates compete using their
    own absolute scores. Other-event evidence is fixed throughout the
    local orthogonal matching pursuit.

    With solver="group_sparse", fit separate signed band coefficients
    with a common sparse-group support penalty. Significant cross-event
    evidence discounts the within-band sparsity cost for the supported
    sign only. The discount is bounded by coherence_strength in [0, 1]
    and requires local matched-filter evidence. sparse_lambda scales
    the penalties in pre-P matched-filter noise units. sparse_iterations
    limits the proximal iterations. sparse_tolerance bounds the full
    normalized stationarity residual, sparse_kkt_residual. The
    pursuit's local_threshold and max_spikes do not constrain the
    sparse-group solution. Additional diagnostics include band_reflectivity,
    local_band_reflectivity, iteration counts and convergence flags.
    Broadband RF coefficients are sensitivity-weighted signed means
    across the fitted frequency bands.

    Split independent event families or incidence sectors before calling
    this function. Spatial evidence is computed only from supplied rows.
    No data-dependent support should be reused across those splits.

    Returns joint and local-only ``reflectivity`` and ``local_reflectivity``
    on the (trace, depth) grid. ``scores``, ``local_scores`` and
    ``event_counts`` have shape (trace, band, depth). These hold the
    signed, initial other-event evidence, signed initial local evidence,
    and donor event counts. The joint ``residual`` is on the original
    broadband data clock. The reflectivity coefficients are unshaped.
    """
    data, wavelets, noise = (
        np.asarray(x, dtype=float) for x in (data, wavelets, noise)
    )
    if data.ndim != 2:
        raise ValueError("data must contain a row per trace")
    n = len(data)
    if n == 0 or any(
        x.ndim != 2 or len(x) != n or x.shape[1] < 4 or not np.isfinite(x).all()
        for x in (data, wavelets, noise)
    ):
        raise ValueError(
            "supply finite waveform and noise matrices for the same traces"
        )
    times, lat, lon, depths = (
        np.asarray(x, dtype=float) for x in (times, latitude, longitude, depths)
    )
    if (
        depths.ndim != 1
        or not len(depths)
        or not np.isfinite(depths).all()
        or np.any((depths <= 0.0) | (depths >= 6371.0))
        or np.any(np.diff(depths) <= 0.0)
        or any(x.shape != (n, len(depths)) for x in (times, lat, lon))
    ):
        raise ValueError("supply increasing depths and trace-by-depth ray tables")
    if np.isinf(times).any() or np.any(np.diff(times, axis=1) <= 0):
        raise ValueError("ray times must increase with depth on supported intervals")
    if np.any(np.isfinite(lat) & (abs(lat) > 90.0)):
        raise ValueError("ray latitude must be in degrees between -90 and 90")
    events = np.asarray(event_ids)
    if events.shape != (n,) or any(e is None or e != e for e in events):
        raise ValueError("event_ids must identify the source of every trace")
    events = np.unique(events, return_inverse=True)[1]
    t0 = _clock(data_t0, n)
    w0 = _clock(wavelet_t0, n)
    if not np.isfinite(dt) or dt <= 0:
        raise ValueError("dt must be positive")
    edges = np.asarray(bands, dtype=float)
    if (
        edges.ndim != 2
        or not len(edges)
        or edges.shape[1] != 2
        or not np.isfinite(edges).all()
        or (edges <= 0).any()
        or (edges[:, 1] >= 0.5 / dt).any()
        or (edges[:, 0] >= edges[:, 1]).any()
    ):
        raise ValueError("each band needs two increasing edges below Nyquist")
    if (
        not isinstance(min_events, (int, np.integer))
        or min_events < 1
        or not isinstance(max_spikes, (int, np.integer))
        or max_spikes < 1
        or not np.all(np.isfinite([threshold, local_threshold]))
        or threshold <= 0
        or local_threshold < 2
    ):
        raise ValueError("invalid event count, spike limit, or score thresholds")
    if solver not in {"pursuit", "group_sparse"}:
        raise ValueError("solver must be pursuit or group_sparse")
    if solver == "group_sparse" and (
        not np.all(np.isfinite([coherence_strength, sparse_lambda, sparse_tolerance]))
        or not 0 <= coherence_strength <= 1
        or sparse_lambda <= 0
        or not 0 < sparse_tolerance < 1
        or not isinstance(sparse_iterations, (int, np.integer))
        or sparse_iterations < 1
    ):
        raise ValueError("invalid sparse-group coefficients or stopping criteria")
    w = np.ones(n) if weights is None else np.asarray(weights, dtype=float)
    if w.shape != (n,) or not (np.isfinite(w) & (w >= 0)).all():
        raise ValueError("weights must be finite and nonnegative per trace")
    sense = (
        np.ones_like(times) if polarity is None else np.asarray(polarity, dtype=float)
    )
    if sense.shape != times.shape or not np.all(abs(sense[np.isfinite(times)]) == 1):
        raise ValueError("polarity must supply +/-1 for each valid trial")
    lengths = np.broadcast_to(
        depths if path_length_km is None else np.asarray(path_length_km, dtype=float),
        times.shape,
    )
    lengths = np.where(np.isfinite(times), lengths, depths)
    frequency = np.sqrt(edges[:, 0] * edges[:, 1])
    radii = fresnel_radius(
        lengths[:, None, :], frequency[None, :, None], shear_speed_km_s
    )
    support = np.ones((n, len(edges)), dtype=bool)
    if band_support is not None:
        support = np.asarray(band_support)
        if support.shape != (n, len(edges)) or support.dtype != bool:
            raise ValueError("band_support must be a boolean trace-by-band array")
        if solver != "group_sparse":
            raise ValueError("band_support requires the group_sparse solver")
    filters = [
        signal.butter(2, band, "bandpass", fs=1.0 / dt, output="sos") for band in edges
    ]
    waveforms = (data, wavelets, noise)

    def filtered_blocks():
        for begin in range(0, n, 96):
            end = min(begin + 96, n)
            yd, wl, nn = (_filtered(x[begin:end], filters) for x in waveforms)
            for j, i in enumerate(range(begin, end)):
                yield i, yd[j], wl[j], nn[j]

    local_scores = np.empty((n, len(edges), len(depths)))
    matched_noise_scale = np.empty((n, len(edges)))
    for i, y, wave, band_noise in filtered_blocks():
        correlate, matched_noise_scale[i] = _matched(
            y, wave, band_noise, times[i], dt, t0[i], w0[i]
        )
        local_scores[i] = np.where(support[i, :, None], correlate(y), np.nan)
    scores, counts = _other_event_scores(
        local_scores * sense[:, None, :], lat, lon, depths, events, radii, w
    )
    scores *= sense[:, None, :]
    retained = np.where(counts >= min_events, scores, np.nan)
    disabled = np.full_like(retained[0], np.nan)
    optim_local = np.zeros_like(times)
    optim_joint = np.zeros_like(times)
    residual = data.copy()
    extra = {}
    if solver == "group_sparse":
        extra.update(
            band_reflectivity=np.zeros_like(local_scores),
            local_band_reflectivity=np.zeros_like(local_scores),
            sparse_iterations=np.zeros((n, 2), dtype=int),
            sparse_converged=np.ones((n, 2), dtype=bool),
            sparse_kkt_residual=np.zeros((n, 2)),
            bands=edges.copy(),
        )
    for i, y, wave, band_noise in filtered_blocks():
        if not np.isfinite(local_scores[i]).any():
            continue
        if solver == "group_sparse":
            band_joint, band_local, iterations, converged, sensitivity, kkt = (
                spatial_sparse_row(
                    y,
                    wave,
                    matched_noise_scale[i],
                    times[i],
                    dt,
                    t0[i],
                    w0[i],
                    local_scores[i],
                    retained[i],
                    threshold,
                    sparse_lambda,
                    coherence_strength,
                    sparse_iterations,
                    sparse_tolerance,
                )
            )
            extra["band_reflectivity"][i] = band_joint
            extra["local_band_reflectivity"][i] = band_local
            extra["sparse_iterations"][i] = iterations
            extra["sparse_converged"][i] = converged
            extra["sparse_kkt_residual"][i] = kkt
            norm = sensitivity.sum(axis=0)
            for bands_i, amplitude in (
                (band_joint, optim_joint),
                (band_local, optim_local),
            ):
                np.divide(
                    (bands_i * sensitivity).sum(axis=0),
                    norm,
                    out=amplitude[i],
                    where=norm > 0,
                )
        else:
            score, _ = _matched(y, wave, band_noise, times[i], dt, t0[i], w0[i])
            band_noise = np.maximum(
                np.std(band_noise, axis=1), np.maximum(np.std(y, axis=1), 1e-150) * 1e-8
            )
            args = (y, wave, times[i], dt, t0[i], w0[i], score)
            ctx = (threshold, local_threshold, min(max_spikes, len(depths)), band_noise)
            optim_local[i] = _pursuit(*args, disabled, *ctx)
            optim_joint[i] = (
                _pursuit(*args, retained[i], *ctx)
                if np.any(abs(retained[i]) >= threshold)
                else optim_local[i]
            )
        for k in np.flatnonzero(optim_joint[i]):
            sample = t0[i] + dt * np.arange(data.shape[1]) - times[i, k] - w0[i]
            support_clock = dt * np.arange(-1, wavelets.shape[1] + 1)
            residual[i] -= optim_joint[i, k] * np.interp(
                sample, support_clock, np.pad(wavelets[i], 1), left=0.0, right=0.0
            )
    return dict(
        reflectivity=optim_joint,
        local_reflectivity=optim_local,
        residual=residual,
        scores=scores,
        local_scores=local_scores,
        event_counts=counts,
        **extra,
    )
