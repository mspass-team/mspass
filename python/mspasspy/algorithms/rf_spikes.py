"""Joint event matching pursuit for signed multi-band receiver functions."""

from collections import Counter
from numbers import Integral

import numpy as np
from scipy.fft import irfft, next_fast_len, rfft, rfftfreq
from scipy.signal import detrend
from scipy.signal.windows import tukey

from mspasspy.algorithms.rf_event import _gapped, _identity, _nearest, _samples, _window
from mspasspy.algorithms.rf_quality import _finite_real
from mspasspy.ccore.algorithms.basic import _ExtractComponent
from mspasspy.ccore.seismic import SeismogramEnsemble, TimeSeriesEnsemble


DEFAULT_BANDS = ((0.06, 0.10), (0.10, 0.14), (0.14, 0.18), (0.18, 0.22))


def _offsets(moveout, ensemble):
    if moveout is None:
        return np.zeros(len(ensemble.member))
    if isinstance(moveout, str):
        return [
            member[moveout] if member.is_defined(moveout) else np.nan
            for member in ensemble.member
        ]
    offset = np.asanyarray(moveout)
    if (
        np.ma.is_masked(offset)
        or offset.dtype.kind not in "fiu"
        or (offset.ndim and offset.shape != (len(ensemble.member),))
    ):
        raise ValueError("moveout must give one finite offset per input row in seconds")
    if not np.isfinite(offset).all():
        raise ValueError("moveout offsets must be finite")
    return np.broadcast_to(offset, (len(ensemble.member),))


def _prepare(ensemble, axes, window, noise_window, offsets, event_key):
    event = _identity(ensemble, event_key)
    observed_events = set() if event is None else {event}
    rows, rejects = [], {}
    for i, (member, offset) in enumerate(zip(ensemble.member, offsets, strict=True)):
        if ensemble.dead() or member.dead():
            rejects[i] = "dead"
            continue
        identity = _identity(member, event_key)
        if identity is not None:
            observed_events.add(identity)
        if _gapped(member, "gaps"):
            rejects[i] = "gapped"
            continue
        if not (
            member.time_is_relative()
            and _finite_real(member.t0)
            and _finite_real(member.dt)
            and member.dt > 0
        ):
            rejects[i] = "invalid_p_relative_clock"
            continue
        signal = _samples(window, member.t0, member.dt, member.npts)
        if signal is None or not _finite_real(offset):
            rejects[i] = "missing_signal_or_moveout"
            continue
        samples = np.asarray(member.data)
        if samples.shape != (3, member.npts):
            rejects[i] = "invalid_samples"
            continue
        pair = samples[list(axes), signal]
        if not np.isfinite(pair).all() or np.any(np.all(pair == pair[:, :1], axis=1)):
            rejects[i] = "invalid_sv_or_longitudinal"
            continue
        background = (
            _samples(noise_window, member.t0, member.dt, member.npts)
            if noise_window is not None
            else None
        )
        noise = None
        if background is not None and background.stop <= signal.start:
            candidate = samples[axes[0], background]
            if np.isfinite(candidate).all() and np.ptp(candidate) > 0:
                noise = candidate
        rows.append(
            (i, member.dt, member.time(signal.start), float(offset), pair, noise)
        )
    if len(observed_events) > 1:
        raise ValueError("ensemble must contain only one event")
    if rows:
        rates = Counter(row[1] for row in rows)
        dt = rates.most_common(1)[0][0]
        for i, interval, *_ in rows:
            if interval != dt:
                rejects[i] = "inconsistent_sample_interval"
        rows = [row for row in rows if row[1] == dt]
    return rows, rejects


def _window_fft(wave, nfft, max_scale):
    scaled = wave / max_scale
    tapered = detrend(scaled, type="linear", axis=-1) * tukey(wave.shape[-1], 0.1)
    return rfft(tapered, n=nfft, axis=-1)


def _prior_rows(prior, ensemble, rows):
    if not isinstance(prior, TimeSeriesEnsemble):
        raise TypeError("prior must be an unshaped TimeSeriesEnsemble")
    if len(prior.member) != len(ensemble.member) or prior.dead():
        raise ValueError("prior must be live with one member per input record")
    identifiers = [_identity(member, "record_id") for member in ensemble.member]
    if (
        None in identifiers
        or len(set(identifiers)) != len(identifiers)
        or identifiers != [_identity(member, "record_id") for member in prior.member]
    ):
        raise ValueError("prior and input need identical unique record_id order")
    selected = [prior.member[row[0]] for row in rows]
    values = []
    for trace, row in zip(selected, rows, strict=True):
        data = np.asarray(trace.data)
        if (
            trace.dead()
            or not trace.time_is_relative()
            or trace.dt != row[1]
            or not _finite_real(trace.t0)
            or trace.npts < 1
            or data.shape != (trace.npts,)
            or not np.isfinite(data).all()
        ):
            raise ValueError(
                "prior needs finite live P-relative samples on the same native interval"
            )
        values.append((trace.t0, data))
    return values


def _prior_spectrum(prior, freq, nfft):
    # The native grids can have different fractional origins. Translate
    # their FFTs onto the same physical zero-lag clock as the SV/L ratio.
    return np.stack(
        [
            rfft(samples, nfft) * np.exp(-2j * np.pi * freq * start)
            for start, samples in prior
        ]
    )


def _setup(rows, bands, dt, window, water_level, prior, shaping_frequency):
    samples = np.stack([row[4] for row in rows])
    nt = samples.shape[-1]
    # Zero padding separates both ends of the physical lag aperture.
    lag_samples = nt
    if prior is not None:
        first = min(window[0], min(start for start, _ in prior))
        last = max(window[1], max(start + (len(y) - 1) * dt for start, y in prior))
        lag_samples = 1 + int(np.ceil((last - first) / dt))
    nfft = next_fast_len(2 * lag_samples - 1, real=True)
    freq = rfftfreq(nfft, dt)
    if bands[-1, 1] >= 0.5 / dt:
        raise ValueError("all bands must lie below the native Nyquist frequency")
    bandmask = (freq >= bands[:, :1]) & (freq < bands[:, 1:2])
    if (bandmask.sum(axis=-1) < 2).any():
        raise ValueError("each band needs at least two bins on the Fourier grid")
    scale = np.abs(samples).max(axis=(1, 2))
    wave = _window_fft(samples, nfft, scale[:, None, None])
    source = wave[:, 1]
    power = np.abs(source) ** 2
    peak = power[:, bandmask.any(axis=0)].max(axis=1)
    safe = np.maximum(peak * water_level, np.finfo(float).tiny)
    inverse = source.conj() / (power + safe[:, None])
    transfer = inverse * wave[:, 0]
    resolution = power / (power + safe[:, None])
    offsets = np.array([row[3] for row in rows])
    innovation = transfer
    baseline = None
    if prior is not None:
        background = _prior_spectrum(prior, freq, nfft)
        innovation = transfer - resolution * background
        # Render the prior at the output record clock and common Ricker
        # resolution. Corrections are subsequently added by linearity.
        lag = (np.arange(nfft) + nfft // 2) % nfft - nfft // 2
        kernel = _ricker(lag * dt, shaping_frequency) / _ricker_scale(
            shaping_frequency, dt
        )
        start = np.array([row[2] for row in rows])
        phase = np.exp(2j * np.pi * start[:, None] * freq)
        baseline = irfft(background * phase * rfft(kernel), nfft, axis=-1)[:, :nt]
    # Shift the late observations onto the common lag axis. Their physical
    # clocks are recovered by adding the same offset to the selected lag.
    aligned = innovation * np.exp(2j * np.pi * offsets[:, None] * freq)
    kernels = resolution[:, None, :] * bandmask
    autocorr = irfft(kernels**2, nfft, axis=-1)
    norm = autocorr[..., :1].copy()
    good = norm[..., 0] > 1e-14
    autocorr /= np.where(good[..., None], norm, 1)
    first, last = (_nearest(t / dt) for t in window)
    lags = np.arange(first, last + 1)
    # No station contributes a lag outside measured support.
    usable = (
        (lags[None] * dt + offsets[:, None] >= window[0] - 0.5 * dt)
        & (lags[None] * dt + offsets[:, None] <= window[1] + 0.5 * dt)
    ).all(axis=0)
    lags = lags[usable]
    if lags.size < 2:
        raise ValueError("moveout leaves no shared lag aperture")
    norm = np.where(good[..., None], norm, 1)
    score = irfft(kernels * aligned[:, None, :], nfft, axis=-1)[..., lags % nfft]
    score /= norm
    # Use independent pre-event SV noise whenever its window is available.
    # Otherwise estimate amplitude noise from robust negative-lag samples.
    presignal = lags * dt <= -6.0
    fallback = score[..., presignal] if np.count_nonzero(presignal) >= 4 else score
    noise = 1.4826 * np.median(
        abs(fallback - np.median(fallback, axis=-1, keepdims=True)), axis=-1
    )
    independent = np.array([row[-1] is not None for row in rows])
    for i in np.flatnonzero(independent):
        background = rows[i][-1]
        # Crop a long requested noise aperture to the size used by the solve.
        noise_fft = _window_fft(background[-nt:], nfft, scale[i])
        projected = irfft(kernels[i] * (inverse[i] * noise_fft), nfft, axis=-1)
        noise[i] = np.linalg.norm(projected[:, :nt], axis=1) / (
            np.sqrt(nt) * norm[i, :, 0]
        )
    floor = np.maximum(1e-12, 1e-6 * np.max(abs(score), axis=-1))
    noise = np.maximum(noise, floor)
    noise[~good] = np.inf
    if not np.isfinite(noise[good]).all():
        raise ValueError("RF transfer exceeds the floating point range")
    energy = 2 * (np.abs(aligned) ** 2 @ bandmask.T) / (nfft * norm[..., 0])
    return (
        score,
        autocorr,
        energy,
        noise,
        good,
        lags,
        freq,
        transfer,
        resolution,
        independent,
        inverse / scale[:, None],
        nfft,
        baseline,
    )


def _pursuit(
    score, autocorr, energy, noise, good, lags, shrinkage, max_spikes, min_score
):
    nstations, nbands, _ = score.shape
    max_spikes = min(max_spikes, len(lags))
    initial_energy = energy.copy()
    per_band = np.empty((nstations, nbands, max_spikes))
    common = np.empty((nstations, max_spikes))
    # Amplitude means are computed station by station, allowing physical signs
    # and magnitudes to vary between stations.
    weights = 1 / noise**2
    weight_sum = weights.sum(axis=1, keepdims=True)
    selected = []
    remaining = np.ones(len(lags), dtype=bool)
    live_bands = np.count_nonzero(good)
    if live_bands:
        for k in range(max_spikes):
            significance = np.sum((score / noise[..., None]) ** 2, axis=(0, 1))
            significance[~remaining] = -np.inf
            index = int(np.argmax(significance))
            if np.sqrt(significance[index] / live_bands) <= min_score:
                break
            trial = score[..., index]
            average = np.divide(
                (weights * trial).sum(axis=1, keepdims=True),
                weight_sum,
                out=np.zeros_like(weight_sum),
                where=weight_sum > 0,
            )
            amplitudes = np.where(
                good, (trial + shrinkage * average) / (1 + shrinkage), 0
            )
            per_band[..., k] = amplitudes
            common[:, k] = average[:, 0]
            energy += amplitudes * (amplitudes - 2 * trial)
            selected.append(lags[index])
            remaining[index] = False
            different_lags = (lags - lags[index]) % autocorr.shape[-1]
            score -= amplitudes[..., None] * autocorr[..., different_lags]
    order = np.argsort(selected)
    remaining_energy = np.divide(
        np.maximum(energy, 0),
        initial_energy,
        out=np.zeros_like(energy),
        where=initial_energy > 0,
    )
    return (
        np.asarray(selected, dtype=int)[order],
        per_band[..., order],
        common[..., order],
        remaining_energy,
    )


def _ricker(lags, frequency):
    z = (np.pi * frequency * lags) ** 2
    return (1 - 2 * z) * np.exp(-z)


def _ricker_scale(frequency, dt):
    sample_spacing = np.pi * frequency * dt
    if not 0 < sample_spacing:
        raise ValueError(
            "shaping frequency and sample interval are below floating point resolution"
        )
    if sample_spacing < 0.01:
        # The squared Ricker integral is 3/4 sqrt(pi/2) in dimensionless
        # time. The trapezoidal sum replaces it to machine precision on
        # this fine grid, without allocating the very long wavelet.
        return np.sqrt(0.75 * np.sqrt(np.pi / 2)) / np.sqrt(sample_spacing)
    span = _nearest(6 / sample_spacing)
    return np.linalg.norm(_ricker(np.arange(-span, span + 1) * dt, frequency))


def _render(trace, lags, amplitude, frequency, scale):
    clock = trace.t0 + trace.dt * np.arange(trace.npts)
    return _ricker(clock[:, None] - lags, frequency) @ amplitude / scale


def _output(ensemble, rows, axis, shaping_frequency, station_lags, amplitude, baseline):
    result = TimeSeriesEnsemble(ensemble, len(rows))
    scale = _ricker_scale(shaping_frequency, rows[0][1]) if rows else None
    for i, row in enumerate(rows):
        index, _, start, _, pair, _ = row
        rf = _ExtractComponent(ensemble.member[index], axis)
        rf.set_npts(pair.shape[-1])
        rf.set_t0(start)
        values = _render(rf, station_lags[i], amplitude[i], shaping_frequency, scale)
        if baseline is not None:
            values += baseline[i]
        np.asarray(rf.data)[:] = values
        rf["RF_multiband_spikes"] = {
            "number_spikes": len(station_lags[i]),
            "shaping_frequency_hz": shaping_frequency,
            "prior_used": baseline is not None,
        }
        result.member.append(rf)
    if rows:
        result.set_live()
    return result


def spike_band_rf(result, band_index):
    """Re-render one band's coefficients at the existing common Ricker resolution.

    The zero-based band index selects fitted amplitudes. This returns a
    shaped component contribution in the same units and time grid as the
    broadband RF. It is not a bandpass filter of that RF. Any prior stays
    in place while the saved common corrections are replaced.
    """
    bands = result["bands"]
    if (
        not isinstance(band_index, Integral)
        or isinstance(band_index, (bool, np.bool_))
        or not 0 <= band_index < len(bands)
    ):
        raise ValueError("band_index must identify a zero-based fitted band")
    output = TimeSeriesEnsemble(result["ensemble"])
    delta = result["amplitudes"][:, band_index] - result["common_amplitudes"]
    frequency = result["shaping_frequency_hz"]
    scale = (
        _ricker_scale(frequency, output.member[0].dt) if len(output.member) else None
    )
    for i, trace in enumerate(output.member):
        np.asarray(trace.data)[:] += _render(
            trace, result["station_lags"][i], delta[i], frequency, scale
        )
        info = dict(trace["RF_multiband_spikes"])
        info["rendered_band_hz"] = bands[band_index].tolist()
        trace["RF_multiband_spikes"] = info
    return output


def RFdecon_spikes(
    ensemble,
    *,
    window=(-30.0, 120.0),
    noise_window=(-195.0, -45.0),
    bands=DEFAULT_BANDS,
    components=(0, 1, 2),
    moveout=None,
    water_level=0.01,
    shrinkage=1.0,
    max_spikes=24,
    min_score=3.0,
    shaping_frequency=0.125,
    prior=None,
    event_key="source_id",
    return_spectra=False,
):
    """Fit common pulse support to one preprocessed P-relative event ensemble.

    The input component permutation is SH, SV, L. SV and L use the same
    native cut, linear detrending, and 5% Tukey taper on each edge.
    Bands are increasing disjoint Hz
    intervals. Each step chooses the largest pooled noise-standardized
    signed-amplitude energy. It subtracts the source-resolution wavelet
    separately for every station and band. Band coefficients shrink toward
    a noise-weighted per-station mean and the output traces contain the
    common per-station amplitude shaped with a unit-L2 Ricker.

    Moveout is a scalar, input-ordered vector, or member metadata key in
    seconds. Positive values are late relative to common support. Every
    station sees the same candidate support after phase alignment, while
    station_lags gives the physical P-relative times for re-shaping.
    Returned indices map the RF and sparse arrays to input member order.
    Optional prior is an unshaped native TimeSeriesEnsemble, with matching
    unique record IDs, original order, native intervals and P-relative
    times. Finite samples represent raw sparse amplitudes by contract.
    With a prior, support and amplitudes describe only the fitted correction.
    The prior and correction share the same output Ricker. A prior alone is
    a valid result when the residual has no significant correction.

    Amplitudes have shape station, band, spike. Residual energy fractions
    compare what remains after pursuit with the energy before pursuit
    (the innovation relative to the prior, when supplied).
    Noise refers to independently windowed pre-event SV when available and otherwise to
    negative-lag matched-filter samples. For optional independent spectral
    analysis, return_spectra also returns complex dimensionless transfer,
    source-through-inverse resolution, the stabilized inverse and FFT grid.
    To apply the inverse to raw SV noise, linearly detrend and Tukey taper the supplied
    noise with taper_alpha, then use rfft at nfft with no additional scaling.
    Spectra retain the full observed transfer with no prior subtraction,
    shaping or moveout correction.
    """
    if not isinstance(ensemble, SeismogramEnsemble):
        raise TypeError("ensemble must be a SeismogramEnsemble")
    window = _window(window, "window")
    if not window[0] <= 0 <= window[1]:
        raise ValueError("window must contain P at zero")
    if noise_window is not None:
        noise_window = _window(noise_window, "noise_window")
        if noise_window[1] >= window[0]:
            raise ValueError("noise_window must end before the signal window")
    band = np.asanyarray(bands)
    if (
        band.ndim != 2
        or not band.shape[0]
        or band.shape[1] != 2
        or band.dtype.kind not in "fiu"
        or np.ma.is_masked(band)
        or not np.isfinite(band).all()
        or (band[:, 0] <= 0).any()
        or (band[:, 0] >= band[:, 1]).any()
        or (band[1:, 0] < band[:-1, 1]).any()
    ):
        raise ValueError("bands must be positive, ordered and disjoint")
    axes = tuple(components)
    if (
        len(axes) != 3
        or any(
            not isinstance(v, Integral) or isinstance(v, (bool, np.bool_)) for v in axes
        )
        or set(axes) != {0, 1, 2}
    ):
        raise ValueError("components must be a permutation of SH, SV, L")
    if any(not _finite_real(v) or v < 0 for v in (shrinkage, min_score)):
        raise ValueError("shrinkage and min_score must be finite and nonnegative")
    if not (_finite_real(water_level) and 0 < water_level <= 1):
        raise ValueError("water_level must lie in (0, 1]")
    if not (_finite_real(shaping_frequency) and shaping_frequency > 0):
        raise ValueError("shaping_frequency must be finite and positive")
    if (
        not isinstance(max_spikes, Integral)
        or isinstance(max_spikes, bool)
        or max_spikes < 1
    ):
        raise ValueError("max_spikes must be a positive integer")
    offsets = _offsets(moveout, ensemble)
    rows, rejected = _prepare(
        ensemble, axes[1:], window, noise_window, offsets, event_key
    )
    n = len(rows)
    prior_rows = _prior_rows(prior, ensemble, rows) if prior is not None else None
    if n:
        dt = rows[0][1]
        if shaping_frequency >= 0.5 / dt:
            raise ValueError("shaping_frequency must lie below the native Nyquist")
        (
            score,
            autocorr,
            energy,
            noise,
            good,
            lag,
            f,
            transfer,
            resolution,
            independent,
            inverse,
            nfft,
            baseline,
        ) = _setup(rows, band, dt, window, water_level, prior_rows, shaping_frequency)
        lag, amplitudes, common, residual = _pursuit(
            score, autocorr, energy, noise, good, lag, shrinkage, max_spikes, min_score
        )
        support = lag * dt
        physical = support + np.array([row[3] for row in rows])[:, None]
    else:
        support, physical = np.empty(0), np.empty((0, 0))
        amplitudes, common = np.empty((0, len(band), 0)), np.empty((0, 0))
        noise, independent = np.empty((0, len(band))), np.empty(0, dtype=bool)
        f, transfer, resolution = (
            np.empty(0),
            np.empty((0, 0), complex),
            np.empty((0, 0)),
        )
        inverse, nfft, dt = transfer.copy(), 0, None
        residual = np.empty((0, len(band)))
        baseline = None
    output = _output(
        ensemble, rows, axes[1], shaping_frequency, physical, common, baseline
    )
    result = dict(
        ensemble=output,
        status=(
            "ok"
            if len(support) or (n and prior is not None)
            else "no_significant_spikes" if n else "no_valid_records"
        ),
        indices=np.array([row[0] for row in rows], dtype=int),
        rejected=[
            dict(index=i, reason=reason) for i, reason in sorted(rejected.items())
        ],
        support=support,
        station_lags=physical,
        amplitudes=amplitudes,
        common_amplitudes=common,
        shaping_frequency_hz=float(shaping_frequency),
        prior_used=prior is not None,
        amplitude_noise=noise,
        residual_energy_fraction=residual,
        independent_noise=independent,
        bands=band.copy(),
    )
    if return_spectra:
        result.update(
            frequency_hz=f,
            transfer=transfer,
            resolution=resolution,
            inverse=inverse,
            nfft=nfft,
            dt=dt,
            signal_t0=np.array([row[2] for row in rows]),
            signal_npts=rows[0][4].shape[-1] if n else 0,
            taper_alpha=0.1,
        )
    return result
