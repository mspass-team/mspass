"""Cross-fitted longitudinal incident wavefields for receiver functions."""

import numpy as np
from scipy.signal import detrend
from scipy.spatial.distance import cdist

from mspasspy.ccore.utility import MsPASSError


def _energy(values):
    return float(np.linalg.norm(values))


def _cosine(a, b):
    norm = _energy(a) * _energy(b)
    if not np.isfinite(norm) or norm <= 0:
        return None
    return float(np.clip(np.dot(a, b) / norm, -1.0, 1.0))


def _sample(row, t, dt, start):
    return np.interp(t, start + dt * np.arange(len(row)), row, left=0.0, right=0.0)


def _direct_alignment(rows, clock, direct, dt, max_shift):
    """Fit small residual lags and signed source gains on the direct pulse."""
    # Start with a robust, positively oriented event reference. Longitudinal
    # sign and physical units are retained in the downstream predictions.
    n = rows.shape[0]
    direct_data = detrend(rows[:, direct], axis=-1, type="constant")
    amplitude = np.linalg.norm(direct_data, axis=1)
    valid = np.isfinite(amplitude) & (amplitude > 0)
    if not valid.any():
        return np.zeros(n), np.zeros(n), np.zeros(n)
    amplitude = np.where(valid, amplitude, 0.0)
    normal = np.divide(
        rows,
        np.maximum(amplitude[:, None], np.finfo(float).tiny),
        out=np.zeros_like(rows),
        where=valid[:, None],
    )
    template = np.median(normal[valid], axis=0)
    direct_template = detrend(template[direct], type="constant")
    if _energy(direct_template) < 0.05:
        template = normal[np.argmax(amplitude)]
    shifts = np.linspace(
        -max_shift, max_shift, max(3, 2 * int(np.ceil(max_shift / dt)) + 1)
    )
    shifts = np.unique(shifts)
    t_direct = clock[direct]
    for _ in range(2):
        probes = _sample(template, (t_direct - shifts[:, None]).ravel(), dt, clock[0])
        probes = detrend(probes.reshape(len(shifts), -1), axis=-1, type="constant")
        norms = np.linalg.norm(probes, axis=1)
        score = np.divide(
            direct_data @ probes.T,
            amplitude[:, None] * norms,
            out=np.zeros((n, len(shifts))),
            where=(amplitude[:, None] * norms > 0),
        )
        idx = np.argmax(np.abs(score), axis=1)
        lag = shifts[idx]
        # A parabola near the peak gives sub-sample clocks.
        for i, j in enumerate(idx):
            if 0 < j < len(shifts) - 1:
                a, b, c = np.abs(score[i, j - 1 : j + 2])
                second = a + c - 2 * b
                if second < -1.0e-12:
                    frac = np.clip(0.5 * (a - c) / second, -0.5, 0.5)
                    lag[i] += frac * (shifts[j + 1] - shifts[j])
        orientation = np.sign(score[np.arange(n), idx])
        coherence = np.abs(score[np.arange(n), idx])
        aligned = np.stack(
            [
                _sample(row, clock + shift, dt, clock[0]) * sign
                for row, shift, sign in zip(normal, lag, orientation, strict=True)
            ]
        )
        use = valid & (coherence >= 0.5)
        if not np.any(use):
            break
        template = np.median(aligned[use], axis=0)
    return lag, amplitude * orientation, coherence


def _cutoff(time, end, taper):
    weight = np.ones(len(time))
    weight[time >= end] = 0.0
    use = (time >= end - taper) & (time < end)
    weight[use] = 0.5 * (1.0 + np.cos(np.pi * (time[use] - end + taper) / taper))
    return weight


def _fit_at(distance, bandwidth, minimum, quality, aligned, lags, gain):
    weights = np.exp(-0.5 * (distance / bandwidth) ** 2) * quality
    effective = weights.sum() ** 2 / max(np.dot(weights, weights), np.finfo(float).tiny)
    if effective < minimum:
        return None
    weights /= weights.sum()
    mean = weights @ aligned
    residual = np.linalg.norm(aligned - mean, axis=1)
    scale = max(0.15, 1.5 * np.median(residual))
    weights *= np.minimum(1.0, scale / np.maximum(residual, np.finfo(float).tiny))
    weights /= weights.sum()
    # Use the local weighted majority for signed gain.
    amplitude = np.exp(weights @ np.log(np.abs(gain)))
    sign = np.sign(weights @ np.sign(gain))
    if sign == 0 or not np.isfinite(amplitude) or amplitude <= 0:
        return None
    return weights @ aligned, float(weights @ lags), sign * amplitude, float(effective)


def predict_incident_wavefield(
    wavelets,
    noise,
    dt,
    starts,
    coordinates,
    folds,
    *,
    travel_times=None,
    p_window=(-3.0, 10.0),
    coda_end=30.0,
    bandwidth_km=180.0,
    max_shift=1.5,
    min_effective_stations=2.5,
    include_coda=True,
    calibrate_gain=True,
    min_direct_correlation=0.5,
    min_direct_snr=1.0,
    quality_weights=None,
):
    """Predict station-local longitudinal wavelets from disjoint stations.

    The input arrays have shape (station, sample), one sample interval and
    one P-relative start per station. Coordinates are east and north in km.
    Optional travel_times are signed direct-P predictions in that relative
    station clock. The same event reference applies across stations.
    Training station residuals are estimated from the direct P pulse. The
    robust, distance-weighted estimate uses aligned signals through
    coda_end. With include_coda=False the source is tapered out after direct
    P for a matched short-window control. Both retain the solver clock and
    array length. Each held longitudinal direct window can set amplitude
    and polarity through calibrate_gain. Disable it for fully withheld
    waveform prediction. Calibrated stations require a demeaned absolute
    direct-P cosine of at least min_direct_correlation and a fitted direct
    pulse RMS relative to pre-P noise of at least min_direct_snr. The
    latter can be disabled with zero. Blind predictions use neither test.
    Reports retain blind metrics even when calibration is rejected. The
    held SV component is absent throughout.
    """
    w, noise = np.asarray(wavelets, float), np.asarray(noise, float)
    starts, xy, folds = (
        np.asarray(starts, float),
        np.asarray(coordinates, float),
        np.asarray(folds),
    )
    if w.ndim != 2 or min(w.shape) < 2:
        raise ValueError("wavelets must contain at least two stations and two samples")
    n, m = w.shape
    if starts.shape != (n,) or xy.shape != (n, 2) or folds.shape != (n,):
        raise ValueError("starts, coordinates and folds must follow station order")
    if noise.ndim != 2 or noise.shape[0] != n or noise.shape[1] < 2:
        raise ValueError("noise must provide a pre-P longitudinal row per station")
    p_window = tuple(map(float, p_window))
    if len(p_window) != 2:
        raise ValueError("p_window must contain two samples in seconds")
    if folds.dtype.kind not in "iu":
        raise ValueError("folds must contain integer station-fold labels")
    params = np.asarray(
        [dt, coda_end, bandwidth_km, max_shift, min_effective_stations], float
    )
    if params.shape != (5,):
        raise ValueError("Incident options must be finite real scalars")
    dt, coda_end, bandwidth_km, max_shift, min_effective_stations = map(float, params)
    thresholds = np.asarray([min_direct_correlation, min_direct_snr], float)
    if thresholds.shape != (2,):
        raise ValueError("Direct calibration thresholds must be finite real scalars")
    min_direct_correlation, min_direct_snr = map(float, thresholds)
    pars = [*params, *p_window]
    if not (
        np.isfinite(thresholds).all()
        and 0 <= min_direct_correlation <= 1
        and min_direct_snr >= 0
    ):
        raise ValueError("Invalid direct calibration correlation or SNR threshold")
    if not (
        np.isfinite(pars).all()
        and dt > 0
        and p_window[0] < 0 < p_window[1] < coda_end
        and bandwidth_km > 0
        and 0 <= max_shift <= (m - 1) * dt
        and min_effective_stations > 1
        and np.isfinite(w).all()
        and np.isfinite(noise).all()
        and np.isfinite(starts).all()
        and np.isfinite(xy).all()
    ):
        raise ValueError("Invalid incident windows, geometry, or data")
    if travel_times is None:
        prior = np.zeros(n)
    else:
        prior = np.asarray(travel_times, float)
        if prior.shape != (n,) or not np.isfinite(prior).all():
            raise ValueError("travel_times must give a finite relative lag per station")
    # Remove prior moveout for fitting, using the nominal common source clock.
    clock = float(np.median(starts)) + dt * np.arange(m)
    if not np.isfinite(clock).all() or np.any(np.diff(clock) <= 0):
        raise ValueError("Incident sample clock must be finite and strictly increasing")
    endpoint = coda_end if include_coda else min(coda_end, p_window[1] + 2.0)
    if (
        clock[0] > p_window[0]
        or clock[-1] < endpoint
        or np.any(starts > prior + p_window[0])
        or np.any(starts + (m - 1) * dt < prior + endpoint)
    ):
        raise ValueError(
            "Incident source windows do not cover the direct P and requested coda"
        )
    direct = (clock >= p_window[0]) & (clock <= p_window[1])
    if direct.sum() < 5:
        raise ValueError("Direct P window must contain at least five samples")
    source = np.stack(
        [
            _sample(row, clock + offset, dt, start)
            for row, offset, start in zip(w, prior, starts, strict=True)
        ]
    )
    # Quality is computed per station, and is used for training rows only.
    pre_p = np.linalg.norm(detrend(noise, axis=-1, type="constant"), axis=1)
    pre_p /= np.sqrt(noise.shape[1])
    if quality_weights is None:
        data_weights = np.ones(n)
    else:
        data_weights = np.asarray(quality_weights, float)
        if (
            data_weights.shape != (n,)
            or not np.isfinite(data_weights).all()
            or np.any(data_weights <= 0)
        ):
            raise ValueError(
                "quality_weights must be a positive finite value per station"
            )
    predicted = np.zeros_like(w)
    reports = [dict(status="insufficient_incident_support") for _ in range(n)]
    for fold in np.unique(folds):
        train = np.flatnonzero(folds != fold)
        held = np.flatnonzero(folds == fold)
        if len(train) < min_effective_stations:
            continue
        lags, gain, coherence = _direct_alignment(
            source[train], clock, direct, dt, max_shift
        )
        valid = (
            (coherence >= 0.5)
            & np.isfinite(gain)
            & (np.abs(gain) > 0.0)
            & np.isfinite(pre_p[train])
            & (pre_p[train] > 0.0)
        )
        if valid.sum() < min_effective_stations:
            continue
        train, lags, gain, coherence = (
            z[valid] for z in [train, lags, gain, coherence]
        )
        reliability = np.abs(gain) / (np.sqrt(direct.sum()) * pre_p[train])
        quality = coherence**2 * np.clip(
            reliability / np.median(reliability), 0.25, 4.0
        )
        quality *= data_weights[train] / data_weights[train].max()
        aligned = np.stack(
            [
                _sample(source[j], clock + lag, dt, clock[0]) / amplitude
                for j, lag, amplitude in zip(train, lags, gain, strict=True)
            ]
        )
        # Limit training traces to the identifiable portion of the incident
        # field. The distance-weighted fit also downweights outlying waveforms.
        left = max(clock[0], min(p_window[0] - max_shift - 3.0, -8.0))
        aligned *= _cutoff(clock, endpoint, min(3.0, endpoint - p_window[1]))
        aligned *= _cutoff(-clock, -left, 3.0)
        distance = cdist(xy[held], xy[train])
        for i, distances in zip(held, distance, strict=True):
            close = distances <= 3.0 * bandwidth_km
            fit = _fit_at(
                distances[close],
                bandwidth_km,
                min_effective_stations,
                quality[close],
                aligned[close],
                lags[close],
                gain[close],
            )
            if fit is None:
                continue
            field, shift, scale, effective = fit
            lag = float(prior[i] + shift)
            time = starts[i] + dt * np.arange(m)
            waveform = _sample(field, time - lag, dt, clock[0])
            gate = (time >= p_window[0] + prior[i]) & (time <= p_window[1] + prior[i])
            if gate.sum() < 5 or not np.isfinite(waveform).all():
                continue
            x = detrend(waveform[gate], type="constant")
            observed = detrend(w[i, gate], type="constant")
            energy = float(np.dot(x, x))
            if not np.isfinite(energy) or energy <= 0:
                continue
            blind = scale * waveform
            tail = (time > p_window[1] + prior[i]) & (time < coda_end + prior[i])
            noise_norm = np.sqrt(gate.sum()) * pre_p[i]
            # Diagnostics can inspect held data. Decisions in blind mode use
            # only the prediction and training aperture.
            report = dict(
                status="ok",
                fold=int(fold),
                lag_s=lag,
                prior_s=float(prior[i]),
                effective_stations=effective,
                neighbors=int(np.sum(close)),
                predicted_gain=float(scale),
                applied_gain=None,
                blind_direct_correlation=_cosine(blind[gate], w[i, gate]),
                blind_coda_correlation=_cosine(blind[tail], w[i, tail]),
                blind_direct_to_noise_rms=(
                    _energy(blind[gate]) / noise_norm if noise_norm > 0 else None
                ),
            )
            reports[i] = report
            if calibrate_gain:
                scale = float(np.dot(x, observed) / energy)
                corr = _cosine(x, observed)
                fitted_snr = (
                    abs(scale) * np.sqrt(energy) / noise_norm
                    if noise_norm > 0
                    else None
                )
                report.update(
                    fitted_gain=scale if np.isfinite(scale) else None,
                    gain_fit_correlation=corr,
                    fitted_direct_to_noise_rms=fitted_snr,
                )
                if scale == 0 or not np.isfinite(scale) or corr is None:
                    report["status"] = "incident_degenerate_gain"
                    continue
                if abs(corr) < min_direct_correlation:
                    report["status"] = "incident_low_direct_correlation"
                    continue
                if min_direct_snr > 0 and (
                    fitted_snr is None or fitted_snr < min_direct_snr
                ):
                    report["status"] = "incident_low_direct_snr"
                    continue
            model = scale * waveform
            if not np.isfinite(model).all() or not np.any(model[gate]):
                report["status"] = "incident_degenerate_gain"
                continue
            predicted[i] = model
            report.update(
                applied_gain=float(scale),
                direct_correlation=_cosine(model[gate], w[i, gate]),
                coda_correlation=_cosine(model[tail], w[i, tail]),
                direct_to_noise_rms=(
                    _energy(model[gate]) / noise_norm if noise_norm > 0 else None
                ),
            )
    return dict(wavelets=predicted, stations=reports)


def predict_prepared_incident(prepared, folds, options):
    """Apply the incident estimator to an already prepared event.

    Public callers pass these options in RFdecon_event wavelet_options.
    """
    options = dict(options)
    coordinates_key = options.pop("coordinates_key", "rf_xy_km")
    travel_time_key = options.pop("travel_time_key", None)
    unsupported = options.pop("unsupported", "reject")
    if unsupported not in ("reject", "local"):
        raise ValueError("unsupported must be 'reject' or 'local'")
    wavelets = prepared["wavelets"].copy()
    reports = [dict(status="missing_incident_geometry") for _ in folds]
    keep, xy, lags = [], [], []

    def read(member, key):
        return key(member) if callable(key) else member[key]

    for j, member in enumerate(prepared["ensemble"].member):
        try:
            position = np.asarray(read(member, coordinates_key), float)
            delay = (
                0.0 if travel_time_key is None else float(read(member, travel_time_key))
            )
        except (KeyError, TypeError, ValueError, MsPASSError):
            continue
        if (
            position.shape != (2,)
            or not np.isfinite(position).all()
            or not np.isfinite(delay)
        ):
            continue
        keep.append(j)
        xy.append(position)
        lags.append(delay)
    if len(keep) >= 2:
        if options.get("quality_weights") is not None:
            options["quality_weights"] = options["quality_weights"][keep]
        prediction = predict_incident_wavefield(
            wavelets[keep],
            prepared["noise"][keep],
            prepared["dt"],
            prepared["wavelet_t0"][keep],
            xy,
            folds[keep],
            travel_times=lags,
            **options,
        )
        for i, row, report in zip(
            keep, prediction["wavelets"], prediction["stations"], strict=True
        ):
            reports[i] = report
            if report["status"] == "ok":
                wavelets[i] = row
    for j, report in enumerate(reports):
        report["index"] = int(prepared["indices"][j])
        report["applied"] = report["status"] == "ok"
        report["fallback_local"] = not report["applied"] and unsupported == "local"
    return dict(
        wavelets=wavelets,
        stations=reports,
        accepted=np.asarray([r["applied"] or r["fallback_local"] for r in reports]),
    )
