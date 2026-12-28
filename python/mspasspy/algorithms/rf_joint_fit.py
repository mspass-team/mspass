"""Event-local wavefield fit anchored to native group-sparse SV spikes."""

from numbers import Integral

import numpy as np
from scipy.fft import irfft, next_fast_len, rfft, rfftfreq


def _steer(x, q, omega, mask):
    b = np.exp(-1j * (x @ q)[:, None] * omega) * mask
    if np.any(q):
        # Remove the indistinguishable, P-synchronous part in each band.
        b -= mask * (b.sum(0) / np.maximum(mask.sum(0), 1))
    return b


def _scan(x, omega, residual, mask, candidates, refine):
    """Pick on training receivers only and test the complex prediction elsewhere."""
    order = np.lexsort((x[:, 1], x[:, 0]))
    test = np.zeros(len(x), bool)
    test[order[1::3]] = True
    train = ~test
    train_mask = mask & train[:, None]
    nt = train_mask.sum(0)
    ok = (nt >= 4) & ((mask & test[:, None]).sum(0) >= 2)
    if not ok.any():
        return None, 0.0, 0.0
    omega, r, m = omega[ok], residual[:, ok], mask[:, ok]
    # Prevent a single receiver with an unusually noisy tail dominating q.
    power = np.linalg.norm(r, axis=1)
    scale = max(float(np.median(power[train])), np.finfo(float).tiny)
    r = r * (scale / np.maximum(power, scale))[:, None]
    tr = m & train[:, None]
    use = m & test[:, None]
    mean = (tr * r).sum(0) / nt[ok]
    best, selected = -np.inf, None
    for step in (0.0, 0.002, 0.001) if refine else (0.0,):
        if step:
            candidates = selected + step * np.mgrid[-1:2, -1:2].reshape(2, -1).T
            candidates = candidates[
                np.any(candidates != 0, axis=1) & (abs(candidates) <= 0.032).all(axis=1)
            ]
        for q in candidates:
            b = _steer(x, q, omega, tr)
            den = np.sum(abs(b) ** 2, axis=0)
            amp = (b.conj() * r).sum(0) / (den + 0.1 * nt[ok])
            score = np.sum(abs(amp) ** 2 * (den + 0.1 * nt[ok]))
            if score > best:
                selected, best = q, score
    u = np.exp(-1j * (x @ selected)[:, None] * omega)
    power = float(np.sum(abs(use * r) ** 2))
    if np.any(selected):
        u -= (u * tr).sum(0) / nt[ok]
        r = r - mean
    a = (tr * u.conj() * r).sum(0) / ((tr * abs(u) ** 2).sum(0) + 0.1 * nt[ok])
    if power == 0.0:
        return selected, 0.0, 0.0
    gain = np.sum(use * (abs(r) ** 2 - abs(r - u * a) ** 2), axis=1)[test]
    return (
        selected,
        float(gain.sum() / power),
        float(gain.std(ddof=1) * np.sqrt(len(gain)) / power),
    )


def fit_event_wavefield(
    sv,
    longitudinal,
    spikes,
    xy_km,
    dt,
    t0,
    *,
    valid=None,
    longitudinal_spikes=None,
    band_hz=None,
    passband=(0.045, 0.22),
    slownesses=None,
    iterations=36,
    penalty_fraction=0.08,
    incident_weight=4.0,
    path_damping=0.01,
    separation=1.0,
):
    """Fit a moving path wave, incident L and frequency-dependent SV increments.

    All input trace matrices are (stations, samples) on one uniform P clock.
    Supply unshaped native SV coefficients, signed SV and local L in matching
    physical units. xy_km has east and north offsets. Each slownesses row
    is an east/north trial residual slowness in s/km relative to direct P.
    Positive slowness delays a pulse at positive offset. The default search
    spans +/-0.032 s/km in steps of 0.004 on both axes, excluding zero,
    with local refinements at 0.002 and 0.001 s/km.
    Use [[0, 0]] to test a common synchronous path instead.

    A native prediction is linearly convolved and cropped to the observed
    record. A zero-padded spectral correction then fits

    R = (I - L) H + I F(d + u s) + B(q) A + noise.

    R is measured SV minus the fixed native prediction. H is the native spike
    spectrum, I the estimated incident spectrum and L the measured one.
    For native input, supply the unshaped L/L response as longitudinal_spikes.
    Divide the native prediction, H and the Fourier map F by that complex
    transfer to compare SV in physical units. Exclude bins below 5% of
    its station maximum in the fitted band. If omitted, the coefficients
    must already use a unit longitudinal response. Returned coefficients
    retain the input scale. F includes the P-relative lag origin.
    The band coordinate u goes from
    -1 to 1. The correction vanishes outside the selected spectral bins.
    B is the steering phase after projection off the common mode for
    nonzero q. Only the distinguishable path is removed. The objective is
    half squared residual plus incident_weight/2 times squared I-L,
    path_damping/2 times station count times squared A per frequency,
    a separation penalty and a group L1/L2 penalty on (d, s) at each
    valid native lag. Each station's penalty is penalty_fraction of its
    initial maximum group gradient.
    The separation penalty is separation/2 times the squared projection
    of the predicted receiver waveform onto B. This allows the fit to
    reassign moving energy already explained by the native coefficients.
    The scan uses SV after a cosine ramp from P to half a period of the
    lowest frequency to downweight the direct pulse. Alternate exact damped
    updates for A and I and proximal steps on d,s.
    Diagonal step sizes combine a Fourier norm bound with the trace
    bound for columns weighted by native spike magnitude. The latter
    receives weight K/(K+J) for K usable bins and J active native lags,
    or zero if J is zero. The objective stays unchanged. Neighboring lags
    and spectral slopes can trade off. The fit is a local refinement.

    valid masks admissible native lags, band_hz optionally gives each
    receiver's supported [low, high] in Hz. With inadequate support or
    held-station skill at or below one nominal standard error or one
    isotropic array mode (1 / active station count), the input coefficients
    are preserved. Skill is incremental energy explained relative to the
    entire amplitude-limited, tapered held SV band energy. This screening
    statistic has no calibrated significance level.
    Returns unshaped spikes at band center, their slope per unit u, the
    estimated incident and path samples and event diagnostics. A held-out
    subset tests q before refitting all receivers. Do not use it as an
    independent imaging holdout. No shared state or Dask client is required.
    """
    y, l, h, x = (np.asarray(v, float) for v in (sv, longitudinal, spikes, xy_km))
    if (
        y.ndim != 2
        or not y.size
        or y.shape != l.shape
        or y.shape != h.shape
        or x.shape != (len(y), 2)
        or not all(np.isfinite(v).all() for v in (y, l, h, x))
    ):
        raise ValueError(
            "expected finite matching SV, L, spike matrices and station EN pairs"
        )
    n, size = y.shape
    low, high = passband
    if (
        not np.isfinite(
            [
                low,
                high,
                dt,
                t0,
                separation,
                incident_weight,
                path_damping,
                penalty_fraction,
            ]
        ).all()
        or dt <= 0.0
        or separation < 0
        or abs(t0 / dt - round(t0 / dt)) > 1e-6
        or not 0 < low < high < 0.5 / dt
        or not t0 <= 0.0 <= t0 + dt * (size - 1)
        or not isinstance(iterations, Integral)
        or iterations < 1
        or min(incident_weight, path_damping) <= 0
        or not 0 < penalty_fraction <= 1
    ):
        raise ValueError("invalid clock, fitting band or wavefield regularization")
    support = np.ones_like(y, bool) if valid is None else np.asarray(valid)
    if support.shape != y.shape or support.dtype != bool:
        raise ValueError("valid must be a Boolean mask on native lags")
    if slownesses is None:
        q = np.mgrid[-8:9, -8:9].reshape(2, -1).T * 0.004
        q = q[np.any(q != 0, axis=1)]
    else:
        q = np.asarray(slownesses, float)
        if q.ndim != 2 or q.shape[1] != 2 or not q.size or not np.isfinite(q).all():
            raise ValueError("slownesses must contain finite east/north pairs")
    length = next_fast_len(2 * size - 1, real=True)
    freq = rfftfreq(length, dt)
    bins = np.flatnonzero((freq >= low) & (freq <= high))
    f = freq[bins]
    mask = np.broadcast_to(support.any(1)[:, None], (n, len(f))).copy()
    if band_hz is not None:
        bands = np.asarray(band_hz, float)
        if (
            bands.shape != (n, 2)
            or not np.isfinite(bands).all()
            or np.any(bands[:, 0] < 0)
            or np.any(bands[:, 0] >= bands[:, 1])
        ):
            raise ValueError(
                "band_hz must give increasing frequency pairs per receiver"
            )
        mask &= (f >= bands[:, :1]) & (f <= bands[:, 1:])
    mask &= np.any(l != 0, axis=1)[:, None]
    mask &= mask.sum(0) >= 6
    active = mask.any(1)
    info = dict(
        reference_hz=float((low + high) / 2),
        half_width_hz=float((high - low) / 2),
        slowness_s_km=None,
        validation_skill=0.0,
        iterations=0,
    )
    result = dict(
        spikes=h.copy(),
        slope=np.zeros_like(h),
        path=np.zeros_like(h),
        incident=l.copy(),
        diagnostics=info,
    )
    if n < 6 or (
        active.any() and np.linalg.matrix_rank(x[active] - x[active].mean(0)) < 2
    ):
        info["status"] = "insufficient_aperture"
        return result
    if not active.any():
        info["status"] = "no_support"
        return result

    omega = 2 * np.pi * f
    phase = np.exp(-1j * omega * t0)
    u = (2 * f - low - high) / (high - low)
    if longitudinal_spikes is not None:
        ref = np.asarray(longitudinal_spikes, float)
        if ref.shape != h.shape or not np.isfinite(ref).all():
            raise ValueError("longitudinal_spikes must match the native SV grid")
    xx = x[active] - x[active].mean(0)
    ramp = np.sin(np.pi * np.clip((t0 + dt * np.arange(size)) * low, 0.0, 0.5)) ** 2
    scan = rfft(y[active] * ramp, length)[:, bins] * mask[active]
    chosen, skill, se = _scan(xx, omega, scan, mask[active], q, slownesses is None)
    info.update(
        validation_skill=skill,
        validation_se=se,
        slowness_s_km=None if chosen is None else chosen.tolist(),
    )
    if skill <= max(se, 1.0 / active.sum()) or chosen is None:
        info["status"] = "unresolved_path" if chosen is not None else "no_support"
        return result
    # The q test concerns the observed SV wavefield and is independent
    # of the deconvolution gain. Apply the gain only in the data term.
    inverse_gain = np.ones(mask.shape, dtype=complex)
    if longitudinal_spikes is not None:
        gain = rfft(ref, length)[:, bins] * phase
        level = np.where(mask, abs(gain), 0.0)
        mask &= (level > 0.0) & (level >= 0.05 * level.max(1, keepdims=True))
        mask &= mask.sum(0) >= 6
        if not mask.any():
            info["status"] = "no_support"
            return result
        inverse_gain = np.divide(1.0, gain, out=np.zeros_like(gain), where=mask)
        phase = phase * inverse_gain
    l_fft, h_fft = rfft(l, length), rfft(h, length)
    L = l_fft[:, bins]
    H = h_fft[:, bins] * phase
    i0 = int(round(-t0 / dt))
    full = irfft(l_fft * h_fft, length)[:, i0 : i0 + size]
    del l_fft, h_fft
    baseline = rfft(full, length)[:, bins] * inverse_gain * mask
    R = rfft(y, length)[:, bins] * mask - baseline
    B = _steer(x - x[active].mean(0), chosen, omega, mask)
    ridge = path_damping * mask.sum(0)
    den = np.maximum((abs(B) ** 2).sum(0) + ridge, np.finfo(float).tiny)
    b2 = np.maximum(np.sum(abs(B) ** 2, axis=0), np.finfo(float).tiny)
    # Mix two valid step bounds. The trace bound on the reweighted
    # dictionary emphasizes native spikes when there are few active lags
    # per usable frequency bin. The Fourier bound keeps every lag eligible.
    mass = abs(h) * support
    norm_h = mass.sum(1)
    mass = np.divide(
        mass, norm_h[:, None], out=np.zeros_like(mass), where=norm_h[:, None] > 0
    )
    active_lags = np.count_nonzero(mass, axis=1)
    fraction = np.where(
        active_lags > 0, mask.sum(1) / np.maximum(1, mask.sum(1) + active_lags), 0.0
    )[:, None]
    C = np.zeros_like(h)
    S = np.zeros_like(h)
    I = L.copy()
    G = np.zeros_like(H)
    tmp = np.zeros((n, length // 2 + 1), complex)

    def inverse(value):
        tmp[:, bins] = value
        return irfft(tmp, length)[:, :size]

    history = []
    for step in range(iterations + 1):
        A = (B.conj() * (R - (I - L) * H - I * G)).sum(0) / den
        path = B * A
        total = H + G
        # Rank-one update for separation * B B^H / ||B||^2 per frequency.
        diag = incident_weight + abs(total) ** 2
        update = mask * total.conj() * (R - path - L * G) / diag
        v = total.conj() * B
        base = baseline + L * G
        proj = (B.conj() * (base + total * update)).sum(0)
        update -= (
            separation
            * (v / diag)
            * proj
            / (b2 + separation * np.sum(abs(v) ** 2 / diag, axis=0))
        )
        I = L + update
        error = mask * (R - path - update * H - I * G)
        leakage = B * ((B.conj() * (base + total * update)).sum(0) / b2)
        grad = I.conj() * (error - separation * leakage) * phase.conj()
        dx = inverse(grad) * support
        ds = inverse(grad * u) * support
        if step == 0:
            penalty = penalty_fraction * np.hypot(dx, ds).max(axis=1)
        loss = (
            np.sum(abs(error) ** 2)
            + separation * np.sum(abs(leakage) ** 2)
            + incident_weight * np.sum(abs(update) ** 2)
            + np.sum(ridge * abs(A) ** 2)
        ) / length
        loss += penalty @ np.hypot(C, S).sum(1)
        history.append(float(loss))
        if step == iterations:
            break
        lip = (
            (1.0 + separation)
            * 2.0
            / length
            * np.sum(mask * abs(I * inverse_gain) ** 2 * (1 + u**2), axis=1)
        )
        diag_rate = (
            np.divide(1.0, lip, out=np.zeros_like(lip), where=lip > 0)[:, None] * mass
        )
        lip = (1.0 + separation) * np.max(
            mask * abs(I * inverse_gain) ** 2 * (1 + u**2), axis=1
        )
        rate = (
            fraction * diag_rate
            + (1.0 - fraction)
            * np.divide(1.0, lip, out=np.zeros_like(lip), where=lip > 0)[:, None]
        )
        C += rate * dx
        S += rate * ds
        norm = np.hypot(C, S)
        shrink = 1.0 - np.divide(
            rate * penalty[:, None], norm, out=np.ones_like(norm), where=norm > 0
        )
        C *= np.maximum(0.0, shrink)
        S *= np.maximum(0.0, shrink)
        G = phase * (rfft(C, length)[:, bins] + u * rfft(S, length)[:, bins])
    info.update(status="ok", iterations=int(iterations), objective=history)
    result.update(
        spikes=h + C, slope=S, path=inverse(path), incident=l + inverse(I - L)
    )
    return result
