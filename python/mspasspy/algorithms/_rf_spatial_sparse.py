"""Sparse-group optimization for band-dependent receiver function coefficients."""

import numpy as np
from scipy.linalg import solve


def _soft(value, positive, negative):
    return np.maximum(value - positive, 0) + np.minimum(value + negative, 0)


def _gradient(grams, data_dot, x):
    return (grams @ x[..., None])[..., 0] - data_dot


def _kkt(x, gradient, positive, negative, group):
    """Stationarity residual for the signed sparse-group subdifferential."""
    norm = np.linalg.norm(x, axis=0)
    active = norm > 0
    residual = np.linalg.norm(_soft(-gradient, positive, negative), axis=0)
    residual = np.maximum(residual - group, 0)
    if active.any():
        dx = gradient[:, active] + x[:, active] * (group[active] / norm[active])
        live = x[:, active]
        drift = np.where(
            live > 0,
            dx + positive[:, active],
            np.where(
                live < 0,
                dx - negative[:, active],
                _soft(-dx, positive[:, active], negative[:, active]),
            ),
        )
        residual[active] = np.linalg.norm(drift, axis=0)
    return residual


def _newton(grams, data_dot, x, positive, negative, group):
    """Polish an identified sign pattern with a support-restricted Newton step."""
    band, depth = np.nonzero(x)
    if not len(band) or len(band) > 128:
        return x
    norm = np.linalg.norm(x, axis=0)[depth]
    scale = group[depth] / norm
    coefficients = x[band, depth]
    unit = coefficients / norm
    gradient = _gradient(grams, data_dot, x)[band, depth]
    gradient += np.where(
        coefficients > 0, positive[band, depth], -negative[band, depth]
    )
    gradient += scale * coefficients
    same_depth = depth[:, None] == depth
    gram = np.where(
        band[:, None] == band, grams[band[:, None], depth[:, None], depth], 0.0
    )
    group_hessian = -same_depth.astype(float) * (scale * unit)[:, None] * unit
    group_hessian.flat[:: len(band) + 1] = scale * np.maximum(1 - unit**2, 0)
    hessian = gram + group_hessian
    hessian.flat[:: len(band) + 1] += 1e-9 * np.trace(hessian) / len(band)
    try:
        step = solve(hessian, -gradient, assume_a="pos", check_finite=False)
    except np.linalg.LinAlgError:
        return x
    changes_sign = coefficients * step < 0
    caps = -coefficients[changes_sign] / step[changes_sign]
    length = min(1.0, caps.min(initial=1.0))
    if length <= 1e-6:
        return x
    # Safeguard the Newton solve on the fixed sign cone. A decrease here
    # only involves the smooth data term and the two penalties.
    quad = step @ gram @ step
    linear = (gradient - scale * coefficients) @ step
    while length >= 1e-6:
        candidate = x.copy()
        candidate[band, depth] = coefficients + length * step
        candidate[band, depth] = np.where(
            candidate[band, depth] * coefficients > 0, candidate[band, depth], 0.0
        )
        group_change = np.dot(
            group, np.linalg.norm(candidate, axis=0) - np.linalg.norm(x, axis=0)
        )
        if length * (linear + 0.5 * length * quad) + group_change <= 1e-4 * length * (
            gradient @ step
        ):
            return candidate
        length *= 0.5
    return x


def _solve(grams, data_dot, positive, negative, group, limit, tol):
    """Identify a working set with proximal steps, and certify the full objective."""
    x = np.zeros_like(data_dot)
    station_scale = max(np.max(abs(data_dot)), np.max(group))
    cutoff = tol * station_scale
    for done in range(0, limit, 24):
        gradient = _gradient(grams, data_dot, x)
        residual = _kkt(x, gradient, positive, negative, group)
        if residual.max() <= cutoff:
            return x, done, True, residual.max() / station_scale
        columns = np.flatnonzero(np.any(x != 0, axis=0) | (residual > cutoff))
        subgram = grams[:, columns[:, None], columns]
        dot = data_dot[:, columns]
        plus, minus, cost = positive[:, columns], negative[:, columns], group[columns]
        # A positive diagonal majorizer keeps every update feasible and
        # avoids a strong band dictating the step at unrelated depths.
        curvature = np.maximum(
            abs(subgram).sum(axis=-1).max(axis=0), np.finfo(float).tiny
        )
        positive_step = plus / curvature
        negative_step = minus / curvature
        group_step = cost / curvature
        z = x[:, columns]
        y = z
        momentum = 1.0
        for _ in range(min(limit - done, 24)):
            trial = y - _gradient(subgram, dot, y) / curvature
            signed = _soft(trial, positive_step, negative_step)
            norm = np.linalg.norm(signed, axis=0)
            ratio = np.divide(group_step, norm, out=np.ones_like(norm), where=norm > 0)
            update = signed * np.maximum(1 - ratio, 0)
            if np.sum((y - update) * (update - z) * curvature) > 0:
                y = update
                momentum = 1.0
            else:
                next_momentum = (1 + np.sqrt(1 + 4 * momentum**2)) / 2
                y = update + (momentum - 1) / next_momentum * (update - z)
                momentum = next_momentum
            z = update
        # Exact zeros determine the subdifferential at a support boundary.
        # Remove roundoff-sized remnants left by the sign-safe Newton step
        # and certify the resulting vector in the next full KKT check.
        for _ in range(3):
            z = _newton(subgram, dot, z, plus, minus, cost)
            z[abs(z) < np.sqrt(np.finfo(float).eps) * np.max(abs(z))] = 0
        x[:, columns] = z
    residual = _kkt(x, _gradient(grams, data_dot, x), positive, negative, group)
    return x, limit, bool(residual.max() <= cutoff), residual.max() / station_scale


def spatial_sparse_row(
    data,
    wavelet,
    noise_scale,
    lags,
    dt,
    data_t0,
    wavelet_t0,
    local,
    other,
    threshold,
    lambda_scale,
    strength,
    limit,
    tol,
):
    """Optimize local and cross-event weighted sparse-group solutions for one trace."""
    shape = local.shape
    use = np.flatnonzero(np.isfinite(local).any(axis=0))
    joint = np.zeros(shape)
    control = np.zeros(shape)
    valid = np.isfinite(local[:, use])
    sample = dt * np.arange(data.shape[-1]) + data_t0 - wavelet_t0
    source = np.arange(-1, wavelet.shape[-1] + 1) * dt
    lag = sample[:, None] - lags[use]
    matrix = np.stack(
        [np.interp(lag, source, np.pad(w, 1), left=0.0, right=0.0) for w in wavelet]
    )
    matrix *= valid[:, None, :]
    scale = np.sqrt(np.maximum(noise_scale, 1e-100))
    matrix /= scale[:, None, None]
    target = data / scale[:, None]
    transposed = matrix.transpose(0, 2, 1)
    grams = transposed @ matrix
    data_dot = (transposed @ target[..., None])[..., 0]
    unit = np.zeros(shape)
    if not np.any(grams):
        return joint, control, (0, 0), (True, True), unit, (0.0, 0.0)
    group_cost = lambda_scale * np.sqrt(valid.sum(axis=0))
    scalar_cost = np.full(valid.shape, lambda_scale)
    baseline, nbase, converged_base, error_base = _solve(
        grams, data_dot, scalar_cost, scalar_cost, group_cost, limit, tol
    )
    score = np.where(np.isfinite(other[:, use]) & valid, other[:, use], 0.0)
    confidence = np.clip((abs(score) - threshold) / threshold, 0, 1)
    local_signed = np.sign(score) * np.nan_to_num(local[:, use])
    confidence *= np.clip(local_signed - 1.0, 0, 1)
    discount = strength * confidence
    if not discount.any():
        estimate, njoint, converged_joint, error_joint = (
            baseline,
            nbase,
            converged_base,
            error_base,
        )
    else:
        positive = scalar_cost * (1 - discount * (score > 0))
        negative = scalar_cost * (1 - discount * (score < 0))
        estimate, njoint, converged_joint, error_joint = _solve(
            grams, data_dot, positive, negative, group_cost, limit, tol
        )
    joint[:, use], control[:, use] = estimate, baseline
    unit[:, use] = np.diagonal(grams, axis1=-2, axis2=-1)
    return (
        joint,
        control,
        (njoint, nbase),
        (converged_joint, converged_base),
        unit,
        (error_joint, error_base),
    )
