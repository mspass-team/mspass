"""Spherical Hamiltonian boundary-value rays for receiver functions."""

from dataclasses import dataclass
from numbers import Integral

import numpy as np


@dataclass(frozen=True)
class SphericalPerturbationGrid:
    """Geographic axes and gridded fractional Vp and Vs perturbations."""

    depth_km: np.ndarray
    latitude_deg: np.ndarray
    longitude_deg: np.ndarray
    vp_fraction: np.ndarray
    vs_fraction: np.ndarray

    def __post_init__(self):
        axis_names = ("depth_km", "latitude_deg", "longitude_deg")
        axes = [np.asarray(getattr(self, key), dtype=float) for key in axis_names]
        if any(
            a.ndim != 1
            or len(a) < 2
            or not np.isfinite(a).all()
            or np.any(np.diff(a) <= 0)
            for a in axes
        ):
            raise ValueError("Velocity model axes must increase strictly")
        if not (-90 <= axes[1][0] < axes[1][-1] <= 90):
            raise ValueError("Latitude must be in degrees")
        shape = tuple(map(len, axes))
        field_names = ("vp_fraction", "vs_fraction")
        fields = [np.asarray(getattr(self, key), dtype=float) for key in field_names]
        if any(
            q.shape != shape
            or np.isinf(q).any()
            or np.any(np.abs(q[np.isfinite(q)]) >= 1)
            for q in fields
        ):
            raise ValueError("Invalid perturbations on the model grid")
        for key, value in zip(axis_names + field_names, axes + fields):
            object.__setattr__(self, key, value)

    def layer(self, z, phase):
        if not self.depth_km[0] <= z <= self.depth_km[-1]:
            return None
        i = min(
            np.searchsorted(self.depth_km, z, side="right") - 1, len(self.depth_km) - 2
        )
        f = (z - self.depth_km[i]) / (self.depth_km[i + 1] - self.depth_km[i])
        field = self.vp_fraction if phase == "p" else self.vs_fraction
        pair = field[i : i + 2]
        support = np.isfinite(pair)
        values = np.where(support, pair, 0.0)
        return (1 - f) * values[0] + f * values[1], (1 - f) * support[0] + f * support[
            1
        ]


def _chart(latitude, longitude, bazimuth):
    phi, lam, theta = (np.deg2rad(a) for a in (latitude, longitude, bazimuth))
    east = np.stack((-np.sin(lam), np.cos(lam), np.zeros_like(lam)), axis=-1)
    north = np.stack(
        (-np.sin(phi) * np.cos(lam), -np.sin(phi) * np.sin(lam), np.cos(phi)), axis=-1
    )
    radial = np.stack(
        (np.cos(phi) * np.cos(lam), np.cos(phi) * np.sin(lam), np.sin(phi)), axis=-1
    )
    along = np.sin(theta[:, None]) * east + np.cos(theta[:, None]) * north
    return radial, along, np.cross(radial, along)


def _coordinates(x, y, axes, derivatives=False):
    x, y = x[:, None], y[:, None]
    radial, along, across = axes
    base = np.cos(x) * radial + np.sin(x) * along
    xyz = np.cos(y) * base + np.sin(y) * across
    rho = np.hypot(xyz[:, 0], xyz[:, 1])
    lon, lat = np.arctan2(xyz[:, 1], xyz[:, 0]), np.arctan2(xyz[:, 2], rho)
    if not derivatives:
        return np.rad2deg(lat), np.rad2deg(lon)
    dx = np.cos(y) * (-np.sin(x) * radial + np.cos(x) * along)
    dy = -np.sin(y) * base + np.cos(y) * across
    rho = np.maximum(rho, 1e-12)
    dlat = (dx[:, 2] / rho, dy[:, 2] / rho)
    dlon = (
        (dx[:, 1] * xyz[:, 0] - dx[:, 0] * xyz[:, 1]) / rho**2,
        (dy[:, 1] * xyz[:, 0] - dy[:, 0] * xyz[:, 1]) / rho**2,
    )
    return np.rad2deg(lat), np.rad2deg(lon), dlat, dlon


def _cell(axis, coordinates):
    lower = np.clip(
        np.searchsorted(axis, coordinates, side="right") - 1, 0, len(axis) - 2
    )
    width = axis[lower + 1] - axis[lower]
    return lower, np.clip((coordinates - axis[lower]) / width, 0.0, 1.0), width


def _sample(x, y, axes, grid, layer):
    if layer is None:
        empty = np.zeros(len(x))
        return empty, empty, empty, empty
    values, support = layer
    lat, lon, dlat, dlon = _coordinates(x, y, axes, derivatives=True)
    a, b = grid.latitude_deg, grid.longitude_deg
    lon += 360.0 * np.rint((0.5 * (b[0] + b[-1]) - lon) / 360.0)
    i, u, du = _cell(a, lat)
    j, v, dv = _cell(b, lon)
    supported = (lat >= a[0]) & (lat <= a[-1]) & (lon >= b[0]) & (lon <= b[-1])

    def corners(f):
        z00, z01, z10, z11 = f[i, j], f[i, j + 1], f[i + 1, j], f[i + 1, j + 1]
        lo, hi = (1 - v) * z00 + v * z01, (1 - v) * z10 + v * z11
        return lo, hi, z00, z01, z10, z11

    lo, hi, z00, z01, z10, z11 = corners(values)
    dphi = (hi - lo) / np.deg2rad(du)
    dlam = ((1 - u) * (z01 - z00) + u * (z11 - z10)) / np.deg2rad(dv)
    s0, s1, *_ = corners(support)
    return (
        ((1 - u) * lo + u * hi) * supported,
        (dphi * dlat[0] + dlam * dlon[0]) * supported,
        (dphi * dlat[1] + dlam * dlon[1]) * supported,
        ((1 - u) * s0 + u * s1) * supported,
    )


def _rhs(state, radius, reference, axes, model, layer, momentum, active):
    x, y, px, py = state
    frac, gx, gy, fill = _sample(x, y, axes, model, layer)
    velocity = reference * (1 + frac)
    cos = np.cos(y)
    sq = velocity**-2 - (px**2 / cos**2 + py**2) / radius**2
    ok = active & (sq > 0.0) & np.isfinite(sq)
    q = np.sqrt(np.where(ok, sq, 1.0))
    dx, dy = px / (radius**2 * cos**2 * q), py / (radius**2 * q)
    fx = -reference * gx / (q * velocity**3)
    fy = -reference * gy / (q * velocity**3) - px**2 * np.sin(y) / (
        radius**2 * cos**3 * q
    )
    out = np.stack([dx, dy, fx, fy, 1 / (q * velocity**2) - momentum * dx])
    return np.where(ok[None, :], out, 0.0), ok, fill


def _trace(launch, axes, grid, layers, phase_momentum, earth_radius):
    state = np.vstack((np.zeros_like(launch), launch))
    action = np.zeros(launch.shape[1])
    sampled = np.zeros_like(action)
    covered = 0.0
    alive = np.ones(len(action), dtype=bool)
    for z, dz, reference, layer, scored in layers:
        r = earth_radius - z
        start, ok, _ = _rhs(
            state, r, reference, axes, grid, layer, phase_momentum, alive
        )
        trial = state + 0.5 * dz * start[:4]
        derivative, alive, fill = _rhs(
            trial, r, reference, axes, grid, layer, phase_momentum, ok
        )
        state += dz * derivative[:4]
        action += dz * derivative[4]
        if scored:
            sampled += dz * fill
            covered += dz
    return state, action, alive, sampled / max(covered, 1.0)


def trace_ps_legs(
    model,
    reference,
    latitude_deg,
    longitude_deg,
    back_azimuth_deg,
    slowness_s_km,
    depths_km,
    *,
    earth_radius_km=6371.0,
    step_km=5.0,
    iterations=9,
    momentum_tol_s=None,
    radial_knots=(),
):
    """Shoot P and S rays from receivers to fixed terminal phase gradients.

    The reference callable takes vector depths in km and a phase string
    'p' or 's', and returns velocities in km/s. Align numerical steps to
    any radial discontinuities supplied in radial_knots. Returns arrays
    of shape (stations, depths). The reference 'lag' and additive 'dt' are
    seconds. Positive dt corresponds to a later converted arrival, relative
    to direct P. Conversion points are on the receiver-side S ray. A ray
    that turns or misses its gradient tolerance has a NaN correction and
    valid=False. Fill fractions describe model coverage below the grid top.

    The terminal tolerance is in seconds per radian. The default uses
    0.35 seconds per radian at a 6,371 km Earth radius, scaled by the
    chosen radius to retain a fixed surface slowness tolerance.

    Each ray is stationary for the reduced phase action T minus p0*x. Here x is
    angular longitude in a rotated geodetic chart and p0 is the incident
    angular slowness. Endpoint momentum is (p0, 0) at each candidate depth.
    """
    if not (
        np.isfinite([step_km, earth_radius_km]).all()
        and step_km > 0
        and earth_radius_km > 0
        and isinstance(iterations, Integral)
        and not isinstance(iterations, bool)
        and iterations >= 1
    ):
        raise ValueError("Invalid ray integration or shooting parameters")
    radius_scale = earth_radius_km / 6371.0
    if momentum_tol_s is None:
        momentum_tol_s = 0.35 * radius_scale
    if not np.isfinite(momentum_tol_s) or momentum_tol_s <= 0:
        raise ValueError("The terminal momentum tolerance must be positive and finite")
    max_momentum_step = 20.0 * radius_scale
    lat, lon, baz, slow = [
        np.atleast_1d(a).ravel()
        for a in np.broadcast_arrays(
            latitude_deg, longitude_deg, back_azimuth_deg, slowness_s_km
        )
    ]
    depth = np.asarray(depths_km, dtype=float)
    if not (
        np.isfinite([lat, lon, baz, slow]).all()
        and np.all(abs(lat) < 90)
        and np.all(slow >= 0)
        and depth.ndim == 1
        and len(depth)
        and np.all(np.diff(depth) > 0)
        and 0 < depth[0] <= depth[-1] < earth_radius_km
    ):
        raise ValueError(
            "Expected finite receiver geometry and increasing physical depths"
        )
    p0 = slow * earth_radius_km
    axes = _chart(lat, lon, baz)
    result = {
        k: np.full((len(lat), len(depth)), np.nan)
        for k in (
            "lag",
            "dt",
            "lat",
            "lon",
            "lat_ref",
            "lon_ref",
            "fill_p",
            "fill_s",
            "residual_p",
            "residual_s",
        )
    }
    knots = np.asarray(radial_knots, dtype=float)
    if knots.ndim != 1 or not np.isfinite(knots).all():
        raise ValueError("Radial knots must be a finite one-dimensional array")
    knots = knots[(knots > 0) & (knots < depth[-1])]
    base_depths = np.unique(np.r_[np.arange(0.0, depth[-1], step_km), depth, knots])
    mids = (base_depths[:-1] + base_depths[1:]) / 2
    dzs = np.diff(base_depths)
    k = np.searchsorted(base_depths, depth) - 1
    boundary = np.vstack([p0, np.zeros_like(p0)])
    all_s = []
    for phase in ("p", "s"):
        radial = np.asarray(reference(mids, phase))
        # A valid reference model can return integer-valued speeds. The
        # slowness power below requires a floating-point array.
        if radial.dtype.kind in "iu":
            radial = radial.astype(float)
        if (
            radial.shape != mids.shape
            or not np.isfinite(radial).all()
            or np.any(radial <= 0)
        ):
            raise ValueError(
                "Reference velocities must be positive at all integration depths"
            )
        horizontal = p0[:, None] / (earth_radius_km - mids)
        q2 = radial**-2 - horizontal**2
        q = np.sqrt(np.where(q2 > 0, q2, np.nan))
        ref_lag = np.cumsum(q * dzs, axis=1)
        ref_x = np.cumsum(horizontal * dzs / ((earth_radius_km - mids) * q), axis=1)
        layer = [
            (z, dz, v, model.layer(z, phase), z >= model.depth_km[0])
            for z, dz, v in zip(mids, dzs, radial)
        ]
        action = np.full_like(result["lag"], np.nan)
        guess = boundary.copy()
        for column, step in enumerate(k):
            inv_jacobian = np.broadcast_to(np.eye(2), (len(p0), 2, 2)).copy()
            previous_guess = guess.copy()
            previous_residual = np.zeros_like(guess)
            for iteration in range(iterations):
                state, travel, valid, fill = _trace(
                    guess, axes, model, layer[: step + 1], p0, earth_radius_km
                )
                residual = state[2:] - boundary
                error = np.linalg.norm(residual, axis=0)
                update = (
                    valid & (error > momentum_tol_s) & np.isfinite(ref_lag[:, step])
                )
                if not update.any() or iteration == iterations - 1:
                    break
                if iteration:
                    step_p = (guess - previous_guess).T
                    step_f = (residual - previous_residual).T
                    row = np.einsum("ni,nij->nj", step_p, inv_jacobian)
                    denom = np.einsum("ni,ni->n", row, step_f)
                    jstep = np.einsum("nij,nj->ni", inv_jacobian, step_f)
                    good = update & (np.abs(denom) > 1e-12)
                    change = (
                        (step_p - jstep)[:, :, None]
                        * row[:, None, :]
                        / np.where(good, denom, 1.0)[:, None, None]
                    )
                    stable = good & (np.linalg.norm(change, axis=(1, 2)) < 3.0)
                    inv_jacobian[stable] += change[stable]
                search = np.einsum("nij,nj->ni", inv_jacobian, residual.T)
                search *= np.minimum(
                    1.0,
                    max_momentum_step
                    / np.maximum(np.linalg.norm(search, axis=1), 1e-12),
                )[:, None]
                previous_guess, previous_residual = guess, residual
                guess = guess - np.where(update[None, :], 0.8 * search.T, 0.0)
            live = valid & (error <= momentum_tol_s) & np.isfinite(ref_lag[:, step])
            action[live, column] = travel[live]
            result[f"residual_{phase}"][valid, column] = error[valid]
            result[f"fill_{phase}"][live, column] = fill[live]
            guess[:, ~live] = boundary[:, ~live]
            if phase == "s":
                result["lat"][:, column], result["lon"][:, column] = _coordinates(
                    np.where(live, state[0], np.nan),
                    np.where(live, state[1], np.nan),
                    axes,
                )
                result["lat_ref"][:, column], result["lon_ref"][:, column] = (
                    _coordinates(ref_x[:, step], np.zeros_like(p0), axes)
                )
        all_s.append((action, ref_lag[:, k]))
    result["lag"] = all_s[1][1] - all_s[0][1]
    result["dt"] = (all_s[1][0] - all_s[1][1]) - (all_s[0][0] - all_s[0][1])
    result["valid"] = np.isfinite(result["dt"])
    for key in ("lat", "lon"):
        result[key] = np.where(result["valid"], result[key], np.nan)
    return result
