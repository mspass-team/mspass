"""Discriminate P-relative coda from conversions on a native GID lag grid."""

from numbers import Integral

import numpy as np
from scipy.spatial.distance import cdist

from mspasspy.algorithms.rf_fresnel import fresnel_radius
from mspasspy.algorithms.rf_fresnel_event import (
    _band_projections,
    _native_evidence_grid,
    _ns_donor_forecast,
    _ns_fold_groups,
    _ordered_fold_codes,
)


def _p_clock_mean(lag, values, xyz, radius, ac, dt):
    """Out-of-footprint witnesses on a shared P clock, one event and band.

    Sample each witness at the target's time, independently of its local
    conversion time. Neither a missing interval nor a dictionary edge can
    provide support. Limit the number of votes from a dense event.
    """
    n, nz = values.shape
    out = np.full_like(values, np.nan)
    if n < 3:
        return out
    k = min(n - 1, 6)
    donors = np.empty((n, nz, k), dtype=int)
    valid = np.empty_like(donors, dtype=bool)
    for z in range(nz):
        distance = cdist(xyz[:, z], xyz[:, z])
        inside = (distance >= radius[z]) & (distance <= 3.0 * radius[z])
        distance[~inside] = np.inf
        ix = np.argpartition(distance, k - 1, axis=1)[:, :k]
        donors[:, z] = ix
        valid[:, z] = np.take_along_axis(inside, ix, axis=1)
    # Sort the queries by donor once. Interpolation indexes refer to the
    # original depth samples, so a missing depth cannot be bridged.
    i, j, m = np.nonzero(valid)
    source = donors[i, j, m]
    order = np.argsort(source)
    i, j, source = i[order], j[order], source[order]
    samples = np.full_like(source, np.nan, dtype=float)
    bounds = np.searchsorted(source, np.arange(n + 1))
    for s, (a, b) in enumerate(zip(bounds[:-1], bounds[1:])):
        x = lag[s]
        good = np.flatnonzero(np.isfinite(x))
        if a == b or not good.size or ac[s] is None:
            continue
        t = lag[i[a:b], j[a:b]]
        position = np.interp(t, x[good], good, left=np.nan, right=np.nan)
        lo = np.floor(np.nan_to_num(position)).astype(int)
        hi = np.ceil(np.nan_to_num(position)).astype(int)
        samples[a:b] = np.where(
            (hi - lo <= 1) & np.isfinite(position),
            values[s, lo] + (position - lo) * (values[s, hi] - values[s, lo]),
            np.nan,
        )
        # Compare a synchronous arrival with the predicted Ps on this
        # witness. Inner product of the two templates at their relative lag.
        ref = j[a:b]
        offset = np.abs(t - x[ref]) / dt
        rho = np.interp(offset, np.arange(len(ac[s])), ac[s], right=0.0)
        common = samples[a:b]
        residual = common - rho * values[s, ref]
        # Do not divide by 1-rho**2. Near-coincident templates cannot
        # identify the nuisance. A large opposite-sign local phase is
        # insufficient by itself to create a path vote.
        samples[a:b] = np.sign(common) * np.clip(
            np.sign(common) * residual, 0.0, abs(common)
        )
    have = np.isfinite(samples)
    loc = i[have] * nz + j[have]
    count = np.bincount(loc, minlength=n * nz).reshape(n, nz)
    total = np.bincount(loc, weights=samples[have], minlength=n * nz).reshape(n, nz)
    np.divide(total, np.sqrt(count), out=out, where=count >= 2)
    return out


def _p_clock(lag, lat, lon, depth, radius, events, votes, correlations, dt):
    result = np.full_like(votes, np.nan)
    for event in np.unique(events):
        rows = np.flatnonzero(events == event)
        a, b = np.deg2rad(lat[rows]), np.deg2rad(lon[rows])
        xyz = np.stack(
            (np.cos(a) * np.cos(b), np.cos(a) * np.sin(b), np.sin(a)), axis=-1
        )
        xyz *= (6371.0 - depth)[None, :, None]
        for k, r in enumerate(radius):
            ac = [None if correlations[i] is None else correlations[i][k] for i in rows]
            result[rows, k] = _p_clock_mean(lag[rows], votes[rows, k], xyz, r, ac, dt)
    return result


def _stack(rows, depth, dt, labels, edges, speed, minimum, correlations):
    """Observe and predict the same band-limited signed projection."""
    target, votes = _band_projections(rows, depth, dt, edges, correlations)
    lag, lat, lon = np.array([r["ray"] for r in rows]).transpose(1, 0, 2)
    radius = fresnel_radius(depth[None, :], np.sqrt(edges.prod(axis=1))[:, None], speed)
    station = np.unique([repr(r["station"]) for r in rows], return_inverse=True)[1]
    groups = _ns_fold_groups(rows, *labels)
    forecast = _ns_donor_forecast(
        votes, lat, lon, depth, radius, groups, station, minimum
    )
    return target, votes, forecast, lag, lat, lon, radius


def _band_update(lag, delta, usable, clock):
    """Interpolate only contributions supported at both ends of an interval."""
    have = usable.any(axis=0)
    mean = np.where(usable, delta, 0.0).sum(axis=0) / np.maximum(usable.sum(axis=0), 1)
    update, _ = _native_evidence_grid(lag, mean, have, clock)
    # With unchanged support, averaging commutes with linear interpolation.
    # At transitions the open interval admits only the shared bands. Keep
    # the original estimate at a knot even if just one neighbor is valid.
    transitions = (usable[:, 1:] != usable[:, :-1]).any(axis=0)
    for j in np.flatnonzero(have[:-1] & have[1:] & transitions):
        common = usable[:, j] & usable[:, j + 1]
        inside = (clock > lag[j]) & (clock < lag[j + 1])
        if common.any():
            update[inside] = np.interp(
                clock[inside], lag[j : j + 2], delta[common, j : j + 2].mean(axis=0)
            )
        else:
            update[inside] = 0.0
    return update


def coda_penalties(
    rows,
    depth,
    dt,
    *,
    directions,
    source_families,
    splits,
    bands=((0.045, 0.085), (0.085, 0.14), (0.14, 0.22)),
    coherence_strength=0.5,
    coda_strength=0.75,
    min_events=2,
    threshold=3.0,
    shear_speed_km_s=5.0,
    return_spike_bands=False,
):
    """Compare geographically registered and P-synchronous explanations.

    Only the penalty of the native 3-C coefficient group changes. All
    competing hypotheses use unshaped local fits. Scores are bounded
    evidence in matched-filter noise units, not Gaussian probabilities.
    """
    labels = tuple(
        _ordered_fold_codes(x) for x in (directions, source_families, splits)
    )
    _, families, fold = labels
    if len({len(x) for x in labels}) != 1 or any(
        len(np.unique(fold[families == family])) != 1 for family in np.unique(families)
    ):
        raise ValueError("each source family must belong to one image split")
    edges = np.asarray(bands, dtype=float)
    if (
        edges.ndim != 2
        or edges.shape[1] != 2
        or not len(edges)
        or not np.all(np.isfinite(edges))
        or (edges[:, 0] <= 0).any()
        or (edges[:, 1] <= edges[:, 0]).any()
        or (edges[1:, 0] < edges[:-1, 1]).any()
        or (rows and (edges[:, 1] >= 0.5 / dt).any())
    ):
        raise ValueError("bands must be ordered, disjoint and below Nyquist")
    if (
        not np.isfinite(
            [coherence_strength, coda_strength, threshold, shear_speed_km_s]
        ).all()
        or not 0 <= coherence_strength < 1
        or not 0 <= coda_strength <= 1
        or not isinstance(min_events, Integral)
        or min_events < 2
        or threshold <= 0
        or shear_speed_km_s <= 0
    ):
        raise ValueError("invalid coda regularization settings")
    if not rows or (not coherence_strength and not return_spike_bands):
        return [np.ones_like(r["clock"]) for r in rows], [{} for _ in rows]
    # Fix the order used by tie-breaking in the spatial trees.
    order = sorted(
        range(len(rows)),
        key=lambda i: (
            families[rows[i]["event_index"]],
            repr(rows[i]["station"]),
            str(rows[i].get("event_id", rows[i]["event_index"])),
        ),
    )
    tile = [rows[i] for i in order]
    correlations = [None] * len(tile) if coda_strength else None
    target, vote, forecast, lag, lat, lon, radius = _stack(
        tile, depth, dt, labels, edges, shear_speed_km_s, min_events, correlations
    )
    usable = np.isfinite(vote) & np.isfinite(target) & np.isfinite(forecast)
    sign = np.sign(vote)
    local = np.where(usable, np.abs(vote) / np.hypot(1.0, vote), 0.0)
    structure = np.where(usable, np.clip(sign * forecast / threshold - 1, 0, 1), 0.0)
    coda = np.zeros_like(structure)
    if coda_strength and usable.any():
        events = np.array([r["event_index"] for r in tile])
        # A laterally extensive interface can be coherent on both clocks.
        # Remove corroborated conversions from the nuisance votes first.
        path = _p_clock(
            lag,
            lat,
            lon,
            depth,
            radius,
            events,
            vote * (1.0 - structure),
            correlations,
            dt,
        )
        coda = np.where(
            usable & np.isfinite(path), np.clip(sign * path / threshold - 1, 0, 1), 0.0
        )
        coda *= 1.0 - structure
    delta = local * (coda_strength * coda - structure)
    weights, diagnostics = [None] * len(rows), [None] * len(rows)
    for k, j in enumerate(order):
        update = _band_update(lag[k], delta[k], usable[k], tile[k]["clock"])
        weights[j] = 1.0 + coherence_strength * update
        diagnostics[j] = dict(
            bands_hz=edges.tolist(),
            supported_by_band=usable[k].sum(axis=1).tolist(),
            structure_by_band=(structure[k] > 0).sum(axis=1).tolist(),
            coda_by_band=(coda[k] > 0).sum(axis=1).tolist(),
        )
        if return_spike_bands:
            diagnostics[j]["_profiles"] = (
                lag[k],
                usable[k],
                vote[k],
                structure[k],
                coda[k],
            )
    return weights, diagnostics


def spike_band_evidence(rf, profiles):
    """Map initial-fit evidence to the final active SV samples for diagnostics."""
    lag, usable, vote, structure, coda = profiles
    indices = np.flatnonzero(np.asarray(rf.data)[1])
    clock = rf.t0 + rf.dt * indices
    result = dict(sample_index=indices)
    for name, data in (("signed_vote", vote), ("receiver", structure), ("path", coda)):
        columns = []
        for value, valid in zip(data, usable, strict=True):
            entry, covered = _native_evidence_grid(lag, value, valid, clock)
            columns.append(np.where(covered, entry, np.nan))
        result[name] = np.column_stack(columns)
    return result
