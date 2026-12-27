"""Run Fresnel-scale receiver-function inversion on a tile of MsPASS events."""

from collections import defaultdict
from collections.abc import Mapping
from math import isfinite
from numbers import Integral, Real

import numpy as np
from scipy.signal import butter, fftconvolve
from scipy.spatial import cKDTree

from mspasspy.algorithms.rf_event import (
    RFdecon_event,
    _identity,
    _native_event_rows,
    prepare_rf_event,
)
from mspasspy.algorithms.rf_fresnel import (
    _filtered,
    _matched,
    _other_event_scores,
    _source_window_support,
    fresnel_deconvolve,
    fresnel_radius,
)
from mspasspy.algorithms.rf_ps import PsRayTable
from mspasspy.algorithms.rf_sensitivity import (
    HeldOutRFModel,
    _phase_support,
    SensitivityKernelTile,
    kernel_evidence,
)
from mspasspy.algorithms.rf_spikes import _ricker, _ricker_scale
from mspasspy.ccore.algorithms.basic import _ExtractComponent
from mspasspy.ccore.seismic import (
    Seismogram,
    SeismogramEnsemble,
    TimeSeries,
    TimeSeriesEnsemble,
)
from mspasspy.ccore.utility import Metadata, MsPASSError


def shape_spikes(reflectivity, times, dt, t0, npts, frequency=0.125):
    """Render signed spikes on a P-relative clock with a unit-energy Ricker."""
    spikes, times = np.asarray(reflectivity, dtype=float), np.asarray(
        times, dtype=float
    )
    if (
        spikes.ndim != 1
        or spikes.shape != times.shape
        or not np.isfinite(spikes).all()
        or not np.isfinite(times).all()
    ):
        raise ValueError("reflectivity and times must be matching finite vectors")
    if (
        not np.isfinite([dt, t0, frequency]).all()
        or not isinstance(npts, (int, np.integer))
        or npts < 1
        or dt <= 0
        or not 0 < frequency < 0.5 / dt
    ):
        raise ValueError("invalid sample clock or Ricker shaping frequency")
    use = spikes != 0
    if not use.any():
        return np.zeros(npts)
    clock = t0 + dt * np.arange(npts)
    if np.array_equal(times, clock):
        # Dense native GID output uses a regular lag grid. Keep both
        # tails and trim the linear convolution at the original zero.
        lags = dt * np.arange(1 - npts, npts)
        pulse = _ricker(lags, frequency) / _ricker_scale(frequency, dt)
        return fftconvolve(spikes, pulse, mode="same")
    lags = clock[:, None] - times[use]
    return (_ricker(lags, frequency) @ spikes[use]) / _ricker_scale(frequency, dt)


def _depth_grid(table):
    d = np.asarray(table.rays["depth"], dtype=float)
    if (
        d.shape != (np.shape(table.rays["lag"])[1],)
        or not np.isfinite(d).all()
        or np.any(d <= 0.0)
        or np.any(np.diff(d) <= 0.0)
    ):
        raise ValueError("rays['depth'] must give common increasing trial depths in km")
    return d


def _ray(table, member):
    row = table._rows[table._identity(member)]
    t = table(member)
    lat = np.asarray(table.rays["lat"][row], float)
    lon = np.asarray(table.rays["lon"][row], float)
    if not (
        np.isfinite(lat).all() and np.isfinite(lon).all() and np.all(abs(lat) <= 90.0)
    ):
        raise ValueError("unsupported Ps conversion point")
    return t, lat, lon


def RFdecon_fresnel_events(
    ensembles,
    ray_tables,
    *,
    event_key="source_id",
    station_keys=("net", "sta"),
    arrival_key=None,
    min_p_snr=3.0,
    noise_window=(-195.0, -45.0),
    data_window=(-30.0, 120.0),
    wavelet_window=(-30.0, 120.0),
    shaping_frequency=0.125,
    solver_options=None,
):
    """Deconvolve calibrated SH/SV/L observations using local Ps propagation.

    Supply a sequence of native SeismogramEnsembles with one event per
    ensemble and one PsRayTable per event. Tables resolve rows by station and
    source metadata. Their rays["depth"] vectors must match across all
    events. Rays are passed through as conversion-point latitude and
    longitude and additive-corrected P-relative arrival times. Each event
    uses the matched preparation and keeps its own longitudinal wavelets.
    Absolute member clocks require an arrival_key of the P epoch in seconds.

    This function maps one independent tile and one event split. Schedule
    different tiles or validation splits independently. Both output lists
    follow the input event order and contain TimeSeriesEnsembles of signed
    Ricker-shaped SV receiver functions. Input station indices are retained
    in indices as (event position, original member position) pairs. These
    pairs identify the input corresponding to each consecutive row in
    diagnostics["fit"]. Zero estimates remain live in both outputs so
    that they retain the same aperture. Rejected rows carry their original
    event and member indices. Prior site weights or other per-record arrays
    in solver_options follow the original flattened input station order.
    """
    events, tables = list(ensembles), list(ray_tables)
    if (
        not events
        or len(events) != len(tables)
        or not all(isinstance(t, PsRayTable) for t in tables)
    ):
        raise ValueError("supply one PsRayTable per event ensemble")
    opts = dict(solver_options or {})
    depth = _depth_grid(tables[0])
    if any(not np.array_equal(_depth_grid(table), depth) for table in tables[1:]):
        raise ValueError("all rays in one tile must share the same depths")
    output, local_output, rows, rejected = [], [], [], []
    clocks, identities, mapped = set(), {}, []
    full_count = sum(len(e.member) for e in events)
    offset = 0
    for i, (event, table) in enumerate(zip(events, tables, strict=True)):
        prep = prepare_rf_event(
            event,
            event_key=event_key,
            station_keys=station_keys,
            arrival_key=arrival_key,
            min_p_snr=min_p_snr,
            min_stations=1,
            noise_window=noise_window,
            data_window=data_window,
            wavelet_window=wavelet_window,
            preprocessing="matched",
        )
        rejected.extend(dict(event_index=i, **record) for record in prep["rejected"])
        output.append(
            TimeSeriesEnsemble(Metadata(prep["ensemble"]), len(prep["indices"]))
        )
        local_output.append(
            TimeSeriesEnsemble(Metadata(prep["ensemble"]), len(prep["indices"]))
        )
        for j, original in enumerate(prep["indices"]):
            original = int(original)
            datum = prep["ensemble"].member[j]
            try:
                t, lat, lon = _ray(table, datum)
            except (KeyError, ValueError, MsPASSError):
                rejected.append(
                    dict(event_index=i, index=original, reason="unsupported_ps_ray")
                )
                continue
            identity = _identity(datum, event_key)
            if identities.setdefault(identity, i) != i:
                raise ValueError(
                    "each event identity must belong to one input ensemble"
                )
            clocks.add(prep["dt"])
            mapped.append((i, original))
            rows.append(
                (
                    datum,
                    prep["sv"][j],
                    prep["wavelets"][j],
                    prep["sv_noise"][j],
                    prep["t0"][j],
                    prep["wavelet_t0"][j],
                    t,
                    lat,
                    lon,
                    offset + original,
                )
            )
        offset += len(event.member)
    result = dict(
        status="no_supported_stations",
        ensembles=output,
        local_ensembles=local_output,
        indices=np.asarray(mapped, dtype=int).reshape(-1, 2),
        rejected=sorted(
            rejected, key=lambda item: (item["event_index"], item["index"])
        ),
        diagnostics={"depth": depth},
    )
    if not rows:
        return result
    if len(clocks) != 1:
        raise ValueError("all stations in one tile must have the same sample interval")
    dt = clocks.pop()
    if not np.isfinite(shaping_frequency) or not 0 < shaping_frequency < 0.5 / dt:
        raise ValueError("shaping_frequency must be positive and below Nyquist")
    members, data, wavelets, noise, t0, wavelet_t0, times, lat, lon, select = zip(*rows)
    for key in ("weights", "polarity", "path_length_km", "band_support"):
        if key in opts and opts[key] is not None and np.ndim(opts[key]) > 0:
            value = np.asarray(opts[key])
            if value.shape[0] != full_count:
                raise ValueError(f"{key} must follow flattened original station order")
            opts[key] = value[list(select)]
    times, lat, lon = np.stack(times), np.stack(lat), np.stack(lon)
    fit = fresnel_deconvolve(
        np.stack(data),
        np.stack(wavelets),
        dt,
        np.asarray(t0),
        np.asarray(wavelet_t0),
        np.stack(noise),
        times,
        lat,
        lon,
        depth,
        np.asarray(mapped, dtype=int)[:, 0],
        **opts,
    )
    for k, (event_index, original) in enumerate(mapped):
        for key, pool in (
            ("reflectivity", output),
            ("local_reflectivity", local_output),
        ):
            rf = _ExtractComponent(members[k], 1)
            rf.set_npts(len(data[k]))
            rf.set_t0(float(t0[k]))
            np.asarray(rf.data)[:] = shape_spikes(
                fit[key][k], times[k], dt, t0[k], len(data[k]), shaping_frequency
            )
            info = dict(
                event_index=event_index,
                index=original,
                method=key,
                solver=opts.get("solver", "pursuit"),
                shaping_frequency=float(shaping_frequency),
                spike_count=int(np.count_nonzero(fit[key][k])),
            )
            if info["solver"] == "group_sparse":
                column = int(key == "local_reflectivity")
                info["sparse_iterations"] = int(fit["sparse_iterations"][k, column])
                info["sparse_converged"] = bool(fit["sparse_converged"][k, column])
                info["sparse_kkt_residual"] = float(
                    fit["sparse_kkt_residual"][k, column]
                )
            rf["RF_fresnel"] = info
            rf.set_live()
            pool[event_index].member.append(rf)
            pool[event_index].set_live()
    result["status"] = "ok"
    result["diagnostics"].update(fit=fit, times=times, latitude=lat, longitude=lon)
    return result


def _native_ray(table, member):
    """Allow partial ray coverage while rejecting an ambiguous depth-to-lag map."""
    try:
        row = table._rows[table._identity(member)]
    except (KeyError, ValueError, MsPASSError):
        return None
    rays = table.rays
    lag = np.asarray(rays["lag"][row], dtype=float) + rays["dt"][row]
    lat = np.asarray(rays["lat"][row], dtype=float)
    lon = np.asarray(rays["lon"][row], dtype=float)
    valid = (
        np.asarray(rays["valid"][row], dtype=bool)
        & np.isfinite(lag)
        & np.isfinite(lat)
        & np.isfinite(lon)
        & (abs(lat) <= 90.0)
    )
    if not valid.any() or np.any(np.diff(lag[valid]) <= 0):
        return None
    return tuple(np.where(valid, x, np.nan) for x in (lag, lat, lon))


def _native_evidence_grid(lag, agreement, available, native_clock):
    """Interpolate only between neighboring supported samples."""
    covered = np.zeros(native_clock.shape, dtype=bool)
    evidence = np.zeros(native_clock.shape)
    samples = np.flatnonzero(available)
    if samples.size:
        for run in np.split(samples, np.flatnonzero(np.diff(samples) != 1) + 1):
            selected = (native_clock >= lag[run[0]]) & (native_clock <= lag[run[-1]])
            evidence[selected] = np.interp(
                native_clock[selected], lag[run], agreement[run]
            )
            covered |= selected
    return evidence, covered


def _native_penalty_grid(
    lag, agreement, available, native_clock, strength, *, center=True
):
    """Map contiguous evidence to the native lag clock."""
    scale = np.ones(native_clock.shape)
    evidence, covered = _native_evidence_grid(lag, agreement, available, native_clock)
    if covered.any():
        active = evidence[covered]
        scale[covered] -= strength * (active - active.mean() if center else active)
    return scale


def _arrival_penalty_grid(lag, clock, fields, centers, half, threshold, strength):
    """Discount positive arrival support without crossing invalid native samples."""
    local, forecast, reference, noise, supported = fields
    scale = np.ones(clock.shape)
    usable = np.flatnonzero(np.isfinite(clock))
    runs = np.split(usable, np.flatnonzero(np.diff(usable) != 1) + 1)
    for run in runs:
        if not run.size:
            continue
        in_run = (lag >= clock[run[0]]) & (lag <= clock[run[-1]])
        available = supported & in_run[None, :]
        for j in centers[in_run[centers]]:
            agreement = _phase_support(
                local, forecast, reference, noise, available, lag, j, half, threshold
            )
            scale[run] = np.minimum(
                scale[run],
                _native_penalty_grid(
                    lag, agreement, agreement > 0.0, clock[run], strength, center=False
                ),
            )
    return scale


def _signed_agreement(local, predicted, threshold):
    return np.clip((np.sign(local) * predicted - threshold) / threshold, 0, 1)


def _native_penalties(
    rows,
    depth,
    dt,
    total,
    *,
    bands=((0.025, 0.06), (0.06, 0.12), (0.12, 0.22)),
    coherence_strength=0.5,
    shear_speed_km_s=5.0,
    min_events=2,
    threshold=3.0,
    band_support=None,
    sensitivity_kernel=None,
    model_prediction=None,
    identities=None,
    donor_folds=None,
):
    edges = np.asarray(bands, dtype=float)
    if (
        edges.ndim != 2
        or edges.shape[1] != 2
        or not len(edges)
        or not np.isfinite(edges).all()
        or np.any(edges[:, 0] <= 0)
        or np.any(edges[:, 1] <= edges[:, 0])
        or np.any(edges[1:, 0] < edges[:-1, 1])
    ):
        raise ValueError(
            "bands must contain positive ordered, nonoverlapping edge pairs"
        )
    if (
        not np.isfinite([coherence_strength, shear_speed_km_s, threshold]).all()
        or not 0.0 <= coherence_strength < 1.0
        or threshold <= 0.0
        or shear_speed_km_s <= 0.0
        or not isinstance(min_events, Integral)
        or min_events < 1
    ):
        raise ValueError("invalid spatial regularization settings")
    if band_support is not None:
        band_support = np.asarray(band_support)
        if band_support.shape != (total, len(edges)) or band_support.dtype != bool:
            raise ValueError(
                "band_support must be Boolean with one row per input trace"
            )
    if sensitivity_kernel is not None:
        kernel = sensitivity_kernel.prepare(identities, edges, depth)
    if (
        not rows
        or not coherence_strength
        or (model_prediction is None and len({row[0] for row in rows}) <= min_events)
    ):
        return []
    if np.any(edges[:, 1] >= 0.5 / dt):
        raise ValueError(
            "coherence passbands must be below the trace Nyquist frequency"
        )
    filters = [butter(2, edge, "bandpass", fs=1.0 / dt, output="sos") for edge in edges]
    spectra = []
    for _, _, flat_index, ray, prep, i, native_clock, report in rows:
        t0, w0 = prep["t0"][i], prep["wavelet_t0"][i]
        if model_prediction is None:
            y, l, noise = (
                _filtered(prep[k][i : i + 1], filters)[0]
                for k in ("sv", "wavelets", "sv_noise")
            )
            match, _ = _matched(y, l, noise, ray[0], dt, t0, w0)
            score = match(y)
        else:
            wavelet = _filtered(prep["wavelets"][i : i + 1], filters)[0]
            _, usable = _source_window_support(
                wavelet, ray[0], dt, t0, w0, prep["sv"].shape[-1]
            )
            score = np.where(usable, 1.0, np.nan)
        if band_support is not None:
            score[~band_support[flat_index]] = np.nan
        if report is not None:
            score[
                (edges[:, 0] < report["low_hz"]) | (edges[:, 1] > report["high_hz"])
            ] = np.nan
        # Donors can only vote where their native dictionary has full support.
        usable = native_clock[np.isfinite(native_clock)]
        if len(usable):
            score[:, (ray[0] < usable.min()) | (ray[0] > usable.max())] = np.nan
        else:
            score[:] = np.nan
        spectra.append(score)
    evidence = np.asarray(spectra)
    lags, lat, lon = np.asarray([row[3] for row in rows]).transpose(1, 0, 2)
    if model_prediction is None:
        freq = np.sqrt(edges.prod(axis=1))
        radius = fresnel_radius(
            depth[None, None, :], freq[None, :, None], shear_speed_km_s
        )
        radius = np.broadcast_to(radius, evidence.shape)
        events = np.asarray([row[0] for row in rows])
    if model_prediction is not None:
        chosen = np.array([row[2] for row in rows])
        z_local, z_predicted, counts, phase = model_prediction
        local, predicted, count = (x[chosen] for x in (z_local, z_predicted, counts))
        supported = (
            (count >= min_events)
            & np.isfinite(evidence)
            & np.isfinite(local)
            & np.isfinite(predicted)
        )
        if phase is not None:
            reference, noise, centers = phase
            half = 0.5 / edges[0, 0]
            fields = zip(
                local,
                predicted,
                reference[chosen],
                noise[chosen],
                supported,
                strict=True,
            )
            return [
                _arrival_penalty_grid(
                    lag, row[6], data, centers, half, threshold, coherence_strength
                )
                for lag, row, data in zip(lags, rows, fields, strict=True)
            ]
        agreement = _signed_agreement(local, predicted, threshold)
        agreement *= np.abs(local) / np.hypot(1.0, local)
    elif sensitivity_kernel is None:
        other, counts = _other_event_scores(
            evidence,
            lat,
            lon,
            depth,
            events,
            radius,
            np.ones(len(rows)),
            donor_folds=donor_folds,
        )
        supported = (counts >= min_events) & np.isfinite(evidence) & np.isfinite(other)
        agreement = np.clip((np.sign(evidence) * other - threshold) / threshold, 0, 1)
        agreement *= np.clip(abs(evidence) - 1.0, 0, 1)
    else:
        local, predicted = kernel_evidence(
            kernel,
            np.asarray([row[2] for row in rows]),
            evidence,
            lat,
            lon,
            depth,
            events,
            radius,
            min_events,
        )
        supported = np.isfinite(local) & np.isfinite(predicted)
        agreement = _signed_agreement(local, predicted, threshold)
    # Center the penalty on the supported native lags to preserve global lambda.
    agreement = np.divide(
        np.where(supported, agreement, 0.0).sum(axis=1),
        np.maximum(supported.sum(axis=1), 1),
    )
    return [
        _native_penalty_grid(
            lag, agree, support.any(axis=0), row[6], coherence_strength
        )
        for lag, agree, support, row in zip(
            lags, agreement, supported, rows, strict=True
        )
    ]


def _coda_configuration(events, coda_options, event_key, station_keys):
    """Validate the original row identities and carry per-event fold labels."""
    if not isinstance(coda_options, Mapping):
        raise TypeError("coda_options must be a mapping")
    options = dict(coda_options)
    for key in ("directions", "source_families", "splits"):
        values = options.get(key)
        if isinstance(values, (str, bytes)) or values is None:
            raise ValueError(f"coda_options requires one {key} label per event")
        try:
            values = tuple(values)
        except TypeError as error:
            raise ValueError(
                f"coda_options requires one {key} label per event"
            ) from error
        if len(values) != len(events):
            raise ValueError(f"coda_options requires one {key} label per event")
        options[key] = values
    if isinstance(station_keys, (str, bytes)):
        raise ValueError("station_keys must contain station metadata keys")
    station_keys = tuple(station_keys)
    if not station_keys or any(
        not isinstance(key, str) or not key.strip() for key in station_keys
    ):
        raise ValueError("station_keys must contain station metadata keys")
    identities, owners = {}, {}
    for e, event in enumerate(events):
        if event.dead():
            continue
        ensemble_id = _identity(event, event_key)
        event_id = ensemble_id
        for j, member in enumerate(event.member):
            if member.dead():
                continue
            owner = _identity(member, event_key)
            if owner is None and not member.is_defined(event_key):
                owner = ensemble_id
            if owner is None:
                continue  # Native event QC records the rejected member.
            if event_id is None:
                event_id = owner
            elif event_id != owner:
                raise ValueError("each coda ensemble must contain one event identity")
            station = tuple(_identity(member, key) for key in station_keys)
            identities[e, j] = (owner, station)
        if event_id is not None and owners.setdefault(event_id, e) != e:
            raise ValueError("each coda event identity must occur in one ensemble")
    return options, station_keys, identities


def _event_coordinates(members):
    """Project available station metadata onto one event's east/north plane."""
    locations = np.full((len(members), 2), np.nan)
    for i, member in enumerate(members):
        for lat_key, lon_key in (("site_lat", "site_lon"), ("lat", "lon")):
            if not (member.is_defined(lat_key) and member.is_defined(lon_key)):
                continue
            try:
                lat, lon = float(member[lat_key]), float(member[lon_key])
            except (TypeError, ValueError):
                continue
            if np.isfinite(lat) and abs(lat) <= 90.0 and np.isfinite(lon):
                locations[i] = lat, lon
                break
    good = np.isfinite(locations).all(axis=1)
    if good.any():
        lat, lon = np.deg2rad(locations[good]).T
        xyz = np.stack(
            (np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)), axis=1
        )
        center = xyz.mean(axis=0)
        a = np.arctan2(center[2], np.hypot(*center[:2]))
        b = np.arctan2(center[1], center[0])
        east = [-np.sin(b), np.cos(b), 0.0]
        north = [-np.sin(a) * np.cos(b), -np.sin(a) * np.sin(b), np.cos(a)]
        locations[good] = 6371.0 * (xyz @ np.array([east, north]).T)
    return locations


def _joint_event_options(events, joint_options):
    if not isinstance(joint_options, Mapping):
        raise TypeError("joint_options must be a mapping")
    options = dict(joint_options)
    if {"valid", "band_hz", "longitudinal_spikes"} & options.keys():
        raise ValueError(
            "joint fit supplies native lag validity, effective bands and L coefficients"
        )
    coords = options.pop("coordinates_km", None)
    if coords is None:
        return options, [None] * len(events)
    coords = tuple(np.asarray(x, dtype=float) for x in coords)
    if len(coords) != len(events) or any(
        xy.shape != (len(event.member), 2) or not np.isfinite(xy).all()
        for event, xy in zip(events, coords)
    ):
        raise ValueError(
            "coordinates_km requires one finite (member count, 2) array per event"
        )
    return options, coords


def _joint_event_fit(ctx, weighted_sv, weighted_l, coords, options):
    from .rf_joint_fit import fit_event_wavefield

    prep = ctx["prepared"]
    prepared_indices = {int(index): i for i, index in enumerate(prep["indices"])}
    indices = np.asarray(list(ctx["lag_times"]), dtype=int)
    if not len(indices):
        return {}, dict(status="no_live_rf", indices=indices)
    rows = [prepared_indices[index] for index in indices]
    xy = (
        _event_coordinates([prep["ensemble"].member[i] for i in rows])
        if coords is None
        else coords[indices]
    )
    have_geometry = np.isfinite(xy).all(axis=1)
    missing = indices[~have_geometry]
    rows = np.asarray(rows, dtype=int)[have_geometry]
    indices = indices[have_geometry]
    if not len(indices):
        return {}, dict(
            status="insufficient_aperture", indices=indices, missing_geometry=missing
        )
    raw_rows = [weighted_sv.get(j, ctx["sparse_sv"][j]) for j in indices]
    dt, t0 = prep["dt"], float(prep["t0"][rows[0]])
    sv, wavelets = prep["sv"][rows], prep["wavelets"][rows]
    clock = t0 + dt * np.arange(sv.shape[1])
    atol = dt * 1e-6
    valid = []
    for j, (spikes, spike_t0) in zip(indices, raw_rows, strict=True):
        lag = ctx["lag_times"][j]
        keep = np.isfinite(lag)
        if (
            len(spikes) != len(clock)
            or len(lag) != len(clock)
            or not np.isclose(spike_t0, t0, atol=atol, rtol=0)
            or not np.allclose(lag[keep], clock[keep], atol=atol, rtol=0)
        ):
            raise ValueError(
                "joint fit requires the native RF and analysis lag on the P-relative data clock"
            )
        valid.append(keep)
    if (
        sv.shape != wavelets.shape
        or not np.allclose(prep["t0"][rows], t0, atol=atol, rtol=0)
        or not np.allclose(prep["wavelet_t0"][rows], t0, atol=atol, rtol=0)
    ):
        raise ValueError("joint fit requires identical local L and SV analysis clocks")
    saved = np.stack([spikes for spikes, _ in raw_rows])
    band_reports = prep.get("effective_band", {})
    band_hz = np.array(
        [
            (
                (report["low_hz"], report["high_hz"])
                if (report := band_reports.get(j))
                else (0.0, 0.5 / dt)
            )
            for j in indices
        ]
    )
    fit = fit_event_wavefield(
        sv,
        wavelets,
        saved,
        xy[have_geometry],
        dt,
        t0,
        valid=np.asarray(valid),
        band_hz=band_hz,
        longitudinal_spikes=np.stack(
            [weighted_l.get(j, ctx["sparse_l"][j]) for j in indices]
        ),
        **options,
    )
    report = dict(fit["diagnostics"], indices=indices, missing_geometry=missing)
    report.update(
        dt=dt, t0=t0, slope=fit["slope"], incident=fit["incident"], path=fit["path"]
    )
    updates = {}
    if report["status"] == "ok":
        for j, initial, revised in zip(indices, saved, fit["spikes"], strict=True):
            if np.any(initial != revised):
                updates[j] = (initial, revised)
    return updates, report


def _joint_render_sv(rf, saved, changed, shaping):
    if shaping is None:
        np.asarray(rf.data)[1] = changed
        return
    zero = shaping.sample_number(0.0)
    update = np.convolve(changed - saved, np.asarray(shaping.data))
    np.asarray(rf.data)[1] += update[zero : zero + rf.npts]


def RFdecon_group_sparse_events(
    ensembles,
    ray_tables=None,
    *,
    spatial_options=None,
    coda_options=None,
    joint_options=None,
    **event_options,
):
    """Apply optional cross-event regularization to native group-sparse RFs.

    Supply one native SeismogramEnsemble and one station-keyed PsRayTable
    per event. Task boundaries can follow independent Dask tiles or
    validation folds. Each event uses the RFdecon_event preprocessing
    options passed as keyword arguments. Its own L wavelet, all three
    components and the original native time-lag dictionary enter both fits.

    Use spatial_options to configure nonoverlapping frequency bands in Hz,
    minimum other-event fold (min_events), signed evidence cutoff (threshold),
    shear_speed_km_s and maximum relative perturbation (coherence_strength).
    Set coherence_strength=0 for the local control. An optional Boolean
    band_support matrix follows the flattened original input order, before
    quality control. Effective passband reports, when present, also limit
    the evidence to supported bands. For observed Fresnel evidence,
    optional directions, source_families and splits label the
    input ensembles. Donors must share the target split and differ from
    the target in direction and source family. At least min_events
    eligible events must support the local polarity within its
    band-dependent conversion-point neighborhood.
    For wave-equation derivatives, pass a SensitivityKernelTile as
    sensitivity_kernel. This uses signed innovations relative to a
    supplied reference RF measurement. For
    independently modeled RFs, pass a HeldOutRFModel as model_prediction
    instead. Its training events must be disjoint from all live targets
    and its per-sample event count must reach min_events. Agreement is
    tapered continuously at small local innovations in noise units.
    Supply reference_rf and phase_depths together on the model for
    displaced phases. Windowed forecast power and residual reduction
    above the noise variance gate a discount at the signed arrival.

    Set gid_options["gid_parameters"]["group_sparse_noise_covariance"]
    to True to fit the SH/SV residuals with the station's pre-P spectral
    precision in both solves. This requires penalized group-sparse output.

    Pass joint_options={} to fit a within-event wavefield correction after
    the local and optional spatial/coda fits. This perturbs only the SV
    coefficients using each receiver's local L and the native lag grid.
    It requires matched SV, L and RF windows. Coordinates come from
    site_lat/site_lon, then lat/lon, or from coordinates_km with one
    (original member count, 2) east/north array per input ensemble.
    Missing geometry uses the native RF. The wavefield diagnostics list
    gives the original member indices and unshaped spectral slopes for
    the fitted stations. Independent event tiles can map over Dask workers.

    For joint conversion and P-synchronous coda weighting, pass coda_options
    with directions, source_families and splits in ensemble order. Donors
    share the target split and differ in direction, source family and
    station. The coda estimate uses distant witnesses from the same event.
    Each witness is tested against its predicted conversion time using
    the normalized autocorrelation of its own L in the same band.
    Coincident templates provide no independent path evidence.
    FrequencyDomainGID is required. Choose either coda_options or spatial_options.
    Set return_spike_bands=True in coda_options with gid_output="spikes"
    for per-station spike_bands diagnostics. Rows follow sample_index
    and columns follow bands_hz. Missing evidence is NaN.

    Pass gid_output="spikes" to return unshaped coefficients in both the
    local and spatial solutions, including any local fallbacks.
    Outputs include local_ensembles and ensembles on identical input indices
    (event position, original member index). Unavailable rays and unsupported
    lags use unity weights. The weighted fit shares the local global lambda
    rule. Displaced-phase evidence only discounts supported arrivals.
    Coda weighting can raise or lower local penalties. The original Fresnel
    and kernel options preserve the mean relative penalty.
    If the weighted solve fails, the local trace is returned and labeled
    in RF_spatial_group_sparse and diagnostics.
    """
    events = list(ensembles)
    if not events:
        raise ValueError("supply at least one event ensemble")
    if ray_tables is None:
        if (
            joint_options is None
            or coda_options is not None
            or spatial_options is not None
        ):
            raise ValueError("supply one PsRayTable per event ensemble")
        tables, depth = [None] * len(events), None
    else:
        tables = list(ray_tables)
        if len(events) != len(tables) or not all(
            isinstance(t, PsRayTable) for t in tables
        ):
            raise ValueError("supply one PsRayTable per event ensemble")
        depth = _depth_grid(tables[0])
        if depth[-1] >= 6371.0 or any(
            not np.array_equal(_depth_grid(t), depth) for t in tables[1:]
        ):
            raise ValueError("all rays must share increasing depths below 6371 km")
    if coda_options is not None and spatial_options is not None:
        raise ValueError("choose coda_options or spatial_options")
    if joint_options is not None:
        joint_options, coordinates = _joint_event_options(events, joint_options)
        if event_options.get("preprocessing") not in (None, "matched"):
            raise ValueError("joint fit requires matched preprocessing")
        event_options["preprocessing"] = "matched"
    options = dict(spatial_options or {})
    kernel = options.get("sensitivity_kernel")
    model = options.get("model_prediction")
    if kernel is not None and model is not None:
        raise ValueError("choose sensitivity_kernel or model_prediction")
    if kernel is not None and not isinstance(kernel, SensitivityKernelTile):
        raise TypeError("sensitivity_kernel must be a SensitivityKernelTile")
    if model is not None and not isinstance(model, HeldOutRFModel):
        raise TypeError("model_prediction must be a HeldOutRFModel")
    fold_keys = ("directions", "source_families", "splits")
    if any(key in options for key in fold_keys):
        if kernel is not None or model is not None:
            raise ValueError("fold labels require observed Fresnel evidence")
        folds = []
        for key in fold_keys:
            values = options.pop(key, None)
            if isinstance(values, (str, bytes)) or values is None:
                raise ValueError(f"spatial_options requires one {key} label per event")
            try:
                values = tuple(values)
            except TypeError as error:
                raise ValueError(
                    f"spatial_options requires one {key} label per event"
                ) from error
            if len(values) != len(events):
                raise ValueError(f"spatial_options requires one {key} label per event")
            folds.append(_ordered_fold_codes(values))
        options["donor_folds"] = tuple(folds)
    tile = model if model is not None else kernel
    identities = None
    if tile is not None:
        identities = tuple(
            (
                None
                if member.dead() or not all(member.is_defined(k) for k in table.keys)
                else tuple(member[k] for k in table.keys)
            )
            for ensemble, table in zip(events, tables, strict=True)
            for member in ensemble.member
        )
        options.setdefault("bands", tile.bands)
    event_key = event_options.get("event_key", "source_id")
    if coda_options is not None:
        coda_options, station_keys, coda_identity = _coda_configuration(
            events,
            coda_options,
            event_key,
            event_options.get("station_keys", ("net", "sta")),
        )
        event_options["station_keys"] = station_keys
        collect = coda_options.get("return_spike_bands", False)
        if not isinstance(collect, bool) or (
            collect and event_options.get("gid_output") != "spikes"
        ):
            raise ValueError(
                'return_spike_bands requires a Boolean and gid_output="spikes" when enabled'
            )
    if model is not None:
        target_events = set()
        all_lags = np.full((len(identities), len(depth)), np.nan)
        i = 0
        for event, table in zip(events, tables, strict=True):
            owner = _identity(event, event_key)
            if not event.dead() and owner is not None:
                target_events.add(owner)
            for member in event.member:
                if not member.dead():
                    owner = _identity(member, event_key)
                    if owner is None:
                        raise ValueError(
                            "every live model prediction target requires an event ID"
                        )
                    target_events.add(owner)
                    ray = _native_ray(table, member)
                    if ray is not None:
                        all_lags[i] = ray[0]
                i += 1
        options["model_prediction"] = model.prepare(
            identities, options["bands"], depth, all_lags, target_events
        )
    local, joint, contexts, rows, mapped, rejected = [], [], [], [], [], []
    clocks, owners = set(), {}
    offset = 0
    for e, (event, table) in enumerate(zip(events, tables, strict=True)):
        ctx = (
            {"capture_sparse_sv": True}
            if coda_options is not None or joint_options is not None
            else {}
        )
        if joint_options is not None:
            ctx["capture_sparse_l"] = True
        baseline = RFdecon_event(
            event,
            method="group_sparse",
            source="local",
            _native_context=ctx,
            **event_options,
        )
        contexts.append(ctx)
        local.append(baseline["ensemble"])
        joint.append(
            SeismogramEnsemble(Metadata(baseline["ensemble"]), len(baseline["indices"]))
        )
        rejected.extend(dict(event_index=e, **r) for r in baseline["rejected"])
        prep = ctx["prepared"]
        valid = set(baseline["indices"])
        for i, j in enumerate(prep["indices"]):
            if j not in valid:
                continue
            j = int(j)
            mapped.append((e, j))
            member = prep["ensemble"].member[i]
            owner = _identity(member, event_key)
            if owners.setdefault(owner, e) != e:
                raise ValueError("each event identity must occur in one input ensemble")
            ray = None if table is None else _native_ray(table, member)
            if ray is not None:
                clocks.add(prep["dt"])
                report = prep.get("effective_band", {}).get(j)
                if coda_options is None:
                    rows.append(
                        (e, j, offset + j, ray, prep, i, ctx["lag_times"][j], report)
                    )
                else:
                    station = tuple(_identity(member, key) for key in station_keys)
                    if coda_identity.get((e, j)) != (owner, station):
                        raise ValueError(
                            "coda preparation changed the event or station identity"
                        )
                    if j not in ctx["sparse_sv"]:
                        raise ValueError(
                            "missing native SV coefficients for an accepted coda row"
                        )
                    spikes, spike_t0 = ctx["sparse_sv"][j]
                    rows.append(
                        dict(
                            event_index=e,
                            event_id=owner,
                            index=j,
                            prepared_index=i,
                            prep=prep,
                            clock=ctx["lag_times"][j],
                            ray=ray,
                            station=station,
                            spikes=spikes,
                            spike_t0=spike_t0,
                            band=report,
                        )
                    )
        offset += len(event.member)
    if len(clocks) > 1:
        raise ValueError("spatial coherence requires one common sample interval")
    dt = next(iter(clocks), 1.0)
    coda_reports = {}
    if depth is None:
        scales, keys = [], []
    elif coda_options is None:
        scales = _native_penalties(
            rows, depth, dt, offset, identities=identities, **options
        )
        keys = [(row[0], row[1]) for row in rows]
    else:
        from .rf_coda import coda_penalties, spike_band_evidence

        scales, coda_diagnostics = coda_penalties(rows, depth, dt, **coda_options)
        keys = [(row["event_index"], row["index"]) for row in rows]
        coda_reports = dict(zip(keys, coda_diagnostics, strict=True))
    by_event = defaultdict(dict)
    for scale, (e, j) in zip(scales, keys, strict=coda_options is not None):
        if np.any(scale != 1.0):
            by_event[e][j] = scale
    records, wavefield = [], []
    for e, ctx in enumerate(contexts):
        prep, weights = ctx["prepared"], by_event[e]
        station_ids = ctx["lag_times"]
        weighted = {}
        weighted_sv, weighted_l = {}, {}
        if weights:
            use = [i for i, j in enumerate(prep["indices"]) if j in weights]
            weighted = {
                row["index"]: (rf, row)
                for rf, row in _native_event_rows(
                    [prep["ensemble"].member[i] for i in use],
                    prep["indices"][use],
                    None,
                    None,
                    prep["dt"],
                    ctx["processor"],
                    ctx["retry_processor"],
                    "group_sparse_max_iterations",
                    lag_scales=weights,
                    sparse_sv=weighted_sv if joint_options is not None else None,
                    sparse_l=weighted_l if joint_options is not None else None,
                    gid_output=event_options.get("gid_output", "shaped"),
                )
            }
        updates, shaping = {}, None
        if joint_options is not None:
            updates, event_fit = _joint_event_fit(
                ctx, weighted_sv, weighted_l, coordinates[e], joint_options
            )
            wavefield.append(dict(event_index=e, **event_fit))
            missing_geometry = set(event_fit.get("missing_geometry", ()))
            if updates and event_options.get("gid_output", "shaped") == "shaped":
                shaping = ctx["processor"].output_shaping_wavelet()
        for index, baseline in zip(station_ids, local[e].member, strict=True):
            rf, row = weighted.get(index, (None, {"status": "unity"}))
            report = dict(event_index=e, index=index, status=row["status"])
            if kernel is not None:
                report["evidence"] = "sensitivity_kernel"
            elif model is not None:
                report["evidence"] = "model_prediction"
            elif coda_options is not None:
                report["evidence"] = "coda"
                if (e, index) in coda_reports:
                    report["coda"] = coda_reports[e, index]
            if index in weights:
                measure = weights[index]
                report.update(
                    min_scale=float(measure.min()), max_scale=float(measure.max())
                )
            if rf is None:
                rf = Seismogram(baseline)
                if index in weights:
                    report["fallback_local"] = True
            if baseline.is_defined("RF_effective_band"):
                rf["RF_effective_band"] = baseline["RF_effective_band"]
            if joint_options is not None:
                if index in updates:
                    _joint_render_sv(rf, *updates[index], shaping)
                report["wavefield_adjusted"] = index in updates
                report["wavefield_status"] = (
                    "unavailable_geometry"
                    if index in missing_geometry
                    else event_fit["status"]
                )
            if coda_options is not None and "coda" in report:
                profiles = report["coda"].pop("_profiles", None)
                if profiles is not None:
                    row["spike_bands"] = spike_band_evidence(rf, profiles)
            rf["RF_spatial_group_sparse"] = report
            records.append({**row, **report})
            joint[e].member.append(rf)
        if station_ids:
            joint[e].set_live()
    return dict(
        status="ok" if mapped else "no_live_rf",
        ensembles=joint,
        local_ensembles=local,
        indices=np.asarray(mapped, dtype=int).reshape(-1, 2),
        rejected=rejected,
        diagnostics=dict(
            stations=records,
            **({"wavefield": wavefield} if joint_options is not None else {}),
        ),
    )


def _ns_donor_samples(spikes, member, event_key, station_keys, clock=None):
    """Read an archived native GS SV coefficient trace on the exact output clock."""
    if not isinstance(spikes, (Seismogram, TimeSeries)) or spikes.dead():
        raise ValueError("a donor must be a live SV TimeSeries or Seismogram")
    if (
        _identity(spikes, event_key) != _identity(member, event_key)
        or any(_identity(spikes, key) != _identity(member, key) for key in station_keys)
        or (spikes.is_defined("RF_gid_output") and spikes["RF_gid_output"] != "spikes")
    ):
        raise ValueError(
            "donor identity or spike representation differs from its input"
        )
    if not spikes.time_is_relative() or not np.isfinite([spikes.dt, spikes.t0]).all():
        raise ValueError("donor spikes must carry a finite P-relative clock")
    if clock is not None:
        dt, t0, npts = clock
        if spikes.dt != dt or spikes.npts != npts or abs(spikes.t0 - t0) > dt * 1e-6:
            raise ValueError(
                "donor spikes must use the prepared P-relative output clock"
            )
    if spikes.dt <= 0 or spikes.npts <= 0:
        raise ValueError("donor spikes must use the prepared P-relative output clock")
    data = np.asarray(spikes.data)
    data = data if isinstance(spikes, TimeSeries) else data[1]
    if not np.isfinite(data).all():
        raise ValueError("donor spikes must be finite")
    return data


def _ns_fold_groups(rows, directions, families, splits):
    """Build disjoint donor/receiver votes, grouped by source family."""
    events = np.asarray([row["event_index"] for row in rows], dtype=int)
    direction, family, split = (x[events] for x in (directions, families, splits))
    has_spikes = np.asarray([row["spikes"] is not None for row in rows], dtype=bool)
    groups = []
    for image_split in np.unique(split):
        in_split = split == image_split
        for source_family in np.unique(family[in_split & has_spikes]):
            same_family = family == source_family
            for azimuth in np.unique(direction[in_split & ~same_family]):
                donor = np.flatnonzero(
                    in_split & same_family & (direction != azimuth) & has_spikes
                )
                target = np.flatnonzero(
                    in_split & ~same_family & (direction == azimuth)
                )
                if donor.size and target.size:
                    groups.append((donor, target))
    return groups


def _ns_donor_forecast(scores, lats, lons, depths, radius, groups, station, minimum):
    """Stack nearby donors in held direction folds, with one vote per source family."""
    result = np.full_like(scores, np.nan)
    for z, depth in enumerate(depths):
        lat, lon = np.deg2rad(lats[:, z]), np.deg2rad(lons[:, z])
        xyz = (6371.0 - depth) * np.column_stack(
            (np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat))
        )
        located = np.isfinite(xyz).all(axis=1)
        score = scores[:, :, z]
        shape = score.shape
        numerator, weight_sq = np.zeros(shape), np.zeros(shape)
        distinct = np.zeros(shape, dtype=int)
        # A receiver votes once per band and target, even across source families.
        station_seen = np.zeros((*shape, station.max() // 8 + 1), dtype=np.uint8)
        band_index = np.arange(shape[1])
        for donor_rows, target_rows in groups:
            source = donor_rows[
                located[donor_rows] & np.isfinite(score[donor_rows]).any(axis=1)
            ]
            target = target_rows[located[target_rows]]
            if not len(source) or not len(target):
                continue
            k = min(5, len(source))
            distances, nearest = cKDTree(xyz[source]).query(
                xyz[target],
                k=list(range(1, k + 1)),
                distance_upper_bound=radius[:, z].max(),
            )
            donor = source[np.minimum(nearest, len(source) - 1)]
            ratio = distances[:, :, None] / radius[None, None, :, z]
            values = score[donor]
            donor_station = station[donor]
            byte = donor_station[:, :, None] // 8
            bit = (1 << (donor_station[:, :, None] % 8)).astype(np.uint8)
            seen = (
                station_seen[target[:, None, None], band_index[None, None, :], byte]
                & bit
            )
            available = (
                (ratio <= 1.0)
                & np.isfinite(values)
                & (seen == 0)
                & (donor_station != station[target, None])[:, :, None]
            )
            closest = np.argmax(available, axis=1)[:, None, :]
            valid = available.any(axis=1)
            value = np.take_along_axis(values, closest, axis=1)[:, 0, :]
            distance = np.take_along_axis(ratio, closest, axis=1)[:, 0, :]
            voters = station[donor[np.arange(len(target))[:, None], closest[:, 0, :]]]
            weight = np.where(valid, np.exp(-2.0 * distance**2), 0.0)
            numerator[target] += weight * np.clip(
                np.where(valid, value, 0.0), -8.0, 8.0
            )
            weight_sq[target] += weight**2
            r, b = np.nonzero(valid)
            used = voters[r, b]
            station_seen[target[r], b, used // 8] |= (1 << (used % 8)).astype(np.uint8)
            distinct[target] += valid
        np.divide(
            numerator,
            np.sqrt(weight_sq),
            out=result[:, :, z],
            where=(distinct >= minimum) & (weight_sq > 0.0),
        )
    return result


def _band_projections(rows, depth, dt, edges, correlations=None):
    filters = [butter(2, edge, "bandpass", fs=1.0 / dt, output="sos") for edge in edges]
    local = np.full((len(rows), len(edges), len(depth)), np.nan)
    vote = np.full_like(local, np.nan)
    for i, row in enumerate(rows):
        prep, j, ray, clock = (
            row[k] for k in ("prep", "prepared_index", "ray", "clock")
        )
        valid = clock[np.isfinite(clock)]
        if not len(valid):
            continue
        t0, w0 = prep["t0"][j], prep["wavelet_t0"][j]
        y, wavelet, noise = (
            _filtered(prep[k][j : j + 1], filters)[0]
            for k in ("sv", "wavelets", "sv_noise")
        )
        match, noise_scale = _matched(y, wavelet, noise, ray[0], dt, t0, w0)
        observed = match(y)
        observed[:, (ray[0] < valid[0]) | (ray[0] > valid[-1])] = np.nan
        report = row["band"]
        if report is not None:
            observed[
                (edges[:, 0] < report["low_hz"]) | (edges[:, 1] > report["high_hz"])
            ] = np.nan
        local[i] = observed
        spikes = row["spikes"]
        if spikes is not None:
            samples = (ray[0] - row["spike_t0"]) / dt
            # Predict the same band-limited matched observable from each donor's
            # own L and spikes. A unit spike translates the L autocorrelation.
            source_corr = fftconvolve(wavelet, wavelet[:, ::-1], axes=-1)
            if correlations is not None:
                positive = source_corr[:, wavelet.shape[1] - 1 :]
                power = positive[:, :1]
                correlations[i] = np.divide(
                    positive, power, out=np.zeros_like(positive), where=power > 0
                )
            projection = fftconvolve(
                np.broadcast_to(spikes, (len(edges), spikes.size)),
                source_corr,
                axes=-1,
                mode="same",
            )
            signed = np.stack(
                [
                    np.interp(
                        samples,
                        np.arange(spikes.size),
                        values,
                        left=np.nan,
                        right=np.nan,
                    )
                    for values in projection
                ]
            )
            with np.errstate(over="ignore", invalid="ignore"):
                predicted = np.clip(signed / noise_scale[:, None], -8.0, 8.0)
            vote[i] = np.where(
                np.isfinite(observed) & np.isfinite(predicted),
                np.sign(predicted)
                * np.clip(np.sign(predicted) * observed, 0, abs(predicted)),
                np.nan,
            )
    return local, vote


def _ns_signed_support(
    rows,
    depth,
    dt,
    groups,
    stations,
    *,
    bands=((0.045, 0.085), (0.085, 0.14), (0.14, 0.22)),
    coherence_strength=0.5,
    shear_speed_km_s=5.0,
    min_events=2,
    threshold=3.0,
):
    edges = np.asarray(bands, dtype=float)
    if (
        edges.ndim != 2
        or edges.shape[1] != 2
        or not len(edges)
        or not np.isfinite(edges).all()
        or np.any(edges[:, 0] <= 0.0)
        or np.any(edges[:, 0] >= edges[:, 1])
        or np.any(edges[1:, 0] < edges[:-1, 1])
        or np.any(edges[:, 1] >= 0.5 / dt)
    ):
        raise ValueError("bands must be ordered, disjoint, and strictly below Nyquist")
    if (
        not np.isfinite([coherence_strength, shear_speed_km_s, threshold]).all()
        or not 0 <= coherence_strength < 1
        or shear_speed_km_s <= 0.0
        or threshold <= 0.0
        or isinstance(min_events, bool)
        or not isinstance(min_events, Integral)
        or min_events < 2
    ):
        raise ValueError("invalid NS-GID spatial support settings")
    if len(groups) < min_events or not coherence_strength:
        return {}
    lags, lat, lon = np.asarray([r["ray"] for r in rows]).transpose(1, 0, 2)
    local, vote = _band_projections(rows, depth, dt, edges)
    radius = fresnel_radius(
        depth[None, :], np.sqrt(edges.prod(axis=1))[:, None], shear_speed_km_s
    )
    forecast = _ns_donor_forecast(
        vote, lat, lon, depth, radius, groups, stations, min_events
    )
    available = np.isfinite(local) & np.isfinite(forecast)
    agree = (
        _signed_agreement(local, forecast, threshold)
        * abs(local)
        / np.hypot(1.0, local)
    )
    support = np.divide(
        np.where(available, np.sign(local) * agree, 0.0).sum(axis=1),
        np.maximum(available.sum(axis=1), 1),
    )
    result = {}
    for row, lag, value, usable in zip(rows, lags, support, available, strict=True):
        # A sign change crosses zero between valid samples. A missing sample
        # breaks interpolation altogether, leaving the native lag neutral.
        evidence, _ = _native_evidence_grid(
            lag, value, usable.any(axis=0), row["clock"]
        )
        if np.any(evidence):
            result[row["event_index"], row["index"]] = coherence_strength * evidence
    return result


def _ordered_fold_codes(values):
    """Rank finite real labels numerically, then nonempty text lexically."""

    def sortable(value):
        if isinstance(value, str) and value.strip():
            return 1, value
        if isinstance(value, (bool, np.bool_)) or not isinstance(value, Real):
            raise ValueError("fold labels require finite numbers or nonempty strings")
        if isinstance(value, Integral):
            return 0, int(value)
        if not isfinite(value):
            raise ValueError("fold labels require finite numbers or nonempty strings")
        return 0, value

    keys = [sortable(value) for value in values]
    rank = {key: i for i, key in enumerate(sorted(set(keys)))}
    return np.asarray([rank[key] for key in keys], dtype=int)


def RFdecon_ns_gid_events(
    ensembles,
    ray_tables,
    *,
    directions,
    source_families,
    splits,
    donor_spikes,
    spatial_options=None,
    **event_options,
):
    """Resume native NS-GID with independently supported candidate lags.

    Each event needs its native ensemble, PsRayTable, and a direction, source
    family and image-split label. Donors must be from the same image split
    and a different direction, source family and station. One nearby donor
    per family votes in each band, with at least two distinct stations.
    Tile and submit to Dask within a split to bound data dependencies.

    donor_spikes follows ensemble order. Each mapping associates an original
    member index with its independently fitted, unshaped local group-sparse
    SV TimeSeries or three-component Seismogram. Omit unavailable donors.
    The event, station and P-relative output clock must match the input.
    Donor coefficients supply band-dependent signed evidence only. The
    receiver's own L component and signed SV support control the resumed solve,
    on its original dictionary. No specific target horizons are required.

    The returned keys match RFdecon_group_sparse_events. A valid local
    zero-output station can enter only through successful supported recovery.
    """
    events, tables, supplied = list(ensembles), list(ray_tables), list(donor_spikes)
    labels = [tuple(values) for values in (directions, source_families, splits)]
    if (
        not events
        or not len(events) == len(tables) == len(supplied)
        or not all(len(values) == len(events) for values in labels)
        or not all(isinstance(table, PsRayTable) for table in tables)
    ):
        raise ValueError("each event requires one ray table, donor map and fold labels")
    direction, family, split = (_ordered_fold_codes(values) for values in labels)
    depth = _depth_grid(tables[0])
    if depth[-1] >= 6371.0 or any(
        not np.array_equal(_depth_grid(table), depth) for table in tables[1:]
    ):
        raise ValueError("all rays must share increasing depths below 6371 km")
    event_key = event_options.get("event_key", "source_id")
    station_keys = tuple(event_options.get("station_keys", ("net", "sta")))
    owners, station_codes = {}, {}
    local, contexts, rows, rejects = [], [], [], []
    for e, (event, table, donors) in enumerate(
        zip(events, tables, supplied, strict=True)
    ):
        if not isinstance(donors, Mapping):
            raise TypeError("each donor map is keyed by original input member index")
        if any(
            not isinstance(j, Integral)
            or isinstance(j, bool)
            or not 0 <= j < len(event.member)
            for j in donors
        ):
            raise ValueError("donor indices must be valid original member indices")
        station_ids, event_ids = set(), set()
        for j, member in enumerate(event.member):
            if member.dead():
                if j in donors:
                    raise ValueError("a dead input cannot supply donor spikes")
                continue
            owner = _identity(member, event_key)
            station = tuple(_identity(member, k) for k in station_keys)
            if owner is None or owners.setdefault(owner, e) != e:
                raise ValueError("each event identity must occur in one input ensemble")
            if None in station or station in station_ids:
                raise ValueError(
                    "each live input requires a unique station within its event"
                )
            station_ids.add(station)
            event_ids.add(owner)
            if j in donors:
                _ns_donor_samples(donors[j], member, event_key, station_keys)
        if len(event_ids) > 1:
            raise ValueError("each input ensemble must contain one event identity")
        context = {}
        baseline = RFdecon_event(
            event,
            method="ns_gid",
            source="local",
            _native_context=context,
            **event_options,
        )
        local.append(baseline)
        contexts.append(context)
        rejects.extend(dict(event_index=e, **row) for row in baseline["rejected"])
        prep = context["prepared"]
        output_clocks = {
            int(j): (rf.dt, rf.t0, rf.npts)
            for j, rf in zip(
                baseline["indices"], baseline["ensemble"].member, strict=True
            )
        }
        output_clocks.update(
            (r["index"], r["output_clock"])
            for r in baseline["diagnostics"].get("stations", [])
            if "output_clock" in r
        )
        # Accepted local traces and valid zero outputs are both eligible for recovery.
        for i, index in enumerate(prep["indices"]):
            j = int(index)
            if j not in context["lag_times"]:
                continue
            member = prep["ensemble"].member[i]
            ray = _native_ray(table, member)
            if ray is None:
                continue
            station = tuple(_identity(member, k) for k in station_keys)
            code = station_codes.setdefault(station, len(station_codes))
            dt, t0, npts = output_clocks[j]
            spikes = None
            if j in donors:
                spikes = _ns_donor_samples(
                    donors[j], member, event_key, station_keys, (dt, t0, npts)
                )
            rows.append(
                dict(
                    event_index=e,
                    index=j,
                    prepared_index=i,
                    prep=prep,
                    clock=context["lag_times"][j],
                    band=prep.get("effective_band", {}).get(j),
                    ray=ray,
                    station=code,
                    # Event ID and station identity break equal-distance tree ties
                    # consistently under event and station gather permutations.
                    sort_key=(str(_identity(member, event_key)), repr(station)),
                    spikes=spikes,
                    spike_t0=t0,
                )
            )
    rows.sort(key=lambda row: row["sort_key"])
    intervals = {r["prep"]["dt"] for r in rows}
    if len(intervals) > 1:
        raise ValueError("spatial coherence requires one common sample interval")
    groups = _ns_fold_groups(rows, direction, family, split)
    scales = _ns_signed_support(
        rows,
        depth,
        next(iter(intervals), 1.0),
        groups,
        np.asarray([r["station"] for r in rows], dtype=int),
        **(spatial_options or {}),
    )
    joint, mapped, diagnostics, rescued = [], [], [], set()
    for e, (baseline, context) in enumerate(zip(local, contexts, strict=True)):
        prep = context["prepared"]
        original = dict(
            zip(baseline["indices"], baseline["ensemble"].member, strict=True)
        )
        output = SeismogramEnsemble(Metadata(baseline["ensemble"]), len(original))
        weights = {j: s for (owner, j), s in scales.items() if owner == e}
        use = [i for i, j in enumerate(prep["indices"]) if j in weights]
        weighted = dict()
        if use:
            for rf, row in _native_event_rows(
                [prep["ensemble"].member[i] for i in use],
                prep["indices"][use],
                None,
                None,
                prep["dt"],
                context["processor"],
                context["retry_processor"],
                "max_iterations",
                lag_scales=weights,
                ns_gid=True,
                gid_output=event_options.get("gid_output", "shaped"),
            ):
                weighted[row["index"]] = (rf, row)
        for index in sorted(original.keys() | weighted.keys()):
            j = int(index)
            rf, row = weighted.get(j, (None, {"status": "unity"}))
            report = dict(event_index=e, index=j, status=row["status"])
            if j in weights:
                report["min_scale"] = 1.0 - float(np.max(np.abs(weights[j])))
                report["fallback_local"] = rf is None and j in original
            diagnostics.append({**row, **report})
            if rf is None:
                if j not in original:
                    continue
                rf = Seismogram(original[j])
            elif j not in original:
                rescued.add((e, j))
            band = prep.get("effective_band", {}).get(j)
            if band is not None:
                rf["RF_effective_band"] = band
            rf["RF_spatial_ns_gid"] = report
            mapped.append((e, j))
            output.member.append(rf)
        if len(output.member):
            output.set_live()
        joint.append(output)
    return dict(
        status="ok" if mapped else "no_live_rf",
        ensembles=joint,
        local_ensembles=[r["ensemble"] for r in local],
        indices=np.asarray(mapped, dtype=int).reshape(-1, 2),
        rejected=[r for r in rejects if (r["event_index"], r["index"]) not in rescued],
        diagnostics=dict(stations=diagnostics),
    )
