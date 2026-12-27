"""Run Fresnel-scale receiver-function inversion on a tile of MsPASS events."""

from collections import defaultdict
from numbers import Integral

import numpy as np
from scipy.signal import butter, fftconvolve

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
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeSeriesEnsemble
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


def _native_penalty_grid(
    lag, agreement, available, native_clock, strength, *, center=True
):
    """Map contiguous evidence to the native lag clock."""
    scale = np.ones(native_clock.shape)
    covered = np.zeros(native_clock.shape, dtype=bool)
    evidence = np.zeros(native_clock.shape)
    # Interpolation is confined to contiguous runs with independent support.
    if np.any(available):
        samples = np.flatnonzero(available)
        for run in np.split(samples, np.flatnonzero(np.diff(samples) != 1) + 1):
            selected = (native_clock >= lag[run[0]]) & (native_clock <= lag[run[-1]])
            evidence[selected] = np.interp(
                native_clock[selected], lag[run], agreement[run]
            )
            covered |= selected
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
            evidence, lat, lon, depth, events, radius, np.ones(len(rows))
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


def RFdecon_group_sparse_events(
    ensembles, ray_tables, *, spatial_options=None, **event_options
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
    the evidence to supported bands. To use wave-equation derivatives, pass
    a SensitivityKernelTile as sensitivity_kernel. This uses signed
    innovations relative to a supplied reference RF measurement. For
    independently modeled RFs, pass a HeldOutRFModel as model_prediction
    instead. Its training events must be disjoint from all live targets
    and its per-sample event count must reach min_events. Agreement is
    tapered continuously at small local innovations in noise units.
    Supply reference_rf and phase_depths together on the model for
    displaced phases. Windowed forecast power and residual reduction
    above the noise variance gate a discount at the signed arrival.

    Pass gid_output="spikes" to return unshaped coefficients in both the
    local and spatial solutions, including any local fallbacks.
    Outputs include local_ensembles and ensembles on identical input indices
    (event position, original member index). Unavailable rays and unsupported
    lags use unity weights. The weighted fit shares the local global lambda
    rule. Displaced-phase evidence only discounts supported arrivals.
    The other spatial evidence paths preserve the mean relative penalty.
    If the weighted solve fails, the local trace is returned and labeled
    in RF_spatial_group_sparse and diagnostics.
    """
    events, tables = list(ensembles), list(ray_tables)
    if (
        not events
        or len(events) != len(tables)
        or not all(isinstance(t, PsRayTable) for t in tables)
    ):
        raise ValueError("supply one PsRayTable per event ensemble")
    depth = _depth_grid(tables[0])
    if depth[-1] >= 6371.0 or any(
        not np.array_equal(_depth_grid(t), depth) for t in tables[1:]
    ):
        raise ValueError("all rays must share increasing depths below 6371 km")
    options = dict(spatial_options or {})
    kernel = options.get("sensitivity_kernel")
    model = options.get("model_prediction")
    if kernel is not None and model is not None:
        raise ValueError("choose sensitivity_kernel or model_prediction")
    if kernel is not None and not isinstance(kernel, SensitivityKernelTile):
        raise TypeError("sensitivity_kernel must be a SensitivityKernelTile")
    if model is not None and not isinstance(model, HeldOutRFModel):
        raise TypeError("model_prediction must be a HeldOutRFModel")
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
        ctx = {}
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
            ray = _native_ray(table, member)
            if ray is not None:
                clocks.add(prep["dt"])
                report = prep.get("effective_band", {}).get(j)
                rows.append(
                    (e, j, offset + j, ray, prep, i, ctx["lag_times"][j], report)
                )
        offset += len(event.member)
    if len(clocks) > 1:
        raise ValueError("spatial coherence requires one common sample interval")
    scales = _native_penalties(
        rows, depth, next(iter(clocks), 1.0), offset, identities=identities, **options
    )
    by_event = defaultdict(dict)
    for scale, row in zip(scales, rows):
        if np.any(scale != 1.0):
            by_event[row[0]][row[1]] = scale
    records = []
    for e, ctx in enumerate(contexts):
        prep, weights = ctx["prepared"], by_event[e]
        station_ids = ctx["lag_times"]
        weighted = {}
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
                    gid_output=event_options.get("gid_output", "shaped"),
                )
            }
        for index, baseline in zip(station_ids, local[e].member, strict=True):
            rf, row = weighted.get(index, (None, {"status": "unity"}))
            report = dict(event_index=e, index=index, status=row["status"])
            if kernel is not None:
                report["evidence"] = "sensitivity_kernel"
            elif model is not None:
                report["evidence"] = "model_prediction"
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
        diagnostics=dict(stations=records),
    )
