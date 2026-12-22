"""Run Fresnel-scale receiver-function inversion on a tile of MsPASS events."""

import numpy as np

from mspasspy.algorithms.rf_event import _identity, prepare_rf_event
from mspasspy.algorithms.rf_fresnel import fresnel_deconvolve
from mspasspy.algorithms.rf_ps import PsRayTable
from mspasspy.algorithms.rf_spikes import _ricker, _ricker_scale
from mspasspy.ccore.algorithms.basic import _ExtractComponent
from mspasspy.ccore.seismic import TimeSeriesEnsemble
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
