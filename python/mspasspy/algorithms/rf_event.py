"""Prepare one event of preprocessed FST seismograms for array RF estimation."""

from collections import Counter
from collections.abc import Mapping
from hashlib import sha256
from math import isfinite
from numbers import Integral, Real

import numpy as np
from scipy.signal import butter, sosfiltfilt
from scipy.signal import detrend as detrend_samples

from mspasspy.algorithms.RFdeconProcessor import (
    RFdecon,
    RFdeconProcessor,
    _as_gid_timeseries,
    _find_pf_branch_line_range,
)
from mspasspy.algorithms.rf_array_decon import (
    array_deconvolution,
    estimate_array_penalties,
)
from mspasspy.algorithms.rf_array_wavelet import (
    estimate_array_wavelet_consensus,
    estimate_array_wavelets,
)
from mspasspy.algorithms.rf_bandwidth import (
    _band_report,
    _effective_band_config,
    estimate_rf_effective_band,
)
from mspasspy.algorithms.rf_incident import predict_prepared_incident
from mspasspy.algorithms.rf_p_detection import PDetectionConfig, _p_detection
from mspasspy.algorithms.rf_quality import _finite_real
from mspasspy.ccore.algorithms.basic import _ExtractComponent
from mspasspy.ccore.seismic import (
    DoubleVector,
    Seismogram,
    SeismogramEnsemble,
    TimeSeries,
    TimeSeriesEnsemble,
)
from mspasspy.ccore.utility import Metadata, MsPASSError, dmatrix


def _window(values, name):
    try:
        start, stop = values
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"{name} must contain two finite increasing endpoints"
        ) from exc
    if not (_finite_real(start) and _finite_real(stop) and start < stop):
        raise ValueError(f"{name} must contain two finite increasing endpoints")
    return float(start), float(stop)


def _key(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty metadata key")
    return value


def _identity(datum, key):
    if not datum.is_defined(key):
        return None
    value = datum[key]
    if value is None or isinstance(value, (bool, np.bool_)):
        return None
    if isinstance(value, str) and not value.strip():
        return None
    if isinstance(value, Real) and not _finite_real(value):
        return None
    try:
        hash(value)
    except TypeError:
        return None
    return value


def _gapped(datum, gap_key):
    gap_test = getattr(datum, "has_gap", None)
    if callable(gap_test) and gap_test():
        return True
    for key in (gap_key, "has_gap", "has_gaps"):
        if key is not None and datum.is_defined(key):
            state = datum[key]
            if isinstance(state, str) and state.strip().lower() in (
                "",
                "0",
                "false",
                "[]",
                "none",
            ):
                continue
            try:
                if bool(state):
                    return True
            except ValueError:
                return True
    return False


def audit_rf_input(datum, *, flat_seconds=1.0, extreme_samples=4, gap_key="gaps"):
    """Screen a raw TimeSeries or Seismogram before filtering or rotation.

    Inspect the entire supplied record including its edges. Supply the
    intended processing windows and filter margins. UTC and relative
    clocks are supported. This read-only check cannot certify continuity
    or establish that an instrument saturated.

    Reject dead records, recorded gaps, invalid samples or clocks, and
    wholly constant components. Request review for identical samples
    spanning at least flat_seconds (sample count times dt, minimum two
    samples) or at least extreme_samples consecutive identical values
    at a component minimum or maximum. Quantization can cause plateaus.

    Return decision, reasons and runs. For each component and reason,
    report the longest qualifying run, breaking ties by first occurrence.
    Component and sample indices start at zero, stop is exclusive, and
    a TimeSeries has component zero. Rejected inputs skip run analysis.
    """
    if not isinstance(datum, (TimeSeries, Seismogram)):
        raise TypeError("datum must be a TimeSeries or Seismogram")
    if not _finite_real(flat_seconds) or flat_seconds <= 0:
        raise ValueError("flat_seconds must be finite and positive")
    if not isinstance(extreme_samples, Integral) or extreme_samples < 2:
        raise ValueError("extreme_samples must be an integer of at least two")
    if gap_key is not None and not (isinstance(gap_key, str) and gap_key):
        raise ValueError("gap_key must be a nonempty string or None")

    def reject(reason):
        return dict(decision="reject", reasons=[reason], runs=[])

    if datum.dead():
        return reject("dead")
    if _gapped(datum, gap_key):
        return reject("gapped")
    if not (_finite_real(datum.t0) and _finite_real(datum.dt) and datum.dt > 0):
        return reject("invalid_clock")
    values = np.atleast_2d(np.asarray(datum.data))
    ncomp = 1 if isinstance(datum, TimeSeries) else 3
    if (
        datum.npts < 2
        or values.shape != (ncomp, datum.npts)
        or not np.isfinite(values).all()
    ):
        return reject("invalid_samples")
    if np.any(np.all(values == values[:, :1], axis=1)):
        return reject("flat_component")

    runs = []
    for component, x in enumerate(values):
        starts = np.r_[0, np.flatnonzero(x[1:] != x[:-1]) + 1]
        lengths = np.diff(np.r_[starts, x.size])
        levels = x[starts]
        long_run = (lengths >= 2) & (lengths * datum.dt >= flat_seconds)
        extreme = (levels == x.min()) | (levels == x.max())
        for reason, mask in (
            ("possible_zero_fill", long_run & (levels == 0)),
            ("constant_run", long_run & (levels != 0)),
            ("extreme_plateau", extreme & (lengths >= extreme_samples)),
        ):
            indices = np.flatnonzero(mask)
            if indices.size:
                i = indices[np.argmax(lengths[indices])]
                runs.append(
                    dict(
                        reason=reason,
                        component=component,
                        start=int(starts[i]),
                        stop=int(starts[i] + lengths[i]),
                        value=float(levels[i]),
                    )
                )
    return dict(
        decision="review" if runs else "accept",
        reasons=list(dict.fromkeys(r["reason"] for r in runs)),
        runs=runs,
    )


def _zero_fill(array, interval, windows):
    zeros = np.all(array == 0.0, axis=0)
    if not zeros.any():
        return False
    edges = np.flatnonzero(np.diff(np.r_[False, zeros, False]))
    for start, stop in edges.reshape(-1, 2):
        if (
            start > 0
            and stop < len(zeros)
            and (stop - start) * interval >= 1.0
            and any(start < window.stop and stop > window.start for window in windows)
        ):
            return True
    return False


def _nearest(value):
    return int(np.floor(value + 0.5))


def _samples(window, start, interval, size):
    nominal = (window[1] - window[0]) / interval
    if not np.isfinite(nominal) or nominal > size:
        return None
    requested = _nearest(nominal)
    if requested < 1 or not np.isclose(nominal, requested, rtol=0, atol=1.0e-7):
        return None
    offset = (window[0] - start) / interval
    if not np.isfinite(offset) or not -0.5 <= offset < size - 0.5:
        return None
    first = _nearest(offset)
    stop = first + requested + 1
    return slice(first, stop) if stop <= size else None


def _log_rms(values):
    peak = np.max(np.abs(values))
    if peak == 0:
        return -np.inf
    scaled = values / peak
    centered = scaled - scaled.mean()
    rms = np.sqrt(np.mean(centered**2))
    return np.log(peak) + np.log(rms) if rms > 0 else -np.inf


def rf_event_precision(
    ensemble,
    *,
    event_key,
    station_key,
    leverage_key,
    window=(30.0, 98.0),
):
    """Estimate experimental whole-event image weights from transverse RFs.

    Pass one live SH/SV/L SeismogramEnsemble or SH TimeSeriesEnsemble.
    Use P-relative seconds, the same shaping and amplitude units across
    events, one identifier per physical station and nonnegative station
    leverage from the same migration. Dead and zero-leverage members
    are reported but do not contribute. No input samples are changed.

    Return inverse mean square of the demeaned SH stack using normalized
    leverage (joint) and equal weights (uniform). The diagonal estimate
    omits cross-station covariance. effective_stations is the reciprocal
    of the squared leverage shares summed over stations. Indices refer to
    ensemble.member. These estimates are proxies for comparing normalized
    event images, not station weights or probabilities of a valid RF.
    """
    from mspasspy.algorithms.rf_array_weights import (
        RFArrayWeightConfig,
        _common_grid,
        _matching_interval,
    )

    if not isinstance(ensemble, (SeismogramEnsemble, TimeSeriesEnsemble)):
        raise TypeError("expected a SeismogramEnsemble or TimeSeriesEnsemble")
    if ensemble.dead():
        raise ValueError("ensemble must be live")
    keys = (event_key, station_key, leverage_key)
    for key in keys:
        _key(key, "member key")
    if len(set(keys)) != 3:
        raise ValueError("require three distinct metadata keys")
    config = RFArrayWeightConfig(window=window)
    event = _identity(ensemble, event_key)
    stations = set()
    used, dead, omitted, mass, intervals = [], [], [], [], []
    for i, tr in enumerate(ensemble.member):
        if tr.dead():
            dead.append(i)
            continue
        source = _identity(tr, event_key)
        station = _identity(tr, station_key)
        if source is None or station is None:
            raise ValueError(f"missing event or station identifier at member {i}")
        if event is None:
            event = source
        if event != source or station in stations:
            raise ValueError("require one event and distinct physical stations")
        stations.add(station)
        value = tr[leverage_key] if tr.is_defined(leverage_key) else None
        if not _finite_real(value) or value < 0:
            raise ValueError(f"invalid station leverage at member {i}")
        if value == 0:
            omitted.append(i)
            continue
        if not tr.time_is_relative() or _gapped(tr, "gaps"):
            raise ValueError(f"require ungapped P-relative data at member {i}")
        if not (
            _finite_real(tr.t0) and _finite_real(tr.dt) and tr.dt > 0 and tr.npts >= 3
        ):
            raise ValueError(f"invalid sample grid at member {i}")
        used.append(i)
        intervals.append(tr.dt)
        mass.append(float(value))
    if len(used) < 2:
        raise ValueError("require at least two illuminated stations")
    grid = _common_grid(config, _matching_interval(np.asarray(intervals)))
    weights = np.asarray(mass) / max(mass)
    weights /= weights.sum()
    if np.any(weights == 0):
        raise ValueError("leverage shares exceed floating point range")
    traces = []
    for i in used:
        tr = ensemble.member[i]
        samples = np.asarray(tr.data)
        if isinstance(tr, Seismogram):
            samples = samples[0]
        if samples.shape != (tr.npts,):
            raise ValueError(f"inconsistent data size at member {i}")
        times = tr.t0 + tr.dt * np.arange(tr.npts)
        # Allow a last-sample rounding difference, never a missing sample.
        tolerance = 8 * np.finfo(float).eps * max(abs(tr.t0), abs(grid[-1]), tr.dt)
        if grid[0] < times[0] - tolerance or grid[-1] > times[-1] + tolerance:
            raise ValueError(f"incomplete SH window at member {i}")
        y = np.interp(grid, times, samples)
        if not np.isfinite(y).all() or np.ptp(y) == 0:
            raise ValueError(f"require finite nonconstant SH window at member {i}")
        traces.append(y - y.mean())
    x = np.asarray(traces)
    # Accumulate stack power directly to avoid forming a dense covariance.
    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        variance = np.mean(x**2, axis=1)
        diagonal = (weights**2) @ variance
        joint = np.mean((weights @ x) ** 2)
        uniform = np.mean(x.mean(axis=0) ** 2)
        precision = 1.0 / np.array([joint, diagonal, uniform])
    if not np.isfinite(precision).all() or np.any(precision <= 0):
        raise ValueError("degenerate SH stack power or unrepresentable precision")
    return dict(
        joint=float(precision[0]),
        diagonal=float(precision[1]),
        uniform=float(precision[2]),
        effective_stations=float(1.0 / (weights @ weights)),
        used_indices=used,
        dead_indices=dead,
        zero_leverage_indices=omitted,
    )


_MATCHED_WINDOW = (-30.0, 120.0)
_MATCHED_PRESETS = {
    "ns_gid": "mtz_ns_gid_matched",
    "group_sparse": "mtz_group_sparse_matched",
}


def _condition_rf_window(samples, mode, taper_fraction):
    conditioned = (
        detrend_samples(samples, axis=-1, type=mode) if mode else samples.copy()
    )
    edge = _nearest(taper_fraction * conditioned.shape[-1])
    if edge:
        ramp = 0.5 - 0.5 * np.cos(np.pi * np.arange(edge) / edge)
        conditioned[:, :edge] *= ramp
        conditioned[:, -edge:] *= ramp[::-1]
    return conditioned


def _has_unremoved_response(member):
    if member.is_defined("RF_preprocessing"):
        qc = member["RF_preprocessing"]
        if isinstance(qc, Mapping):
            status = qc.get("status")
            if status == "corrected" and qc.get("basis") == "SH/SV/L":
                return False
            if status in ("raw", "gain_only"):
                return True
    if member.is_defined("units"):
        units = member["units"]
        if isinstance(units, str) and units.strip().lower() in (
            "count",
            "counts",
            "digital counts",
            "gain only",
            "gain_only",
        ):
            return True
    return member.is_defined("response_removed") and member["response_removed"] is False


def prepare_rf_event(
    ensemble,
    *,
    min_p_snr=None,
    p_detection=None,
    event_key="source_id",
    station_keys=("net", "sta"),
    arrival_key=None,
    components=(0, 1, 2),
    noise_window=None,
    data_window=None,
    wavelet_window=None,
    p_window=(-2.0, 6.0),
    min_stations=3,
    gap_key="gaps",
    detrend=None,
    bandpass=None,
    effective_band=None,
    window_detrend=None,
    taper_fraction=None,
    preprocessing=None,
    engine=None,
):
    """Prepare one preprocessed event without changing any input records.

    Inputs must already be corrected and rotated to the intended
    transverse, SV and longitudinal basis. The component tuple specifies
    the input-axis indices of those three components in that order.
    The function does not rotate, resample, interpolate or fill gaps.
    Optional linear or constant detrending conditions all three full
    traces. If supplied, bandpass=(low_hz, high_hz) applies a third-order
    Butterworth bandpass forward and backward after detrending. Both
    steps precede screening and cropping and are disabled by default.
    As an alternative to bandpass, effective_band is an optional mapping
    that selects a frozen pre-inverse filter per trace. In the measured
    mode, configure limits_hz, signal_window, min_power_snr and optionally
    min_bandwidth_hz. See estimate_rf_effective_band for the spectral test.
    The P window for spectral estimation must lie within the wavelet
    window and be disjoint from the noise. In fixed mode, limits_hz sets
    externally vetted cutoffs. The selected filter is applied equally to
    T, SV and L. In matched preprocessing, data and source use the
    full-record filter, while the noise crop is filtered using only the
    record through the last noise sample. Optional full-record detrending
    is fitted separately on this prefix. With matched preprocessing, the
    noise window must precede data, source and P screening windows with
    enough prefix samples for filter padding. If a native GID engine
    uses a different noise window, its noise crop uses its own prefix
    and must precede the native signal window. For effective_band,
    screening P SNR is evaluated before filtering. RF_effective_band
    metadata and the indexed effective_band result record support or a
    rejection reason.
    The default standalone preparation uses matched P−30 to P+120 s data
    and source windows, an equal-duration noise window from P−195 to
    P−45 s, linear detrending within the data window, and a 5% cosine
    taper at each edge. Supplying a window or engine selects legacy
    conditioning unless preprocessing="matched" is specified. Use
    preprocessing="legacy" for the old defaults. Set window_detrend and
    taper_fraction to control conditioning after screening. The source is
    cut from that same conditioned trace.
    A record whose sampling rate or length cannot support the requested
    filter is rejected. Returned full seismograms retain their input channel ordering
    and orientation. An algorithm that requires canonical FST axes for
    full records must supply them as such.

    Relative input clocks must already place P at zero. For absolute
    (UTC) input, supply the metadata key of the finite P epoch on each
    member. Only accepted full records are copied and converted to a
    P-relative clock. Starts returned for each crop are actual native
    sample times, including fractional P offsets. Windows have inclusive
    endpoints and require a duration of whole sample intervals. Select
    the nearest native sample, with half-sample ties toward later time.

    The screening SNR is demeaned longitudinal P-window RMS divided by
    demeaned longitudinal noise-window RMS. The noise crop is also
    returned in its original amplitude units without demeaning. This
    screening window is independent of any later solver PF setting.
    Choose exactly one of min_p_snr and a PDetectionConfig supplied as
    p_detection. The latter screens detrended longitudinal data in the
    target and timing bands before any requested solver bandpass. The
    P-detection report maps original input indices to diagnostics for
    every scored record. Both bands must pass unless include_review is
    enabled to admit records passing only one band. Retained copies carry
    the report in RF_p_detection metadata, including screening bands,
    minimum ratio, detrending and actual P-relative sample windows.
    In this mode the scalar SNR is
    reported for the solver-conditioned data without applying a threshold.
    Pass a configured GID RFdeconProcessor as engine to check its sample
    interval and full signal and noise coverage before station selection.
    A flat trace, nonfinite data, recorded gaps, interior all-component
    zero filling of at least one second in a used window, missing identities
    and repeated live station identities are rejected. A
    gather with multiple available intervals retains the most frequent
    exact interval among otherwise accepted records, breaking ties by
    first input order. A mixed event identity raises ValueError. Members
    without an event identity may inherit the ensemble event identity.

    The result contains the copied ensemble, input indices, rejected
    index/reason rows, SV, direct L wavelets, pre-event L noise, common
    dt, per-record t0, wavelet_t0, wavelet_zero and SNR. The sv_noise
    crop shares the actual noise grid and contains the SV component. The wavelet_zero
    index identifies the native sample nearest P within its source
    crop. If fewer than min_stations survive, status is
    "insufficient_stations" and the returned ensemble is dead. The
    surviving rows and rejection report are still returned. If none
    survive, numerical arrays have zero rows and dt is NaN. An input
    marked dead remains dead regardless of its member flags.
    """
    if not isinstance(ensemble, SeismogramEnsemble):
        raise TypeError("ensemble must be a SeismogramEnsemble")
    if preprocessing is None:
        preprocessing = (
            "matched"
            if engine is None
            and all(w is None for w in (noise_window, data_window, wavelet_window))
            else "legacy"
        )
    if preprocessing not in ("matched", "legacy"):
        raise ValueError("preprocessing must be matched or legacy")
    matched = preprocessing == "matched"
    if data_window is None:
        data_window = _MATCHED_WINDOW if matched else (-10.0, 120.0)
    if wavelet_window is None:
        wavelet_window = data_window if matched else (-5.0, 20.0)
    if noise_window is None:
        noise_window = (-195.0, -45.0) if matched else (-195.0, -65.0)
    if matched and detrend is None and window_detrend is None:
        window_detrend = "linear"
    if taper_fraction is None:
        taper_fraction = 0.05 if matched else 0.0
    if window_detrend not in (None, "linear", "constant"):
        raise ValueError("window_detrend must be None, linear or constant")
    if not _finite_real(taper_fraction) or not 0 <= taper_fraction <= 0.5:
        raise ValueError("taper_fraction must be in [0, 0.5]")
    if detrend not in (None, "linear", "constant"):
        raise ValueError("detrend must be None, linear or constant")
    if (min_p_snr is None) == (p_detection is None):
        raise ValueError("supply exactly one of min_p_snr and p_detection")
    if p_detection is not None and not isinstance(p_detection, PDetectionConfig):
        raise TypeError("p_detection must be a PDetectionConfig")
    if min_p_snr is not None and (not _finite_real(min_p_snr) or min_p_snr < 0):
        raise ValueError("min_p_snr must be finite and nonnegative")
    if (
        isinstance(min_stations, (bool, np.bool_))
        or not isinstance(min_stations, Integral)
        or min_stations < 1
    ):
        raise ValueError("min_stations must be a positive integer")
    if bandpass is not None:
        bandpass = _window(bandpass, "bandpass")
        if bandpass[0] <= 0:
            raise ValueError("bandpass frequencies must be positive")
    band_config = _effective_band_config(effective_band)
    if bandpass is not None and band_config is not None:
        raise ValueError("supply either bandpass or effective_band")
    _key(event_key, "event_key")
    if arrival_key is not None:
        _key(arrival_key, "arrival_key")
    if gap_key is not None:
        _key(gap_key, "gap_key")
    if isinstance(station_keys, str):
        raise ValueError("station_keys must be a sequence of metadata keys")
    station_keys = tuple(_key(k, "station_keys") for k in station_keys)
    if not station_keys or len(set(station_keys)) != len(station_keys):
        raise ValueError("station_keys must contain distinct metadata keys")
    components = tuple(components)
    if any(
        not isinstance(c, Integral) or isinstance(c, (bool, np.bool_))
        for c in components
    ) or sorted(components) != [0, 1, 2]:
        raise ValueError("components must be a permutation of (0, 1, 2)")
    _, sv_axis, l_axis = components
    noise_window = _window(noise_window, "noise_window")
    data_window = _window(data_window, "data_window")
    wavelet_window = _window(wavelet_window, "wavelet_window")
    p_window = _window(p_window, "p_window")
    if noise_window[1] >= 0:
        raise ValueError("noise_window must end before P")
    for label, window in (("wavelet_window", wavelet_window), ("p_window", p_window)):
        if not data_window[0] <= window[0] <= 0 <= window[1] <= data_window[1]:
            raise ValueError(f"{label} must contain P and lie inside data_window")

    if p_detection is not None and noise_window[1] >= p_window[0]:
        raise ValueError(
            "p_detection requires a noise window ending before the P window"
        )

    spectral_window = None
    if band_config is not None and band_config.mode == "measured":
        spectral_window = _window(
            band_config.signal_window, "effective_band signal_window"
        )
        if (
            not wavelet_window[0]
            <= spectral_window[0]
            <= 0
            <= spectral_window[1]
            <= wavelet_window[1]
        ):
            raise ValueError(
                "effective_band signal_window must contain P and lie within wavelet_window"
            )
        if noise_window[1] >= spectral_window[0]:
            raise ValueError("effective_band signal_window must follow noise_window")

    member_check = None
    if engine is not None:
        if not isinstance(engine, RFdeconProcessor) or not engine.is_3c_engine:
            raise TypeError("engine must be a GID RFdeconProcessor")
        member_check = _gid_member_check(engine, data_window, wavelet_window)

    rejected = {}
    stations = {}
    measured = {}
    ensemble_event = _identity(ensemble, event_key)
    events = set() if ensemble_event is None else {ensemble_event}
    for i, datum in enumerate(ensemble.member):
        if ensemble.dead():
            rejected[i] = "dead_ensemble"
            continue
        if datum.dead():
            rejected[i] = "dead"
            continue
        event = _identity(datum, event_key)
        if event is None and not datum.is_defined(event_key):
            event = ensemble_event
        if event is None:
            rejected[i] = "missing_event"
            continue
        events.add(event)
        if _has_unremoved_response(datum):
            rejected[i] = "full_response_correction_required"
            continue
        ident = tuple(_identity(datum, key) for key in station_keys)
        if None in ident:
            rejected[i] = "missing_station"
        else:
            stations[i] = ident
    if len(events) > 1:
        raise ValueError("ensemble contains more than one event identity")

    duplicates = Counter(stations.values())
    candidates = []
    detection_report = {}
    band_reports = {}
    for i, ident in stations.items():
        datum = ensemble.member[i]
        if duplicates[ident] > 1:
            rejected[i] = "duplicate_station"
            continue
        if _gapped(datum, gap_key):
            rejected[i] = "gapped"
            continue
        start, interval = datum.t0, datum.dt
        if not (_finite_real(start) and _finite_real(interval) and interval > 0):
            rejected[i] = "invalid_clock"
            continue
        arrival = None
        if not datum.time_is_relative():
            if arrival_key is not None and datum.is_defined(arrival_key):
                arrival = datum[arrival_key]
            if not _finite_real(arrival):
                rejected[i] = "missing_or_invalid_arrival"
                continue
            start -= float(arrival)
        if not np.isfinite(start):
            rejected[i] = "invalid_clock"
            continue
        if member_check is not None:
            reason = member_check(start, interval, datum.npts)
            if reason is not None:
                rejected[i] = reason
                continue

        array = np.asarray(datum.data)
        if array.shape != (3, datum.npts) or not np.isfinite(array).all():
            rejected[i] = "invalid_samples"
            continue
        if datum.npts < 2 or np.any(np.all(array == array[:, :1], axis=1)):
            rejected[i] = "flat_component"
            continue
        data, wave, noise, pick = (
            _samples(window, start, interval, datum.npts)
            for window in (data_window, wavelet_window, noise_window, p_window)
        )
        if any(part is None for part in (data, wave, noise, pick)):
            rejected[i] = "invalid_window_grid_or_coverage"
            continue
        if _zero_fill(array, interval, (data, wave, noise, pick)):
            rejected[i] = "interior_zero_fill"
            continue
        if np.all(array[sv_axis, data] == array[sv_axis, data.start]):
            rejected[i] = "flat_sv_window"
            continue
        if np.all(array[l_axis, wave] == array[l_axis, wave.start]):
            rejected[i] = "flat_l_wavelet"
            continue
        if p_detection is not None:
            if noise.stop > pick.start:
                rejected[i] = "p_detection_overlapping_windows"
                continue
            if np.all(array[l_axis, noise] == array[l_axis, noise.start]):
                rejected[i] = "zero_l_noise"
                continue
        isolate_solver_noise = matched and (
            bandpass is not None or band_config is not None
        )
        native_noise = noise
        if isolate_solver_noise:
            if noise.stop > min(data.start, wave.start, pick.start):
                rejected[i] = "bandpass_overlapping_noise_window"
                continue
            if member_check is not None:
                native_window = (engine.nwin.start, engine.nwin.end)
                if native_window != noise_window:
                    native_noise = _samples(native_window, start, interval, datum.npts)
                native_signal_start = _nearest(
                    (engine.full_dwin.start - start) / interval
                )
                if native_noise.stop > min(data.start, native_signal_start):
                    rejected[i] = "bandpass_overlapping_native_noise_window"
                    continue
                if native_noise != noise and _zero_fill(
                    array, interval, (native_noise,)
                ):
                    rejected[i] = "interior_zero_fill"
                    continue
        noise_prefix = native_prefix = None
        if isolate_solver_noise or (matched and p_detection is not None):
            noise_prefix = array[:, : noise.stop]
            native_prefix = array[:, : native_noise.stop]
            if detrend is not None:
                noise_prefix = detrend_samples(noise_prefix, axis=-1, type=detrend)
                if native_noise.stop == noise.stop:
                    native_prefix = noise_prefix
                else:
                    native_prefix = detrend_samples(
                        native_prefix, axis=-1, type=detrend
                    )
                if not np.isfinite(noise_prefix).all() or (
                    native_prefix is not noise_prefix
                    and not np.isfinite(native_prefix).all()
                ):
                    rejected[i] = "nonfinite_detrended"
                    continue
        conditioned = None
        if detrend is not None:
            conditioned = detrend_samples(array, axis=-1, type=detrend)
            if not np.isfinite(conditioned).all():
                rejected[i] = "nonfinite_detrended"
                continue
            array = conditioned
        if p_detection is not None:
            report = _p_detection(
                array[l_axis],
                interval,
                noise,
                pick,
                p_detection,
                noise_prefix=None if noise_prefix is None else noise_prefix[l_axis],
            )
            detection_report[i] = dict(
                report,
                target_band=list(p_detection.target_band),
                timing_band=list(p_detection.timing_band),
                min_ratio=p_detection.min_ratio,
                detrend=detrend,
                noise_window=[
                    start + noise.start * interval,
                    start + (noise.stop - 1) * interval,
                ],
                p_window=[
                    start + pick.start * interval,
                    start + (pick.stop - 1) * interval,
                ],
            )
            decision = report["decision"]
            if decision == "reject" or (
                decision == "review" and not p_detection.include_review
            ):
                rejected[i] = f"p_detection_{decision}"
                continue
        solver_band = bandpass
        snr_samples = None
        if band_config is not None:
            snr_samples = array
            report = _band_report(band_config, interval)
            if spectral_window is not None and "status" not in report:
                pulse = _samples(spectral_window, start, interval, datum.npts)
                if pulse is None:
                    report["status"] = "invalid_signal_grid"
                elif pulse.start < noise.stop:
                    report["status"] = "overlapping_noise_and_signal"
                else:
                    report = estimate_rf_effective_band(
                        array[l_axis, pulse],
                        (array if noise_prefix is None else noise_prefix)[
                            l_axis, noise
                        ],
                        interval,
                        limits_hz=band_config.limits_hz,
                        min_power_snr=band_config.min_power_snr,
                        min_bandwidth_hz=band_config.min_bandwidth_hz,
                    )
                    report.update(
                        signal_window=[
                            start + pulse.start * interval,
                            start + (pulse.stop - 1) * interval,
                        ],
                        noise_window=[
                            start + noise.start * interval,
                            start + (noise.stop - 1) * interval,
                        ],
                    )
            band_reports[i] = report
            if report["status"] != "ok":
                rejected[i] = f"effective_band_{report['status']}"
                continue
            solver_band = report["low_hz"], report["high_hz"]
        filtered_noise = None
        if solver_band is not None:
            rate = 1.0 / interval
            if not np.isfinite(rate) or solver_band[1] >= 0.5 * rate:
                rejected[i] = "unsupported_bandpass"
                continue
            try:
                sos = butter(3, solver_band, btype="bandpass", output="sos", fs=rate)
                conditioned = sosfiltfilt(sos, array, axis=-1)
            except ValueError:
                rejected[i] = "unsupported_bandpass"
                continue
            if noise_prefix is not None:
                try:
                    filtered_prefix = sosfiltfilt(sos, noise_prefix, axis=-1)
                    # The conditioned trace also holds the screening noise when
                    # both windows match. Keep a separate crop only when needed.
                    if native_noise != noise:
                        filtered_noise = filtered_prefix[:, noise].copy()
                    if native_noise.stop != noise.stop:
                        filtered_prefix = sosfiltfilt(sos, native_prefix, axis=-1)
                    conditioned[:, native_noise] = filtered_prefix[:, native_noise]
                except ValueError:
                    rejected[i] = "unsupported_noise_bandpass"
                    continue
            if not np.isfinite(conditioned).all() or (
                filtered_noise is not None and not np.isfinite(filtered_noise).all()
            ):
                rejected[i] = "nonfinite_bandpass"
                continue
            array = conditioned
        if p_detection is not None:
            if np.all(array[sv_axis, data] == array[sv_axis, data.start]):
                rejected[i] = "flat_sv_window"
                continue
            if np.all(array[l_axis, wave] == array[l_axis, wave.start]):
                rejected[i] = "flat_l_wavelet"
                continue
        screening = array if snr_samples is None else snr_samples
        if snr_samples is None and filtered_noise is not None:
            noise_log = _log_rms(filtered_noise[l_axis])
        else:
            screening_noise = (
                noise_prefix
                if snr_samples is not None and noise_prefix is not None
                else screening
            )
            noise_log = _log_rms(screening_noise[l_axis, noise])
        if not np.isfinite(noise_log):
            rejected[i] = "zero_l_noise"
            continue
        signal_log = _log_rms(screening[l_axis, pick])
        difference = signal_log - noise_log
        snr = float(np.exp(min(difference, np.log(np.finfo(float).max))))
        if min_p_snr is not None and (
            not np.isfinite(signal_log)
            or (min_p_snr > 0 and difference < np.log(min_p_snr))
        ):
            rejected[i] = "low_p_snr"
            measured[i] = snr
            continue
        if window_detrend is not None or taper_fraction:
            cropped = _condition_rf_window(
                array[:, data], window_detrend, taper_fraction
            )
            if not np.isfinite(cropped).all() or any(
                not np.any(values) for values in (cropped[sv_axis], cropped[l_axis])
            ):
                rejected[i] = "invalid_conditioned_window"
                continue
            if conditioned is None:
                conditioned = array.copy()
            conditioned[:, data] = cropped
        zero = _nearest(-start / interval) - wave.start
        if not 0 <= zero < wave.stop - wave.start:
            rejected[i] = "invalid_wavelet_zero"
            continue
        candidates.append(
            (
                i,
                interval,
                start,
                arrival,
                data,
                wave,
                noise,
                zero,
                snr,
                conditioned,
                filtered_noise,
            )
        )

    accepted = SeismogramEnsemble(ensemble, len(candidates))
    rates = Counter(record[1] for record in candidates)
    interval = rates.most_common(1)[0][0] if rates else np.nan
    indices, sv, wavelets, noise, sv_noise = [], [], [], [], []
    t0, wavelet_t0, wavelet_zero, snr = [], [], [], []
    for (
        i,
        dt,
        start,
        arrival,
        data,
        wave,
        pre,
        zero,
        quality,
        conditioned,
        filtered_noise,
    ) in candidates:
        if dt != interval:
            rejected[i] = "inconsistent_dt"
            continue
        copy = Seismogram(ensemble.member[i])
        if arrival is not None:
            copy.ator(float(arrival))
        if conditioned is not None:
            copy.data = dmatrix(conditioned)
        if not copy.is_defined(event_key):
            copy[event_key] = ensemble_event
        if p_detection is not None:
            copy["RF_p_detection"] = detection_report[i]
        if i in band_reports:
            copy["RF_effective_band"] = band_reports[i]
        array = np.asarray(copy.data)
        accepted.member.append(copy)
        indices.append(i)
        sv.append(array[sv_axis, data].copy())
        wavelets.append(array[l_axis, wave].copy())
        noise_crop = array[:, pre] if filtered_noise is None else filtered_noise
        noise.append(noise_crop[l_axis].copy())
        sv_noise.append(noise_crop[sv_axis].copy())
        t0.append(start + data.start * dt)
        wavelet_t0.append(start + wave.start * dt)
        wavelet_zero.append(zero)
        snr.append(quality)

    ok = len(indices) >= min_stations
    if ok:
        accepted.set_live()

    def matrix(rows):
        return np.stack(rows) if rows else np.empty((0, 0))

    return {
        "status": "ok" if ok else "insufficient_stations",
        "ensemble": accepted,
        "rejected": [
            {
                "index": i,
                "reason": rejected[i],
                **({"snr": measured[i]} if i in measured else {}),
            }
            for i in sorted(rejected)
        ],
        "indices": np.asarray(indices, dtype=int),
        "p_detection": detection_report,
        **({"effective_band": band_reports} if band_config is not None else {}),
        "sv": matrix(sv),
        "wavelets": matrix(wavelets),
        "noise": matrix(noise),
        "sv_noise": matrix(sv_noise),
        "dt": float(interval),
        "t0": np.asarray(t0),
        "wavelet_t0": np.asarray(wavelet_t0),
        "wavelet_zero": np.asarray(wavelet_zero, dtype=int),
        "snr": np.asarray(snr),
    }


def estimate_rf_source_duration(
    ensemble,
    *,
    min_p_snr=None,
    p_detection=None,
    event_key="source_id",
    station_keys=("net", "sta"),
    arrival_key=None,
    components=(0, 1, 2),
    min_stations=3,
    gap_key="gaps",
):
    """Suggest one common post-P source duration for a corrected event.

    This optional diagnostic takes the same MsPASS event ensemble, clock,
    component and screening arguments as :func:`prepare_rf_event`. An
    ensemble can be assembled from database records for a single event.
    Supply exactly one of ``min_p_snr`` and ``p_detection``.
    Inputs must already have complete instrument response correction and
    be in the intended transverse, SV and longitudinal basis. Pass
    ``arrival_key`` for UTC data. This function does not change the input
    or the deconvolution settings.

    Starting at the first native sample at or after P, use consecutive
    5 s bins with whole sample counts. Measure longitudinal power after
    subtracting the pre-P median over [-195, -15) s. The noise floor is
    the larger of the median bin powers over [-195, -15) and [100, 120) s.
    Over [0, 100) s, subtract that floor from each bin power and retain
    only positive excess. Each usable station contributes the end of
    the first bin reaching 90 percent of its total excess.

    The result's ``window`` is the nominal (-5, end) solver wavelet window
    in seconds. Its end is the upper median of the usable station
    endpoints plus 5 s, clamped to [20, 100] s. For example::

        selection = estimate_rf_source_duration(ensemble, min_p_snr=3.0)
        if selection["status"] == "ok":
            start, end = selection["window"]
            rf = RFdecon_event(
                ensemble,
                method="group_sparse",
                source="local",
                min_p_snr=3.0,
                gid_options={"gid_parameters": {
                    "wavelet_window_start": start,
                    "wavelet_window_end": end,
                }},
            )

    The solver checks its sample grid and windows separately. This
    energy diagnostic can include coda or other persistent arrivals.
    Compare an adaptive window with fixed controls on the same
    observations before adopting it for RF processing or migration.

    The result also contains ``indices`` of usable input stations, sorted
    ``rejected`` index/reason rows, ``stations`` diagnostics keyed by input
    index, ``unclipped_end_s``, ``clipped`` and the screening
    ``p_detection`` report. Noise floor and total excess are in units of
    the squared station ``amplitude_scale`` used to stabilize the power
    calculation. The station ``first_post_p_sample_s`` records the grid
    offset, and ``last_bin`` indicates an endpoint at the 100 s search
    boundary. With fewer than ``min_stations`` usable stations,
    ``status`` is "insufficient_stations" and ``window``,
    ``unclipped_end_s`` and ``clipped`` are None. Otherwise ``status`` is "ok".

    For each duration-usable station, ``early_energy_fraction`` is the
    centered L energy in the closed [-5, 20] s window divided by the energy
    in the closed [-5, end] s event window. The center is the pre-P median,
    and no noise floor is subtracted from these energies. A zero denominator
    or an insufficient event gives None. ``median_early_energy_fraction``
    is the ordinary median of defined fractions, or None if unavailable.
    """
    components = tuple(components)
    prepared = prepare_rf_event(
        ensemble,
        min_p_snr=min_p_snr,
        p_detection=p_detection,
        event_key=event_key,
        station_keys=station_keys,
        arrival_key=arrival_key,
        components=components,
        data_window=(-10.0, 100.0),
        min_stations=min_stations,
        gap_key=gap_key,
    )
    indices, ends, stations = [], [], {}
    rejected = prepared["rejected"]
    for index, member in zip(prepared["indices"], prepared["ensemble"].member):
        index = int(index)
        diagnostic, reason = _source_duration_station(member, components[2])
        if diagnostic is not None:
            stations[index] = diagnostic
        if reason is None:
            indices.append(index)
            ends.append(diagnostic["end_s"])
        else:
            rejected.append({"index": index, "reason": reason})

    ok = len(ends) >= min_stations
    unclipped = end = None
    if ok:
        unclipped = sorted(ends)[len(ends) // 2] + 5.0
        end = float(np.clip(unclipped, 20.0, 100.0))
    usable = set(indices)
    fractions = []
    for index, member in zip(prepared["indices"], prepared["ensemble"].member):
        index = int(index)
        if index not in usable:
            continue
        fraction = _early_energy_fraction(member, components[2], end) if ok else None
        stations[index]["early_energy_fraction"] = fraction
        if fraction is not None:
            fractions.append(fraction)
    return {
        "status": "ok" if ok else "insufficient_stations",
        "window": (-5.0, end) if ok else None,
        "unclipped_end_s": unclipped,
        "clipped": end != unclipped if ok else None,
        "median_early_energy_fraction": (
            float(np.median(fractions)) if fractions else None
        ),
        "indices": np.asarray(indices, dtype=int),
        "rejected": sorted(rejected, key=lambda row: row["index"]),
        "stations": stations,
        "p_detection": prepared["p_detection"],
    }


def _early_energy_fraction(member, longitudinal_axis, end):
    times = member.t0 + member.dt * np.arange(member.npts)
    longitudinal = np.asarray(member.data)[longitudinal_axis]
    # Include decimal endpoints within roundoff but do not snap to a sample.
    roundoff = min(
        member.dt * 1.0e-6,
        8 * np.finfo(float).eps * max(195.0, abs(member.t0)),
    )
    # Match the duration power calculation's half-open pre-P bins.
    samples_per_bin = _nearest(5.0 / member.dt)
    first = int(np.ceil(-member.t0 / member.dt))
    start = np.searchsorted(times, -5.0 - roundoff)
    early_stop = np.searchsorted(times, 20.0 + roundoff, side="right")
    stop = np.searchsorted(times, end + roundoff, side="right")

    # Average the two center ranks after scaling, so a large median cannot
    # overflow and pre-P outliers do not set the scale of the event window.
    pre = longitudinal[first - 39 * samples_per_bin : first - 3 * samples_per_bin]
    mid = ((len(pre) - 1) // 2, len(pre) // 2)
    middle = np.partition(pre, mid)[list(mid)]
    median_scale = float(np.max(np.abs(middle)))
    center = (
        median_scale * float(np.mean(middle / median_scale)) if median_scale else 0.0
    )
    source = longitudinal[start:stop]
    scale = max(abs(center), float(np.max(np.abs(source))))
    if scale == 0:
        return None
    energy = (source / scale - center / scale) ** 2
    total = float(energy.sum())
    if total == 0:
        return None
    return min(float(energy[: early_stop - start].sum()) / total, 1.0)


def _source_duration_station(member, longitudinal_axis):
    dt = member.dt
    nominal_bin = 5.0 / dt
    samples_per_bin = _nearest(nominal_bin)
    if samples_per_bin < 1 or not np.isclose(
        nominal_bin, samples_per_bin, rtol=0, atol=1.0e-7
    ):
        return None, "invalid_duration_grid"
    first = int(np.ceil(-member.t0 / dt))
    start = first - 39 * samples_per_bin
    stop = first + 24 * samples_per_bin
    if start < 0 or stop > member.npts:
        return None, "missing_duration_coverage"
    array = np.asarray(member.data)
    if _zero_fill(array, dt, (slice(start, stop),)):
        return None, "interior_zero_fill"

    pre = array[longitudinal_axis, start : first - 3 * samples_per_bin]
    post = array[longitudinal_axis, first:stop]
    scale = float(max(np.max(np.abs(pre)), np.max(np.abs(post))))
    if scale > 0.0:
        pre = pre / scale
        post = post / scale
    baseline = np.median(pre)
    pre_power = np.mean((pre.reshape(36, samples_per_bin) - baseline) ** 2, axis=1)
    post_power = np.mean((post.reshape(24, samples_per_bin) - baseline) ** 2, axis=1)
    floor = max(np.median(pre_power), np.median(post_power[20:]))
    excess = np.maximum(post_power[:20] - floor, 0.0)
    total = float(excess.sum())
    end = None
    if total > 0.0:
        end = float(5 * (1 + np.searchsorted(excess.cumsum(), 0.9 * total)))
    diagnostic = {
        "end_s": end,
        "first_post_p_sample_s": member.t0 + first * dt,
        "amplitude_scale": scale,
        "scaled_noise_floor": float(floor),
        "scaled_excess_power": total,
        "last_bin": end == 100.0,
    }
    return diagnostic, None if end is not None else "zero_duration_excess"


def _event_folds(members, station_keys):
    labels = []
    for member in members:
        identity = tuple(str(member[key]).strip().upper() for key in station_keys)
        name = (
            ".".join(identity)
            if tuple(station_keys) == ("net", "sta")
            else repr(identity)
        )
        digest = sha256(f"array-holdout-v1|{name}".encode()).digest()
        labels.append(int.from_bytes(digest, "big") % 5)
    return np.asarray(labels, dtype=int)


def _event_engine(method, engine, options):
    if engine is None:
        return RFdeconProcessor(alg="FrequencyDomainGID", gid_mode=method, **options)
    if options:
        raise ValueError("gid_options cannot override an existing engine")
    if not isinstance(engine, RFdeconProcessor) or not engine.is_3c_engine:
        raise TypeError("engine must be a GID RFdeconProcessor")
    aliases = {
        "ns_gid": ("ns_gid", "noise_stable", "noise_aware_stable"),
        "group_sparse": ("group_sparse", "group_lasso", "sparse_group_lasso"),
    }
    if engine.md.get_string("deconvolution_type") not in aliases[method]:
        raise ValueError("engine deconvolution_type must match method")
    return engine


def _gid_member_check(processor, data_window, wavelet_window):
    for given, window in (
        (data_window, processor.dwin),
        (wavelet_window, processor.waveletwin),
    ):
        if tuple(given) != (window.start, window.end):
            raise ValueError(
                "prepared data or wavelet window differs from the GID parameter file"
            )
    target_dt = processor.md.get_double("target_sample_interval")
    signal, noise = processor.full_dwin, processor.nwin
    required = ((signal.start, signal.end), (noise.start, noise.end))

    def check(start, dt, samples):
        # The two native GID load implementations use this interval tolerance.
        if abs(dt - target_dt) > 1.0e-8 * max(1.0, target_dt):
            return "gid_sample_interval"
        # GID uses nearest native sample windows. Check coverage, including
        # fractional starts within half a sample, before building any beam.
        if any(_samples(window, start, dt, samples) is None for window in required):
            return "gid_window_coverage"
        return None

    return check


def _event_grid_source(wavelets, starts, dt, zero):
    steps = dt * np.arange(wavelets.shape[1])
    common = steps - dt * zero
    return np.stack(
        [
            np.interp(common, t0 + steps, row, left=0.0, right=0.0)
            for row, t0 in zip(wavelets, starts, strict=True)
        ]
    )


def _event_retry_processor(method, processor, limit):
    if processor.algorithm != "FrequencyDomainGID":
        raise ValueError("retry_max_iterations requires FrequencyDomainGID")
    if (
        not isinstance(limit, Integral)
        or isinstance(limit, (bool, np.bool_))
        or not 0 < limit <= np.iinfo(np.intc).max
    ):
        raise ValueError("retry_max_iterations must be a positive native integer")
    key = (
        "group_sparse_max_iterations"
        if method == "group_sparse"
        else "maximum_iterations"
    )
    # Native state survives serialization and includes leaf-operator changes.
    text, changed, leaf = processor.processor._retry_configuration()
    if processor.md.is_defined(key):
        original_limit = processor.md.get_long(key)
    else:
        # Native group sparse falls back to maximum_iterations.
        original_limit = processor.md.get_long("maximum_iterations")
        lines = text.splitlines()
        start, _ = _find_pf_branch_line_range(
            lines, "frequency_domain_gid_deconvolution", "RFdecon_event"
        )
        lines.insert(start + 1, f"    {key} {original_limit}")
        text = "\n".join(lines) + "\n"
    if limit <= original_limit:
        raise ValueError(f"retry_max_iterations must exceed the current {key}")
    retry = RFdeconProcessor(
        alg=processor.algorithm,
        pf=processor.pf,
        _pf_text=text,
        gid_parameters={key: int(limit)},
    )
    if changed:
        retry.change_parameters(leaf)
    return retry


def _full_source_lag_range(qc, dt):
    if not isinstance(qc, Mapping):
        return None
    analysis_t0 = qc.get("gid_analysis_t0")
    wavelet_t0 = qc.get("gid_wavelet_t0")
    analysis_samples = qc.get("gid_analysis_samples")
    wavelet_samples = qc.get("gid_wavelet_samples")
    if not (
        _finite_real(dt)
        and dt > 0
        and _finite_real(analysis_t0)
        and _finite_real(wavelet_t0)
    ):
        return None
    if (
        any(
            not isinstance(value, Integral) or isinstance(value, (bool, np.bool_))
            for value in (analysis_samples, wavelet_samples)
        )
        or not 1 <= wavelet_samples <= analysis_samples
    ):
        return None
    start = float(analysis_t0) - float(wavelet_t0)
    # Sample counts determine the difference between the two grid spans.
    # Computing that difference directly preserves a single-lag interval.
    try:
        end = start + (int(analysis_samples) - int(wavelet_samples)) * float(dt)
    except OverflowError:
        return None
    return (start, end) if isfinite(start) and isfinite(end) else None


def _native_event_solve(member, processor, external, row, scales=None, *, ns_gid=False):
    processor.clear_external_wavelet()
    processor.clear_external_noise()
    try:
        key = "_ns_gid_signed_support" if ns_gid else "_group_sparse_lag_scales"
        options = {} if scales is None else {key: scales}
        rf = RFdecon(Seismogram(member), engine=processor, wavelet=external, **options)
    except (MsPASSError, RuntimeError) as err:
        return None, dict(row, status="solver_error", error=str(err))
    key = "RFdecon_properties"
    if rf.is_defined(key):
        row["qc"] = rf[key]
    if rf.dead():
        return None, dict(
            row,
            status="dead_output",
            errors=[entry.message for entry in rf.elog.get_error_log()],
        )
    values = np.asarray(rf.data)
    if not np.isfinite(values).all():
        return None, dict(row, status="nonfinite_output")
    if not np.any(values):
        if ns_gid:
            row["output_clock"] = (rf.dt, rf.t0, rf.npts)
        return None, dict(row, status="zero_output")
    return rf, dict(row, status="ok", zero_sv=not np.any(values[1]))


def _native_event_rows(
    members,
    indices,
    wavelets,
    starts,
    dt,
    processor,
    retry_processor,
    retry_reason,
    *,
    lag_times=None,
    sparse_sv=None,
    sparse_l=None,
    lag_scales=None,
    ns_gid=False,
    gid_output="shaped",
):
    try:
        for i, member in enumerate(members):
            external = (
                None
                if wavelets is None or wavelets[i] is None
                else _as_gid_timeseries(
                    wavelets[i], dt, starts[i], "wavelet", tref=member.tref
                )
            )
            row = {"index": int(indices[i])}
            scales = None if lag_scales is None else lag_scales.get(row["index"])
            used_processor = processor
            rf, row = _native_event_solve(
                member, processor, external, row, scales, ns_gid=ns_gid
            )
            if (
                retry_processor is not None
                and row["status"] in ("ok", "zero_output")
                and row.get("qc", {}).get("gid_stop_reason") == retry_reason
            ):
                used_processor = retry_processor
                rf, row = _native_event_solve(
                    member,
                    retry_processor,
                    external,
                    {"index": row["index"], "initial_qc": row["qc"]},
                    scales,
                    ns_gid=ns_gid,
                )
            if lag_times is not None and (
                rf is not None or (ns_gid and row["status"] == "zero_output")
            ):
                native = used_processor.processor
                qc = row.get("qc", {})
                if ns_gid:
                    clock = np.asarray(native.ns_gid_lag_times())
                    start = qc.get("gid_resolution_valid_lag_start_time", np.inf)
                    end = qc.get("gid_resolution_valid_lag_end_time", -np.inf)
                    clock[(clock < start - dt * 1e-6) | (clock > end + dt * 1e-6)] = (
                        np.nan
                    )
                else:
                    clock = np.asarray(native.group_sparse_lag_times())
                    first = qc.get("group_sparse_valid_lag_start_samples", 0)
                    last = qc.get("group_sparse_valid_lag_end_samples", len(clock) - 1)
                    clock[:first] = np.nan
                    clock[last + 1 :] = np.nan
                lag_times[row["index"]] = clock
            if rf is not None:
                if (
                    gid_output == "spikes"
                    or sparse_sv is not None
                    or sparse_l is not None
                ):
                    # Keep the final solver's coefficients, including retries.
                    # The RF wrapper owns the clock, identity and processing history.
                    sparse = used_processor.processor.sparse_output()
                    if (
                        sparse.npts != rf.npts
                        or sparse.dt != rf.dt
                        or not np.isclose(sparse.t0, rf.t0, rtol=0, atol=1e-6 * rf.dt)
                    ):
                        raise ValueError(
                            "GID spike and receiver-function clocks differ"
                        )
                    if sparse_sv is not None:
                        sv = np.asarray(sparse.data)[1].copy()
                        if not np.isfinite(sv).all():
                            raise ValueError("native SV coefficients are nonfinite")
                        sparse_sv[row["index"]] = (sv, float(sparse.t0))
                    if sparse_l is not None:
                        longitudinal = np.asarray(sparse.data)[2].copy()
                        if not np.isfinite(longitudinal).all():
                            raise ValueError("native L coefficients are nonfinite")
                        sparse_l[row["index"]] = longitudinal
                    if gid_output == "spikes":
                        rf.data = sparse.data
                        rf["RF_gid_output"] = "spikes"
                row["full_source_lag_range_s"] = _full_source_lag_range(
                    row.get("qc"), rf.dt
                )
            yield rf, row
    finally:
        processor.clear_external_wavelet()
        processor.clear_external_noise()
        if retry_processor is not None:
            retry_processor.clear_external_wavelet()
            retry_processor.clear_external_noise()


def RFdecon_event(
    ensemble,
    *,
    min_p_snr=None,
    p_detection=None,
    method="ns_gid",
    source="local",
    comparison_times_key=None,
    group_penalty=None,
    engine=None,
    event_key="source_id",
    station_keys=("net", "sta"),
    arrival_key=None,
    components=(0, 1, 2),
    noise_window=None,
    data_window=None,
    wavelet_window=None,
    p_window=(-2.0, 6.0),
    min_stations=3,
    detrend=None,
    bandpass=None,
    effective_band=None,
    gap_key="gaps",
    preprocessing=None,
    inventory=None,
    response_options=None,
    gid_options=None,
    gid_output="shaped",
    retry_max_iterations=None,
    array_options=None,
    wavelet_options=None,
    _native_context=None,
):
    """Prepare and deconvolve one event without modifying its input members.

    Inventory supplied with this call triggers instrument response
    removal and SH/SV/L transformation. Otherwise the input must already
    have complete response removal and be in the intended basis. Supply
    options for this step as response_options.

    New default calls use matched P−30 to P+120 s data and source,
    linear detrending in that window and a 5% cosine taper on each edge.
    Custom engines and GID parameter files select legacy preparation
    unless they identify a matched preset or preprocessing="matched"
    is specified. Use preprocessing="legacy" for the former defaults.

    The returned dictionary contains a SeismogramEnsemble under "ensemble"
    for the native ns_gid and group_sparse modes.
    Set gid_output="spikes" for the fitted three-component coefficients on
    the native lag grid, before output shaping. This preserves the same
    quality gates, input indices and retry policy. The default "shaped"
    returns the configured receiver function.
    For array mode, "ensemble" contains the joint, unshaped SV
    TimeSeriesEnsemble.
    Supply array comparison times as a per-member metadata key or callable.
    Each vector gives strictly increasing, P-relative arrival times in the
    same conversion coordinates. If group_penalty is omitted, both array
    penalties are estimated from accepted pre-P SV; provide a group penalty
    explicitly to set sparsity_penalty in array_options.

    Local source uses each station's own direct signal. Robust and consensus
    use deterministic station holdouts with at least two or exactly five
    occupied folds respectively. External GID sources retain their native
    fractional time origins, while array sources are interpolated to their
    integer P origin. The GID engine uses its own parameter-file windows.
    Custom GID data and source windows must match that engine. The default
    preparation noise window is for screening, independent of the native
    noise window. This function clears any external wavelet or noise on a supplied engine.

    With source="incident", predict the longitudinal direct P and early coda
    at each station from other station folds. For each member, supply an east
    and north location in km via wavelet_options["coordinates_key"], default
    "rf_xy_km". An optional travel_time_key supplies an external predicted
    P arrival relative to the member's picked P in seconds. Both keys also
    accept callables. The resulting RF lag is relative to the estimated
    incident arrival. Set include_coda=False for a short-source control or
    calibrate_gain=False to predict amplitude without the held direct pulse.
    By default gain calibration requires at least 0.5 absolute demeaned
    direct-P cosine and fitted P-to-noise RMS ratio of 1.0. Override them
    with min_direct_correlation and min_direct_snr in wavelet_options.
    By default a member without adequate training aperture is rejected.
    Set wavelet_options["unsupported"]="local" to use its own L instead.
    The remaining options configure predict_incident_wavefield. Metadata
    RF_incident and diagnostics["wavelet"] describe support and residual
    timing. One event is independent of other events and can be mapped as a
    single Dask task. Detection and preprocessing options are unchanged.

    Set retry_max_iterations to a larger native iteration cap to retry an
    explicitly capped FrequencyDomainGID NS-GID or group sparse solve once.
    The retry uses the same station data and source wavelet on a fresh
    processor. Each retried station reports initial_qc and the final solve
    diagnostics. diagnostics["retried_indices"] identifies these stations
    in the input order. The returned RF and its QC come from the final
    solve, which can still hit the cap. The default performs no retry.

    With ``effective_band``, a local-source NS-GID or group sparse solve
    uses one fixed passband for each trace through all inverse iterations,
    including any retry. The chosen band conditions L, the three-component
    data and the noise before the native deconvolution. The RF shaping
    wavelet is controlled separately through the GID parameters.
    ``RF_effective_band`` on each RF records the cutoffs. See
    ``diagnostics["effective_band"]`` for reports indexed by input row.

    Each successful native GID station diagnostic includes
    ``full_source_lag_range_s``, an inclusive (first, last) pair of
    P-relative delays in seconds. These are the shifts for which the
    entire selected source fits inside the analysis samples. The range
    uses the source and analysis grid metadata from the final solve
    and is None for unavailable or invalid metadata or empty support.
    It describes physical source coverage. The native solver's search
    uses its own effective impulse response and lag rules.

    Preparation options follow prepare_rf_event, including exclusive
    min_p_snr or p_detection options. See diagnostics["p_detection"] for the
    indexed report in the latter mode. Solver and source estimator
    options can be passed in the respective dictionaries. Returns a dict
    containing ensemble, indices into the original ensemble, rejected rows
    with original index and reason, and diagnostics. Source indices refer to
    diagnostics["prepared_indices"]. Joint solver arrays follow
    diagnostics["array_indices"], which can be shorter after incident source
    screening. Bad configurations raise.
    """
    if method not in ("ns_gid", "group_sparse", "array"):
        raise ValueError("method must be ns_gid, group_sparse, or array")
    if source not in ("local", "robust", "consensus", "incident"):
        raise ValueError("source must be local, robust, consensus, or incident")
    if _native_context is not None and (
        method not in ("ns_gid", "group_sparse") or source != "local"
    ):
        raise ValueError("native spatial context requires a local GID method")
    gid = method != "array"
    if gid_output not in ("shaped", "spikes"):
        raise ValueError("gid_output must be shaped or spikes")
    if not gid and gid_output == "spikes":
        raise ValueError("gid_output='spikes' requires ns_gid or group_sparse")
    if effective_band is not None and (not gid or source != "local"):
        raise ValueError("effective_band requires local-source NS-GID or group sparse")
    gid_options = {} if gid_options is None else dict(gid_options)
    array_options = {} if array_options is None else dict(array_options)
    wavelet_options = {} if wavelet_options is None else dict(wavelet_options)
    if gid:
        if (
            comparison_times_key is not None
            or group_penalty is not None
            or array_options
        ):
            raise ValueError(
                "comparison times and array penalties require method='array'"
            )
        if tuple(components) != (0, 1, 2):
            raise ValueError("native GID requires T, SV, L in components 0, 1, 2")
    else:
        if retry_max_iterations is not None:
            raise ValueError("retry_max_iterations requires a native GID method")
        if engine is not None or gid_options:
            raise ValueError("GID engine settings require a native GID method")
        if not (
            callable(comparison_times_key)
            or isinstance(comparison_times_key, str)
            and comparison_times_key
        ):
            raise ValueError(
                "method='array' requires a comparison-times key or callable"
            )
        if group_penalty is None and "sparsity_penalty" in array_options:
            raise ValueError(
                "explicit sparsity_penalty requires explicit group_penalty"
            )
    if source == "local" and wavelet_options:
        raise ValueError("wavelet_options require a source estimator")

    if preprocessing is None:
        preset = gid_options.get("preset")
        if isinstance(engine, RFdeconProcessor) and engine.md.is_defined("rf_preset"):
            preset = engine.md["rf_preset"]
        preprocessing = (
            "legacy"
            if preset not in _MATCHED_PRESETS.values()
            and (engine is not None or any(k in gid_options for k in ("pf", "preset")))
            else "matched"
        )
    if preprocessing not in ("matched", "legacy"):
        raise ValueError("preprocessing must be matched or legacy")
    matched = preprocessing == "matched"
    if (
        matched
        and gid
        and engine is None
        and not any(k in gid_options for k in ("pf", "preset"))
    ):
        gid_options["preset"] = _MATCHED_PRESETS[method]
    processor = _event_engine(method, engine, gid_options) if gid else None
    if _native_context is not None and processor.algorithm != "FrequencyDomainGID":
        raise ValueError("spatial regularization requires a FrequencyDomainGID engine")
    if inventory is not None:
        if tuple(components) != (0, 1, 2):
            raise ValueError("instrument response correction emits SH, SV, L in order")
        from mspasspy.algorithms.rf_preprocess import preprocess_rf_event

        correction = dict(response_options or {})
        correction.setdefault("arrival_key", arrival_key)
        correction.setdefault("gap_key", gap_key)
        if processor is not None:
            correction.setdefault(
                "output_dt", processor.md.get_double("target_sample_interval")
            )
        ensemble = preprocess_rf_event(ensemble, inventory, **correction)
    elif response_options is not None:
        raise ValueError("response_options require inventory")

    if data_window is None:
        data_window = (
            (processor.dwin.start, processor.dwin.end)
            if processor is not None
            else _MATCHED_WINDOW if matched else (-10.0, 120.0)
        )
    if wavelet_window is None:
        wavelet_window = (
            (processor.waveletwin.start, processor.waveletwin.end)
            if processor is not None
            else data_window if matched else (-5.0, 20.0)
        )
    if noise_window is None:
        noise_window = (
            (processor.nwin.start, processor.nwin.end)
            if matched and gid
            else (-195.0, -45.0) if matched else (-195.0, -65.0)
        )
    retry_processor = (
        None
        if retry_max_iterations is None
        else _event_retry_processor(method, processor, retry_max_iterations)
    )
    prepared = prepare_rf_event(
        ensemble,
        min_p_snr=min_p_snr,
        p_detection=p_detection,
        event_key=event_key,
        station_keys=station_keys,
        arrival_key=arrival_key,
        components=components,
        noise_window=noise_window,
        data_window=data_window,
        wavelet_window=wavelet_window,
        p_window=p_window,
        min_stations=min_stations,
        detrend=detrend,
        bandpass=bandpass,
        effective_band=effective_band,
        window_detrend="linear" if matched and detrend is None else None,
        taper_fraction=0.05 if matched else 0.0,
        gap_key=gap_key,
        preprocessing=preprocessing,
        engine=processor,
    )
    if _native_context is not None:
        _native_context.update(
            prepared=prepared,
            processor=processor,
            retry_processor=retry_processor,
            lag_times={},
        )
        if _native_context.get("capture_sparse_sv", False):
            _native_context["sparse_sv"] = {}
        if _native_context.get("capture_sparse_l", False):
            _native_context["sparse_l"] = {}
    members = prepared["ensemble"].member
    indices = prepared["indices"]
    rejects = list(prepared["rejected"])
    kind = SeismogramEnsemble if gid else TimeSeriesEnsemble
    output = kind(Metadata(prepared["ensemble"]), len(indices))
    diagnostics = dict(
        status=prepared["status"],
        preprocessing=dict(
            name=preprocessing,
            data_window=tuple(data_window),
            wavelet_window=tuple(wavelet_window),
            noise_window=tuple(noise_window),
            window_detrend="linear" if matched and detrend is None else None,
            taper_fraction=0.05 if matched else 0.0,
        ),
        method=method,
        source=source,
        prepared_indices=indices.copy(),
        snr=prepared["snr"].copy(),
        p_detection=prepared["p_detection"],
    )
    if effective_band is not None:
        diagnostics["effective_band"] = prepared.get("effective_band", {})
    if inventory is not None:
        diagnostics["response_correction"] = {
            i: member["RF_preprocessing"]
            for i, member in enumerate(ensemble.member)
            if member.is_defined("RF_preprocessing")
        }
    kept = []
    retried = []

    def reject(index, reason):
        rejects.append(dict(index=int(index), reason=reason))

    def result():
        if retry_processor is not None:
            diagnostics["retried_indices"] = np.asarray(retried, dtype=int)
        if kept:
            output.set_live()
        else:
            output.kill()
        return dict(
            status=diagnostics["status"],
            ensemble=output,
            indices=np.asarray(kept, dtype=int),
            rejected=sorted(rejects, key=lambda row: row["index"]),
            diagnostics=diagnostics,
        )

    if prepared["status"] != "ok":
        for index in indices:
            reject(index, prepared["status"])
        return result()

    n_input = len(ensemble.member)
    for options in (wavelet_options, array_options):
        weights = options.get("quality_weights")
        if weights is not None:
            weights = np.asanyarray(weights)
            if weights.shape != (n_input,):
                raise ValueError(
                    "quality_weights must follow the original ensemble order"
                )
            options["quality_weights"] = weights[indices]
    adjacency = array_options.get("adjacency")
    if adjacency is not None:
        adjacency = (
            adjacency.tocsr()
            if hasattr(adjacency, "tocsr")
            else np.asanyarray(adjacency)
        )
        if adjacency.shape != (n_input, n_input):
            raise ValueError("array adjacency must follow the original ensemble order")
        array_options["adjacency"] = adjacency[indices][:, indices]

    dt = prepared["dt"]
    wavelets = prepared["wavelets"]
    incident = {}
    if source == "incident":
        folds = _event_folds(members, station_keys)
        diagnostics["folds"] = folds
        estimate = predict_prepared_incident(prepared, folds, wavelet_options)
        incident = {r["index"]: r for r in estimate["stations"]}
        use = estimate["accepted"]
        wavelets = estimate["wavelets"][use]
        diagnostics["wavelet"] = estimate["stations"]
        for i in indices[~use]:
            reject(i, incident[int(i)]["status"])
        if int(use.sum()) < min_stations:
            diagnostics["status"] = "insufficient_incident_stations"
            for i in indices[use]:
                reject(i, diagnostics["status"])
            return result()
        members = [members[int(i)] for i in np.flatnonzero(use)]
        indices = indices[use]
        for key in ("t0", "wavelet_t0", "sv", "sv_noise"):
            prepared[key] = prepared[key][use]
        if array_options.get("quality_weights") is not None:
            array_options["quality_weights"] = array_options["quality_weights"][use]
        if array_options.get("adjacency") is not None:
            a = array_options["adjacency"]
            array_options["adjacency"] = a[use][:, use]
    elif source != "local":
        folds = _event_folds(members, station_keys)
        diagnostics["folds"] = folds
        count = len(np.unique(folds))
        if count < 2 or (source == "consensus" and count != 5):
            diagnostics["status"] = "insufficient_source_folds"
            for index in indices:
                reject(index, diagnostics["status"])
            return result()
        estimator = (
            estimate_array_wavelets
            if source == "robust"
            else estimate_array_wavelet_consensus
        )
        fit = estimator(
            wavelets,
            prepared["noise"],
            dt,
            prepared["wavelet_t0"],
            folds,
            **wavelet_options,
        )
        diagnostics["wavelet"] = fit
        wavelets = fit[source]

    if gid:
        diagnostics["stations"] = []
        external_rows = None if source == "local" else wavelets
        if incident:
            external_rows = [
                None if incident[int(i)]["fallback_local"] else v
                for i, v in zip(indices, wavelets, strict=True)
            ]
        for rf, row in _native_event_rows(
            members,
            indices,
            external_rows,
            prepared["wavelet_t0"],
            dt,
            processor,
            retry_processor,
            (
                "group_sparse_max_iterations"
                if method == "group_sparse"
                else "max_iterations"
            ),
            lag_times=None if _native_context is None else _native_context["lag_times"],
            sparse_sv=(
                None if _native_context is None else _native_context.get("sparse_sv")
            ),
            sparse_l=(
                None if _native_context is None else _native_context.get("sparse_l")
            ),
            ns_gid=method == "ns_gid" and _native_context is not None,
            gid_output=gid_output,
        ):
            if "initial_qc" in row:
                retried.append(row["index"])
            diagnostics["stations"].append(row)
            if rf is None:
                reject(row["index"], row["status"])
                continue
            if incident:
                rf["RF_incident"] = {
                    key: val
                    for key, val in incident[row["index"]].items()
                    if val is not None
                }
            if effective_band is not None:
                rf["RF_effective_band"] = prepared["effective_band"][row["index"]]
            output.member.append(rf)
            kept.append(row["index"])
    else:
        times = []
        for index, member in zip(indices, members, strict=True):
            try:
                value = (
                    comparison_times_key(member)
                    if callable(comparison_times_key)
                    else member[comparison_times_key]
                )
            except (KeyError, MsPASSError) as err:
                raise ValueError(f"Missing comparison times for index {index}") from err
            times.append(value)
        if any(np.ma.isMaskedArray(row) for row in times):
            raise ValueError("comparison times must be unmasked")
        zero = int(np.rint(-float(wavelet_window[0]) / dt))
        aligned = _event_grid_source(wavelets, prepared["wavelet_t0"], dt, zero)
        comparison_times = np.asarray(times)
        if group_penalty is None:
            sv_noise = prepared["sv_noise"]
            if sv_noise.shape != prepared["sv"].shape:
                raise ValueError(
                    "automatic penalties require equal-length data and SV noise windows"
                )
            penalties = estimate_array_penalties(
                sv_noise,
                aligned,
                dt,
                prepared["t0"],
                zero,
                comparison_times,
                quality_weights=array_options.get("quality_weights"),
            )
            diagnostics["penalties"] = penalties
            group_penalty = penalties["group_penalty"]
            array_options["sparsity_penalty"] = penalties["sparsity_penalty"]
        fit = array_deconvolution(
            prepared["sv"],
            aligned,
            dt,
            prepared["t0"],
            zero,
            comparison_times,
            group_penalty=group_penalty,
            **array_options,
        )
        diagnostics["array_indices"] = indices.copy()
        diagnostics["array"] = fit
        for i, (member, values) in enumerate(
            zip(members, fit["receiver_functions"], strict=True)
        ):
            finite = np.isfinite(values).all()
            if not finite or not np.any(values):
                reject(indices[i], "zero_output" if finite else "nonfinite_output")
                continue
            rf = _ExtractComponent(member, components[1])
            rf.set_npts(len(values))
            rf.set_t0(float(prepared["t0"][i]))
            rf.set_dt(float(dt))
            rf.data = DoubleVector(values)
            rf["RFdecon_properties"] = {
                "method": "array",
                "converged": bool(fit["converged"]),
                "iterations": int(fit["iterations"]),
                "optimality": float(fit["optimality"]),
            }
            if incident:
                rf["RF_incident"] = {
                    key: val
                    for key, val in incident[int(indices[i])].items()
                    if val is not None
                }
            rf.set_live()
            output.member.append(rf)
            kept.append(int(indices[i]))
    if not kept:
        diagnostics["status"] = "no_valid_outputs"
    elif not gid and not fit["converged"]:
        diagnostics["status"] = "review_nonconvergence"
    return result()
