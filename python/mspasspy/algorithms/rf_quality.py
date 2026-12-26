"""Post-deconvolution quality control for P-aligned three-component RFs.

The three-component QC expects [transverse, SV, longitudinal]. The H–κ
diagnostic accepts a radial TimeSeries or the radial component of TRZ.
Time is in seconds relative to the direct P pick. Decisions use waveform
checks near and before P and optional diagnostics from the solver.
"""

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from math import isfinite, sqrt
from numbers import Real

import numpy as np

_VERSION = 1
_DECISIONS = frozenset(("accept", "review", "reject"))
_CAP_REASONS = frozenset(
    ("max_iterations", "max_spikes", "group_sparse_max_iterations")
)


def _finite_real(value):
    if not isinstance(value, Real) or isinstance(value, (bool, np.bool_)):
        return False
    try:
        return isfinite(value)
    except OverflowError:
        return False


@dataclass(frozen=True)
class RFQualityConfig:
    """Thresholds and time windows for receiver-function QC.

    P search and energy windows are centered on zero. The absolute P peak
    can lie within half a sample of the configured lag limit. The pre-event
    RMS threshold uses SV divided by the absolute longitudinal P peak.
    Setting the residual threshold to None disables its review flag.
    """

    p_search_s: float = 2.0
    p_lag_max_s: float = 0.75
    p_energy_halfwidth_s: float = 0.8
    min_p_energy_fraction: float = 0.55
    pre_event_window: tuple = (-8.0, -2.5)
    max_pre_event_rms_over_p_peak: float = 1.0
    max_residual_energy_fraction: float | None = 0.9
    review_solver_nonconvergence: bool = True

    def __post_init__(self):
        for name in (
            "p_search_s",
            "p_lag_max_s",
            "p_energy_halfwidth_s",
            "min_p_energy_fraction",
            "max_pre_event_rms_over_p_peak",
            "max_residual_energy_fraction",
        ):
            value = getattr(self, name)
            if name == "max_residual_energy_fraction" and value is None:
                continue
            if not _finite_real(value):
                raise ValueError(f"{name} must be a finite real number")
            object.__setattr__(self, name, float(value))

        if not 0 < self.p_lag_max_s < self.p_search_s:
            raise ValueError("require 0 < p_lag_max_s < p_search_s")
        if not 0 < self.p_energy_halfwidth_s < self.p_search_s:
            raise ValueError("require 0 < p_energy_halfwidth_s < p_search_s")
        if not 0 <= self.min_p_energy_fraction <= 1:
            raise ValueError("min_p_energy_fraction must lie in [0, 1]")
        if self.max_pre_event_rms_over_p_peak <= 0:
            raise ValueError("max_pre_event_rms_over_p_peak must be positive")
        if (
            self.max_residual_energy_fraction is not None
            and self.max_residual_energy_fraction < 0
        ):
            raise ValueError("max_residual_energy_fraction must be nonnegative")
        if not isinstance(self.review_solver_nonconvergence, bool):
            raise ValueError("review_solver_nonconvergence must be boolean")

        try:
            start, end = self.pre_event_window
        except (TypeError, ValueError) as exc:
            raise ValueError("pre_event_window must contain two times") from exc
        if not all(_finite_real(value) for value in (start, end)):
            raise ValueError("pre_event_window times must be finite real numbers")
        if not start < end <= -self.p_search_s:
            raise ValueError("pre_event_window must precede the P search window")
        object.__setattr__(self, "pre_event_window", (float(start), float(end)))


_DEFAULT_CONFIG = RFQualityConfig()


def _get_config(config):
    if config is None:
        return _DEFAULT_CONFIG
    if not isinstance(config, RFQualityConfig):
        raise TypeError("config must be an RFQualityConfig")
    return config


def _output(config):
    configuration = asdict(config)
    configuration["pre_event_window"] = list(config.pre_event_window)
    return {
        "version": _VERSION,
        "decision": "reject",
        "score": 0.0,
        "reasons": [],
        "metrics": {
            "longitudinal_p_lag_s": None,
            "longitudinal_p_peak_sign": None,
            "longitudinal_global_peak_lag_s": None,
            "longitudinal_p_to_global_peak": None,
            "longitudinal_global_peak_sign": None,
            "longitudinal_p_dominance": None,
            "longitudinal_p_energy_fraction": None,
            "sv_negative_energy_fraction": None,
            "sv_pre_event_rms_over_p_peak": None,
            "residual_energy_fraction": None,
            "solver_stop_reason": None,
            "solver_converged": None,
        },
        "configuration": configuration,
    }


def _reject(result, reason):
    result["reasons"].append(reason)
    return result


def _solver_diagnostics(solver_qc):
    if not isinstance(solver_qc, Mapping):
        return None, None, None, False
    stop_reason = solver_qc.get(
        "gid_stop_reason",
        solver_qc.get("stop_reason", solver_qc.get("ns_gid_stop_reason")),
    )
    if not isinstance(stop_reason, str) or not stop_reason.strip():
        stop_reason = None
    converged = solver_qc.get(
        "gid_converged", solver_qc.get("converged", solver_qc.get("ns_gid_converged"))
    )
    if isinstance(converged, str):
        converged = {"true": True, "false": False}.get(converged.strip().lower())
    elif isinstance(converged, (bool, np.bool_)):
        converged = bool(converged)
    else:
        converged = None
    residual_keys = (
        "residual_energy_final_fraction",
        "residual_energy_fraction",
        "ns_gid_residual_energy_final_fraction",
    )
    for key in residual_keys:
        if key not in solver_qc:
            continue
        value = solver_qc[key]
        if isinstance(value, (str, Real)) and not isinstance(value, (bool, np.bool_)):
            try:
                residual = float(value)
            except (ValueError, OverflowError):
                pass
            else:
                if isfinite(residual) and residual >= 0.0:
                    return stop_reason, converged, residual, False
        return stop_reason, converged, None, True
    return stop_reason, converged, None, False


def _window_indices(times, lower, upper):
    # Account for roundoff at endpoints while using the actual recorded grid.
    tolerance = 16 * np.finfo(float).eps * max(1.0, abs(lower), abs(upper))
    start = int(np.searchsorted(times, lower - tolerance))
    end = int(np.searchsorted(times, upper + tolerance, side="right"))
    return start, end


def _clipped_peak(values, peak):
    """Detect contiguous identical extremes within the direct-P search."""
    middle = values[1:-1]
    return bool(
        np.any(
            (np.abs(middle) == peak) & (middle == values[:-2]) & (middle == values[2:])
        )
    )


def _abrupt_zero_edge(context, edge):
    # Normalize locally before differencing so that components with different
    # amplitudes can supply independent evidence and large values stay finite.
    scale = np.max(np.abs(context), axis=1)
    scaled = context / np.where(scale > 0, scale, 1.0)[:, None]
    amplitude = np.abs(scaled[:, edge])
    typical_step = np.median(np.abs(np.diff(scaled, axis=1)), axis=1)
    return (amplitude >= 0.3) & (amplitude > 6 * typical_step)


def _possible_zero_fill(values, dt):
    """Find an internal all-component gap with sharp edges on both sides."""
    all_zero = np.all(values == 0.0, axis=0)
    if not np.any(all_zero):
        return False
    context_npts = max(3, round(0.5 / dt) + 1)
    transitions = np.flatnonzero(all_zero[1:] != all_zero[:-1]) + 1
    starts = transitions[all_zero[transitions]]
    ends = transitions[~all_zero[transitions]]
    if all_zero[0]:
        ends = ends[1:]
    for first, end in zip(starts, ends):
        if (
            (end - first) * dt < 1.0
            or first < context_npts
            or end + context_npts > values.shape[1]
        ):
            continue
        left = _abrupt_zero_edge(values[:, first - context_npts : first], -1)
        right = _abrupt_zero_edge(values[:, end : end + context_npts], 0)
        if np.count_nonzero(left & right) >= 2:
            return True
    return False


def _stability_output(max_distance):
    if not _finite_real(max_distance) or not 0 <= max_distance <= 2:
        raise ValueError("max_distance must be a finite number in [0, 2]")
    return {
        "decision": "review",
        "distance": None,
        "max_distance": float(max_distance),
        "reason": None,
    }


def rf_stability(sv_a, sv_b, *, max_distance=1.0):
    """Measure the relative distance between two SV estimates.

    The caller must provide real, one-dimensional samples on the same time
    grid with a common amplitude and polarity convention. For example, both
    estimates can come from the same record and differ only in the noise
    used for deconvolution. No time shift or amplitude adjustment is applied.
    The metric divides the Euclidean difference by the root mean square of
    the two Euclidean norms. It lies in [0, 2] and smaller is more repeatable.

    Return a JSON-compatible dict containing decision ("pass" or "review"),
    distance, max_distance, and reason. Invalid or zero replicates require
    review and have no distance. A distance above max_distance requires review.
    """
    result = _stability_output(max_distance)
    if any(
        np.ma.isMaskedArray(x) and np.ma.getmaskarray(x).any() for x in (sv_a, sv_b)
    ):
        result["reason"] = "masked_replicate"
        return result
    try:
        arrays = [np.asarray(x) for x in (sv_a, sv_b)]
        if any(x.ndim != 1 or not x.size or x.dtype.kind not in "iuf" for x in arrays):
            result["reason"] = "invalid_replicate_shape"
            return result
        with np.errstate(over="ignore", invalid="ignore"):
            a, b = (x.astype(np.float64, copy=False) for x in arrays)
    except (TypeError, ValueError, OverflowError):
        result["reason"] = "invalid_replicate_shape"
        return result
    if a.size != b.size:
        result["reason"] = "replicate_length_mismatch"
        return result
    if not (np.isfinite(a).all() and np.isfinite(b).all()):
        result["reason"] = "nonfinite_replicate"
        return result
    amplitude_a = float(np.max(np.abs(a)))
    amplitude_b = float(np.max(np.abs(b)))
    if not (amplitude_a and amplitude_b):
        result["reason"] = "zero_replicate"
        return result

    # A shared scale avoids overflow and preserves differences in gain.
    scale = max(amplitude_a, amplitude_b)
    a_scaled, b_scaled = a / scale, b / scale
    delta = a_scaled - b_scaled
    energy = (float(np.dot(a_scaled, a_scaled)) + float(np.dot(b_scaled, b_scaled))) / 2
    distance = min(2.0, sqrt(float(np.dot(delta, delta)) / energy))
    result["distance"] = distance
    if distance > max_distance:
        result["reason"] = "unstable_replicates"
    else:
        result["decision"] = "pass"
    return result


def _rf_window_arrays(traces, window):
    """Validate an identical P-relative grid and slice a closed interval."""
    from mspasspy.ccore.seismic import Seismogram

    baseline = traces[0]
    try:
        lower, upper = window
    except (TypeError, ValueError) as exc:
        raise ValueError("window must contain two finite times") from exc
    if not all(_finite_real(bound) for bound in (lower, upper)) or lower > upper:
        raise ValueError("window must have finite, ordered bounds")

    grid = (baseline.t0, baseline.dt, baseline.npts)
    t0, dt, npts = grid
    if not isfinite(t0) or not isfinite(dt) or dt <= 0 or npts < 1:
        raise ValueError(
            "the sample grid must have finite times and positive dt and npts"
        )
    arrays = []
    for trace in traces:
        if trace.dead() or not trace.time_is_relative():
            raise ValueError("all waveforms must be live and P-relative")
        if (trace.t0, trace.dt, trace.npts) != grid:
            raise ValueError("all waveforms must have identical t0, dt, and npts")
        samples = np.asarray(trace.data)
        shape = (3, npts) if isinstance(trace, Seismogram) else (npts,)
        if samples.shape != shape or not np.isfinite(samples).all():
            raise ValueError(
                "all waveforms must have the expected finite sample arrays"
            )
        arrays.append(samples[1] if isinstance(trace, Seismogram) else samples)

    with np.errstate(over="ignore", invalid="ignore"):
        times = t0 + dt * np.arange(npts)
    if not np.isfinite(times[-1]) or np.any(times[1:] <= times[:-1]):
        raise ValueError("the sample times must be finite and strictly increasing")
    # Include endpoints within floating-point roundoff without snapping a
    # genuinely off-grid bound to its nearest sample. Include the origin's
    # scale because t0 + i * dt can nearly cancel near zero.
    lower, upper = float(lower), float(upper)
    epsilon = 8 * float(np.finfo(float).eps)
    maximum_tolerance = dt * 1e-6
    lower_roundoff = min(maximum_tolerance, epsilon * max(1.0, abs(t0), abs(lower)))
    upper_roundoff = min(maximum_tolerance, epsilon * max(1.0, abs(t0), abs(upper)))
    if lower + lower_roundoff < times[0] or upper - upper_roundoff > times[-1]:
        raise ValueError("window must lie inside the waveform support")
    start = np.searchsorted(times, lower - lower_roundoff)
    end = np.searchsorted(times, upper + upper_roundoff, side="right")
    if start == end:
        raise ValueError("window must contain a sample")
    return [values[start:end] for values in arrays]


def rf_perturbation_symmetry(baseline, positive, negative, *, window):
    """Measure odd and even RF responses to an equal and opposite perturbation.

    Pass three live P-relative SV TimeSeries or three SH/SV/L Seismograms
    with identical clocks. Supply the baseline and two new RF solutions
    after adding and subtracting the same input perturbation. The closed
    window is in seconds. Only the SV output enters the calculation.

    Return RMS amplitudes in RF units, the fraction of perturbation energy
    in the even response, and the sample count. A zero response has an
    undefined fraction (None). A purely odd response can be large or have
    the wrong sign. This diagnostic makes no acceptance decision.
    """
    from mspasspy.ccore.seismic import Seismogram, TimeSeries

    traces = (baseline, positive, negative)
    if not any(
        all(isinstance(x, cls) for x in traces) for cls in (Seismogram, TimeSeries)
    ):
        raise TypeError("supply three Seismograms or three TimeSeries")
    b, p, m = _rf_window_arrays(traces, window)
    # Half differences keep opposite signs near the floating-point limit
    # representable. The even response averages the two signed departures.
    try:
        with np.errstate(over="raise", invalid="raise", under="ignore"):
            odd = p * 0.5 - m * 0.5
            even = (p * 0.5 - b * 0.5) + (m * 0.5 - b * 0.5)
            root_n = sqrt(len(b))
            odd_rms = float(np.hypot.reduce(odd / root_n))
            even_rms = float(np.hypot.reduce(even / root_n))
    except FloatingPointError as exc:
        raise ValueError("perturbation amplitudes exceed floating point range") from exc
    scale = max(odd_rms, even_rms)
    fraction = None
    if scale > 0:
        a = (odd_rms / scale) ** 2
        c = (even_rms / scale) ** 2
        fraction = c / (a + c)
    return {
        "odd_rms": odd_rms,
        "even_rms": even_rms,
        "even_fraction": fraction,
        "npts": len(b),
    }


def rf_probe_response(
    baseline, positive, negative, reference, *, amplitude, window, one_sided=False
):
    """Measure recovery of a signed conversion probe on its existing P-time grid.

    Supply matched live Seismograms and use their SV component (index 1), or
    supply matched live TimeSeries. The reference is a live TimeSeries with
    the expected response to a unit-coefficient probe, already on the same
    grid. All clocks must be relative to P. No alignment, resampling,
    normalization by a direct P peak, or modification of the inputs occurs.

    For the positive and negative amplitudes +a and -a, the odd response is
    (positive - negative) / (2a). Return its projection coefficient onto the
    reference, its relative L2 error, the relative L2 norm of the even
    response (positive + negative - 2 * baseline) / (2a), and the number of
    samples in the closed physical time window. Both window bounds must be
    inside the trace support, and the reference must be nonzero in the window.
    Set one_sided=True to also return positive_gain and negative_gain,
    the signed projections of (positive - baseline) / a and
    (baseline - negative) / a. Both equal one for perfect recovery.
    Invalid inputs or nonfinite computations raise an exception.
    """
    from mspasspy.ccore.seismic import Seismogram, TimeSeries

    if not isinstance(one_sided, (bool, np.bool_)):
        raise TypeError("one_sided must be boolean")
    if not _finite_real(amplitude) or float(amplitude) <= 0:
        raise ValueError("amplitude must be a positive finite real number")
    amplitude = float(amplitude)
    if isinstance(baseline, Seismogram):
        rf_type = Seismogram
    elif isinstance(baseline, TimeSeries):
        rf_type = TimeSeries
    else:
        raise TypeError("baseline must be a Seismogram or TimeSeries")
    if not isinstance(positive, rf_type) or not isinstance(negative, rf_type):
        raise TypeError("baseline, positive, and negative must share a waveform type")
    if not isinstance(reference, TimeSeries):
        raise TypeError("reference must be a TimeSeries")

    b, p, m, h = _rf_window_arrays((baseline, positive, negative, reference), window)
    reference_scale = np.max(np.abs(h))
    if reference_scale == 0:
        raise ValueError("reference must be nonzero in the window")

    # Scale the reference before dot products to avoid squaring extreme units.
    # Halve the signed samples before subtracting to avoid avoidable overflow.
    try:
        with np.errstate(over="raise", invalid="raise", divide="raise", under="ignore"):
            h = h / reference_scale
            ref_energy = np.dot(h, h)
            ref_norm = sqrt(ref_energy)
            p_half, m_half, b_half = p * 0.5, m * 0.5, b * 0.5
            odd = ((p_half - m_half) / amplitude) / reference_scale
            even = (
                ((p_half - b_half) + (m_half - b_half)) / amplitude
            ) / reference_scale
            gain = np.dot(odd, h / ref_energy)
            relative_error = np.hypot.reduce((odd - h) / ref_norm)
            relative_even = np.hypot.reduce(even / ref_norm)
            if one_sided:
                # Form each difference directly. Subtracting two nearly
                # equal odd/even projections can erase the smaller slope.
                def slope(difference):
                    scaled = (difference / amplitude) / reference_scale
                    return float(2.0 * np.dot(scaled, h / ref_energy))

                forward = slope(p_half - b_half)
                backward = slope(b_half - m_half)
    except FloatingPointError as exc:
        raise ValueError("probe response computation overflowed") from exc
    if not all(isfinite(value) for value in (gain, relative_error, relative_even)):
        raise ValueError("probe response computation produced nonfinite metrics")
    result = {
        "gain": float(gain),
        "relative_error": float(relative_error),
        "relative_even": float(relative_even),
        "npts": len(h),
    }
    if one_sided:
        if not (isfinite(forward) and isfinite(backward)):
            raise ValueError("one-sided gain is nonfinite")
        result.update(positive_gain=forward, negative_gain=backward)
    return result


def rf_template_scores(observed, first, second, *, window):
    """Score two fixed, signed predictions against one P-relative RF.

    Observed is an SV TimeSeries or an SH/SV/L Seismogram (use index 1).
    Supply two live TimeSeries with expected polarity and shaping on
    the same grid. The closed window is in seconds. No lag is fitted.

    Return signed projection coefficients and fractions of observed
    energy explained by fitting a nonnegative amplitude to each template.
    Contrast is the second fraction minus the first. A silent observation
    has zero fractions and sets zero_energy. Compare signal-free controls
    before interpreting a preference as evidence for a conversion.
    """
    from mspasspy.ccore.seismic import Seismogram, TimeSeries

    if not isinstance(observed, (Seismogram, TimeSeries)):
        raise TypeError("observed must be a Seismogram or TimeSeries")
    if not isinstance(first, TimeSeries) or not isinstance(second, TimeSeries):
        raise TypeError("both templates must be TimeSeries")
    y, a, b = _rf_window_arrays((observed, first, second), window)
    scale = np.max(np.abs(y))
    if scale:
        y = y / scale
    energy = np.dot(y, y)
    coefficients, fractions, units = [], [], []
    for h in (a, b):
        hscale = np.max(np.abs(h))
        if not hscale:
            raise ValueError("each template must be nonzero in the window")
        h = h / hscale
        length = sqrt(np.dot(h, h))
        unit = h / length
        units.append(unit)
        projection = np.dot(y, unit)
        with np.errstate(over="ignore", under="ignore", invalid="ignore"):
            coefficient = (projection / length) * scale / hscale
        if not isfinite(coefficient):
            raise ValueError("template coefficient overflowed")
        fraction = min(1.0, max(0.0, projection) ** 2 / energy) if energy else 0.0
        coefficients.append(float(coefficient))
        fractions.append(float(fraction))
    return {
        "npts": len(y),
        "zero_energy": bool(scale == 0),
        "template_cosine": float(np.clip(np.dot(*units), -1.0, 1.0)),
        "coefficients": coefficients,
        "explained_fractions": fractions,
        "contrast": fractions[1] - fractions[0],
    }


def rf_hk_phase_scores(
    radial,
    ray_parameter_s_km,
    thickness_km,
    vp_vs,
    *,
    vp_km_s=6.3,
    phase_weights=(0.7, 0.2, 0.1),
    normalization_window=(-6.0, 45.0),
):
    """Sample the three modeled H–κ phases of one radial receiver function.

    Supply a live P-relative radial TimeSeries or a live P-relative TRZ
    Seismogram whose radial component is at index 1. Keep the radial polarity
    consistent with a positive Ps, positive PpPs and negative PpSs + PsPs.
    The model uses a single crustal layer, scalar ray parameter in s/km,
    scalar P speed in km/s, and broadcastable thickness in km and Vp/Vs.

    Each phase value is linearly interpolated at its modeled P-relative
    lag and divided by the maximum absolute radial amplitude in the
    inclusive normalization window. The output ``ps``, ``ppps`` and
    ``ppss`` use signs +, + and − respectively. Their weighted sum is
    ``score``, using the three supplied nonnegative weights directly.
    The dict also contains the corresponding ``*_lag_s`` values and the
    positive normalization amplitude ``scale``. All phase and score
    values have the broadcast shape of the model parameters. The
    normalization window and every phase lag must lie inside recorded
    support. This diagnostic neither searches for arrival peaks nor
    changes the input RF or its quality decision.
    """
    from mspasspy.ccore.seismic import Seismogram, TimeSeries

    if not isinstance(radial, (TimeSeries, Seismogram)):
        raise TypeError("radial must be a TimeSeries or TRZ Seismogram")
    if radial.dead() or not radial.time_is_relative():
        raise ValueError("radial must be live and P-relative")
    if not (_finite_real(radial.dt) and radial.dt > 0 and _finite_real(radial.t0)):
        raise ValueError("radial must have a finite clock and positive dt")
    samples = np.asarray(radial.data)
    if isinstance(radial, Seismogram):
        if samples.shape != (3, radial.npts):
            raise ValueError("invalid TRZ Seismogram shape")
        samples = samples[1]
    if (
        samples.shape != (radial.npts,)
        or radial.npts < 2
        or not np.isfinite(samples).all()
    ):
        raise ValueError("radial must have at least two finite waveform samples")
    with np.errstate(over="ignore", invalid="ignore"):
        times = radial.t0 + radial.dt * np.arange(radial.npts)
    if not np.isfinite(times).all() or np.any(np.diff(times) <= 0):
        raise ValueError("radial sample times must be finite and increasing")
    if not (_finite_real(ray_parameter_s_km) and ray_parameter_s_km >= 0):
        raise ValueError("ray_parameter_s_km must be finite and nonnegative")
    if not (_finite_real(vp_km_s) and vp_km_s > 0):
        raise ValueError("vp_km_s must be finite and positive")
    p, vp = float(ray_parameter_s_km), float(vp_km_s)
    if p >= 1.0 / vp:
        raise ValueError("ray parameter must be below the critical P slowness")

    def finite_array(values, name):
        array = np.asanyarray(values)
        if np.ma.is_masked(array) or array.dtype.kind not in "fiu":
            raise ValueError(f"{name} must contain finite real numbers")
        with np.errstate(over="ignore", invalid="ignore"):
            array = np.asarray(array, dtype=float)
        if not array.size or not np.isfinite(array).all():
            raise ValueError(f"{name} must contain finite real numbers")
        return array

    h = finite_array(thickness_km, "thickness_km")
    kappa = finite_array(vp_vs, "vp_vs")
    if np.any(h <= 0) or np.any(kappa <= 1):
        raise ValueError("require positive thickness_km and vp_vs greater than one")
    try:
        h, kappa = np.broadcast_arrays(h, kappa)
    except ValueError as exc:
        raise ValueError("thickness_km and vp_vs must be broadcastable") from exc
    weights = finite_array(phase_weights, "phase_weights")
    if weights.shape != (3,) or np.any(weights < 0) or not np.any(weights > 0):
        raise ValueError(
            "phase_weights must contain three nonnegative values with positive total"
        )
    window = finite_array(normalization_window, "normalization_window")
    if window.shape != (2,) or not times[0] <= window[0] < window[1] <= times[-1]:
        raise ValueError(
            "normalization_window must be increasing and inside recorded support"
        )
    window_samples = samples[(times >= window[0]) & (times <= window[1])]
    if not window_samples.size:
        raise ValueError("normalization_window contains no recorded samples")
    scale = float(np.max(np.abs(window_samples)))
    if scale <= 0:
        raise ValueError("radial amplitude in normalization_window must be nonzero")

    with np.errstate(over="ignore", invalid="ignore", divide="ignore"):
        qp = np.sqrt(1.0 - (p * vp) ** 2) / np.float64(vp)
        qs = (kappa / vp) * np.sqrt(1.0 - (p * vp / kappa) ** 2)
        lags = (h * (qs - qp), h * (qs + qp), 2.0 * (h * qs))
    if any(
        not np.isfinite(lag).all() or np.any(lag < times[0]) or np.any(lag > times[-1])
        for lag in lags
    ):
        raise ValueError(
            "modeled H–κ phase lags must be finite and inside recorded support"
        )
    with np.errstate(over="ignore", invalid="ignore"):
        ps, ppps, ppss = (
            sign * np.interp(lag, times, samples) / scale
            for sign, lag in zip((1, 1, -1), lags, strict=True)
        )
        score = weights[0] * ps + weights[1] * ppps + weights[2] * ppss
    if not all(np.isfinite(value).all() for value in (ps, ppps, ppss, score)):
        raise ValueError("normalized H–κ phase scores must be finite")
    return dict(
        score=score,
        ps=ps,
        ppps=ppps,
        ppss=ppss,
        ps_lag_s=lags[0],
        ppps_lag_s=lags[1],
        ppss_lag_s=lags[2],
        scale=scale,
    )


def rf_hk_station_stack(
    ensemble,
    thickness_km,
    vp_vs,
    *,
    station_key,
    family_key,
    ray_parameter_key,
    exclude_family=None,
    vp_km_s=6.3,
    phase_weights=(0.7, 0.2, 0.1),
    normalization_window=(-6.0, 45.0),
):
    """Stack radial H–κ predictions for one station, averaging by source family.

    Supply a live TimeSeriesEnsemble of radial RFs or a live SeismogramEnsemble
    in T/R/Z order. Member metadata must identify one physical station,
    a source family and ray parameter in s/km. Identifiers may be strings,
    integers or BSON ObjectIds. Exclude a whole family before reading samples,
    for example when scoring an independent earthquake. Dead members are
    skipped and reported. Require two or more retained source families.

    Return a score grid indexed by increasing thickness and Vp/Vs, the first
    maximizing cell in row-major order, flags for a tied or boundary maximum,
    and the original member indices used, omitted and dead. Neither the grid
    search nor the flags make a QC decision. Inputs are not modified.
    """
    from bson import ObjectId
    from numbers import Integral
    from mspasspy.ccore.seismic import SeismogramEnsemble, TimeSeriesEnsemble

    if not isinstance(ensemble, (TimeSeriesEnsemble, SeismogramEnsemble)):
        raise TypeError(
            "expected a radial TimeSeriesEnsemble or T/R/Z SeismogramEnsemble"
        )
    if not ensemble.live:
        raise ValueError("ensemble must be live")
    keys = (station_key, family_key, ray_parameter_key)
    if not all(isinstance(k, str) and k.strip() for k in keys) or len(set(keys)) != 3:
        raise ValueError("supply three distinct nonempty member metadata keys")

    def identity(value):
        if (isinstance(value, str) and value.strip()) or isinstance(value, ObjectId):
            return value
        if isinstance(value, Integral) and not isinstance(value, (bool, np.bool_)):
            return int(value)
        raise ValueError(
            "station and family identifiers must be nonempty strings, integers or ObjectIds"
        )

    def grid_axis(values):
        a = np.asanyarray(values)
        if (
            a.ndim != 1
            or a.size < 2
            or np.ma.is_masked(a)
            or a.dtype.kind not in "fiu"
            or not np.isfinite(a).all()
        ):
            raise ValueError(
                "supply finite one-dimensional grid axes with at least two values"
            )
        a = np.asarray(a, dtype=float)
        if not np.all(a[1:] > a[:-1]):
            raise ValueError("grid axes must be strictly increasing")
        return a

    h, k = grid_axis(thickness_km), grid_axis(vp_vs)
    if exclude_family is not None:
        exclude_family = identity(exclude_family)
    station = None
    families = {}
    excluded, dead = [], []
    for i, trace in enumerate(ensemble.member):
        if trace.dead():
            dead.append(i)
            continue
        if not trace.is_defined(station_key) or not trace.is_defined(family_key):
            raise ValueError(f"missing station or family identifier at member {i}")
        current = identity(trace[station_key])
        if station is None:
            station = current
        if current != station:
            raise ValueError("all live records must identify the same station")
        family = identity(trace[family_key])
        if family == exclude_family:
            excluded.append(i)
        else:
            families.setdefault(family, []).append(i)
    if exclude_family is not None and not excluded:
        raise ValueError("exclude_family did not match a live member")
    if len(families) < 2:
        raise ValueError("at least two retained source families are required")

    stack = np.zeros((h.size, k.size))
    for members in families.values():
        group = np.zeros_like(stack)
        for i in members:
            trace = ensemble.member[i]
            if not trace.is_defined(ray_parameter_key):
                raise ValueError(f"missing ray parameter at member {i}")
            sample = rf_hk_phase_scores(
                trace,
                trace[ray_parameter_key],
                h[:, None],
                k[None, :],
                vp_km_s=vp_km_s,
                phase_weights=phase_weights,
                normalization_window=normalization_window,
            )
            group += sample["score"] / len(members)
        stack += group / len(families)
    if not np.isfinite(stack).all():
        raise ValueError("nonfinite station stack")
    i, j = np.unravel_index(stack.argmax(), stack.shape)
    return {
        "score": stack,
        "thickness_km": float(h[i]),
        "vp_vs": float(k[j]),
        "maximum": float(stack[i, j]),
        "boundary": bool(i in (0, h.size - 1) or j in (0, k.size - 1)),
        "tied": bool(np.count_nonzero(stack == stack[i, j]) > 1),
        "family_count": len(families),
        "used_indices": sorted(i for group in families.values() for i in group),
        "excluded_indices": excluded,
        "dead_indices": dead,
    }


def _record_stability(result, replicates, max_distance, npts):
    if replicates is None:
        return
    if isinstance(replicates, (tuple, list)) and len(replicates) == 2:
        stability = rf_stability(*replicates, max_distance=max_distance)
        if stability["distance"] is not None and len(replicates[0]) != npts:
            stability.update(
                decision="review", distance=None, reason="replicate_length_mismatch"
            )
    else:
        stability = _stability_output(max_distance)
        stability["reason"] = "invalid_replicate_shape"
    result["stability"] = stability


def score_rf(
    data,
    dt,
    t0,
    *,
    solver_qc=None,
    config=None,
    replicates=None,
    max_stability_distance=1.0,
):
    """Score a three-by-N real array on the P-relative grid (dt, t0).

    Return a JSON-compatible dict with version, decision, score, reasons,
    metrics, and configuration. Accept requires valid waveform data and no
    failed checks. Review flags records with questionable waveform or solver
    diagnostics. Reject identifies unusable records. The score summarizes
    waveform checks on a 0 to 1 scale and is a diagnostic, with higher
    values indicating better alignment, stronger concentration of the
    longitudinal energy around P, and lower pre-event SV leakage.
    Accepted records can have either longitudinal polarity. The absolute
    longitudinal peak over the available record, its sign and the ratio of
    the P-window peak to it are diagnostics only. Equal absolute peaks
    prefer the one nearest zero. If the P window contains only zeros and
    another sample is nonzero, the ratio is zero.

    Solver QC may be omitted. It contributes review flags and diagnostics
    when available. Neither the score nor the waveform decision depends
    on the amplitude of a particular crustal or mantle arrival. Supply
    replicates=(sv_a, sv_b) to attach an additional full-record repeatability
    check. Its review flag affects the decision without changing the score.
    """
    config = _get_config(config)
    result = _output(config)
    reasons = result["reasons"]
    metrics = result["metrics"]
    if np.ma.isMaskedArray(data) and np.ma.getmaskarray(data).any():
        return _reject(result, "masked_waveform")
    try:
        values = np.asarray(data)
        if values.dtype.kind not in "iuf" or values.ndim != 2 or values.shape[0] != 3:
            return _reject(result, "invalid_shape")
        with np.errstate(over="ignore", invalid="ignore"):
            values = values.astype(np.float64, copy=False)
    except (TypeError, ValueError, OverflowError):
        return _reject(result, "invalid_shape")
    if values.shape[1] == 0:
        return _reject(result, "invalid_shape")
    _record_stability(result, replicates, max_stability_distance, values.shape[1])
    if not np.isfinite(values).all():
        return _reject(result, "nonfinite_waveform")
    if not (_finite_real(dt) and _finite_real(t0)):
        return _reject(result, "invalid_time_axis")
    dt, t0 = float(dt), float(t0)
    if dt <= 0.0 or not isfinite(t0 + (values.shape[1] - 1) * dt):
        return _reject(result, "invalid_time_axis")

    times = t0 + dt * np.arange(values.shape[1])
    longitudinal = values[2]
    absolute_longitudinal = np.abs(longitudinal)
    global_peak = float(np.max(absolute_longitudinal))
    if global_peak:
        candidates = np.flatnonzero(absolute_longitudinal == global_peak)
        global_index = candidates[np.argmin(np.abs(times[candidates]))]
        metrics.update(
            longitudinal_global_peak_lag_s=float(times[global_index]),
            longitudinal_global_peak_sign=1 if longitudinal[global_index] > 0 else -1,
        )

    pre_start, pre_end = config.pre_event_window
    p_search = config.p_search_s
    p_first, p_last = _window_indices(times, -p_search, p_search)
    abs_p = absolute_longitudinal[p_first:p_last]
    peak = float(np.max(abs_p, initial=0.0))
    if (
        global_peak
        and p_last - p_first >= 3
        and t0 <= -p_search + 0.5 * dt
        and times[-1] >= p_search - 0.5 * dt
    ):
        metrics["longitudinal_p_to_global_peak"] = peak / global_peak

    # Allow sample rounding at the outer edges of the required support.
    if t0 > pre_start + 0.5 * dt or times[-1] < p_search - 0.5 * dt:
        return _reject(result, "insufficient_time_support")
    pre_first, pre_last = _window_indices(times, pre_start, pre_end)
    halfwidth = config.p_energy_halfwidth_s
    core_first, core_last = _window_indices(times, -halfwidth, halfwidth)
    if min(pre_last - pre_first, p_last - p_first, core_last - core_first) < 3:
        return _reject(result, "insufficient_time_support")

    sv = values[1]
    p_samples = longitudinal[p_first:p_last]
    # For equal absolute peaks, prefer the sample nearest the reference pick.
    if not peak:
        reason = "missing_p_peak" if np.any(longitudinal) else "zero_longitudinal"
        return _reject(result, reason)
    radial_scale = float(np.max(np.abs(sv)))
    if not radial_scale:
        return _reject(result, "zero_radial")
    if np.all(longitudinal == longitudinal[0]):
        reasons.append("flat_longitudinal")
    if np.all(sv == sv[0]):
        reasons.append("flat_radial")
    candidate_indices = np.flatnonzero(abs_p == peak)
    peak_index = (
        p_first
        + candidate_indices[np.argmin(np.abs(times[p_first + candidate_indices]))]
    )
    lag = float(times[peak_index])
    core = longitudinal[core_first:core_last] / peak
    scaled_p = p_samples / peak
    concentration = min(1.0, float(np.dot(core, core) / np.dot(scaled_p, scaled_p)))
    outside_core = max(
        np.max(abs_p[: core_first - p_first], initial=0.0),
        np.max(abs_p[core_last - p_first :], initial=0.0),
    )
    # The direct-P peak is shared by all components. Scaling the pre-event
    # window first avoids underflow and ensures late radial energy does not
    # dilute an early artifact.
    pre_sv = sv[pre_first:pre_last]
    pre_scale = float(np.max(np.abs(pre_sv)))
    if pre_scale:
        unit_pre = pre_sv / pre_scale
        pre_rms = pre_scale * sqrt(float(np.dot(unit_pre, unit_pre)) / unit_pre.size)
    else:
        pre_rms = 0.0
    leakage = pre_rms / peak
    sv_scaled = sv / radial_scale
    sv_negative = sv_scaled[: np.searchsorted(times, 0.0)]
    negative_fraction = float(
        np.dot(sv_negative, sv_negative) / np.dot(sv_scaled, sv_scaled)
    )

    stop_reason, converged, residual, invalid_residual = _solver_diagnostics(solver_qc)
    metrics.update(
        longitudinal_p_lag_s=lag,
        longitudinal_p_peak_sign=1 if longitudinal[peak_index] > 0 else -1,
        longitudinal_p_dominance=1.0 - float(outside_core) / peak,
        longitudinal_p_energy_fraction=concentration,
        sv_negative_energy_fraction=negative_fraction,
        sv_pre_event_rms_over_p_peak=leakage if isfinite(leakage) else None,
        residual_energy_fraction=residual,
        solver_stop_reason=stop_reason,
        solver_converged=converged,
    )

    lag_limit = config.p_lag_max_s + 0.5 * dt
    if abs(lag) > lag_limit:
        reasons.append("misaligned_p_peak")
    if concentration < config.min_p_energy_fraction:
        reasons.append("low_p_concentration")
    if leakage > config.max_pre_event_rms_over_p_peak:
        reasons.append("pre_event_sv_leakage")
    if _clipped_peak(p_samples, peak):
        reasons.append("clipped_p_peak")
    if _possible_zero_fill(values, dt):
        reasons.append("possible_zero_fill")
    residual_limit = config.max_residual_energy_fraction
    if residual_limit is not None:
        if invalid_residual:
            reasons.append("invalid_solver_residual")
        elif residual is not None and residual > residual_limit:
            reasons.append("high_solver_residual")
    if config.review_solver_nonconvergence and (
        converged is False or stop_reason in _CAP_REASONS
    ):
        reasons.append("solver_nonconvergence")
    if "stability" in result and result["stability"]["reason"] is not None:
        reasons.append(result["stability"]["reason"])

    # Average three continuous waveform indicators on a common 0 to 1 scale.
    # Optional solver metadata affects triage without changing the ranking.
    alignment = 1.0 / (1.0 + abs(lag) / lag_limit)
    leakage_term = 1.0 / (1.0 + leakage / config.max_pre_event_rms_over_p_peak)
    result["score"] = (alignment + concentration + leakage_term) / 3.0
    result["decision"] = "review" if reasons else "accept"
    return result


def _validate_solver_qc_key(solver_qc_key):
    if solver_qc_key is not None and (
        not isinstance(solver_qc_key, str) or not solver_qc_key
    ):
        raise ValueError("solver_qc_key must be a nonempty string or None")


def rf_quality(
    d,
    *,
    solver_qc_key="RFdecon_properties",
    config=None,
    replicates=None,
    max_stability_distance=1.0,
):
    """Return the QC report for a Seismogram without modifying it.

    The caller is responsible for supplying a [T, SV, L] receiver function
    with zero referenced to P. MsPASS relative time is required. Use
    solver_qc_key=None to skip optional solver metadata. Supply
    replicates=(sv_a, sv_b) to include the repeatability check in score_rf.
    """
    from mspasspy.ccore.seismic import Seismogram

    if not isinstance(d, Seismogram):
        raise TypeError("d must be a Seismogram")
    config = _get_config(config)
    _validate_solver_qc_key(solver_qc_key)
    if d.dead():
        return _reject(_output(config), "dead_input")
    if not d.time_is_relative():
        return _reject(_output(config), "absolute_time")
    if d.npts != np.asarray(d.data).shape[-1]:
        return _reject(_output(config), "invalid_shape")
    qc = None
    if solver_qc_key is not None and d.is_defined(solver_qc_key):
        qc = d[solver_qc_key]
    return score_rf(
        d.data,
        d.dt,
        d.t0,
        solver_qc=qc,
        config=config,
        replicates=replicates,
        max_stability_distance=max_stability_distance,
    )


def select_receiver_functions(
    ensemble,
    *,
    include=("accept",),
    output_key="RF_quality",
    solver_qc_key="RFdecon_properties",
    config=None,
):
    """Return a SeismogramEnsemble of independent, annotated member copies.

    The input order, metadata and member live states are preserved for
    selected members. Use include=("accept", "review", "reject") for a
    complete annotated audit. The returned ensemble is live only if the
    input ensemble was live and any retained member is live.
    """
    from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble
    from mspasspy.ccore.utility import Metadata

    if not isinstance(ensemble, SeismogramEnsemble):
        raise TypeError("ensemble must be a SeismogramEnsemble")
    if not isinstance(output_key, str) or not output_key:
        raise ValueError("output_key must be a nonempty string")
    config = _get_config(config)
    _validate_solver_qc_key(solver_qc_key)
    decisions = (
        frozenset((include,)) if isinstance(include, str) else frozenset(include)
    )
    if not decisions <= _DECISIONS:
        raise ValueError("include must contain accept, review, or reject")
    result = SeismogramEnsemble(Metadata(ensemble), len(ensemble.member))
    result.elog = ensemble.elog
    for datum in ensemble.member:
        report = rf_quality(datum, solver_qc_key=solver_qc_key, config=config)
        if report["decision"] in decisions:
            copy = Seismogram(datum)
            copy[output_key] = report
            result.member.append(copy)
    result.live = ensemble.live and any(datum.live for datum in result.member)
    return result
