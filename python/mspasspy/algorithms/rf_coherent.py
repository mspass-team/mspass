"""Source- and path-profiled elastic receiver-function inversion for MsPASS.

The observations are calibrated native ENZ SeismogramEnsembles with one event
per ensemble. Supply a reference elastic wavefield and its derivatives in a
common structural basis, together with the ray geometry for each event. The
solver shares only the structural coefficients across events. It estimates a
complex incident correction per event and direct/coda delays per record.

The linearization and priors assume small structural perturbations and use an
event-wide horizontal slowness vector. Validate the supplied forward model
and station alignment on the target acquisition before interpreting results.
"""

from dataclasses import dataclass, replace
from numbers import Integral, Real
from operator import itemgetter

import numpy as np
from scipy.ndimage import gaussian_filter1d
from scipy.linalg import solve
from scipy.signal.windows import tukey

from mspasspy.ccore.seismic import (
    SeismogramEnsemble,
    TimeReferenceType,
    TimeSeries,
    TimeSeriesEnsemble,
)


@dataclass(frozen=True)
class _SourceOperator:
    windowed: np.ndarray
    taper_edge: np.ndarray
    coda_derivative: np.ndarray
    response: np.ndarray

    def subset(self, index):
        return replace(
            self,
            windowed=self.windowed[index],
            taper_edge=self.taper_edge[index],
            coda_derivative=self.coda_derivative[index],
        )


@dataclass(frozen=True)
class PreparedKernel:
    """Reusable event geometry and RF-domain reference and sensitivity operators.

    Construct via :func:`prepare_kernel` and treat its arrays as read-only.
    """

    ids: tuple
    dt: float
    nfft: int
    t0: float
    nt: int
    bins: np.ndarray
    early: np.ndarray
    late: np.ndarray
    decon: np.ndarray
    rotation: np.ndarray
    taper: np.ndarray
    phase: np.ndarray
    arrivals: np.ndarray
    source_lags: np.ndarray | None = None
    source_operator: _SourceOperator | None = None
    reference_inverse: np.ndarray | None = None
    fit_peak: float | None = None

    @property
    def omega(self):
        """Angular frequency in radians per second."""
        return 2 * np.pi * self.bins / (self.nfft * self.dt)


@dataclass(frozen=True)
class Event:
    """Prepared event and current nuisance state, constructed via :func:`observe`."""

    source: str
    metadata: tuple
    source_id: object
    kernel: PreparedKernel
    observed: np.ndarray
    weight: np.ndarray
    delays: np.ndarray
    transfer: np.ndarray
    source_taps: np.ndarray | None = None

    @property
    def ids(self):
        return self.kernel.ids

    @property
    def dt(self):
        return self.kernel.dt

    @property
    def nfft(self):
        return self.kernel.nfft

    @property
    def bins(self):
        return self.kernel.bins

    @property
    def omega(self):
        return self.kernel.omega

    @property
    def early(self):
        return self.kernel.early

    @property
    def late(self):
        return self.kernel.late

    @property
    def decon(self):
        return self.kernel.decon


def _real_array(values, label):
    data = np.asarray(values)
    if data.dtype.kind not in "fiu" or not np.isfinite(data).all():
        raise ValueError(f"{label} must contain finite real values")
    return np.asarray(data, dtype=float)


def _positive(value, label):
    if (
        not isinstance(value, Real)
        or isinstance(value, (bool, np.bool_))
        or not np.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f"{label} must be finite and positive")
    return float(value)


def _identity(value, key):
    if value is None or isinstance(value, (bool, np.bool_)) or not str(value).strip():
        raise ValueError(f"missing or invalid {key}")
    if isinstance(value, Real) and not np.isfinite(value):
        raise ValueError(f"missing or invalid {key}")
    return str(value)


def _metadata_id(obj, key):
    return _identity(obj[key] if obj.is_defined(key) else None, key)


def _source_id(ensemble):
    if (
        not isinstance(ensemble, SeismogramEnsemble)
        or ensemble.dead()
        or not ensemble.member
    ):
        raise ValueError("expected a live nonempty SeismogramEnsemble")
    return _metadata_id(ensemble, "source_id")


def _rotation(p, vs):
    p = _real_array(p, "slowness")
    if p.shape != (2,):
        raise ValueError("slowness must have east and north components in s/km")
    norm = np.linalg.norm(p)
    sine = norm * _positive(vs, "surface shear velocity")
    if not 0 < sine < 1:
        raise ValueError("invalid slowness for the supplied surface shear velocity")
    east, north = p / norm
    theta = 2 * np.arcsin(sine)
    c, s = np.cos(theta), np.sin(theta)
    return np.array(
        [[c, s * east, s * north], [-s, c * east, c * north], [0, -north, east]]
    )


def _spectrum(fields, rotation, taper, nfft, bins, phase):
    rotated = rotation @ fields
    return np.fft.rfft(rotated * taper, nfft)[..., bins] * phase


def _source_bank(kernel, reference, early_gate, source_lags):
    lags = np.asanyarray(source_lags)
    if (
        lags.ndim != 1
        or lags.dtype.kind not in "iu"
        or np.ma.is_masked(lags)
        or np.count_nonzero(lags == 0) != 1
        or np.any(lags[1:] <= lags[:-1])
        or np.any(lags <= -kernel.nt)
        or np.any(lags >= kernel.nt)
    ):
        raise ValueError(
            "source_lags must be increasing integer sample offsets inside the record "
            "and contain zero exactly once"
        )
    lags = np.array(lags, dtype=np.intp)
    rotated = kernel.rotation @ reference
    late_gate = kernel.taper * (1 - early_gate)
    late_derivative = np.gradient(late_gate, kernel.dt, axis=-1)
    taper_edge = np.gradient(kernel.taper, kernel.dt)
    omega = kernel.omega
    shape = (*kernel.early.shape[:-1], len(lags))
    bank, edge, late = (np.empty(shape, dtype=complex) for _ in range(3))

    def spectrum(values):
        return np.fft.rfft(values, kernel.nfft)[..., kernel.bins] * kernel.phase

    for i, shift in enumerate(lags):
        values = np.zeros_like(rotated)
        if shift < 0:
            values[..., :shift] = rotated[..., -shift:]
        elif shift > 0:
            values[..., shift:] = rotated[..., :-shift]
        else:
            values = rotated
        bank[..., i] = spectrum(kernel.taper * values)
        edge[..., i] = spectrum(taper_edge * values)
        # Integration by parts differentiates the physical motion inside
        # the coda window without differentiating the sampled traces.
        late[..., i] = spectrum(late_gate[:, None, :] * values) + spectrum(
            late_derivative[:, None, :] * values
        ) / (-1j * omega)
    response = np.exp(-1j * np.outer(omega, lags * kernel.dt))
    return lags, _SourceOperator(bank, edge, late, response)


def prepare_kernel(
    reference,
    derivatives,
    record_ids,
    p,
    arrivals,
    dt=0.8,
    vs=4.65,
    band=(0.008, 0.064),
    peak=0.028,
    nfft=384,
    *,
    t0=0.0,
    source_lags=None,
):
    """Process an event's elastic reference and derivatives once.

    The reference has shape (station, 3, sample) and derives from the same
    source as the derivatives, shaped (parameter, station, 3, sample).
    Provide both in up/east/north order and in the observations' units. All
    fields start at the same relative time `t0` and have sample spacing
    `dt` seconds.
    `record_ids` gives their station order, `p` is the event plane slowness
    (east, north) in s/km, and `arrivals` gives station direct-P times in seconds
    on the supplied clock. `vs` is surface shear velocity in km/s.
    `band` and the Ricker shaping `peak` are in Hz. This peak weights the
    inversion metric and defines the default RF output. Set `peak=None`
    for the stabilized reference inverse without a shaping wavelet.
    Optionally provide
    `source_lags` as strictly increasing integer sample offsets including
    zero to fit a real finite-duration incident correction before tapering.
    """
    dt = _positive(dt, "dt")
    peak = None if peak is None else _positive(peak, "shaping peak")
    if (
        not isinstance(t0, Real)
        or isinstance(t0, (bool, np.bool_))
        or not np.isfinite(t0)
    ):
        raise ValueError("t0 must be a finite relative origin")
    reference = _real_array(reference, "reference")
    derivatives = np.asarray(derivatives)
    if isinstance(record_ids, str):
        raise ValueError("record_ids must contain one ID per station")
    ids = tuple(_identity(value, "record_id") for value in record_ids)
    if not isinstance(nfft, Integral) or isinstance(nfft, (bool, np.bool_)):
        raise ValueError("nfft must be an integer")
    if (
        reference.ndim != 3
        or reference.shape[:2] != (len(ids), 3)
        or not 2 <= reference.shape[-1] <= nfft
        or derivatives.ndim != 4
        or derivatives.shape[1:] != reference.shape
        or not derivatives.shape[0]
    ):
        raise ValueError("forward clock or dimensions mismatch")
    if not ids or len(set(ids)) != len(ids):
        raise ValueError("kernel needs unique station record_ids")
    band = _real_array(band, "band")
    if band.shape != (2,) or not 0 < band[0] < band[1] < 0.5 / dt:
        raise ValueError("band must lie strictly between zero and Nyquist")
    f = np.fft.rfftfreq(nfft, dt)
    bins = np.flatnonzero((f >= band[0]) & (f <= band[1]))
    if not len(bins):
        raise ValueError("empty incident band")
    freq = f[bins]
    nt = reference.shape[-1]
    times = t0 + np.arange(nt) * dt
    arrivals = _real_array(arrivals, "arrivals")
    if arrivals.shape != (len(ids),) or np.any(
        (arrivals < times[0]) | (arrivals > times[-1])
    ):
        raise ValueError("arrivals must contain one direct P within each trace")
    lag = times - arrivals[:, None]
    taper = tukey(nt, 0.10)
    phase = np.exp(2j * np.pi * np.outer(arrivals - t0, freq))[:, None, :]
    rotation = _rotation(p, vs)
    # Gaussian taper around the modeled direct P establishes the RF gain and
    # phase reference. Split the full scattering operator with a smooth gate.
    early_gate = 0.5 + 0.5 * np.cos(np.pi * np.clip((lag - 18) / 24, 0, 1))
    direct_gate = np.exp(-0.5 * (lag / 15) ** 2)
    direct = _spectrum(
        reference * direct_gate[:, None, :], rotation[:1], taper, nfft, bins, phase
    )
    power = abs(direct) ** 2
    floor = 0.05 * np.median(power.max(axis=-1))
    if not floor > 0:
        raise ValueError("empty reference incident band")
    reference_inverse = direct.conj() / (power + floor)
    decon = reference_inverse
    if peak is not None:
        shape = (freq / peak) ** 2 * np.exp(1 - (freq / peak) ** 2)
        decon = reference_inverse * shape
    nparameters = len(derivatives)
    shape = (len(ids), 3, len(bins), 1 + nparameters)
    early = np.empty(shape, dtype=complex)
    late = np.empty_like(early)
    # Limit time-domain and FFT intermediates even when all derivatives for a
    # large 3-D model are memory mapped. At least one parameter is processed.
    block_bytes = max(reference.size * 8, reference.size * nfft * 8 // nt)
    block_size = max(1, (16 * 1024**2) // block_bytes)

    def process(fields, target):
        gate = early_gate[:, None, :]
        early_block = _spectrum(fields * gate, rotation, taper, nfft, bins, phase)
        late_block = _spectrum(fields, rotation, taper, nfft, bins, phase)
        late_block -= early_block
        early[..., target] = np.moveaxis(early_block, 0, -1)
        late[..., target] = np.moveaxis(late_block, 0, -1)

    process(reference[None], slice(0, 1))
    for first in range(0, nparameters, block_size):
        stop = min(first + block_size, nparameters)
        block = _real_array(derivatives[first:stop], "derivatives")
        process(block, slice(1 + first, 1 + stop))
    kernel = PreparedKernel(
        ids,
        dt,
        nfft,
        float(t0),
        nt,
        bins,
        early,
        late,
        decon,
        rotation,
        taper,
        phase,
        arrivals.copy(),
        reference_inverse=reference_inverse,
        fit_peak=peak,
    )
    if source_lags is not None:
        lags, operator = _source_bank(kernel, reference, early_gate, source_lags)
        kernel = replace(kernel, source_lags=lags, source_operator=operator)
    return kernel


def observe(kernel, ensemble, p=None, arrivals=None, vs=4.65):
    """Apply a prepared kernel to a live native ENZ ensemble.

    The ensemble and its members must define `source_id`. Each member must
    provide a unique `record_id` and (net, sta) pair. The native trace clock
    must match the kernel clock. Member order may differ from the
    kernel order. If supplied, `p` and `arrivals` confirm kernel geometry.

    Repeated observations can use the same kernel with a different noise
    realization. Calling this on an existing Event also checks its source ID.
    """
    source = _source_id(ensemble)
    if isinstance(kernel, Event):
        if source != kernel.source:
            raise ValueError("observation and elastic operator source IDs differ")
        kernel = kernel.kernel
    if not isinstance(kernel, PreparedKernel):
        raise TypeError("kernel must be a PreparedKernel or Event")
    if p is not None and not np.allclose(
        _rotation(p, vs), kernel.rotation, rtol=0, atol=1e-12
    ):
        raise ValueError("observation and kernel slowness differ")
    if arrivals is not None and not np.array_equal(arrivals, kernel.arrivals):
        raise ValueError("observation and kernel arrivals differ")
    records = {}
    stations = set()
    for trace in ensemble.member:
        station = tuple(_metadata_id(trace, key) for key in ("net", "sta"))
        record = _metadata_id(trace, "record_id")
        if _metadata_id(trace, "source_id") != source:
            raise ValueError(f"record {record} contains a mixed source_id")
        if record in records or station in stations:
            raise ValueError(f"duplicate record or station in event {source}")
        if (
            trace.dead()
            or not trace.time_is_relative()
            or not np.isfinite(trace.dt)
            or abs(trace.dt - kernel.dt) > 1e-12
            or not np.isfinite(trace.t0)
            or abs(trace.t0 - kernel.t0) > 1e-9
            or trace.npts != kernel.nt
        ):
            raise ValueError(
                f"record {record} must match the live, relative kernel clock"
            )
        if not trace.cardinal():
            raise ValueError(f"record {record} must be in the cardinal ENZ basis")
        samples = np.asarray(trace.data)
        if samples.shape != (3, kernel.nt) or not np.isfinite(samples).all():
            raise ValueError(f"record {record} needs finite three-component samples")
        records[record] = trace
        stations.add(station)
    if set(records) != set(kernel.ids):
        raise ValueError("station/order mismatch between observation and kernel")
    metadata_keys = (
        "record_id",
        "net",
        "sta",
        "loc",
        "site_id",
        "channel_id",
        "source_id",
    )
    metadata = tuple(
        {
            key: records[record][key]
            for key in metadata_keys
            if records[record].is_defined(key)
        }
        for record in kernel.ids
    )
    fields = np.stack(
        [np.asarray(records[record].data)[[2, 0, 1]] for record in kernel.ids]
    )
    observed = _spectrum(
        fields, kernel.rotation, kernel.taper, kernel.nfft, kernel.bins, kernel.phase
    )
    taps = None
    if kernel.source_lags is not None:
        taps = (kernel.source_lags == 0).astype(float)
    return Event(
        source,
        metadata,
        ensemble["source_id"],
        kernel,
        observed,
        np.ones((len(kernel.ids), 1, 1)),
        np.zeros((len(kernel.ids), 2)),
        np.ones(len(kernel.bins), dtype=complex),
        taps,
    )


def prepare(
    ensemble,
    reference,
    derivatives,
    record_ids,
    p,
    arrivals,
    dt=0.8,
    vs=4.65,
    band=(0.008, 0.064),
    peak=0.028,
    nfft=384,
    *,
    t0=0.0,
    source_lags=None,
):
    """Prepare both the elastic kernel and its observation for one event.

    Set `peak=None` for a fit without Ricker shaping. The frequency
    band and stabilized reference inverse still define its RF metric.
    """
    return observe(
        prepare_kernel(
            reference,
            derivatives,
            record_ids,
            p,
            arrivals,
            dt,
            vs,
            band,
            peak,
            nfft,
            t0=t0,
            source_lags=source_lags,
        ),
        ensemble,
    )


def phases(e):
    return np.exp(-1j * e.delays[:, :, None] * e.omega)


def eliminate(e, h, joint=True):
    """Profile station times and event spectrum, preserving h cross-terms."""
    p = phases(e)
    if e.source_taps is not None:
        return _eliminate_fir(e, h, p, joint)
    factor = e.transfer * p[:, 0:1, :]
    # Stabilized inverse of the estimated event source. Freeze the RF
    # metric during each Gauss-Newton step.
    decon = e.decon * factor.conj() / (abs(factor) ** 2 + 0.02)
    op = e.early + e.late * p[:, 1:2, :, None]
    pred = op @ np.r_[1.0, h]
    scale = decon * e.weight
    residual = (e.observed - factor * pred) * scale
    n, _, nf, nc = op.shape
    m = nc - 1
    op[..., :-1] = op[..., 1:] * (scale * factor)[..., None]
    op[..., -1] = residual
    flat = op.reshape(-1, nc)
    if not joint:
        A = flat[:, :m]
        return (
            np.real(A.conj().T @ A),
            np.real(A.conj().T @ residual.ravel()),
            np.vdot(residual, residual).real,
        ), None
    late = (e.late @ np.r_[1.0, h]) * p[:, 1:2, :]
    clocks = (
        np.stack([pred, late], axis=-1) * (-1j * e.omega * factor * scale)[..., None]
    )
    # Real and imaginary parts of a common complex source per bin.
    source = pred * p[:, 0:1, :] * scale
    H = np.real(flat.conj().T @ flat)
    B = np.einsum("scf,scfj->fj", source.conj(), op)
    B = np.vstack([B.real, B.imag])
    V = np.diag(np.tile((abs(source) ** 2).sum((0, 1)), 2))
    U = clocks.reshape(n, -1, 2)
    Ct = U.conj().transpose(0, 2, 1)
    W = np.real(Ct @ U)
    F = np.real(Ct @ op.reshape(n, -1, nc))
    X = np.einsum("scfi,scf->sif", clocks.conj(), source)
    X = np.concatenate([X.real, -X.imag], axis=2)
    # Fixed weak priors limit tradeoff of a common shift with source phase.
    strength = np.mean(W[:, 0, 0])
    penalty = strength * np.array([0.002, 0.004])
    W += np.diag(penalty)
    F[:, :, -1] -= penalty * e.delays
    prior = np.mean(np.diag(V)) * 0.001
    V += np.eye(2 * nf) * prior
    B[:, -1] -= prior * np.r_[e.transfer.real - 1, e.transfer.imag]
    H[-1, -1] += np.sum(penalty * e.delays**2) + prior * np.sum(
        abs(e.transfer - 1) ** 2
    )
    rhs = np.concatenate([F, X], axis=-1)
    return _schur(np.block([[H, B.T], [B, V]]), W, rhs, m)


def _fir_prediction(event, h, p):
    bank = event.kernel.source_operator
    arrival, coda = p[:, 0:1, :], p[:, 1:2, :]
    shape = event.early[..., 1:] + event.late[..., 1:] * coda[..., None]
    # Linearize the direct taper translation about zero delay. The coda
    # phase interpolates a physical time derivative rather than a
    # derivative of the windowed signal.
    transfer = (
        bank.windowed
        + event.delays[:, 0, None, None, None] * bank.taper_edge
        + (coda - 1)[..., None] * bank.coda_derivative
        + (shape @ h)[..., None] * bank.response
    )
    return arrival * (transfer @ event.source_taps), shape, transfer


def _eliminate_fir(event, h, p, joint):
    pred, shape, transfer = _fir_prediction(event, h, p)
    arrival, coda = p[:, 0:1, :], p[:, 1:2, :]
    factor = arrival * event.transfer
    scale = event.decon * event.weight * factor.conj() / (abs(factor) ** 2 + 0.02)
    physical = shape * (factor * scale)[..., None]
    residual = (event.observed - pred) * scale
    m = len(h)
    if not joint:
        design = physical.reshape(-1, m)
        return (
            (design.conj().T @ design).real,
            (design.conj().T @ residual.ravel()).real,
            np.vdot(residual, residual).real,
        ), None

    source = transfer * (arrival * scale)[..., None]
    design = np.concatenate((physical, residual[..., None], source), axis=-1)
    flat = design.reshape(-1, design.shape[-1])
    normal = (flat.conj().T @ flat).real
    bank = event.kernel.source_operator
    frequency = -1j * event.omega
    direct_clock = frequency * pred + arrival * (bank.taper_edge @ event.source_taps)
    coda_clock = (
        frequency
        * arrival
        * coda
        * (
            (bank.coda_derivative @ event.source_taps)
            + event.transfer * (event.late[..., 1:] @ h)
        )
    )
    clocks = (np.stack((direct_clock, coda_clock), axis=-1) * scale[..., None]).reshape(
        len(event.ids), -1, 2
    )
    ct = clocks.conj().transpose(0, 2, 1)
    W = (ct @ clocks).real
    rhs = (ct @ design.reshape(len(event.ids), -1, design.shape[-1])).real
    penalty = np.mean(W[:, 0, 0]) * np.array([0.002, 0.004])
    W += np.diag(penalty)
    rhs[:, :, m] -= penalty * event.delays
    source_prior = 0.0001 * np.mean(normal.diagonal()[m + 1 :])
    normal[m + 1 :, m + 1 :] += np.eye(len(event.source_taps)) * source_prior
    offset = event.source_taps - (event.kernel.source_lags == 0)
    normal[m + 1 :, m] -= source_prior * offset
    normal[m, m + 1 :] = normal[m + 1 :, m]
    normal[m, m] += np.sum(penalty * event.delays**2) + source_prior * (offset @ offset)
    return _schur(normal, W, rhs, m)


def _schur(normal, W, rhs, m):
    inv = np.linalg.solve(W, rhs)
    columns = normal.shape[1]
    schur = normal - rhs.reshape(-1, columns).T @ inv.reshape(-1, columns)
    nc = m + 1
    source_step = np.linalg.solve(schur[nc:, nc:], schur[nc:, :nc])
    reduced = schur[:nc, :nc] - schur[:nc, nc:] @ source_step
    A = (reduced + reduced.T) / 2
    return (A[:m, :m], A[:m, m], A[m, m]), (source_step, inv)


def update(e, back, step):
    if back is None:
        return e
    S, T = back
    b = np.r_[-step, 1.0]
    src = S @ b
    tau = T @ np.r_[b, -src]
    delays = np.clip(e.delays + tau, -3.0, 3.0)
    if e.source_taps is not None:
        taps = e.source_taps + src
        return replace(
            e,
            delays=delays,
            source_taps=taps,
            transfer=e.kernel.source_operator.response @ taps,
        )
    re, im = np.split(src, 2)
    return replace(e, delays=delays, transfer=e.transfer + re + 1j * im)


def rf_spectrum(e, *, shaping=None, frequency=None):
    """Return RF spectra on the original fitted frequency bins."""
    if shaping is None or shaping == "unshaped":
        if frequency is not None:
            raise ValueError("output frequency requires Ricker or Gaussian shaping")
    elif shaping not in ("ricker", "gaussian"):
        raise ValueError("output shaping must be unshaped, ricker, gaussian or None")
    else:
        frequency = _positive(frequency, "output shaping frequency")
    inverse = e.decon
    if shaping is not None:
        inverse = e.kernel.reference_inverse
        if inverse is None:
            raise ValueError(
                "output shaping needs an unshaped reference from prepare_kernel"
            )
        if frequency is not None:
            freq = np.fft.rfftfreq(e.nfft, e.dt)[e.bins]
            # Both filters are already below floating-point range at f/f0=32.
            ratio = freq / np.maximum(frequency, freq / 32.0)
            square = ratio**2
            window = (
                square * np.exp(1.0 - square)
                if shaping == "ricker"
                else np.exp(-square)
            )
            inverse = inverse * window
    p = phases(e)
    F = e.transfer * p[:, 0:1, :]
    return e.observed * inverse * F.conj() / (abs(F) ** 2 + 0.02)


def receiver_functions(event, *, shaping=None, frequency=None):
    """Return deconvolved native SV receiver functions on a P-relative clock.

    Output includes station identity and the estimated path delays. If FIR
    source correction is fitted, its sample offsets and taps are stored on the
    ensemble. SV polarity follows the rotation used for both observed and forward fields.
    The periodic FFT output is unwrapped to retain up to 40 s of negative
    lag, while keeping P at zero. The default output uses the fit's
    shaping choice. Supply ``shaping="unshaped"`` to output just the
    stabilized deconvolution, or choose ``"ricker"`` with its spectral
    peak in Hz or ``"gaussian"`` with its spectral 1/e frequency in Hz.
    These choices reuse the fitted source and delays and apply only within
    the retained frequency bins. Set the inversion band and peak when
    preparing the kernel.
    """
    rf = rf_spectrum(event, shaping=shaping, frequency=frequency)
    out = TimeSeriesEnsemble()
    out["source_id"] = event.source_id
    output_metadata = {}
    if shaping is None and event.kernel.reference_inverse is not None:
        frequency = event.kernel.fit_peak
        shaping = "unshaped" if frequency is None else "ricker"
    if shaping is not None:
        output_metadata["rf_output_shaping"] = shaping
        if frequency is not None:
            output_metadata["rf_output_frequency_hz"] = float(frequency)
    for key, value in output_metadata.items():
        out[key] = value
    if event.source_taps is not None:
        out["source_lags"] = event.kernel.source_lags.tolist()
        out["source_taps"] = event.source_taps.tolist()
    shift = min(int(round(40 / event.dt)), event.nfft // 2)
    spectrum = np.zeros((len(event.ids), event.nfft // 2 + 1), dtype=complex)
    spectrum[:, event.bins] = rf[:, 1]
    samples = np.roll(np.fft.irfft(spectrum, n=event.nfft), shift, axis=-1)
    for waveform, metadata, delay in zip(samples, event.metadata, event.delays):
        trace = TimeSeries(event.nfft)
        trace.tref = TimeReferenceType.Relative
        trace.t0 = -shift * event.dt
        trace.dt = event.dt
        for key, value in metadata.items():
            trace[key] = value
        for key, value in output_metadata.items():
            trace[key] = value
        trace["direct_shift_s"] = float(delay[0])
        trace["coda_shift_s"] = float(delay[1])
        trace["rf_component"] = "SV"
        np.asarray(trace.data)[:] = waveform
        trace.set_live()
        out.member.append(trace)
    out.set_live()
    return out


def noise_weights(event, psd, level=1.0):
    """Apply inverse-variance weighting from independent pre-P noise.

    `psd` is expected squared FFT amplitude in L/SV/SH order on the selected
    frequency bins, with shape matching `event.observed`. Use the same
    transform scaling as the observation and the amplitude multiplier
    `level` to convert noise to observation units. These are diagonal metric
    weights. A robust floor and clipping limit spuriously high precision.
    """
    psd = _real_array(psd, "noise PSD")
    level = _positive(level, "noise scale")
    if psd.shape != event.observed.shape or np.any(psd < 0):
        raise ValueError("noise PSD must be nonnegative and match observed spectra")
    noise = np.sqrt(psd) * level * abs(event.decon)
    q = np.median(noise)
    if not np.isfinite(q) or q <= 0:
        raise ValueError("empty or nonfinite noise model")
    return replace(event, weight=np.clip(1 / np.hypot(noise, 0.3 * q), 0.2 / q, 3 / q))


def pre_event_weights(
    event,
    noise,
    *,
    background=None,
    shrinkage=0.25,
    smoothing_hz=0.003125,
):
    """Estimate RF inverse-variance weights from independent pre-P noise.

    Supply calibrated ENZ samples in kernel station order with shape
    (station, 3, sample), on the same sample interval and in the same
    physical units as the observations. Each noise window must be independent
    of the signal window. Remove data gaps before calling this function.

    The estimator rotates to L/SV/SH, removes the mean, applies a 10% Tukey
    taper and smooths squared FFT amplitudes with a Gaussian standard
    deviation of `smoothing_hz`. Supply `background` as independent raw FFT
    power on the same bins, with the same window length, taper and transform
    normalization. Otherwise the background is the per-component, per-bin
    median across receivers. The estimate assigns the background the fraction
    `shrinkage` and the local station spectrum the remaining fraction.
    """
    noise = np.asarray(noise)
    if (
        noise.ndim != 3
        or noise.dtype.kind not in "fiu"
        or noise.shape[:2] != (len(event.ids), 3)
        or not 4 <= noise.shape[-1] <= event.nfft
    ):
        raise ValueError("noise must have shape (station, 3, 4..nfft) in ENZ order")
    settings = _real_array([shrinkage, smoothing_hz], "noise estimator settings")
    shrinkage, smoothing_hz = settings
    if not 0 <= shrinkage <= 1 or smoothing_hz < 0:
        raise ValueError("shrinkage must be in [0, 1] and smoothing_hz nonnegative")
    sigma = smoothing_hz * event.nfft * event.dt
    if sigma > len(event.bins):
        raise ValueError("smoothing bandwidth exceeds the selected RF bandwidth")

    taper = tukey(noise.shape[-1], 0.10)
    local = np.empty(event.observed.shape)
    station_bytes = 3 * event.nfft * 8
    block_size = max(1, 16 * 1024**2 // station_bytes)
    for first in range(0, len(event.ids), block_size):
        block = slice(first, first + block_size)
        samples = _real_array(noise[block], "noise samples")[:, [2, 0, 1]]
        samples = event.kernel.rotation @ samples
        samples -= np.mean(samples, axis=-1, keepdims=True)
        samples *= taper
        local[block] = abs(np.fft.rfft(samples, n=event.nfft)[..., event.bins]) ** 2
    if sigma > 0:
        gaussian_filter1d(local, sigma, axis=-1, output=local)
    if background is None:
        reference = np.median(local, axis=0)
    else:
        reference = _real_array(background, "background")
        if reference.shape != local.shape or np.any(reference < 0):
            raise ValueError(
                "background power must be nonnegative and match observed spectra"
            )
        if sigma > 0:
            reference = gaussian_filter1d(reference, sigma, axis=-1)
    local *= 1 - shrinkage
    local += shrinkage * reference
    return noise_weights(event, local)


def station_subset(event, index):
    """Return a consistent station subset of a prepared event for holdout tests.

    Accept a slice, a boolean mask, or a one-dimensional array of unique
    positional indices in the current event's kernel order.
    """
    try:
        selected = np.arange(len(event.ids))[index]
    except (TypeError, IndexError) as exc:
        raise ValueError("invalid station subset") from exc
    if (
        selected.ndim != 1
        or not selected.size
        or np.unique(selected).size != selected.size
    ):
        raise ValueError("station subset must select unique nonempty records")
    kernel = event.kernel
    kernel = replace(
        kernel,
        ids=tuple(kernel.ids[i] for i in selected),
        early=kernel.early[selected],
        late=kernel.late[selected],
        decon=kernel.decon[selected],
        reference_inverse=(
            None
            if kernel.reference_inverse is None
            else kernel.reference_inverse[selected]
        ),
        arrivals=kernel.arrivals[selected],
        phase=kernel.phase[selected],
        source_operator=(
            None
            if kernel.source_operator is None
            else kernel.source_operator.subset(selected)
        ),
    )
    return replace(
        event,
        kernel=kernel,
        metadata=tuple(event.metadata[i] for i in selected),
        observed=event.observed[selected],
        weight=event.weight[selected],
        delays=event.delays[selected],
    )


def with_reference(event, kernel):
    """Replace a prepared event's forward model on its original RF metric.

    Prepare the candidate with :func:`prepare_kernel` on the same observation
    grid and in the same parameter order. Observed spectra, receiver metadata,
    noise weights, and reference deconvolution are shared with the original
    event. Delays and the incident transfer or FIR taps start from their
    neutral values. Use :func:`profiled_cost` with zero coefficients to
    score the candidate reference. This also works on Dask event futures
    with ``client.map(with_reference, events, candidate_kernels)``.
    """
    if not isinstance(kernel, PreparedKernel):
        raise TypeError("kernel must be a PreparedKernel")
    previous = event.kernel
    for name in ("ids", "dt", "t0", "nt", "nfft"):
        if getattr(kernel, name) != getattr(previous, name):
            raise ValueError(f"reference must preserve {name}")
    for name in ("arrivals", "bins", "rotation", "taper", "phase", "source_lags"):
        if not np.array_equal(getattr(kernel, name), getattr(previous, name)):
            raise ValueError(f"reference must preserve {name}")
    if (
        kernel.early.shape != previous.early.shape
        or kernel.late.shape != previous.late.shape
    ):
        raise ValueError("reference must preserve the structural basis dimension")
    if (kernel.source_operator is None) != (previous.source_operator is None):
        raise ValueError("reference must preserve the incident source model")
    return replace(
        event,
        kernel=replace(
            kernel,
            decon=previous.decon,
            reference_inverse=previous.reference_inverse,
            fit_peak=previous.fit_peak,
        ),
        delays=np.zeros_like(event.delays),
        transfer=np.ones_like(event.transfer),
        source_taps=(
            None
            if kernel.source_lags is None
            else (kernel.source_lags == 0).astype(float)
        ),
    )


def _profile_steps(nsteps):
    if (
        not isinstance(nsteps, Integral)
        or isinstance(nsteps, (bool, np.bool_))
        or nsteps < 0
    ):
        raise ValueError("nsteps must be a nonnegative integer")


def _profile_nuisance(event, h, nsteps):
    zero = np.zeros_like(h)
    for _ in range(nsteps):
        _, back = eliminate(event, h)
        event = update(event, back, zero)
    return event


def profiled_cost(event, h, nsteps=5, joint=True):
    """Score frozen structural coefficients using an independent event or subset.

    Optionally re-estimate its nuisance parameters and return residual energy
    in the fixed reference RF metric so source gain cannot shrink that metric.
    """
    h = _real_array(h, "model")
    if h.shape != (event.early.shape[-1] - 1,):
        raise ValueError("model dimension must match the event sensitivity basis")
    _profile_steps(nsteps)
    if joint:
        event = _profile_nuisance(event, h, nsteps)
    p = phases(event)
    if event.source_taps is None:
        predicted = (event.early + event.late * p[:, 1:2, :, None]) @ np.r_[1.0, h]
        predicted = predicted * event.transfer * p[:, 0:1, :]
    else:
        predicted, _, _ = _fir_prediction(event, h, p)
    residual = event.observed - predicted
    residual *= event.decon * event.weight
    return float(np.vdot(residual, residual).real)


def _add(left, right):
    return tuple(a + b for a, b in zip(left, right))


def _reduce(values, combine):
    while len(values) > 1:
        tail = values[-1:] if len(values) % 2 else []
        values = [combine(a, b) for a, b in zip(values[::2], values[1::2])] + tail
    return values[0]


def regularizer(modes):
    """Relative roughness weights for unnormalised cosine modes.

    Each row is (interface identifier, east mode, north mode). East and
    north modes are nonnegative integers. Set an explicit penalty through
    `fit_serial` or `fit_dask` for other bases.
    """
    modes = _real_array(modes, "modes")
    if modes.ndim != 2 or modes.shape[1] != 3 or not len(modes):
        raise ValueError("modes must contain (interface, east mode, north mode) rows")
    ij = modes[:, 1:]
    if np.any(ij < 0) or np.any(ij != np.round(ij)):
        raise ValueError("east and north mode indices must be nonnegative integers")
    if len(np.unique(modes, axis=0)) != len(modes):
        raise ValueError("duplicate mode")
    i, j = ij.T
    k2 = (i / 3.0) ** 2 + (j / 2.0) ** 2
    return (0.5 ** np.count_nonzero(ij, axis=1)) * (1 + k2**2)


def model_step(summary, h, penalty):
    """Solve one damped structural increment from reduced normal equations."""
    normal, rhs, energy = summary
    try:
        step = np.linalg.solve(normal + np.diag(penalty), rhs - penalty * h)
    except np.linalg.LinAlgError as exc:
        raise ValueError("singular structural normal equations") from exc
    return h + step, step, float(np.sqrt(max(energy, 0.0)))


def _fit_config(modes, penalty, iterations, damping):
    if (
        not isinstance(iterations, Integral)
        or isinstance(iterations, (bool, np.bool_))
        or iterations <= 0
    ):
        raise ValueError("iterations must be a positive integer")
    damping = _positive(damping, "damping")
    basis = regularizer(modes)
    if penalty is None:
        return basis, damping, None
    penalty = _real_array(penalty, "penalty")
    if penalty.shape != basis.shape or np.any(penalty < 0):
        raise ValueError("penalty must contain a nonnegative value per mode")
    return basis, damping, penalty


def _event_identity(event, nparameters):
    if not isinstance(event, Event):
        raise TypeError("expected a prepared Event")
    if event.early.shape[-1] - 1 != nparameters:
        raise ValueError(
            f"event {event.source} has incompatible kernel parameter dimension"
        )
    return event.source


def _order(ids, values):
    if not ids:
        raise ValueError("no events")
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate event source_id")
    return [value for _, value in sorted(zip(ids, values), key=itemgetter(0))]


def _iterate(
    events, basis, damping, iterations, joint, penalty, start, summarize, advance
):
    h = np.zeros(len(basis))
    history = []
    for _ in range(iterations if joint else 1):
        blocks = start(events, h, joint)
        summary = summarize(blocks)
        if penalty is None:
            strength = np.mean(np.diag(summary[0]))
            if not np.isfinite(strength) or strength <= 0:
                raise ValueError("no identifiable elastic sensitivity")
            penalty = basis * damping * strength
        h, step, cost = model_step(summary, h, penalty)
        size = float(np.linalg.norm(step))
        history.append((cost, size))
        if not joint:
            break
        events = advance(events, blocks, step)
        if size < 1e-5 * (1 + np.linalg.norm(h)):
            break
    return h, events, history


def fit_serial(events, modes, joint=True, iterations=5, damping=0.01, *, penalty=None):
    """Fit a common structural model to an iterable of prepared events.

    Return (coefficients, fitted events in source ID order, history).
    Each history row is the profiled residual norm and model step norm.
    With `joint=False` the event source and paths are fixed and only one
    linear solve is performed. By default `damping` scales the cosine
    roughness weights by the mean initial normal diagonal. An explicit
    `penalty` supplies the diagonal of the model regularizer directly.
    """
    basis, damping, penalty = _fit_config(modes, penalty, iterations, damping)
    events = list(events)
    events = _order([_event_identity(e, len(basis)) for e in events], events)
    return _iterate(
        events,
        basis,
        damping,
        iterations,
        joint,
        penalty,
        lambda current, h, j: [eliminate(e, h, j) for e in current],
        lambda blocks: _reduce([block[0] for block in blocks], _add),
        lambda current, blocks, step: [
            update(e, b[1], step) for e, b in zip(current, blocks)
        ],
    )


def _sum_batch(summaries):
    return _reduce(summaries, _add)


def _null_summary(event, nsteps):
    lags = event.kernel.source_lags
    reference = replace(
        event,
        transfer=np.ones_like(event.transfer),
        delays=np.zeros_like(event.delays),
        source_taps=None if lags is None else (lags == 0).astype(float),
    )
    h = np.zeros(event.early.shape[-1] - 1)
    return eliminate(_profile_nuisance(reference, h, nsteps), h)[0]


def _sector_id(value):
    if isinstance(value, str) and value.strip():
        return str(value)
    if isinstance(value, (bool, np.bool_)):
        raise ValueError("sector IDs must be nonempty strings or finite numbers")
    if isinstance(value, Integral):
        return int(value)
    if isinstance(value, Real) and np.isfinite(value):
        return float(value)
    raise ValueError("sector IDs must be nonempty strings or finite numbers")


_DAMPING_CANDIDATES = (0.01, 0.03, 0.1, 0.3, 1.0, 3.0, 10.0)


def _candidate_grid(candidates):
    values = sorted(_positive(value, "candidate damping") for value in candidates)
    if not values or len(values) != len(set(values)):
        raise ValueError("candidate damping values must be nonempty and unique")
    return np.asarray(values)


def _symmetric_normal(normal):
    transpose = normal.swapaxes(-1, -2)
    scale = np.max(np.abs(normal), axis=(-1, -2), keepdims=True)
    if np.any(np.abs(normal - transpose) > 1e-12 * scale):
        raise ValueError("normal matrices must be symmetric")
    normal = 0.5 * normal + 0.5 * transpose
    if np.any(np.linalg.eigvalsh(normal)[..., 0] < -1e-12 * scale[..., 0, 0]):
        raise ValueError("normal matrices must be positive semidefinite")
    return normal


def _sector_equations(information, rhs, energy, *, minimum=2):
    normal = _real_array(information, "sector information")
    rhs = _real_array(rhs, "sector right-hand sides")
    energy = _real_array(energy, "sector energy")
    if normal.ndim != 3 or len(normal) < minimum or not normal.shape[-1]:
        raise ValueError(f"need at least {minimum} nonempty sector normal matrices")
    n, p, q = normal.shape
    if p != q or rhs.shape != (n, p) or energy.shape != (n,):
        raise ValueError("sector normal, right-hand side, and energy shapes disagree")
    if np.any(energy <= 0):
        raise ValueError("zero or negative sector null energy")
    return _symmetric_normal(normal), rhs, energy


def _damping_weights(weights, nparameters):
    if weights is None:
        return np.ones(nparameters)
    basis = _real_array(weights, "penalty weights")
    if basis.shape != (nparameters,) or np.any(basis <= 0):
        raise ValueError("provide one positive penalty weight per parameter")
    return basis


def select_damping_from_sectors(
    sector_information,
    sector_rhs,
    sector_energy,
    *,
    candidates=None,
    penalty_weights=None,
    penalty_candidates=None,
):
    """Choose damping from independent sector-level reduced normal equations.

    Supply arrays of shape (sectors, parameters, parameters),
    (sectors, parameters), and (sectors,) in a common signed structural
    basis. The optional positive penalty weight per parameter defaults to one.
    Each fit pools the training equations and scales the penalty by the mean
    pooled normal diagonal. Each held score is normalized by its own null
    energy. Return the candidate with the highest mean held score, all fold
    scores, and the energy and training scale for each fold. Row order follows
    the inputs and any exact tie selects the smallest candidate.

    Alternatively, supply ``penalty_candidates`` of shape
    (candidates, parameters) with strictly positive absolute diagonal
    penalties. These replace scalar candidates and penalty weights. The
    same diagonal is used in every fold without rescaling. This mode
    returns ``penalty``, its zero-based ``penalty_index`` and the candidates
    in input order as ``penalty_candidates``. Ties select the first row.
    """
    if penalty_candidates is not None and (
        candidates is not None or penalty_weights is not None
    ):
        raise ValueError("supply absolute penalty candidates or scalar damping options")
    normal, rhs, energy = _sector_equations(
        sector_information, sector_rhs, sector_energy
    )
    n, p, _ = normal.shape
    if np.any(np.trace(normal, axis1=1, axis2=2) <= 0):
        raise ValueError("sector has no identifiable sensitivity")
    absolute = penalty_candidates is not None
    if absolute:
        penalties = _real_array(penalty_candidates, "penalty candidates")
        if (
            penalties.ndim != 2
            or penalties.shape[1] != p
            or not len(penalties)
            or np.any(penalties <= 0)
        ):
            raise ValueError(
                "penalty candidates must be a nonempty matrix with one positive value per parameter"
            )
    else:
        candidates = _candidate_grid(
            _DAMPING_CANDIDATES if candidates is None else candidates
        )
        basis = _damping_weights(penalty_weights, p)
    count = len(penalties) if absolute else len(candidates)
    summaries = list(zip(normal, rhs, energy, strict=True))
    scores = np.empty((n, count))
    zero = np.zeros(p)
    scale = np.empty(n)
    for i, (held_normal, held_rhs, held_energy) in enumerate(summaries):
        train_normal, train_rhs, _ = _sum_batch(summaries[:i] + summaries[i + 1 :])
        scale[i] = np.diag(train_normal).mean()
        if not np.isfinite(scale[i]) or scale[i] <= 0:
            raise ValueError(f"training fold {i} is noninformative")
        for j in range(count):
            diagonal = penalties[j] if absolute else basis * (candidates[j] * scale[i])
            _, coefficients, _ = model_step(
                (train_normal, train_rhs, 0.0), zero, diagonal
            )
            scores[i, j] = (
                coefficients @ (2 * held_rhs - held_normal @ coefficients) / held_energy
            )
        if not np.isfinite(scores[i]).all():
            raise ValueError(f"sector {i} has nonfinite fold scores")
    mean_scores = scores.mean(axis=0)
    index = int(np.argmax(mean_scores))
    winner = (
        dict(
            penalty=penalties[index], penalty_index=index, penalty_candidates=penalties
        )
        if absolute
        else dict(damping=float(candidates[index]), candidates=candidates)
    )
    return dict(
        **winner,
        scores=scores,
        mean_scores=mean_scores,
        sector_energy=energy,
        training_scale=scale,
    )


def reduce_direction(H, b, energy, *, path_basis, path_precision):
    """Profile a direction-level additive path effect in a structural subspace.

    The quadratic uses a common structural model h plus path_basis @ path.
    Penalize the path coefficients with a positive scalar precision or one
    positive precision per coefficient. Return the reduced (H, b, energy)
    and (offset, operator), which recover path = offset - operator @ h.
    """
    H = _real_array(H, "normal matrix")
    b = _real_array(b, "right-hand side")
    c = _real_array(energy, "energy")
    U = _real_array(path_basis, "path basis")
    precision = _real_array(path_precision, "path precision")
    if H.ndim != 2 or H.shape[0] != H.shape[1] or not H.shape[0]:
        raise ValueError("normal matrix must be nonempty and square")
    p = H.shape[0]
    if b.shape != (p,) or c.ndim != 0 or c < 0:
        raise ValueError("invalid right-hand side or energy")
    if U.ndim != 2 or U.shape[0] != p or not U.shape[1]:
        raise ValueError("path basis must have one row per structural coefficient")
    if precision.ndim == 0:
        precision = np.full(U.shape[1], precision)
    if precision.shape != (U.shape[1],) or np.any(precision <= 0):
        raise ValueError("path precision must be positive for each path coefficient")
    return _reduce_direction(_symmetric_normal(H), b, c, U, precision)


def _reduce_direction(H, b, c, U, precision):
    cross = H @ U
    path_rhs = U.T @ b
    try:
        blocks = solve(
            U.T @ cross + np.diag(precision),
            np.column_stack((path_rhs, cross.T)),
            assume_a="pos",
        )
    except np.linalg.LinAlgError as exc:
        raise ValueError("singular path normal equations") from exc
    offset, operator = blocks[:, 0], blocks[:, 1:]
    normal = H - cross @ operator
    rhs = b - cross @ offset
    energy = float(c - path_rhs @ offset)
    if not (
        np.isfinite(normal).all() and np.isfinite(rhs).all() and np.isfinite(energy)
    ):
        raise ValueError("nonfinite reduced path equations")
    normal = 0.5 * normal + 0.5 * normal.T
    return (normal, rhs, energy), (offset, operator)


def fit_directional(
    sector_information,
    sector_rhs,
    sector_energy,
    *,
    nshared,
    path_precision,
    candidates=_DAMPING_CANDIDATES,
    penalty_weights=None,
):
    """Fit shared structure with an independent path term per direction.

    Each row of the augmented equations orders the shared parameters first
    and the path parameters last. Supply a fixed positive path precision
    as a scalar or an array of shape (sectors, path parameters). Profile each
    sector's path terms, select the shared damping by holding out entire
    sectors, then fit the shared coefficients to all sectors. Return the
    shared model, paths in input sector order, selection, and the diagonal
    shared penalty used for the final fit. Each held-out path is profiled at
    the test model with its own data, so the score measures the additional
    contribution of shared structure conditional on a local path correction.
    """
    normal, rhs, energy = _sector_equations(
        sector_information, sector_rhs, sector_energy
    )
    n, p, _ = normal.shape
    if (
        not isinstance(nshared, Integral)
        or isinstance(nshared, (bool, np.bool_))
        or not 0 < nshared < p
    ):
        raise ValueError(
            "nshared must leave at least one shared and one path parameter"
        )
    weights = _damping_weights(penalty_weights, nshared)
    precision = _real_array(path_precision, "path precision")
    shape = (n, p - nshared)
    if precision.ndim == 0:
        precision = np.full(shape, precision)
    if precision.shape != shape or np.any(precision <= 0):
        raise ValueError("path precision must be positive and scalar or sector by path")
    U = np.eye(p)[:, nshared:]
    blocks = []
    path_maps = []
    for H, b, c, prior in zip(normal, rhs, energy, precision, strict=True):
        (H, b, c), (offset, operator) = _reduce_direction(H, b, c, U, prior)
        blocks.append((H[:nshared, :nshared], b[:nshared], c))
        path_maps.append((offset, operator[:, :nshared]))
    selection = select_damping_from_sectors(
        *map(np.stack, zip(*blocks, strict=True)),
        candidates=candidates,
        penalty_weights=weights,
    )
    summary = _sum_batch(blocks)
    scale = np.diag(summary[0]).mean()
    penalty = weights * (scale * selection["damping"])
    model, _, _ = model_step(summary, np.zeros(nshared), penalty)
    paths = np.stack([offset - operator @ model for offset, operator in path_maps])
    if not (np.isfinite(model).all() and np.isfinite(paths).all()):
        raise ValueError("nonfinite directional fit")
    return dict(model=model, paths=paths, selection=selection, penalty=penalty)


def predict_path(path_information, path_rhs, residual_energy, *, ridge=0.1):
    """Predict a path correction from peer events in the same direction.

    Supply each peer's reduced path equations conditional on the same frozen
    receiver model. Train that receiver model outside the direction and exclude
    the target event from the peer arrays. Fit a pooled ridge path model, with
    ridge scaled by the mean pooled normal diagonal. Pool leave-one-peer-out
    cross terms and predicted energies, each divided by the peer's residual
    energy, to calibrate a multiplier between zero and one. A single peer or
    zero predicted energy gives a zero correction.

    Return the shrunken `path`, its `scale`, and the normalized held-out cross
    terms and predicted energies in peer order.
    """
    ridge = _positive(ridge, "ridge")
    normal, rhs, energy = _sector_equations(
        path_information, path_rhs, residual_energy, minimum=1
    )
    peers = list(zip(normal, rhs, energy, strict=True))
    cross = np.zeros(len(peers))
    predicted = np.zeros(len(peers))
    zero = np.zeros(rhs.shape[1])

    def fit_path(training):
        H, b, _ = _sum_batch(training)
        strength = np.diag(H).mean()
        if strength == 0:
            return zero
        penalty = np.full(len(b), ridge * strength)
        path, _, _ = model_step((H, b, 0.0), zero, penalty)
        return path

    for j, (H, b, c) in enumerate(peers):
        if len(peers) == 1:
            break
        held = fit_path(peers[:j] + peers[j + 1 :])
        cross[j] = held @ b / c
        predicted[j] = held @ H @ held / c
    numerator, denominator = cross.sum(), predicted.sum()
    if not np.isfinite([numerator, denominator]).all():
        raise ValueError("nonfinite path prediction")
    scale = float(np.clip(numerator / denominator, 0, 1)) if denominator > 0 else 0.0
    path = fit_path(peers) * scale if scale else zero
    if not np.isfinite(path).all():
        raise ValueError("nonfinite path prediction")
    return dict(path=path, scale=scale, fold_cross=cross, fold_energy=predicted)


def select_damping(
    events,
    modes,
    sectors,
    *,
    client=None,
    candidates=None,
    penalty_candidates=None,
    nsteps=4,
):
    """Select structural damping by holding out entire directional sectors.

    Supply prepared events and one sector ID per event in matching order.
    All events assigned the same sector are held out together. When supplying
    Dask futures from :func:`prepare_bag`, pass their client. Nuisance profiles
    and sector aggregation then run on workers.

    For each event reprofile nuisance parameters independently at zero
    structure. Use its reduced normal matrix, signed right-hand side and null
    energy. Fit one linear model per candidate to the other sectors and score
    its signed energy reduction in the held-out sector as a fraction of that
    sector's null energy. Average these fractions with equal sector weight.
    This scores a profiled linearization, without nonlinear held-out refits.

    Return a dict with `damping`, ascending `candidates`, `sectors`, the
    sector-by-candidate `scores`, `mean_scores`, `sector_event_counts`,
    `sector_energy`, `training_scale`, and `sector_sources`. The lowest
    candidate wins an exact tie. A positive score improves on zero structure.

    Supply ``penalty_candidates`` instead of ``candidates`` to compare
    absolute diagonals as in :func:`select_damping_from_sectors`. This mode
    replaces ``damping`` and ``candidates`` in the result with ``penalty``,
    ``penalty_index`` and ``penalty_candidates``. Training scales are
    reported for diagnostics and do not multiply the absolute penalties.
    """
    _profile_steps(nsteps)
    basis = regularizer(modes)
    if candidates is not None and penalty_candidates is not None:
        raise ValueError("supply absolute penalty candidates or scalar damping options")
    events = list(events)
    sectors = [_sector_id(value) for value in sectors]
    if len(sectors) != len(events):
        raise ValueError("provide one sector ID per event")
    if len(set(sectors)) < 2:
        raise ValueError("need at least two distinct directional sectors")
    if client is None:
        sources = [_event_identity(event, len(basis)) for event in events]
    else:
        from distributed import Future

        if not all(isinstance(event, Future) for event in events):
            raise TypeError("events must be Dask futures when a client is provided")
        sources = client.gather(
            client.map(_event_identity, events, nparameters=len(basis))
        )
    ordered = _order(sources, zip(sources, events, sectors, strict=True))
    groups = {}
    group_sources = {}
    for source, event, sector in ordered:
        groups.setdefault(sector, []).append(event)
        group_sources.setdefault(sector, []).append(source)
    if client is None:
        summaries = [
            _sum_batch([_null_summary(event, nsteps) for event in group])
            for group in groups.values()
        ]
    else:
        sector_futures = [
            client.submit(_sum_batch, client.map(_null_summary, group, nsteps=nsteps))
            for group in groups.values()
        ]
        summaries = client.gather(sector_futures)
    normal, rhs, energy = map(np.stack, zip(*summaries, strict=True))
    result = select_damping_from_sectors(
        normal,
        rhs,
        energy,
        candidates=candidates,
        penalty_weights=basis if penalty_candidates is None else None,
        penalty_candidates=penalty_candidates,
    )
    result.update(
        sectors=tuple(groups),
        sector_event_counts=np.array([len(group) for group in groups.values()]),
        sector_sources=tuple(tuple(group_sources[key]) for key in groups),
    )
    return result


def _advance(event, block, step):
    return update(event, block[1], step)


def fit_dask(
    client, events, modes, joint=True, iterations=5, damping=0.01, *, penalty=None
):
    """Fit the same model as :func:`fit_serial` from Dask event futures.

    Build event futures with :func:`prepare_bag`. Event-local spectra and
    nuisance backsolve matrices remain distributed. Only the event IDs and
    reduced model normal equations are gathered. The returned fitted events
    are worker futures, ordered by source ID. Map :func:`receiver_functions`
    over them to derive native RFs on workers.
    """
    from distributed import Future, wait

    basis, damping, penalty = _fit_config(modes, penalty, iterations, damping)
    events = list(events)
    if not all(isinstance(e, Future) for e in events):
        raise TypeError("events must be Dask futures from prepare_bag")
    ids = client.gather(client.map(_event_identity, events, nparameters=len(basis)))
    events = _order(ids, events)

    def start(current, h, use_nuisance):
        return client.map(eliminate, current, h=h, joint=use_nuisance)

    def summarize(blocks):
        # Transfer only the summaries, never a station backsolve. A power
        # of two preserves the serial pairwise summation order.
        leaves = client.map(itemgetter(0), blocks)
        while len(leaves) > 1:
            groups = [leaves[i : i + 8] for i in range(0, len(leaves), 8)]
            leaves = client.map(_sum_batch, groups)
        return leaves[0].result()

    def advance(current, blocks, step):
        return client.map(_advance, current, blocks, step=step)

    fitted = _iterate(
        events, basis, damping, iterations, joint, penalty, start, summarize, advance
    )
    wait(fitted[1])
    for future in fitted[1]:
        if future.status == "error":
            raise future.exception()
    return fitted


def _load_event(ensemble, load_kernel):
    return observe(load_kernel(ensemble), ensemble)


def prepare_bag(client, bag, *, load_kernel=None):
    """Build event futures from a Dask Bag with arbitrary partition sizes.

    For a Bag of native ensembles, `load_kernel(ensemble)` runs on a
    worker and supplies that ensemble's PreparedKernel. The loader may open
    worker-local or shared storage. It should avoid closing over all waveforms
    or all sensitivity arrays. A Bag of already prepared events can also be
    submitted directly. For a MsPASS database, group `wf_Seismogram` documents
    by source with `read_distributed_data(..., scheduler="dask")` and attach
    the required source/station identities before calling this function.
    """
    from dask.bag import Bag

    if not isinstance(bag, Bag):
        raise TypeError("bag must be a Dask Bag")
    if load_kernel is not None:
        if not callable(load_kernel):
            raise TypeError("load_kernel must be callable")
        bag = bag.map(_load_event, load_kernel)
    partitions = client.compute(bag.to_delayed())
    lengths = client.gather(client.map(len, partitions))
    return [
        client.submit(itemgetter(index), part)
        for part, count in zip(partitions, lengths)
        for index in range(count)
    ]


def reference_information(event, *, joint=True):
    """Return the reduced structural normal matrix at the reference model.

    Map over prepared events before fitting. The calculation uses geometry,
    kernels and pre-event weights, and ignores measured amplitudes, fitted
    spectra and station delays. Sum matrices within each independent
    illumination group before passing them to :func:`illumination`.
    """
    if not isinstance(event, Event):
        raise TypeError("expected a prepared Event")
    taps = event.kernel.source_lags
    flat = replace(
        event,
        observed=event.early[..., 0] + event.late[..., 0],
        delays=np.zeros_like(event.delays),
        transfer=np.ones_like(event.transfer),
        source_taps=None if taps is None else (taps == 0).astype(float),
    )
    normal = eliminate(flat, np.zeros(flat.early.shape[-1] - 1), joint)[0][0]
    return normal.copy()


def illumination(
    model, modes, projection, sector_information, *, damping=0.01, penalty=None
):
    """Diagnose resolution and directional concentration at model points.

    Supply the fit's modes and damping or explicit positive penalty. Each
    row of `projection` maps the shared coefficients to one physical value.
    For example, use a row of sampled basis functions at a point, with
    zeros in the columns of the other interface. Supply one summed
    :func:`reference_information` matrix per sector in a three-dimensional
    array. Decide on sectors from acquisition geometry before examining the
    image. Identical incidence directions belong to the same sector.

    For projection row b and the regularized reference normal matrix H,
    relative_scale is sqrt(b H^-1 b.T). The score divides the signed
    estimate by this scale. It ranks candidates under the linearized
    model and assumed noise metric. Neither the scale nor the score is a
    calibrated geological uncertainty or detection probability. Use the
    estimate itself for amplitude and compare flat controls.

    information_fraction measures the variance reduction relative to the
    prior. effective_sectors is the inverse concentration of nonnegative
    sector contributions b H^-1 A_sector H^-1 b.T. Zero indicates no
    measured support. Uneven angular sampling, repeated paths or coherent
    noise can reduce independent coverage further.
    """
    basis, damping, penalty = _fit_config(modes, penalty, 1, damping)
    h = _real_array(model, "model")
    points = _real_array(projection, "projection")
    groups = _real_array(sector_information, "sector_information")
    n = len(basis)
    if h.shape != (n,) or points.ndim != 2 or points.shape[1] != n or not len(points):
        raise ValueError("model and projection must match the number of modes")
    if groups.ndim != 3 or not len(groups) or groups.shape[1:] != (n, n):
        raise ValueError("expected one square normal matrix per sector")
    scale = np.max(np.abs(groups), axis=(1, 2))
    tol = 100 * n * np.finfo(float).eps * scale
    if np.any(
        np.max(np.abs(groups - groups.transpose(0, 2, 1)), axis=(1, 2)) > tol
    ) or np.any(np.linalg.eigvalsh(groups)[:, 0] < -tol):
        raise ValueError("sector information must be symmetric positive semidefinite")
    normal = groups.sum(axis=0)
    if penalty is None:
        penalty = basis * damping * np.mean(normal.diagonal())
    if np.any(penalty <= 0):
        raise ValueError("illumination requires positive regularization")
    # One factorization, with the grid in blocks to limit intermediate storage.
    from scipy.linalg import cho_factor, cho_solve

    factor = cho_factor(normal + np.diag(penalty))
    estimate = points @ h
    sigma = np.empty(len(points))
    fraction = np.empty_like(sigma)
    effective = np.empty_like(sigma)
    for start in range(0, len(points), 2048):
        sl = slice(start, start + 2048)
        b = points[sl]
        prior = np.sum(b**2 / penalty, axis=1)
        if np.any(prior <= 0):
            raise ValueError("each projection row must have nonzero support")
        u = cho_solve(factor, b.T).T
        variance = np.sum(u * b, axis=1)
        sigma[sl] = np.sqrt(variance)
        fraction[sl] = np.clip(1 - variance / prior, 0.0, 1.0)
        total = np.zeros(len(b))
        squared = np.zeros(len(b))
        for matrix in groups:
            contribution = np.maximum(np.sum((u @ matrix) * u, axis=1), 0.0)
            total += contribution
            squared += contribution**2
        effective[sl] = np.divide(
            total**2, squared, out=np.zeros_like(total), where=squared > 0
        )
    return dict(
        estimate=estimate,
        relative_scale=sigma,
        score=estimate / sigma,
        information_fraction=fraction,
        effective_sectors=effective,
    )
