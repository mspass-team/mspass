"""Remove the full instrument response of native counts and rotate RF inputs."""

from collections import defaultdict
from collections.abc import Mapping
from fractions import Fraction
from functools import lru_cache

import numpy as np
from obspy import Stream, Trace, UTCDateTime
from obspy.core.inventory import Inventory
from scipy.signal import firwin, upfirdn

from mspasspy.algorithms.rf_quality import _finite_real
from mspasspy.ccore.seismic import SeismogramEnsemble, SlownessVector
from mspasspy.ccore.utility import ErrorSeverity, MsPASSError


_QC_KEY = "RF_preprocessing"
_ORIENTATION_TOLERANCE = 2e-5


def _value(datum, key, default=None):
    if key is not None and datum.is_defined(key):
        return datum[key]
    return default


def _seed_name(datum, key, *, allow_empty=False):
    value = _value(datum, key, "" if allow_empty else None)
    if not isinstance(value, str) or (not allow_empty and not value.strip()):
        raise ValueError(f"missing or invalid SEED {key}")
    return value.strip()


def _index_channels(inventory):
    index = defaultdict(list)
    for network in inventory:
        for station in network:
            for channel in station:
                ancestors = (network, station, channel)
                start = max(
                    (
                        x.start_date.timestamp
                        for x in ancestors
                        if x.start_date is not None
                    ),
                    default=-np.inf,
                )
                end = min(
                    (x.end_date.timestamp for x in ancestors if x.end_date is not None),
                    default=np.inf,
                )
                key = (network.code, station.code, channel.location_code or "")
                index[key].append((channel, start, end))
    return index


def _utc_interval(datum, arrival_key):
    start = float(datum.t0)
    if datum.time_is_relative():
        epoch = _value(datum, arrival_key)
        if datum.shifted():
            origin = datum.get_t0shift()
            if epoch is not None and (
                not _finite_real(epoch) or abs(epoch - origin) > 1e-5
            ):
                raise ValueError(
                    "relative time shift disagrees with the absolute P epoch"
                )
        else:
            origin = epoch
        if not _finite_real(origin):
            raise ValueError(
                "relative trace requires its absolute P epoch for response lookup"
            )
        start += origin
    end = start + (datum.npts - 1) * datum.dt
    if not np.isfinite([start, end]).all() or end <= start:
        raise ValueError("invalid absolute response window")
    return start, end


def _matches(axis, channel):
    if channel.azimuth is None or channel.dip is None:
        return False
    azimuth, dip = np.deg2rad([channel.azimuth, channel.dip])
    direction = [
        np.cos(dip) * np.sin(azimuth),
        np.cos(dip) * np.cos(azimuth),
        -np.sin(dip),
    ]
    return np.allclose(axis, direction, atol=_ORIENTATION_TOLERANCE, rtol=0)


def _ordered_channels(datum, index, utc, channels_key):
    location = _seed_name(datum, "loc", allow_empty=True)
    key = (
        _seed_name(datum, "net"),
        _seed_name(datum, "sta"),
        "" if location == "--" else location,
    )
    start, end = utc
    matches = [
        item for item in index.get(key, ()) if item[1] <= end and start <= item[2]
    ]
    axes = datum.tmatrix
    if not np.isfinite(axes).all() or np.linalg.cond(axes) > 1e8:
        raise ValueError("SEED component axes must be finite and linearly independent")

    codes = _value(datum, channels_key)
    if codes is not None:
        if isinstance(codes, np.ndarray):
            codes = codes.tolist()
        if (
            not isinstance(codes, (list, tuple))
            or len(codes) != 3
            or any(not isinstance(code, str) or len(code) != 3 for code in codes)
            or len(set(codes)) != 3
        ):
            raise ValueError(
                "channels must give three distinct SEED codes in stored row order"
            )
        rows = [[item for item in matches if item[0].code == code] for code in codes]
    else:
        # Native bundles preserve ENZ direction cosines even when merged
        # headers retain only the last SEED channel code.
        chan = _value(datum, "chan")
        prefix = chan[:2] if isinstance(chan, str) and len(chan) == 3 else None
        prefixes = {
            ch.code[:2]
            for ch, _, _ in matches
            if prefix is None or ch.code[:2] == prefix
        }
        groups = [
            [
                [
                    item
                    for item in matches
                    if item[0].code[:2] == family and _matches(axis, item[0])
                ]
                for axis in axes
            ]
            for family in prefixes
        ]
        complete = [rows for rows in groups if all(len(row) == 1 for row in rows)]
        if len(complete) != 1:
            raise ValueError("cannot identify a unique ordered SEED response triplet")
        rows = complete[0]

    if any(len(row) != 1 for row in rows):
        raise ValueError("missing or overlapping SEED response epochs in the record")
    selected = [row[0] for row in rows]
    channels = [item[0] for item in selected]
    if len({ch.code for ch in channels}) != 3 or not all(
        _matches(axis, channel) for axis, channel in zip(axes, channels, strict=True)
    ):
        raise ValueError(
            "SEED channel axes disagree with the stored waveform orientation"
        )
    for channel, first, last in selected:
        if first > start or last < end:
            raise ValueError(
                f"response epoch for {channel.code} does not cover the entire record"
            )
        if sum(item[0].code == channel.code for item in matches) != 1:
            raise ValueError(
                f"multiple response epochs overlap the record for {channel.code}"
            )
        if channel.response is None or not channel.response.response_stages:
            raise ValueError(f"no full instrument response stages for {channel.code}")
        if (
            channel.sample_rate is None
            or abs(channel.sample_rate * datum.dt - 1) > 1e-5
        ):
            raise ValueError(
                f"native sample rate disagrees with StationXML for {channel.code}"
            )
    return channels


def _correct_response(samples, channels, dt, pre_filt, water_level):
    traces = Stream(
        [
            Trace(
                np.array(row, dtype=np.float64, copy=True),
                {"delta": dt, "response": channel.response},
            )
            for row, channel in zip(samples, channels, strict=True)
        ]
    )
    traces.detrend("linear")
    traces.taper(max_percentage=0.04, type="cosine")
    try:
        traces.remove_response(
            output="VEL",
            pre_filt=pre_filt,
            water_level=water_level,
            zero_mean=False,
            taper=False,
        )
    except MemoryError:
        raise
    except Exception as exc:
        # Evalresp can raise a plain Exception for invalid StationXML stages.
        raise ValueError(f"instrument response could not be removed: {exc}") from exc
    calibrated = np.stack([trace.data for trace in traces])
    if not np.isfinite(calibrated).all():
        raise ValueError("response removal produced nonfinite samples")
    return calibrated


@lru_cache(maxsize=32)
def _decimation_kernel(down):
    # 40 -> 20 Hz uses the archived 81-tap Kaiser FIR and its native phase.
    return firwin(40 * down + 1, 1 / down, window=("kaiser", 5.0))


def _decimation(dt, output_dt, npts):
    if output_dt is None or abs(output_dt / dt - 1) <= 1e-10:
        return None
    rate = dt / output_dt
    ratio = Fraction(rate).limit_denominator(128)
    up, down = ratio.numerator, ratio.denominator
    if rate > 1 or up < 1 or abs(rate - float(ratio)) > 1e-10 * rate:
        raise ValueError(
            "output_dt requires supported downsampling from the native rate"
        )
    delay = 20  # FIR group delay measured on the output grid.
    last = ((npts - 1) * up - delay * down) // down
    if last <= delay:
        raise ValueError("record is too short for transient-free downsampling")
    return up, down, delay, last


def _resample(datum, output_dt, decimation):
    up, down, delay, last = decimation
    t0 = datum.t0 + output_dt * delay
    filtered = upfirdn(
        up * _decimation_kernel(down), np.asarray(datum.data), up=up, down=down, axis=-1
    )
    # Keep sample centers with a full FIR footprint in the observed record.
    filtered = filtered[:, 2 * delay : delay + last + 1]
    datum.set_npts(filtered.shape[-1])
    datum.set_dt(output_dt)
    datum.set_t0(t0)
    np.asarray(datum.data)[:] = filtered


def preprocess_rf_event(
    ensemble,
    inventory,
    *,
    baz_key="back_azimuth",
    slowness_key="p_s_km",
    channels_key="channels",
    arrival_key=None,
    gap_key="gaps",
    vp=6.0,
    vs=3.5,
    pre_filt=(0.02, 0.04, 4.0, 6.0),
    water_level=60.0,
    output_dt=None,
):
    """Return a copied native event ensemble corrected to velocity in SH/SV/L.

    Input members contain raw instrument counts in their original sensor
    axes, a native transformation matrix, and SEED net/sta/loc metadata.
    Provide three channel codes in stored row order via channels_key or
    allow unique matching to StationXML channel orientations. A bundled
    chan value, when present, identifies the SEED channel family.
    Relative input must retain its native UTC time shift or provide its P
    epoch via arrival_key. With output_dt omitted, native sample grids
    remain intact. Set output_dt in seconds to downsample the calibrated
    waveforms with an anti-alias FIR. The clock retains its fractional phase
    and samples whose FIR footprint extends outside the record are dropped.

    Remove the full response after linear detrending and 4% end tapers.
    Per-channel response epochs must span the record. Use an ObsPy Inventory,
    prefilter frequencies in Hz, station back azimuth in degrees clockwise
    from north, horizontal slowness in s/km, and surface velocities in km/s.
    The output units are m/s. Already corrected output can pass through
    this function again. A known prior gain or different physical units
    require starting from the original counts. Each failed live member is
    marked dead with metadata and an error log. Row order is preserved.
    """
    from mspasspy.algorithms.rf_event import audit_rf_input

    if not isinstance(ensemble, SeismogramEnsemble):
        raise TypeError("ensemble must be a SeismogramEnsemble")
    if not isinstance(inventory, Inventory):
        raise TypeError("inventory must be an ObsPy Inventory")
    for key in (baz_key, slowness_key, channels_key):
        if not isinstance(key, str) or not key:
            raise ValueError("metadata keys must be nonempty strings")
    for key in (arrival_key, gap_key):
        if key is not None and (not isinstance(key, str) or not key):
            raise ValueError("optional metadata keys must be nonempty strings or None")
    if not (_finite_real(vp) and _finite_real(vs) and 0 < vs < vp):
        raise ValueError("surface velocities need finite vp > vs > 0")
    if water_level is not None and (not _finite_real(water_level) or water_level < 0):
        raise ValueError("water_level must be finite and nonnegative or None")
    if output_dt is not None and (not _finite_real(output_dt) or output_dt <= 0):
        raise ValueError("output_dt must be finite and positive or None")
    try:
        band = tuple(pre_filt)
    except TypeError as exc:
        raise ValueError("pre_filt needs four increasing positive frequencies") from exc
    if not (
        len(band) == 4
        and all(_finite_real(f) for f in band)
        and 0 < band[0] < band[1] < band[2] < band[3]
    ):
        raise ValueError("pre_filt needs four increasing positive frequencies")

    output = SeismogramEnsemble(ensemble)
    if output.dead():
        return output
    index = _index_channels(inventory)
    for datum in output.member:
        if datum.dead():
            continue
        previous = _value(datum, _QC_KEY)
        try:
            native_dt = datum.dt
            if isinstance(previous, Mapping) and previous.get("status") == "corrected":
                if _decimation(native_dt, output_dt, datum.npts) is not None:
                    raise ValueError(
                        "reprocessing at a new rate requires the original counts"
                    )
                continue
            integrity = audit_rf_input(datum, gap_key=gap_key)
            if integrity["decision"] == "reject":
                raise ValueError(", ".join(integrity["reasons"]))
            decimation = _decimation(native_dt, output_dt, datum.npts)
            if band[-1] >= 0.5 / native_dt:
                raise ValueError("pre_filt must lie below the native Nyquist frequency")
            units = _value(datum, "units")
            if units is not None and (
                not isinstance(units, str)
                or units.strip().lower() not in ("count", "counts", "digital counts")
            ):
                raise ValueError("response correction requires raw counts")
            calib = _value(datum, "calib", 1.0)
            if not _finite_real(calib) or calib != 1.0:
                raise ValueError("nontrivial calib indicates prior gain correction")
            baz, p = _value(datum, baz_key), _value(datum, slowness_key)
            if not (_finite_real(baz) and _finite_real(p) and 0 <= p < 1 / vp):
                raise ValueError(
                    "need finite back azimuth and subcritical slowness in s/km"
                )
            utc = _utc_interval(datum, arrival_key)
            channels = _ordered_channels(datum, index, utc, channels_key)
            samples = np.asarray(datum.data)
            samples[:] = _correct_response(
                samples, channels, datum.dt, band, water_level
            )
            # Propagation azimuth points away from the source. Native FST
            # first restores standard ENZ using the recorded orientation.
            az = np.deg2rad((baz + 180.0) % 360)
            slowness = SlownessVector(
                float(p * np.sin(az)), float(p * np.cos(az)), float(az)
            )
            datum.free_surface_transformation(slowness, vp, vs)
            if decimation is not None:
                _resample(datum, output_dt, decimation)
            datum["units"] = "m/s"
            datum[_QC_KEY] = dict(
                status="corrected",
                basis="SH/SV/L",
                response="full",
                channels=[channel.code for channel in channels],
                pre_filt=[float(f) for f in band],
                water_level=None if water_level is None else float(water_level),
                native_dt=native_dt,
                output_dt=datum.dt,
                response_start_utc=str(UTCDateTime(utc[0])),
                raw_integrity=integrity,
            )
        except (ValueError, ArithmeticError, MsPASSError, np.linalg.LinAlgError) as err:
            datum[_QC_KEY] = {"status": "rejected", "reason": str(err)}
            datum.elog.log_error("preprocess_rf_event", str(err), ErrorSeverity.Invalid)
            datum.kill()
    return output
