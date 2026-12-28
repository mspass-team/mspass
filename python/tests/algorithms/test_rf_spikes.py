"""Signed sparse event recovery against known native inputs."""

import pickle

import numpy as np
import pytest
from scipy.fft import rfft
from scipy.signal import detrend
from scipy.signal.windows import tukey

from mspasspy.algorithms.rf_spikes import RFdecon_spikes, spike_band_rf
from mspasspy.ccore.seismic import (
    Seismogram,
    SeismogramEnsemble,
    TimeReferenceType,
    TimeSeries,
    TimeSeriesEnsemble,
)


def synthetic(*, signal=True):
    rng = np.random.default_rng(182)
    event = SeismogramEnsemble()
    event["source_id"] = "synthetic"
    offsets = []
    for station in range(6):
        ts = Seismogram(7201)
        ts.t0, ts.dt = -205 + station * 0.003, 0.05
        ts.tref = TimeReferenceType.Relative
        ts.set_live()
        ts["sta"] = f"S{station}"
        ts["record_id"] = f"synthetic/XX/S{station}"
        ts["source_id"] = "synthetic"
        lag = (station - 3) * 0.13
        ts["lag"] = lag
        offsets.append(lag)
        t = ts.t0 + ts.dt * np.arange(ts.npts)

        def pulse(offset):
            z = (np.pi * 0.14 * (t - offset)) ** 2
            return (1 - 2 * z) * np.exp(-z)

        values = np.asarray(ts.data)
        values[:] = 0.006 * rng.standard_normal(values.shape)
        values[2] += pulse(0)
        if signal:
            values[1] += 0.35 * pulse(11.0 + lag) - 0.19 * pulse(67.0 + lag)
        event.member.append(ts)
    event.set_live()
    return event, np.array(offsets)


def test_support_signed_amplitudes_moveout_and_serialization():
    event, offsets = synthetic()
    result = RFdecon_spikes(event, moveout="lag", max_spikes=2, return_spectra=True)
    assert result["status"] == "ok"
    assert result["independent_noise"].all()
    np.testing.assert_allclose(result["support"], [11.0, 67.0], atol=0.15, rtol=0)
    np.testing.assert_allclose(
        result["station_lags"], result["support"] + offsets[:, None]
    )
    np.testing.assert_allclose(
        result["common_amplitudes"],
        np.broadcast_to([0.35, -0.19], (6, 2)),
        atol=0.035,
        rtol=0,
    )
    assert result["amplitudes"].shape == (6, 4, 2)
    assert np.max(result["residual_energy_fraction"]) < 0.10
    restored = pickle.loads(pickle.dumps(result))
    np.testing.assert_array_equal(restored["transfer"], result["transfer"])
    assert result["inverse"].shape == result["transfer"].shape
    assert result["resolution"].shape == result["transfer"].shape
    assert result["frequency_hz"].size == result["nfft"] // 2 + 1
    starts = result["signal_t0"]
    nt = result["signal_npts"]
    sv = []
    for member, start in zip(event.member, starts, strict=True):
        first = member.sample_number(start)
        sv.append(np.asarray(member.data)[1, first : first + nt])
    sv = np.stack(sv)
    tapered = detrend(sv, type="linear", axis=-1) * tukey(nt, result["taper_alpha"])
    np.testing.assert_allclose(
        rfft(tapered, n=result["nfft"]) * result["inverse"],
        result["transfer"],
        atol=2e-14,
    )
    assert len(restored["ensemble"].member) == 6
    for i, ts in enumerate(restored["ensemble"].member):
        native = event.member[i]
        assert ts.t0 == native.time(native.sample_number(-30.0))
        assert ts.dt == native.dt and ts.npts == 3001 and ts.live
        assert ts["sta"] == native["sta"]
        peak = ts.t0 + ts.dt * np.argmax(ts.data)
        assert peak == pytest.approx(result["station_lags"][i, 0], abs=0.05)


def test_independent_noise_stops_before_selecting_spikes():
    event, offsets = synthetic(signal=False)
    result = RFdecon_spikes(event, moveout=offsets)
    assert result["status"] == "no_significant_spikes"
    assert result["support"].size == 0
    assert result["amplitudes"].shape == (6, 4, 0)
    np.testing.assert_array_equal(result["residual_energy_fraction"], 1.0)
    assert all(np.all(np.asarray(ts.data) == 0) for ts in result["ensemble"].member)


def test_validation_and_dead_input_index():
    event, _ = synthetic()
    with pytest.raises(ValueError, match="disjoint"):
        RFdecon_spikes(event, bands=((0.1, 0.2), (0.19, 0.3)))
    event.member[2].kill()
    rf = RFdecon_spikes(event, max_spikes=1)
    np.testing.assert_array_equal(rf["indices"], [0, 1, 3, 4, 5])
    assert rf["rejected"] == [{"index": 2, "reason": "dead"}]


def test_dask_event_map_matches_serial():
    bag = pytest.importorskip("dask.bag")
    event, _ = synthetic()
    options = dict(moveout="lag", max_spikes=2)
    expected = RFdecon_spikes(event, **options)
    results = (
        bag.from_sequence([event, pickle.loads(pickle.dumps(event))], npartitions=2)
        .map(RFdecon_spikes, **options)
        .compute(scheduler="threads")
    )
    for result in results:
        np.testing.assert_array_equal(result["support"], expected["support"])
        np.testing.assert_array_equal(result["amplitudes"], expected["amplitudes"])


def test_fractional_prior_recovers_signed_innovation_and_identity():
    event, offsets = synthetic()
    prior = TimeSeriesEnsemble()
    for member, delay in zip(event.member, offsets, strict=True):
        trace = TimeSeries(3181)
        trace.dt, trace.t0 = member.dt, -10.0 + delay
        trace.tref = TimeReferenceType.Relative
        trace.set_live()
        trace["record_id"] = member["record_id"]
        np.asarray(trace.data)[420] = 0.35
        prior.member.append(trace)
    prior.set_live()

    options = dict(moveout=offsets, prior=prior)
    fit = RFdecon_spikes(event, max_spikes=1, return_spectra=True, **options)
    assert fit["prior_used"] and fit["status"] == "ok"
    np.testing.assert_allclose(fit["support"], [67.0], atol=0.15)
    np.testing.assert_allclose(fit["common_amplitudes"], -0.19, atol=0.035)
    band = spike_band_rf(fit, 2)
    assert band.member[0]["RF_multiband_spikes"]["rendered_band_hz"] == [0.14, 0.18]
    for trace, lag in zip(band.member, fit["station_lags"], strict=True):
        samples = np.asarray(trace.data)
        assert samples[trace.sample_number(lag[0])] < 0
        assert samples[trace.sample_number(lag[0] - 56.0)] > 0

    for trace in prior.member:
        np.asarray(trace.data)[1540] = -0.19
    identity = RFdecon_spikes(event, return_spectra=True, **options)
    assert identity["status"] == "ok" and identity["support"].size == 0
    np.testing.assert_array_equal(identity["transfer"], fit["transfer"])
    scale = np.linalg.norm(
        (1 - 2 * (np.pi * 0.125 * 0.05 * np.arange(-305, 306)) ** 2)
        * np.exp(-((np.pi * 0.125 * 0.05 * np.arange(-305, 306)) ** 2))
    )
    identity_band = spike_band_rf(identity, 2)
    for i, trace in enumerate(identity["ensemble"].member):
        time = trace.t0 + trace.dt * np.arange(trace.npts)
        z = (np.pi * 0.125 * (time[:, None] - offsets[i] - [11, 67])) ** 2
        expected = ((1 - 2 * z) * np.exp(-z)) @ [0.35, -0.19] / scale
        np.testing.assert_allclose(trace.data, expected, atol=1e-13)
        np.testing.assert_array_equal(identity_band.member[i].data, trace.data)
    prior.member[0]["record_id"] = "different"
    with pytest.raises(ValueError, match="record_id"):
        RFdecon_spikes(event, **options)
