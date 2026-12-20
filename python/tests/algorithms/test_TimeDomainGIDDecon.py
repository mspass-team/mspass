#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import numpy as np
import pickle
import pytest
import cloudpickle
from pathlib import Path

from mspasspy.ccore.utility import ErrorSeverity, Metadata, MsPASSError, pfread
from mspasspy.ccore.seismic import PowerSpectrum, Seismogram, TimeSeries
from mspasspy.ccore.seismic import TimeReferenceType, DoubleVector
from mspasspy.ccore.algorithms.basic import TimeWindow
from mspasspy.ccore.algorithms.deconvolution import NoiseStableDecon, TimeDomainGIDDecon
from mspasspy.algorithms.TimeDomainGIDDecon import TimeDomainGIDRFDecon
from mspasspy.algorithms.basic import ExtractComponent
from mspasspy.algorithms.window import WindowData

from decon_data_generators import (
    addnoise,
    convolve_wavelet,
    make_impulse_data,
    make_simulation_wavelet,
)

DEFAULT_GID_DECONVOLUTION_TYPE = "ns_gid"


def _replace_gid_deconvolution_type(text, branch_name, mode):
    old = (
        f"{branch_name} &Arr{{\n        "
        f"deconvolution_type {DEFAULT_GID_DECONVOLUTION_TYPE}"
    )
    new = f"{branch_name} &Arr{{\n        deconvolution_type {mode}"
    assert text.count(old) == 1
    return text.replace(old, new, 1)


def _distributed_roundtrip(obj):
    distributed_protocol = pytest.importorskip("distributed.protocol")
    header, frames = distributed_protocol.serialize(obj)
    return distributed_protocol.deserialize(header, frames)


def _make_gid_test_data(noise_level=0.02):
    wavelet = make_simulation_wavelet()
    impulses = make_impulse_data()
    data = convolve_wavelet(impulses, wavelet)
    if noise_level is None:
        # NS-GID requires a finite residual-noise scale.  Keep the otherwise
        # noise-free synthetic signal intact while supplying deterministic
        # pre-event noise for tests that exercise normal NS-GID processing.
        result = addnoise(data, nscale=0.0, padlength=800)
        t = result.t0 + result.dt * np.arange(result.npts)
        for component in range(3):
            values = np.asarray(result.data[component]).copy()
            values[t < -5.0] += 0.002 * np.sin(
                0.13 * np.flatnonzero(t < -5.0) + component
            )
            result.data[component, :] = DoubleVector(values)
        return result
    return addnoise(data, nscale=noise_level, padlength=800)


def _make_external_noise(npts=300, dt=0.05, t0=-35.0, scale=1.0):
    noise = TimeSeries(npts)
    noise.set_t0(t0)
    noise.set_dt(dt)
    noise.set_live()
    for i in range(noise.npts):
        noise.data[i] = scale * (0.01 * np.sin(0.17 * i) + 0.004 * np.cos(0.07 * i))
    return noise


def _make_quantized_nonzero_noise(npts=300, dt=0.05, t0=-35.0, value=0.01):
    """A low-entropy quantized nonzero record with zero population MAD."""
    noise = TimeSeries(npts)
    noise.set_t0(t0)
    noise.set_dt(dt)
    noise.set_live()
    noise.data[npts // 2] = value
    return noise


def _make_quantized_nonzero_noise_3c(npts=300, dt=0.05, t0=-35.0, value=0.01):
    noise = Seismogram(npts)
    noise.set_t0(t0)
    noise.set_dt(dt)
    noise.set_live()
    noise.tref = TimeReferenceType.Relative
    for component in range(3):
        noise.data[component, npts // 2] = value
    return noise


def _make_delta_wavelet(npts=101, dt=0.05, t0=-2.5):
    wavelet = TimeSeries(npts)
    wavelet.set_t0(t0)
    wavelet.set_dt(dt)
    wavelet.set_live()
    wavelet.data[npts // 2] = 1.0
    return wavelet


def _make_wrapper_external_wavelet():
    wavelet = TimeSeries(101)
    wavelet.set_t0(-2.5)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for i in range(wavelet.npts):
        wavelet.data[i] = np.exp(-(((i - 50) / 5.0) ** 2))
    return wavelet


def _assert_external_wavelet_wrapper_error_contract(engine, wrapper, qc_key):
    data = _make_gid_test_data(noise_level=None)
    common = {
        "signal_window": TimeWindow(-8.0, 20.0),
        "noise_window": TimeWindow(-35.0, -5.0),
    }
    invalid = TimeSeries()
    invalid_result = wrapper(data, engine, external_wavelet=invalid, **common)
    assert not invalid_result.live
    assert not engine.external_wavelet_is_loaded()

    rejected = wrapper(
        data,
        engine,
        signal_window=TimeWindow(-5.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        external_wavelet=_make_wrapper_external_wavelet(),
    )
    assert not rejected.live
    assert not engine.external_wavelet_is_loaded()

    recovered = wrapper(data, engine, **common)
    assert recovered.live
    assert not recovered[qc_key]["gid_external_wavelet_used"]

    good = _make_wrapper_external_wavelet()
    baseline = wrapper(Seismogram(data), engine, external_wavelet=good, **common)
    assert baseline.live

    utc_epoch = 1.7e9
    utc_data = Seismogram(data)
    utc_data.set_t0(utc_data.t0 + utc_epoch)
    utc_data.tref = TimeReferenceType.UTC
    utc_wavelet = TimeSeries(good)
    utc_wavelet.set_t0(utc_wavelet.t0 + utc_epoch)
    utc_wavelet.tref = TimeReferenceType.UTC
    utc_result = wrapper(utc_data, engine, external_wavelet=utc_wavelet)
    assert utc_result.dead()
    assert utc_result.elog.size() > 0
    assert "ator(P-arrival epoch)" in utc_result.elog.get_error_log()[-1].message
    after_utc = wrapper(Seismogram(data), engine, **common)
    assert after_utc.live
    assert np.array_equal(np.asarray(after_utc.data), np.asarray(baseline.data))
    assert engine.external_wavelet_is_loaded()
    assert baseline[qc_key]["gid_wavelet_t0"] == pytest.approx(good.t0)

    close_dt_wavelet = TimeSeries(1)
    close_dt_wavelet.set_t0(0.0)
    close_dt_wavelet.set_dt(0.0500005)
    close_dt_wavelet.set_live()
    close_dt_wavelet.data[0] = 1.0
    close_dt_result = wrapper(
        Seismogram(data), engine, external_wavelet=close_dt_wavelet, **common
    )
    assert close_dt_result.live
    # Restore the reference source before transactional rejection checks.
    baseline = wrapper(Seismogram(data), engine, external_wavelet=good, **common)
    assert baseline.live

    bad_wavelets = []
    dead = TimeSeries(good)
    dead.kill()
    bad_wavelets.append(dead)
    empty = TimeSeries()
    empty.set_live()
    bad_wavelets.append(empty)
    for attribute, value in (
        ("dt", float("nan")),
        ("dt", float("inf")),
        ("dt", 0.0),
        ("t0", float("nan")),
        ("t0", float("inf")),
    ):
        bad = TimeSeries(good)
        if attribute == "dt":
            bad.set_dt(value)
        else:
            bad.set_t0(value)
        bad_wavelets.append(bad)
    for value in (float("nan"), float("inf")):
        bad = TimeSeries(good)
        bad.data[0] = value
        bad_wavelets.append(bad)
    wrong_dt = TimeSeries(good)
    wrong_dt.set_dt(good.dt * 2.0)
    bad_wavelets.append(wrong_dt)
    wrong_tref = TimeSeries(good)
    wrong_tref.tref = TimeReferenceType.UTC
    bad_wavelets.append(wrong_tref)
    off_grid = TimeSeries(good)
    off_grid.set_t0(good.t0 + 0.25 * good.dt)
    bad_wavelets.append(off_grid)

    for bad in bad_wavelets:
        rejected = wrapper(Seismogram(data), engine, external_wavelet=bad, **common)
        assert rejected.dead()
        assert rejected.elog.size() > 0
        assert engine.external_wavelet_is_loaded()
        after = wrapper(Seismogram(data), engine, **common)
        assert after.live
        assert after[qc_key]["gid_external_wavelet_used"]
        assert after[qc_key]["gid_wavelet_t0"] == pytest.approx(good.t0)
        assert np.array_equal(np.asarray(after.data), np.asarray(baseline.data))


def _assert_external_timeseries_time_coordinate_guards(
    engine_class, pf_name, branch_name, tmp_path
):
    """External GID inputs must have valid coordinates on analysis' time base."""
    pf = _ns_gid_pf(tmp_path, pf_name, branch_name)
    for loader_name in ("loadwavelet", "loadnoise"):
        for attribute, value, message in (
            ("dt", float("nan"), "dt must be finite and positive"),
            ("dt", float("inf"), "dt must be finite and positive"),
            ("dt", 0.0, "dt must be finite and positive"),
            ("t0", float("nan"), "t0 and endtime must be finite"),
            ("t0", float("inf"), "t0 and endtime must be finite"),
        ):
            external = _make_external_noise()
            if attribute == "dt":
                external.set_dt(value)
            else:
                external.set_t0(value)
            with pytest.raises(MsPASSError, match=message):
                getattr(engine_class(pf), loader_name)(external)

    data = _make_gid_test_data(noise_level=None)
    dwin = TimeWindow(-8.0, 20.0)
    nwin = TimeWindow(-35.0, -5.0)

    # A rejected nonfinite source must not clear or replace a previously
    # loaded usable wavelet in the low-level C++ engine.
    good_wavelet = _make_wrapper_external_wavelet()
    transactional_engine = engine_class(pf)
    transactional_engine.loadwavelet(good_wavelet)
    for value in (float("nan"), float("inf")):
        bad_wavelet = TimeSeries(good_wavelet)
        bad_wavelet.data[0] = value
        with pytest.raises(MsPASSError, match="nonfinite samples"):
            transactional_engine.loadwavelet(bad_wavelet)
        assert transactional_engine.external_wavelet_is_loaded()
    assert transactional_engine.load(data, dwin, nwin) == 0
    transactional_engine.process()
    preserved_result = transactional_engine.getresult()

    control_engine = engine_class(pf)
    control_engine.loadwavelet(good_wavelet)
    assert control_engine.load(data, dwin, nwin) == 0
    control_engine.process()
    assert np.array_equal(
        np.asarray(preserved_result.data), np.asarray(control_engine.getresult().data)
    )

    # Intrinsic loadwavelet has no datum and must not reject a future matching
    # UTC record or a sample-aligned source that is disjoint from analysis.
    utc_wavelet = TimeSeries(good_wavelet)
    utc_wavelet.tref = TimeReferenceType.UTC
    intrinsic_engine = engine_class(pf)
    assert intrinsic_engine.loadwavelet(utc_wavelet) == 0
    utc_data = Seismogram(data)
    utc_data.tref = TimeReferenceType.UTC
    assert intrinsic_engine.load(utc_data, dwin, nwin) == 0
    with pytest.raises(MsPASSError, match=r"ator\(P-arrival epoch\)"):
        intrinsic_engine.process()

    disjoint_wavelet = TimeSeries(21)
    disjoint_wavelet.set_t0(-10.0)
    disjoint_wavelet.set_dt(0.05)
    disjoint_wavelet.set_live()
    disjoint_wavelet.data[10] = 1.0
    disjoint_engine = engine_class(pf)
    assert disjoint_engine.loadwavelet(disjoint_wavelet) == 0
    assert disjoint_engine.load(data, dwin, nwin) == 0
    disjoint_engine.process()
    assert disjoint_engine.getresult().live

    # This value is inside the public C++ tolerance and must not be rejected
    # by a stricter Python-side policy.  A one-sample source avoids cumulative
    # endpoint drift, which is a separate common-grid constraint.
    close_dt_wavelet = TimeSeries(1)
    close_dt_wavelet.set_t0(0.0)
    close_dt_wavelet.set_dt(0.0500005)
    close_dt_wavelet.set_live()
    close_dt_wavelet.data[0] = 1.0
    close_dt_engine = engine_class(pf)
    assert close_dt_engine.loadwavelet(close_dt_wavelet) == 0
    assert close_dt_engine.external_wavelet_is_loaded()

    wrong_tref_noise = _make_external_noise()
    wrong_tref_noise.tref = TimeReferenceType.UTC
    engine = engine_class(pf)
    engine.loadwavelet(_make_wrapper_external_wavelet())
    engine.loadnoise(wrong_tref_noise)
    assert engine.load(data, dwin, nwin) == 0
    with pytest.raises(MsPASSError, match="TimeReferenceType does not match"):
        engine.process()

    # A finite but astronomical origin must be rejected before converting the
    # physical span to the int-indexed / BLAS-backed leaf grid or allocating.
    huge_span_wavelet = TimeSeries(1)
    huge_span_wavelet.set_t0(-1.0e300)
    huge_span_wavelet.set_dt(0.05)
    huge_span_wavelet.set_live()
    huge_span_wavelet.data[0] = 1.0
    engine = engine_class(pf)
    engine.loadwavelet(huge_span_wavelet)
    assert engine.load(data, dwin, nwin) == 0
    with pytest.raises(MsPASSError, match="common analysis/wavelet grid exceeds"):
        engine.process()

    # A relative tolerance must not grow with a large UTC-like offset and
    # silently accept a physically non-common sampling grid.  Both offsets
    # are deliberately well below one sample but far beyond the 1e-3-sample
    # coordinate tolerance.
    for fractional_sample in (0.25, 0.4):
        non_grid_wavelet = TimeSeries(1)
        non_grid_wavelet.set_t0(-2.5 - fractional_sample * 0.05)
        non_grid_wavelet.set_dt(0.05)
        non_grid_wavelet.set_live()
        non_grid_wavelet.data[0] = 1.0
        engine = engine_class(pf)
        engine.loadwavelet(non_grid_wavelet)
        assert engine.load(data, dwin, nwin) == 0
        with pytest.raises(MsPASSError, match="aligned to the analysis sample grid"):
            engine.process()

    # A one-step dt check is insufficient: this 16 ppm difference is below
    # the former tolerance but accumulates to one complete sample over the
    # external source.  Endpoint phase validation must reject it before the
    # leaf ever sees a falsely common vector grid.
    drifting_wavelet = TimeSeries(62501)
    drifting_wavelet.set_t0(-5.0)
    drifting_wavelet.set_dt(0.0500008)
    drifting_wavelet.set_live()
    drifting_wavelet.data[0] = 1.0
    engine = engine_class(pf)
    engine.loadwavelet(drifting_wavelet)
    assert engine.load(data, dwin, nwin) == 0
    with pytest.raises(MsPASSError, match="wavelet endpoint is not aligned"):
        engine.process()


def _assert_auto_wavelet_window_rejection(engine_class, wrapper, pf_name, tmp_path):
    """Automatic wavelet extraction must reject a signal missing only its window."""
    text = (
        (Path("./data/pf") / pf_name)
        .read_text()
        .replace("wavelet_window_start -5.0", "wavelet_window_start -9.0")
    )
    path = tmp_path / f"{pf_name}.auto_wavelet_guard"
    path.write_text(text)
    data = _make_gid_test_data(noise_level=None)
    for return_wavelet in (False, True):
        result = wrapper(
            data,
            engine_class(pfread(str(path))),
            signal_window=TimeWindow(-8.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
            return_wavelet=return_wavelet,
        )
        if return_wavelet:
            assert len(result) == 3
            assert not result[0].live
            assert result[1:] == [None, None]
        else:
            assert not result.live


def _assert_direct_gid_load_guards(engine_class, pf_name, data):
    """Direct loading rejects incompatible sampling and accepts automatic source."""
    wrong_dt = Seismogram(data)
    wrong_dt.set_dt(data.dt * 2.0)
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine_class(pfread(f"./data/pf/{pf_name}")).load(
            wrong_dt, TimeWindow(-8.0, 20.0)
        )
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine_class(pfread(f"./data/pf/{pf_name}")).loadnoise(
            wrong_dt, TimeWindow(-35.0, -5.0)
        )
    nonfinite_dt = Seismogram(data)
    nonfinite_dt.set_dt(float("nan"))
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine_class(pfread(f"./data/pf/{pf_name}")).load(
            nonfinite_dt, TimeWindow(-8.0, 20.0)
        )
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine_class(pfread(f"./data/pf/{pf_name}")).loadnoise(
            nonfinite_dt, TimeWindow(-35.0, -5.0)
        )
    engine = engine_class(pfread(f"./data/pf/{pf_name}"))
    assert engine.load(data, TimeWindow(-8.0, 19.0)) == 1
    assert engine.load(data, TimeWindow(-8.0, 19.0), TimeWindow(-35.0, -5.0)) == 1
    assert engine.load(data, TimeWindow(-8.0, 20.0), TimeWindow(-35.0, -5.0)) == 0
    engine.process()
    assert engine.getresult().live


def _assert_gid_constructor_metadata_compatibility(engine_class, pf_name, tmp_path):
    """Optional wavelet metadata must be supplied as a complete pair."""
    source = (Path("./data/pf") / pf_name).read_text()
    source = source.replace(
        "full_data_window_start -8.0", "full_data_window_start -12.0"
    )
    source = source.replace("full_data_window_end 20.0", "full_data_window_end 170.0")
    source = source.replace(
        "deconvolution_data_window_start -5.0",
        "deconvolution_data_window_start -10.0",
    )
    source = source.replace(
        "deconvolution_data_window_end 20.0",
        "deconvolution_data_window_end 160.0",
    )
    for key, value in (
        ("wavelet_window_start", "-5.0"),
        ("wavelet_window_end", "20.0"),
    ):
        path = tmp_path / f"{pf_name}.{key}_missing"
        path.write_text(source.replace(f"        {key} {value}\n", "", 1))
        with pytest.raises(MsPASSError, match=key):
            engine_class(pfread(str(path)))

    legacy_path = tmp_path / f"{pf_name}.legacy_wavelet_window"
    legacy_path.write_text(
        source.replace("        wavelet_window_start -5.0\n", "", 1).replace(
            "        wavelet_window_end 20.0\n", "", 1
        )
    )
    legacy = engine_class(pfread(str(legacy_path)))
    assert legacy.wavelet_window_start() == pytest.approx(-10.0)
    assert legacy.wavelet_window_end() == pytest.approx(160.0)

    shaping_dt_path = tmp_path / f"{pf_name}.shaping_dt_required"
    shaping_dt_path.write_text(
        source.replace("        shaping_wavelet_dt 0.05\n", "", 1)
    )
    with pytest.raises(MsPASSError, match="shaping_wavelet_dt") as error:
        engine_class(pfread(str(shaping_dt_path)))
    assert "No value associated with this key" in str(error.value)


def _assert_gid_constructor_rejects_oversized_window_without_allocation(
    engine_class, pf_name, tmp_path
):
    """Finite oversized PF windows must fail before shaping/FFT allocation."""
    path = tmp_path / f"{pf_name}.oversized_window"
    text = (Path("data/pf") / pf_name).read_text()
    # 60 Ms at 20 Hz is 1.2e9 samples: finite and int-representable, but its
    # 3C BLAS length and FFT/shaping buffers are not.  Constructor rejection
    # proves no waveform-sized allocation was attempted.
    text = text.replace(
        "full_data_window_end 20.0", "full_data_window_end 60000000.0", 1
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0",
        "deconvolution_data_window_end 60000000.0",
        1,
    )
    path.write_text(text)
    with pytest.raises(MsPASSError, match="three-component sample count exceeds"):
        engine_class(pfread(str(path)))


def _make_zero_gid_test_data():
    """A zero analysis window while retaining finite pre-event noise."""
    data = _make_gid_test_data(noise_level=None)
    times = data.t0 + data.dt * np.arange(data.npts)
    for component in range(3):
        values = np.asarray(data.data[component]).copy()
        values[times >= -5.0] = 0.0
        data.data[component, :] = DoubleVector(values)
    return data


def _assert_zero_residual_is_rejected(engine_class, pf_name, branch_name, tmp_path):
    """Finite noise does not make an all-zero analysis residual processable."""
    for mode in ("ns_gid", "water_level"):
        engine = engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, mode))
        engine.loadwavelet(_make_wrapper_external_wavelet())
        assert (
            engine.load(
                _make_zero_gid_test_data(),
                TimeWindow(-8.0, 20.0),
                TimeWindow(-35.0, -5.0),
            )
            == 0
        )
        with pytest.raises(MsPASSError, match="input data residual is zero"):
            engine.process()


def _assert_nonfinite_analysis_residual_is_rejected(
    engine_class, pf_name, branch_name, tmp_path
):
    """A nonfinite analysis sample must not yield processed NaN output."""
    data = _make_gid_test_data(noise_level=None)
    samples = np.asarray(data.data[0]).copy()
    samples[data.sample_number(0.0)] = np.nan
    data.data[0, :] = DoubleVector(samples)
    for mode in ("ns_gid", "water_level"):
        engine = engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, mode))
        engine.loadwavelet(_make_wrapper_external_wavelet())
        assert engine.load(data, TimeWindow(-8.0, 20.0), TimeWindow(-35.0, -5.0)) == 0
        with pytest.raises(MsPASSError, match="input data contains nonfinite samples"):
            engine.process()


def _assert_two_sample_analysis_candidate_exhaustion_control_flow(
    engine_class, pf_name, branch_name, tmp_path, expectations
):
    """Exercise NS candidate exhaustion; this is not a scientific RF fixture."""
    for mode, expected_reason, expected_converged in expectations:
        engine = engine_class(
            _pf_with_short_decon_window(
                tmp_path,
                pf_name,
                branch_name=branch_name,
                mode=mode,
                window_start=0.0,
                window_end=0.05,
                fractional_floor=0.0,
            )
        )
        engine.loadwavelet(_make_wrapper_external_wavelet())
        assert (
            engine.load(
                _make_gid_test_data(noise_level=None),
                TimeWindow(0.0, 0.05),
                TimeWindow(-35.0, -5.0),
            )
            == 0
        )
        engine.process()
        assert engine.getresult().live
        qc = dict(engine.QCMetrics())
        assert qc["gid_stop_reason"] == expected_reason
        assert qc["gid_converged"] is expected_converged
        if mode == "ns_gid":
            assert qc["ns_gid_stop_reason"] == expected_reason
            assert qc["ns_gid_converged"] is expected_converged
            spike_count = qc["gid_number_spikes"]
            assert spike_count == qc["ns_gid_number_spikes"]
            # Floating-point tie ordering in the two-sample FD residual can
            # leave either one or both valid candidates accepted.  Both paths
            # must still end with one measured, rejected terminal trial.
            assert spike_count in (1, 2)
            assert qc["ns_gid_iterations"] == spike_count
            for iteration in range(spike_count):
                prefix = f"ns_gid_iteration_{iteration}_"
                assert qc[prefix + "accepted"] == 1
                assert qc[prefix + "stop_condition"] == "continue"
            # With no remaining off-support lag, candidate-not-significant
            # has no physical candidate row to record.
            terminal = f"ns_gid_iteration_{spike_count}_"
            if terminal + "accepted" not in qc:
                continue
            assert qc[terminal + "accepted"] == 0
            assert qc[terminal + "stop_condition"] == expected_reason
            assert qc[terminal + "stop_condition"] in (
                "continue",
                qc["ns_gid_stop_reason"],
            )
            assert 0 <= qc[terminal + "candidate_lag_samples"] < 2
            for suffix in (
                "candidate_lag_time",
                "candidate_amplitude",
                "threshold",
                "significance",
                "post_residual_rms_ratio",
            ):
                assert np.isfinite(qc[terminal + suffix])
            assert qc[terminal + "candidate_amplitude"] >= 0.0
            assert qc[terminal + "threshold"] >= 0.0
            assert qc[terminal + "significance"] >= 0.0
            assert qc[terminal + "post_residual_rms_ratio"] >= 0.0
            # This terminal candidate was evaluated and rejected by the raw
            # residual trial, so its metrics are actual measurements rather
            # than placeholder zeros.
            assert qc[terminal + "trial_evaluated"]
            assert qc[terminal + "metric_available"]
            before = qc[terminal + "residual_l2_before_candidate"]
            trial = qc[terminal + "residual_l2_trial_pre_refit"]
            assert np.isfinite(before) and np.isfinite(trial)
            assert trial >= before
            assert qc[terminal + "residual_l2_post_refit"] == pytest.approx(before)
            assert qc[terminal + "state_fractional_improvement"] == pytest.approx(0.0)
            assert qc[terminal + "candidate_fractional_improvement"] == pytest.approx(
                (before - trial) / qc["ns_gid_residual_l2_initial"]
            )


def _make_edge_only_gid_data():
    """Live 3C data with energy only at the second sample of [0, 0.05]."""
    dt = 0.05
    data = Seismogram(702)
    data.set_t0(-35.0)
    data.set_dt(dt)
    data.set_live()
    for component, amplitude in enumerate((0.3, -0.2, 1.0)):
        samples = np.zeros(data.npts)
        samples[-1] = amplitude
        noise_mask = np.arange(data.npts) < int(round(30.0 / dt))
        samples[noise_mask] = 0.002 * np.sin(
            0.13 * np.flatnonzero(noise_mask) + component
        )
        data.data[component, :] = DoubleVector(samples)
    return data


def _assert_td_rejected_residual_trial_audit(tmp_path):
    """A fractional-gate rejection retains measured, restored-state metrics."""
    pf_name = "TimeDomainGIDDecon.pf"
    _pf_with_short_decon_window(
        tmp_path,
        pf_name,
        branch_name="time_domain_gid_deconvolution",
        mode="ns_gid",
        window_start=0.0,
        window_end=0.5,
        fractional_floor=0.0,
    )
    path = tmp_path / pf_name
    text = path.read_text()
    text = text.replace(
        "ns_gid_residual_noise_ratio_floor 1.0",
        "ns_gid_residual_noise_ratio_floor 0.0",
    )
    text = text.replace(
        "ns_gid_use_empirical_noise_threshold true",
        "ns_gid_use_empirical_noise_threshold false",
    )
    text = text.replace(
        "ns_gid_peak_sigma_threshold 3.0",
        "ns_gid_peak_sigma_threshold 1.0e-9",
    )
    path.write_text(text)

    data = Seismogram(720)
    data.set_t0(-35.0)
    data.set_dt(0.05)
    data.set_live()
    indices = np.arange(data.npts)
    for component in range(3):
        samples = 0.002 * np.sin(0.13 * indices + component) * (indices < 600)
        data.data[component, :] = DoubleVector(samples)
    data.data[2, 701] = 1.0
    wavelet = TimeSeries(1)
    wavelet.set_t0(0.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    wavelet.data[0] = 1.0

    # Measure the deterministic first candidate, then make a second otherwise
    # identical run with a strict floor safely above it.  This isolates the
    # commit-before gate from fragile candidate ordering or floating noise.
    baseline_engine = TimeDomainGIDDecon(pfread(str(path)))
    baseline_engine.loadwavelet(wavelet)
    assert (
        baseline_engine.load(data, TimeWindow(0.0, 0.5), TimeWindow(-35.0, -5.0)) == 0
    )
    baseline_engine.process()
    baseline_qc = dict(baseline_engine.QCMetrics())
    improvement = baseline_qc["ns_gid_iteration_0_candidate_fractional_improvement"]
    assert 0.0 < improvement < 1.0
    floor = improvement + 0.5 * (1.0 - improvement)
    path.write_text(
        path.read_text().replace(
            "residual_fractional_improvement_floor 0.0",
            f"residual_fractional_improvement_floor {floor:.17g}",
        )
    )
    engine = TimeDomainGIDDecon(pfread(str(path)))
    engine.loadwavelet(wavelet)
    assert engine.load(data, TimeWindow(0.0, 0.5), TimeWindow(-35.0, -5.0)) == 0
    engine.process()
    qc = dict(engine.QCMetrics())
    rejected = next(
        index
        for index in range(qc["ns_gid_iterations"] + 20)
        if f"ns_gid_iteration_{index}_stop_condition" in qc
        and qc[f"ns_gid_iteration_{index}_stop_condition"]
        == "fractional_improvement_floor_rejected"
    )
    prefix = f"ns_gid_iteration_{rejected}_"
    assert not qc[prefix + "accepted"]
    assert qc[prefix + "trial_evaluated"]
    assert qc[prefix + "metric_available"]
    before = qc[prefix + "residual_l2_before_candidate"]
    trial = qc[prefix + "residual_l2_trial_pre_refit"]
    assert np.isfinite(before) and np.isfinite(trial)
    assert trial < before
    assert qc[prefix + "candidate_fractional_improvement"] == pytest.approx(
        (before - trial) / qc["ns_gid_residual_l2_initial"]
    )
    assert qc[prefix + "residual_l2_post_refit"] == pytest.approx(before)
    assert qc[prefix + "state_fractional_improvement"] == pytest.approx(0.0)
    assert not qc[prefix + "periodic_refit_applied"]
    assert not qc[prefix + "final_refit_applied"]


def _assert_fd_zero_amplitude_candidates(engine_class, pf_name, branch_name, tmp_path):
    """A valid lag with zero residual must not select edge-only energy."""
    wavelet = TimeSeries(1)
    wavelet.set_t0(0.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    wavelet.data[0] = 1.0
    engine = engine_class(
        _pf_with_short_decon_window(
            tmp_path,
            pf_name,
            branch_name=branch_name,
            mode="ns_gid",
            window_start=0.0,
            window_end=0.05,
        )
    )
    engine.loadwavelet(wavelet)
    assert (
        engine.load(
            _make_edge_only_gid_data(),
            TimeWindow(0.0, 0.05),
            TimeWindow(-35.0, -5.0),
        )
        == 0
    )
    engine.process()
    result = engine.getresult()
    qc = dict(engine.QCMetrics())
    assert result.live
    assert np.allclose(np.asarray(result.data), 0.0)
    assert qc["gid_analysis_samples"] == 2
    assert qc["gid_actual_o_fir_npts"] == 2
    assert qc["gid_actual_o_fir_zero_lag_index"] == 0
    assert qc["gid_penalty_valid_lags"] == 1
    assert qc["residual_L2_initial"] > 0.0
    assert qc["residual_L2_final"] == pytest.approx(qc["residual_L2_initial"])
    assert (
        qc["gid_stop_reason"] == qc["ns_gid_stop_reason"] == "candidate_not_significant"
    )
    assert qc["gid_converged"]
    assert qc["ns_gid_converged"]
    assert qc["gid_number_spikes"] == qc["ns_gid_number_spikes"] == 0
    assert qc["ns_gid_iterations"] == 0
    assert qc["ns_gid_iteration_0_accepted"] == 0
    assert qc["ns_gid_iteration_0_stop_condition"] == "candidate_not_significant"
    assert qc["ns_gid_iteration_0_candidate_amplitude"] >= 0.0
    assert (
        qc["ns_gid_iteration_0_candidate_amplitude"]
        < qc["ns_gid_iteration_0_threshold"]
    )


def _assert_cnr_resizes_for_external_inputs(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """CNR must grow its leaf operator for long external source/noise inputs."""
    wavelet = TimeSeries(3001)
    wavelet.set_t0(-5.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for index in range(wavelet.npts):
        wavelet.data[index] = np.exp(-(((index - 100) / 5.0) ** 2))
    noise = TimeSeries(6001)
    noise.set_t0(-200.0)
    noise.set_dt(0.05)
    noise.set_live()
    for index in range(noise.npts):
        noise.data[index] = 0.01 * np.sin(0.1 * index)
    rf = wrapper(
        _make_long_window_gid_data(),
        engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, "cnr")),
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-200.0, -10.0),
        external_wavelet=wavelet,
        external_noise=noise,
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["deconvolution_type"] == "cnr"
    assert qc["gid_inverse_operator_nfft"] >= 8192
    assert qc["gid_leaf_external_noise_used"]
    assert qc["gid_leaf_noise_samples_loaded"] == 6001
    assert qc["gid_leaf_noise_samples_used"] == 6001
    assert not qc["gid_leaf_noise_truncated"]


def _assert_timeseries_alias(alias, canonical):
    """Bound compatibility aliases must preserve the canonical waveform."""
    assert alias.npts == canonical.npts
    assert alias.t0 == pytest.approx(canonical.t0)
    assert alias.dt == pytest.approx(canonical.dt)
    assert alias.tref == canonical.tref
    assert alias.live is canonical.live
    assert np.array_equal(np.asarray(alias.data), np.asarray(canonical.data))
    alias_metadata = dict(alias)
    canonical_metadata = dict(canonical)
    for key in ("npts", "starttime", "delta"):
        assert key in alias_metadata
        assert alias_metadata[key] == canonical_metadata[key]
    assert alias_metadata == canonical_metadata


def _make_long_window_gid_data():
    """Synthetic RF with a short direct P and two late converted phases."""
    dt = 0.05
    t0 = -200.0
    npts = int(round((160.0 - t0) / dt)) + 1
    t = t0 + dt * np.arange(npts)

    def pulse(center, amplitude, width=0.16):
        return amplitude * np.exp(-(((t - center) / width) ** 2))

    data = Seismogram(npts)
    data.set_t0(t0)
    data.set_dt(dt)
    data.set_live()
    data.tref = TimeReferenceType.Relative
    # Component 2 is the direct P source in the short wavelet window.  The
    # later energy is deliberately outside that window and must remain in the
    # GID analysis residual rather than becoming part of the source wavelet.
    components = (
        pulse(0.0, 0.35) + pulse(45.0, 0.75) + pulse(72.0, -0.55),
        pulse(0.0, -0.20) + pulse(45.0, -0.45) + pulse(72.0, 0.35),
        pulse(0.0, 1.0) + pulse(45.0, 0.30) + pulse(72.0, -0.25),
    )
    for k, values in enumerate(components):
        # Deterministic pre-event noise spans the complete 190 s noise window.
        data.data[k, :] = DoubleVector(
            values + 0.002 * np.sin(0.13 * np.arange(npts) + k)
        )
    return data


def _long_window_gid_pf(
    tmp_path,
    pf_name,
    wavelet_window_start=-5.0,
    wavelet_window_end=20.0,
    noise_window_start=-200.0,
    noise_window_end=-10.0,
    residual_noise_ratio_floor=1.0,
    branch_name=None,
    mode=None,
):
    """Build a long-analysis, long-noise NS-GID configuration."""
    text = (Path("./data/pf") / pf_name).read_text()
    if mode is not None:
        assert branch_name is not None
        text = _replace_gid_deconvolution_type(text, branch_name, mode)
    text = text.replace("full_data_window_start -8.0", "full_data_window_start -10.0")
    text = text.replace("full_data_window_end 20.0", "full_data_window_end 160.0")
    # The outer and every selectable leaf use the same analysis window.
    text = text.replace(
        "deconvolution_data_window_start -5.0",
        "deconvolution_data_window_start -10.0",
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0",
        "deconvolution_data_window_end 160.0",
    )
    text = text.replace(
        "noise_window_start -35.0", f"noise_window_start {noise_window_start}"
    )
    text = text.replace("noise_window_end -5.0", f"noise_window_end {noise_window_end}")
    text = text.replace(
        "wavelet_window_start -5.0",
        f"wavelet_window_start {wavelet_window_start}",
    )
    text = text.replace(
        "wavelet_window_end 20.0",
        f"wavelet_window_end {wavelet_window_end}",
    )
    text = text.replace("maximum_iterations 100", "maximum_iterations 30")
    text = text.replace(
        "ns_gid_peak_sigma_threshold 3.0", "ns_gid_peak_sigma_threshold 0.5"
    )
    text = text.replace(
        "ns_gid_peak_probability_threshold 0.995",
        "ns_gid_peak_probability_threshold 0.80",
    )
    text = text.replace(
        "ns_gid_residual_noise_ratio_floor 1.0",
        f"ns_gid_residual_noise_ratio_floor {residual_noise_ratio_floor}",
    )
    path = tmp_path / pf_name
    path.write_text(text)
    return pfread(str(path))


def _shipped_default_long_window_gid_pf(tmp_path, pf_name):
    """Extend only the windows; leave every shipped convergence control intact."""
    text = (Path("./data/pf") / pf_name).read_text()
    text = text.replace("full_data_window_start -8.0", "full_data_window_start -10.0")
    text = text.replace("full_data_window_end 20.0", "full_data_window_end 160.0")
    text = text.replace(
        "deconvolution_data_window_start -5.0",
        "deconvolution_data_window_start -10.0",
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0",
        "deconvolution_data_window_end 160.0",
    )
    text = text.replace("noise_window_start -35.0", "noise_window_start -200.0")
    text = text.replace("noise_window_end -5.0", "noise_window_end -10.0")
    path = tmp_path / pf_name
    path.write_text(text)
    return pfread(str(path))


def _assert_shipped_default_long_window_result(
    engine_class, wrapper, pf_name, qc_key, tmp_path, expected_spikes, expected_stop
):
    """Shipped NS-GID defaults recover the long synthetic 0/45/72 s phases."""
    engine = engine_class(_shipped_default_long_window_gid_pf(tmp_path, pf_name))
    rf = wrapper(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["gid_number_spikes"] == expected_spikes
    assert qc["gid_stop_reason"] == expected_stop
    assert qc["ns_gid_stop_reason"] == expected_stop
    for key in (
        "ns_gid_peak_threshold",
        "ns_gid_noise_amplitude_rms",
        "ns_gid_last_candidate_amplitude",
        "ns_gid_last_peak_significance",
        "ns_gid_residual_rms_ratio",
        "ns_gid_residual_noise_rms_ratio",
        "ns_gid_initial_residual_noise_rms_ratio",
        "ns_gid_residual_rms_final_fraction",
        "ns_gid_residual_rms_reduction_fraction",
        "ns_gid_residual_energy_final_fraction",
        "ns_gid_residual_energy_reduction_fraction",
        "ns_gid_last_selected_candidate_lag_weight",
        "ns_gid_last_selected_candidate_weighted_amplitude",
        "ns_gid_max_raw_candidate_amplitude",
        "ns_gid_max_raw_candidate_significance",
        "ns_gid_initial_stationary_null_expected_noise_exceedances",
        "ns_gid_residual_rms",
        "ns_gid_noise_rms",
        "ns_gid_empirical_peak_threshold",
        "ns_gid_sigma_peak_threshold",
    ):
        assert np.isfinite(qc[key])
    assert qc["ns_gid_peak_threshold"] > 0.0
    assert qc["ns_gid_noise_amplitude_rms"] > 0.0
    assert qc["ns_gid_last_candidate_amplitude"] >= 0.0
    assert qc["ns_gid_last_peak_significance"] >= 0.0
    assert qc["ns_gid_residual_rms_ratio"] >= 0.0
    assert qc["ns_gid_residual_noise_rms_ratio"] == pytest.approx(
        qc["ns_gid_residual_rms_ratio"]
    )
    assert qc["ns_gid_residual_rms"] == pytest.approx(qc["ns_gid_residual_rms_final"])
    assert qc["ns_gid_noise_rms"] == pytest.approx(qc["ns_gid_noise_amplitude_rms"])
    assert qc["ns_gid_initial_residual_noise_rms_ratio"] == pytest.approx(
        qc["ns_gid_residual_rms_initial"] / qc["ns_gid_noise_amplitude_rms"]
    )
    assert qc["ns_gid_residual_rms_final_fraction"] == pytest.approx(
        qc["ns_gid_residual_rms_final"] / qc["ns_gid_residual_rms_initial"]
    )
    assert qc["ns_gid_residual_rms_reduction_fraction"] == pytest.approx(
        1.0 - qc["ns_gid_residual_rms_final_fraction"]
    )
    assert qc["ns_gid_residual_energy_final_fraction"] == pytest.approx(
        qc["ns_gid_residual_rms_final_fraction"] ** 2
    )
    assert qc["ns_gid_residual_energy_reduction_fraction"] == pytest.approx(
        1.0 - qc["ns_gid_residual_energy_final_fraction"]
    )
    assert qc["ns_gid_last_selected_candidate_lag_weight"] >= 0.0
    assert qc["ns_gid_last_selected_candidate_weighted_amplitude"] >= 0.0
    assert qc["ns_gid_max_raw_candidate_amplitude"] >= 0.0
    assert qc["ns_gid_max_raw_candidate_significance"] >= 0.0
    assert qc["ns_gid_initial_stationary_null_expected_noise_exceedances"] >= 0.0
    assert (
        0
        < qc["ns_gid_initial_stationary_null_search_lag_count"]
        < qc["gid_analysis_samples"]
    )
    assert qc[
        "ns_gid_initial_stationary_null_expected_noise_exceedances"
    ] == pytest.approx(
        qc["ns_gid_initial_stationary_null_search_lag_count"]
        * qc["ns_gid_noise_samples_at_or_above_peak_threshold"]
        / qc["ns_gid_initial_stationary_null_noise_amplitude_samples"]
    )
    assert qc["ns_gid_empirical_peak_threshold"] == pytest.approx(
        qc["ns_gid_peak_threshold_empirical"]
    )
    assert qc["ns_gid_sigma_peak_threshold"] == pytest.approx(
        qc["ns_gid_peak_threshold_sigma"]
    )

    sparse = engine.sparse_output()
    times = sparse.t0 + sparse.dt * np.arange(sparse.npts)
    amplitude = np.linalg.norm(np.asarray(sparse.data), axis=0)
    for phase in (0.0, 45.0, 72.0):
        mask = (times >= phase - 0.25) & (times <= phase + 0.25)
        assert np.max(amplitude[mask]) > 1.0e-5
        peak = times[mask][np.argmax(amplitude[mask])]
        assert peak == pytest.approx(phase, abs=0.10)


def _assert_long_window_gid_result(rf, qc):
    assert rf.live
    assert qc["wavelet_window_start"] == pytest.approx(-5.0)
    assert qc["wavelet_window_end"] == pytest.approx(20.0)
    assert qc["deconvolution_window_start"] == pytest.approx(-10.0)
    assert qc["deconvolution_window_end"] == pytest.approx(160.0)
    assert qc["noise_window_start"] == pytest.approx(-200.0)
    assert qc["noise_window_end"] == pytest.approx(-10.0)
    assert qc["gid_noise_samples_loaded"] == 3801
    assert qc["gid_noise_samples_used"] == qc["gid_noise_samples_loaded"]
    assert not qc["gid_noise_truncated"]
    assert qc["gid_inverse_operator_nfft"] >= 4096
    assert np.isfinite(qc["ns_gid_peak_threshold"])
    assert qc["ns_gid_peak_threshold"] == pytest.approx(
        max(
            qc["ns_gid_peak_threshold_empirical"],
            qc["ns_gid_peak_threshold_sigma"],
        )
    )
    assert qc["ns_gid_peak_threshold_scope"] == "pointwise_candidate_lag"
    assert qc["ns_gid_peak_threshold_controlling_term"] in ("empirical", "sigma", "tie")
    assert qc["ns_gid_residual_rms_initial"] >= 0.0
    assert qc["ns_gid_residual_rms_final"] >= 0.0
    assert qc["ns_gid_residual_rms_ratio"] == pytest.approx(
        qc["ns_gid_residual_rms_final"] / qc["ns_gid_noise_amplitude_rms"]
    )
    assert qc["residual_rms_initial"] == pytest.approx(
        qc["ns_gid_residual_rms_initial"]
    )
    assert qc["residual_rms_final"] == pytest.approx(qc["ns_gid_residual_rms_final"])
    assert qc["residual_rms_final_fraction"] == pytest.approx(
        qc["residual_rms_final"] / qc["residual_rms_initial"]
    )
    assert qc["residual_rms_reduction_fraction"] == pytest.approx(
        1.0 - qc["residual_rms_final_fraction"]
    )
    assert qc["residual_energy_final_fraction"] == pytest.approx(
        qc["residual_rms_final_fraction"] ** 2
    )
    assert qc["residual_energy_reduction_fraction"] == pytest.approx(
        1.0 - qc["residual_energy_final_fraction"]
    )
    assert qc["residual_rms_fraction_valid"]
    for k in range(3):
        assert qc[f"ns_gid_component_noise_rms_{k}"] >= 0.0
    # The shaping wavelet can shift the finite-bandwidth peak by a few
    # samples, so verify nonzero recovered arrivals over the physical phase
    # bands instead of requiring one exact sample.
    t = rf.t0 + rf.dt * np.arange(rf.npts)
    assert np.max(np.abs(np.asarray(rf.data[0])[(t >= 40.0) & (t <= 55.0)])) > 1.0e-5
    assert np.max(np.abs(np.asarray(rf.data[0])[(t >= 65.0) & (t <= 85.0)])) > 1.0e-5


def _assert_late_sparse_support(engine):
    sparse = engine.sparse_output()
    t = sparse.t0 + sparse.dt * np.arange(sparse.npts)
    amplitude = np.linalg.norm(np.asarray(sparse.data), axis=0)
    assert np.max(amplitude[(t >= 40.0) & (t <= 55.0)]) > 1.0e-5
    assert np.max(amplitude[(t >= 65.0) & (t <= 85.0)]) > 1.0e-5


def _assert_wavelet_start_invariant_sparse_timing(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """Source-window start must not move physical sparse RF arrivals."""
    data = _make_long_window_gid_data()
    for wavelet_start in (-8.0, -5.0, -3.0):
        engine = engine_class(
            _long_window_gid_pf(tmp_path, pf_name, wavelet_start, 20.0)
        )
        rf = wrapper(
            data,
            engine,
            signal_window=TimeWindow(-10.0, 160.0),
            noise_window=TimeWindow(-200.0, -10.0),
        )
        assert rf.live
        assert rf[qc_key]["wavelet_window_start"] == pytest.approx(wavelet_start)
        sparse = engine.sparse_output()
        t = sparse.t0 + sparse.dt * np.arange(sparse.npts)
        amplitude = np.linalg.norm(np.asarray(sparse.data), axis=0)
        for arrival in (0.0, 45.0, 72.0):
            mask = (t >= arrival - 1.0) & (t <= arrival + 1.0)
            peak_time = t[mask][np.argmax(amplitude[mask])]
            assert peak_time == pytest.approx(arrival, abs=sparse.dt)


def _assert_residual_rms_stop_is_noise_length_stable(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """NS-GID's RMS stop must not inherit the raw-L2 length dependence."""
    data = _make_long_window_gid_data()
    results = []
    for noise_start, noise_end in ((-35.0, -5.0), (-100.0, -10.0), (-200.0, -10.0)):
        engine = engine_class(
            _long_window_gid_pf(
                tmp_path,
                pf_name,
                noise_window_start=noise_start,
                noise_window_end=noise_end,
                residual_noise_ratio_floor=1.1,
            )
        )
        rf = wrapper(
            data,
            engine,
            signal_window=TimeWindow(-10.0, 160.0),
            noise_window=TimeWindow(noise_start, noise_end),
        )
        qc = rf[qc_key]
        assert qc["ns_gid_stop_reason"] == "residual_reached_noise_floor"
        results.append(qc)
    rms_ratios = [qc["ns_gid_residual_rms_ratio"] for qc in results]
    assert max(rms_ratios) - min(rms_ratios) < 0.05
    # This deliberately remains visible as legacy QC and varies markedly with
    # the number of noise samples, demonstrating why it cannot drive stopping.
    assert (
        abs(
            results[0]["ns_gid_residual_l2_ratio_legacy"]
            - results[-1]["ns_gid_residual_l2_ratio_legacy"]
        )
        > 0.25
    )


def _assert_ns_terminal_trace_controls(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Terminal candidate trace and global NS state must agree after refit."""
    data = _make_long_window_gid_data()
    for replacement, expected_reason, expected_converged in (
        ("maximum_iterations 1", "max_iterations", False),
        ("ns_gid_max_spikes 1", "max_spikes", True),
    ):
        _long_window_gid_pf(
            tmp_path,
            pf_name,
            branch_name=branch_name,
            residual_noise_ratio_floor=0.0,
        )
        path = tmp_path / pf_name
        text = path.read_text()
        if replacement.startswith("maximum_iterations"):
            text = text.replace("maximum_iterations 30", replacement)
        else:
            text = text.replace("ns_gid_max_spikes 0", replacement)
        path.write_text(text)
        engine = engine_class(pfread(str(path)))
        rf = wrapper(
            data,
            engine,
            signal_window=TimeWindow(-10.0, 160.0),
            noise_window=TimeWindow(-200.0, -10.0),
        )
        assert rf.live
        qc = rf[qc_key]
        assert qc["ns_gid_stop_reason"] == expected_reason
        assert qc["ns_gid_converged"] is expected_converged
        rows = sorted(
            int(key.split("_")[3])
            for key in qc.keys()
            if key.startswith("ns_gid_iteration_") and key.endswith("_accepted")
        )
        assert rows
        terminal = rows[-1]
        # Candidate rows are historical: a later hard cap is global QC and
        # must not overwrite the accepted candidate's local ``continue``.
        assert qc[f"ns_gid_iteration_{terminal}_stop_condition"] in (
            "continue",
            expected_reason,
        )
        assert qc[
            f"ns_gid_iteration_{terminal}_post_residual_rms_ratio"
        ] == pytest.approx(qc["ns_gid_residual_rms_ratio"])
        assert (
            sum(qc[f"ns_gid_iteration_{i}_accepted"] for i in rows)
            == qc["ns_gid_number_spikes"]
        )


def _make_long_window_gid_tail_data():
    """Add a conversion just inside the requested +160 s output boundary."""
    data = Seismogram(_make_long_window_gid_data())
    t = data.t0 + data.dt * np.arange(data.npts)
    tail = np.exp(-(((t - 158.0) / 0.16) ** 2))
    for component, amplitude in enumerate((0.30, -0.20, 0.10)):
        data.data[component, :] = DoubleVector(
            np.asarray(data.data[component]) + amplitude * tail
        )
    return data


def _make_controlled_external_alignment_data(source_start, tail_lag=158.0):
    """Known sparse RF convolved with a narrow source centered at zero lag."""
    dt, t0, npts = 0.05, -200.0, 7201
    source = np.exp(-0.5 * ((np.arange(101) * dt - 2.5) / 0.12) ** 2)
    source /= source.max()
    data = Seismogram(npts)
    data.set_t0(t0)
    data.set_dt(dt)
    data.set_live()
    data.tref = TimeReferenceType.Relative
    for component, amplitudes in enumerate(
        ((0.3, 0.2, -0.15, 0.3), (-0.2, 0.1, 0.1, -0.2), (1.0, 0.25, -0.2, 0.8))
    ):
        impulses = np.zeros(npts)
        for lag, amplitude in zip((0.0, 45.0, 72.0, tail_lag), amplitudes):
            impulses[int(round((lag - t0) / dt))] = amplitude
        data.data[component, :] = DoubleVector(
            np.convolve(impulses, source, mode="same")
            + 0.002
            * np.sin(0.13 * np.arange(npts) + component)
            * (np.arange(npts) < int(round(190.0 / dt)))
        )
    wavelet = TimeSeries(int(round((2.5 - source_start) / dt)) + source.size)
    wavelet.set_t0(source_start)
    wavelet.set_dt(dt)
    wavelet.set_live()
    wavelet.data = DoubleVector(np.zeros(wavelet.npts))
    offset = int(round((-2.5 - source_start) / dt))
    wavelet.data[offset : offset + source.size] = DoubleVector(source)
    return data, wavelet


def _assert_controlled_external_alignment(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    for source_start in (-20.0, -2.5):
        data, wavelet = _make_controlled_external_alignment_data(source_start)
        for mode in (
            "least_square",
            "water_level",
            "multi_taper",
            "cnr",
            "ns_gid",
            "group_sparse",
        ):
            engine = engine_class(
                _long_window_gid_pf(
                    tmp_path, pf_name, branch_name=branch_name, mode=mode
                )
            )
            rf = wrapper(
                data,
                engine,
                signal_window=TimeWindow(-10.0, 160.0),
                noise_window=TimeWindow(-200.0, -10.0),
                external_wavelet=wavelet,
            )
            assert rf.live
            qc = rf[qc_key]
            assert qc["gid_analysis_t0"] == pytest.approx(-10.0)
            assert qc["gid_analysis_samples"] == 3401
            sparse = engine.sparse_output()
            t = sparse.t0 + sparse.dt * np.arange(sparse.npts)
            a = np.linalg.norm(np.asarray(sparse.data), axis=0)
            for lag in (0.0, 45.0, 72.0, 158.0):
                mask = (t >= lag - 1.0) & (t <= lag + 1.0)
                peak = t[mask][np.argmax(a[mask])]
                assert np.max(a[mask]) > 1.0e-5
                assert peak == pytest.approx(lag, abs=0.10)


def _assert_group_sparse_boundary_support(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Group-sparse excludes edge lags without a full resolution kernel."""
    data, wavelet = _make_controlled_external_alignment_data(-20.0, 158.0)
    engine = engine_class(
        _long_window_gid_pf(
            tmp_path, pf_name, branch_name=branch_name, mode="group_sparse"
        )
    )
    rf = wrapper(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
        external_wavelet=wavelet,
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["group_sparse_valid_lag_end_time"] >= 158.0
    sparse = engine.sparse_output()
    t = sparse.t0 + sparse.dt * np.arange(sparse.npts)
    a = np.linalg.norm(np.asarray(sparse.data), axis=0)
    mask = (t >= 157.0) & (t <= 159.0)
    assert np.max(a[mask]) > 1.0e-5
    assert t[mask][np.argmax(a[mask])] == pytest.approx(158.0, abs=sparse.dt)
    legal_near_edge_truth_amplitude = np.linalg.norm((0.3, -0.2, 0.8))

    for tail_lag in (159.5, 159.95, 160.0):
        data, wavelet = _make_controlled_external_alignment_data(-20.0, tail_lag)
        engine = engine_class(
            _long_window_gid_pf(
                tmp_path, pf_name, branch_name=branch_name, mode="group_sparse"
            )
        )
        rf = wrapper(
            data,
            engine,
            signal_window=TimeWindow(-10.0, 160.0),
            noise_window=TimeWindow(-200.0, -10.0),
            external_wavelet=wavelet,
        )
        assert rf.live
        qc = rf[qc_key]
        assert qc["gid_analysis_samples"] == 3401
        assert qc["group_sparse_boundary_policy"] == "centered_full_fir_support"
        assert qc["group_sparse_min_observed_energy_fraction"] == pytest.approx(1.0)
        assert qc["group_sparse_valid_lag_end_samples"] == (
            qc["gid_analysis_samples"]
            - qc["gid_actual_o_fir_npts"]
            + qc["gid_actual_o_fir_zero_lag_index"]
        )
        assert qc["group_sparse_boundary_candidates_rejected"] == (
            qc["gid_actual_o_fir_npts"] - 1
        )
        assert qc["group_sparse_valid_lag_end_time"] < 159.5
        sparse = engine.sparse_output()
        t = sparse.t0 + sparse.dt * np.arange(sparse.npts)
        a = np.linalg.norm(np.asarray(sparse.data), axis=0)
        edge = (t >= tail_lag - 0.25) & (t <= 160.0)
        assert np.max(a[edge]) <= 1.0e-12
        assert qc["group_sparse_active_groups"] < 100
        # The tail-only input must not turn the ill-conditioned debiasing
        # solve into a coefficient larger than a physically legal near-edge
        # conversion.  This is a truth-scaled check, not an arbitrary cap.
        assert np.max(a) <= 1.1 * legal_near_edge_truth_amplitude
        assert np.isfinite(qc["group_sparse_refit_gram_condition_number"])
        assert qc["group_sparse_refit_residual_l2_post"] <= (
            qc["group_sparse_refit_residual_l2_pre"] * (1.0 + 1.0e-10)
        )
        if qc["group_sparse_refit_condition_guard_applied"]:
            assert qc["group_sparse_refit_relative_ridge_beta"] >= 1.0e-2
        assert np.isfinite(qc["group_sparse_refit_maximum_amplitude_pre"])
        assert np.isfinite(qc["group_sparse_refit_maximum_amplitude_post"])


def _assert_all_leaf_physical_lag_alignment(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Every leaf must retain timing and the requested +158 s lag support."""
    data = _make_long_window_gid_tail_data()
    modes = (
        "least_square",
        "water_level",
        "multi_taper",
        "cnr",
        "ns_gid",
        "group_sparse",
    )
    for mode in modes:
        for wavelet_start in (-8.0, -5.0, -3.0):
            engine = engine_class(
                _long_window_gid_pf(
                    tmp_path,
                    pf_name,
                    wavelet_window_start=wavelet_start,
                    branch_name=branch_name,
                    mode=mode,
                )
            )
            rf = wrapper(
                data,
                engine,
                signal_window=TimeWindow(-10.0, 160.0),
                noise_window=TimeWindow(-200.0, -10.0),
            )
            assert rf.live
            qc = rf[qc_key]
            assert qc["gid_analysis_t0"] == pytest.approx(-10.0)
            assert qc["gid_wavelet_t0"] == pytest.approx(wavelet_start)
            assert qc["gid_wavelet_alignment_offset_samples"] == pytest.approx(
                (wavelet_start + 10.0) / rf.dt
            )
            assert qc["gid_analysis_samples"] > qc["gid_wavelet_samples"]
            sparse = engine.sparse_output()
            t = sparse.t0 + sparse.dt * np.arange(sparse.npts)
            amplitude = np.linalg.norm(np.asarray(sparse.data), axis=0)
            for arrival in (0.0, 45.0, 72.0, 158.0):
                mask = (t >= arrival - 1.0) & (t <= arrival + 1.0)
                peak_time = t[mask][np.argmax(amplitude[mask])]
                # The physical-lag regression allows two samples because a
                # narrow resolution kernel can split a recovered pulse across
                # adjacent samples; it still rejects the historical multi-
                # second wavelet-origin shift.
                assert peak_time == pytest.approx(arrival, abs=2.0 * sparse.dt + 1.0e-9)


def _assert_shipped_default_recovers_weak_conversion(
    engine_class, wrapper, pf_name, qc_key
):
    """The shipped profile recovers the two resolvable weak 3C arrivals.

    The deterministic fixture injects 3C spikes at 0, 3, 8, and 18 s.  With
    the shipped sigma multiplier, the first two are the resolvable weak
    arrivals; their sparse support must remain in physical analysis time.
    """
    data, wavelet, spike_times = _make_external_wavelet_3c_data(
        noise_level=0.005, conversion_scale=0.10
    )
    pf = pfread(str(Path("data/pf") / pf_name))
    branch = (
        "frequency_domain_gid_deconvolution"
        if "FrequencyDomain" in pf_name
        else "time_domain_gid_deconvolution"
    )
    configured_noise_floor = pf.get_branch("deconvolution_operator_type").get_branch(
        branch
    )["ns_gid_residual_noise_ratio_floor"]
    engine = engine_class(pf)
    rf = wrapper(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )
    qc = rf[qc_key]
    component_sigma_rms = qc["ns_gid_noise_component_sigma_rms"]
    sigma_threshold = qc["ns_gid_peak_threshold_sigma"]
    assert np.isfinite(component_sigma_rms) and component_sigma_rms > 0.0
    assert np.isfinite(sigma_threshold)
    assert sigma_threshold / component_sigma_rms == pytest.approx(3.0)
    assert np.isfinite(qc["ns_gid_noise_amplitude_rms"])
    assert np.isfinite(qc["ns_gid_noise_amplitude_robust"])
    assert qc["ns_gid_noise_amplitude_robust"] == pytest.approx(
        np.sqrt(3.0) * component_sigma_rms
    )
    assert qc["ns_gid_number_spikes"] == 2
    assert qc["ns_gid_stop_reason"] == "residual_reached_noise_floor"
    assert qc["gid_stop_reason"] == qc["ns_gid_stop_reason"]
    assert qc["ns_gid_peak_threshold"] == pytest.approx(
        max(
            qc["ns_gid_peak_threshold_empirical"],
            qc["ns_gid_peak_threshold_sigma"],
        )
    )
    residual_ratio = qc["ns_gid_residual_rms_ratio"]
    assert np.isfinite(residual_ratio)
    assert np.isfinite(configured_noise_floor) and configured_noise_floor > 0.0
    assert residual_ratio <= configured_noise_floor
    assert qc["ns_gid_iteration_1_accepted"] == 1
    # The second accepted candidate was locally continued; the subsequent
    # residual-noise floor is a global terminal condition.
    assert qc["ns_gid_iteration_1_stop_condition"] == "continue"
    assert np.isfinite(qc["ns_gid_iteration_1_post_residual_rms_ratio"])
    assert qc["ns_gid_iteration_1_post_residual_rms_ratio"] == pytest.approx(
        residual_ratio
    )
    sparse = engine.sparse_output()
    times = sparse.t0 + sparse.dt * np.arange(sparse.npts)
    amplitude = np.linalg.norm(np.asarray(sparse.data), axis=0)
    for arrival in spike_times[:2]:
        mask = (times >= arrival - 0.10) & (times <= arrival + 0.10)
        assert np.max(amplitude[mask]) > 1.0e-8
        assert times[mask][np.argmax(amplitude[mask])] == pytest.approx(
            arrival, abs=0.10
        )


def _assert_missing_peak_sigma_uses_shipped_fallback(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """The legacy-compatible omitted key falls back to the shipped 3C value."""
    path = tmp_path / pf_name
    path.write_text(
        (Path("data/pf") / pf_name)
        .read_text()
        .replace("        ns_gid_peak_sigma_threshold 3.0\n", "")
    )
    data, wavelet, _ = _make_external_wavelet_3c_data(0.005, 0.0)
    rf = wrapper(
        data,
        engine_class(pfread(str(path))),
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )
    assert rf.live
    qc = rf[qc_key]
    component_sigma_rms = qc["ns_gid_noise_component_sigma_rms"]
    sigma_threshold = qc["ns_gid_peak_threshold_sigma"]
    assert np.isfinite(component_sigma_rms) and component_sigma_rms > 0.0
    assert np.isfinite(sigma_threshold)
    assert sigma_threshold / component_sigma_rms == pytest.approx(3.0)
    assert np.isfinite(qc["ns_gid_noise_amplitude_rms"])
    assert np.isfinite(qc["ns_gid_noise_amplitude_robust"])


def _assert_quantized_nonzero_noise_uses_sigma_fallback(
    engine_class, pf_name, branch_name, tmp_path
):
    """A zero-MAD nonzero noise record must not bypass sigma filtering."""
    path = tmp_path / pf_name
    text = (Path("data/pf") / pf_name).read_text()
    text = text.replace(
        "ns_gid_use_empirical_noise_threshold true",
        "ns_gid_use_empirical_noise_threshold false",
    )
    path.write_text(text)
    engine = engine_class(pfread(str(path)))
    engine.loadwavelet(_make_delta_wavelet())
    engine.loadnoise(_make_quantized_nonzero_noise())
    assert (
        engine.load(_make_single_spike_convolution_data(), TimeWindow(-10.0, 20.0)) == 0
    )
    engine.process()
    qc = dict(engine.QCMetrics())
    assert qc["ns_gid_noise_component_sigma_rms_fallback_used"]
    assert np.isfinite(qc["ns_gid_noise_component_sigma_rms_robust"])
    assert qc["ns_gid_noise_component_sigma_rms_robust"] <= (
        1.0e-12 * qc["ns_gid_noise_component_rms_aggregate"]
    )
    assert qc["ns_gid_noise_component_rms_aggregate"] > 0.0
    assert qc["ns_gid_noise_component_sigma_rms"] == pytest.approx(
        qc["ns_gid_noise_component_rms_aggregate"]
    )
    assert qc["ns_gid_peak_threshold_sigma"] == pytest.approx(
        3.0 * qc["ns_gid_noise_component_sigma_rms"]
    )
    assert qc["ns_gid_peak_threshold"] == pytest.approx(
        qc["ns_gid_peak_threshold_sigma"]
    )
    assert not qc["ns_gid_use_empirical_noise_threshold"]
    assert qc["ns_gid_peak_threshold_controlling_term"] == "sigma_empirical_disabled"


def _assert_invalid_sigma_threshold_product_is_rejected(
    engine_class, pf_name, tmp_path, multiplier, empirical_enabled, noise_value
):
    """Finite operands must not allow a zero or infinite operational threshold."""
    path = tmp_path / pf_name
    text = (Path("data/pf") / pf_name).read_text()
    text = text.replace(
        "ns_gid_peak_sigma_threshold 3.0",
        f"ns_gid_peak_sigma_threshold {multiplier}",
    )
    text = text.replace(
        "ns_gid_use_empirical_noise_threshold true",
        f"ns_gid_use_empirical_noise_threshold {str(empirical_enabled).lower()}",
    )
    path.write_text(text)
    engine = engine_class(pfread(str(path)))
    engine.loadwavelet(_make_delta_wavelet())
    # Keep inverse-operator regularization fixed while varying the residual
    # noise that defines the operational threshold product.
    engine.loadnoise(_make_quantized_nonzero_noise())
    residual_noise = _make_quantized_nonzero_noise_3c(value=noise_value)
    assert engine.loadnoise(residual_noise, TimeWindow(-35.0, -20.05)) == 0
    assert (
        engine.load(_make_single_spike_convolution_data(), TimeWindow(-10.0, 20.0)) == 0
    )
    with pytest.raises(
        MsPASSError, match="NS-GID sigma peak threshold is nonpositive or nonfinite"
    ):
        engine.process()


def _assert_mantle_profile_weak_and_noise_control(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """Exercise the 4.0/0.999 profile without mistaking an extreme for a bug.

    A 0.999 empirical per-sample threshold has an order-one expected number
    of exceedances over a receiver-function search interval.  It is therefore
    not statistically valid to require every deterministic pure-noise
    realization to yield zero sparse candidates.  Test the aggregate rate and
    retain a separate, deliberately high-margin deterministic zero control.
    """
    path = tmp_path / pf_name
    path.write_text(
        (Path("data/pf") / pf_name)
        .read_text()
        .replace("ns_gid_peak_sigma_threshold 3.0", "ns_gid_peak_sigma_threshold 4.0")
        .replace(
            "ns_gid_peak_probability_threshold 0.995",
            "ns_gid_peak_probability_threshold 0.999",
        )
    )
    data, wavelet, _ = _make_external_wavelet_3c_data(0.005, 0.25)
    weak_rf = wrapper(
        data,
        engine_class(pfread(str(path))),
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )
    weak = weak_rf[qc_key]
    assert weak["ns_gid_number_spikes"] == 4
    assert weak["ns_gid_last_peak_significance"] > 1.0

    noise_qcs = []
    for seed in range(421, 433):
        data, wavelet, _ = _make_external_wavelet_3c_data(0.005, 0.0, seed=seed)
        rf = wrapper(
            data,
            engine_class(pfread(str(path))),
            signal_window=TimeWindow(-8.0, 22.0),
            noise_window=TimeWindow(-35.0, -8.0),
            external_wavelet=wavelet,
        )
        noise_qcs.append(rf[qc_key])
    expected = sum(
        qc["ns_gid_initial_stationary_null_expected_noise_exceedances"]
        for qc in noise_qcs
    )
    observed = sum(qc["ns_gid_number_spikes"] for qc in noise_qcs)
    # Poisson-style five-sigma envelope for the independent order-statistic
    # null.  This catches a systematic false-acceptance regression while not
    # asserting the physically false condition that q=0.999 implies no peaks.
    assert observed <= np.ceil(expected + 5.0 * np.sqrt(expected + 1.0) + 1.0)
    assert any(qc["ns_gid_number_spikes"] > 0 for qc in noise_qcs)

    margin_path = tmp_path / ("high_margin_" + pf_name)
    margin_path.write_text(
        path.read_text()
        .replace(
            "ns_gid_use_empirical_noise_threshold true",
            "ns_gid_use_empirical_noise_threshold false",
        )
        .replace("ns_gid_peak_sigma_threshold 4.0", "ns_gid_peak_sigma_threshold 20.0")
    )
    data, wavelet, _ = _make_external_wavelet_3c_data(0.005, 0.0, seed=421)
    margin_rf = wrapper(
        data,
        engine_class(pfread(str(margin_path))),
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )
    margin = margin_rf[qc_key]
    assert margin["ns_gid_number_spikes"] == 0
    assert margin["ns_gid_stop_reason"] == "candidate_not_significant"
    assert margin["ns_gid_last_peak_significance"] < 1.0
    # Significance rejected this row before any residual trial.  Its recorded
    # state L2 is real, while trial/refit/improvement measurements are absent.
    prefix = "ns_gid_iteration_0_"
    assert not margin[prefix + "trial_evaluated"]
    assert not margin[prefix + "metric_available"]
    assert np.isfinite(margin[prefix + "residual_l2_before_candidate"])
    for suffix in (
        "residual_l2_trial_pre_refit",
        "residual_l2_post_refit",
        "candidate_fractional_improvement",
        "state_fractional_improvement",
    ):
        assert prefix + suffix not in margin
    for qc in (weak, *noise_qcs, margin):
        rows = []
        for key in qc.keys():
            if key.startswith("ns_gid_iteration_") and key.endswith("_accepted"):
                rows.append(int(key.split("_")[3]))
        rows = sorted(set(rows))
        accepted = [qc[f"ns_gid_iteration_{i}_accepted"] for i in rows]
        assert sum(accepted) == qc["ns_gid_number_spikes"]
        for i in rows:
            assert np.isfinite(qc[f"ns_gid_iteration_{i}_post_residual_rms_ratio"])
            assert qc[f"ns_gid_iteration_{i}_accepted"] in (0, 1)
        if rows:
            assert qc[f"ns_gid_iteration_{rows[-1]}_stop_condition"] in (
                "continue",
                qc["ns_gid_stop_reason"],
            )
    assert margin["ns_gid_iteration_0_accepted"] == 0
    assert margin["ns_gid_iteration_0_stop_condition"] == "candidate_not_significant"


def _assert_internal_external_wavelet_equivalence(
    engine_class, wrapper, pf_name, qc_key
):
    """The timed source adapter must give identical internal/external paths."""
    data = _make_gid_test_data(noise_level=1.0e-4)
    source = ExtractComponent(WindowData(data, -5.0, 20.0), 2)
    auto_engine = engine_class(pfread(str(Path("data/pf") / pf_name)))
    external_engine = engine_class(pfread(str(Path("data/pf") / pf_name)))
    common = dict(
        signal_window=TimeWindow(-8.0, 20.0), noise_window=TimeWindow(-35.0, -5.0)
    )
    automatic = wrapper(data, auto_engine, **common)
    external = wrapper(data, external_engine, external_wavelet=source, **common)
    assert automatic.live and external.live
    assert not automatic[qc_key]["gid_external_wavelet_used"]
    assert external[qc_key]["gid_external_wavelet_used"]
    assert np.allclose(
        np.asarray(automatic.data), np.asarray(external.data), atol=1.0e-10
    )
    assert np.allclose(
        np.asarray(auto_engine.sparse_output().data),
        np.asarray(external_engine.sparse_output().data),
        atol=1.0e-10,
    )


def _assert_ridge_refit_reports_final_residual_state(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """A strong ridge refit must not retain a stale noise-floor conclusion."""
    _long_window_gid_pf(tmp_path, pf_name, residual_noise_ratio_floor=1.1)
    path = tmp_path / pf_name
    path.write_text(
        path.read_text().replace("ns_gid_ridge_beta 1.0e-10", "ns_gid_ridge_beta 10.0")
    )
    engine = engine_class(pfread(str(path)))
    rf = wrapper(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf[qc_key]
    # The refit invalidates the provisional noise floor and the existing
    # bounded iteration budget is then exhausted; no synthetic post_refit_*
    # terminal reason is emitted.
    assert qc["ns_gid_stop_reason"] == "max_iterations"
    assert not qc["ns_gid_converged"]
    assert qc["ns_gid_residual_rms_ratio"] > 1.1
    assert np.isfinite(qc["ns_gid_residual_l2_final"])
    assert np.isfinite(qc["ns_gid_residual_rms_final"])


def _assert_terminal_refit_final_noise_floor_canonicalization(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """A final refit floor outranks a non-floor provisional hard-cap stop.

    The cap is intentionally checked first in the greedy loop, leaving the
    provisional reason as ``max_spikes``.  The final refit then recomputes the
    authoritative residual; a deliberately permissive, finite noise floor
    makes this a deterministic reverse-crossing regression without changing
    shipped defaults.
    """
    _long_window_gid_pf(tmp_path, pf_name, residual_noise_ratio_floor=100.0)
    path = tmp_path / pf_name
    text = path.read_text().replace("ns_gid_max_spikes 0", "ns_gid_max_spikes 1")
    if "FrequencyDomain" in pf_name:
        # Make both FD terminal floors true; the implementation must retain
        # the documented noise-floor-before-residual-ratio priority.
        text = text.replace("residual_ratio_floor 0.01", "residual_ratio_floor 1.0")
    path.write_text(text)
    rf = wrapper(
        _make_long_window_gid_data(),
        engine_class(pfread(str(path))),
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf[qc_key]
    # TD checks the cap before the residual floor; FD evaluates its residual
    # floor immediately after acceptance.  Both retain the provisional state
    # while the terminal refit must publish the final canonical floor state.
    assert qc["ns_gid_provisional_stop_reason_before_final_refit"] in (
        "max_spikes",
        "residual_reached_noise_floor",
    )
    assert qc["ns_gid_final_refit_applied"]
    assert qc["ns_gid_residual_noise_rms_ratio"] <= 100.0
    assert qc["ns_gid_stop_reason"] == "residual_reached_noise_floor"
    assert qc["gid_stop_reason"] == "residual_reached_noise_floor"
    assert qc["ns_gid_converged"] is True


def _assert_final_refit_audit_does_not_bypass_first_floor(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """Final audit cannot bypass its first decreasing sub-floor candidate.

    A terminal ridge refit exposes an ordered first candidate whose trial is
    positive but below the fractional floor.  A later candidate is above the
    floor.  The audit must record the latter while retaining the first
    candidate as the terminal decision, rather than resuming another epoch.
    """
    _long_window_gid_pf(tmp_path, pf_name, residual_noise_ratio_floor=0.0)
    path = tmp_path / pf_name
    text = path.read_text()
    text = text.replace("ns_gid_ridge_beta 1.0e-10", "ns_gid_ridge_beta 1")
    text = text.replace("ns_gid_refit_interval 5", "ns_gid_refit_interval 1000")
    text = text.replace(
        "residual_fractional_improvement_floor 0.0001",
        "residual_fractional_improvement_floor 0.003",
    )
    text = text.replace(
        "ns_gid_peak_probability_threshold 0.80",
        "ns_gid_peak_probability_threshold 0.999",
    )
    path.write_text(text)
    engine = engine_class(pfread(str(path)))
    rf = wrapper(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf[qc_key]
    assert qc["ns_gid_final_refit_applied"]
    assert qc["gid_maximum_iterations"] == 30
    assert 0 < qc["ns_gid_iterations"] < qc["gid_maximum_iterations"]
    assert qc["ns_gid_final_scan_decision"] == "fractional_improvement_floor"
    decision_lag = qc["ns_gid_final_scan_decision_candidate_lag_samples"]
    assert decision_lag >= 0
    assert decision_lag == qc["ns_gid_final_scan_max_raw_candidate_lag_samples"]
    assert qc["ns_gid_final_scan_decision_trial_fractional_improvement"] > 0.0
    assert qc["ns_gid_final_scan_decision_trial_fractional_improvement"] <= 0.003
    # The ordered score is raw amplitude times a lag weight in [0, 1].  This
    # fixture makes the raw maximum carry the maximum weight, proving that the
    # recorded decision is the ordered first decreasing candidate.
    lag_weights = np.asarray(engine.lag_weight_vector())
    assert np.all((lag_weights >= 0.0) & (lag_weights <= 1.0))
    assert lag_weights[decision_lag] == pytest.approx(lag_weights.max())
    assert lag_weights[decision_lag] == pytest.approx(1.0)
    assert qc["ns_gid_final_scan_significant_candidate_count"] > 1
    # The audit scans beyond the terminal decision: the later best trial
    # clears the floor, is counted, but must not make this epoch resume.
    assert qc["ns_gid_final_scan_global_acceptable_candidate_count"] > 0
    assert qc["ns_gid_final_scan_acceptable_candidate_remaining"]
    assert qc["ns_gid_final_scan_best_trial_lag_samples"] != decision_lag
    assert (
        qc["ns_gid_final_scan_best_trial_residual_l2"]
        < qc["ns_gid_final_scan_decision_trial_residual_l2"]
    )
    assert qc["ns_gid_final_scan_best_trial_fractional_improvement"] > 0.003
    assert qc["ns_gid_stop_reason"] == "fractional_improvement_floor"
    assert qc["gid_stop_reason"] == qc["ns_gid_stop_reason"]


def _assert_final_refit_reopens_candidate_significance(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """A terminal refit resumes a globally bounded NS-GID epoch.

    This natural long-window fixture has a terminal refit that exposes a
    strict off-support candidate.  It must be accepted in a resumed epoch;
    the 30-iteration limit remains global rather than restarting per epoch.
    """
    _long_window_gid_pf(tmp_path, pf_name, residual_noise_ratio_floor=0.0)
    path = tmp_path / pf_name
    text = path.read_text()
    text = text.replace("ns_gid_ridge_beta 1.0e-10", "ns_gid_ridge_beta 10")
    text = text.replace("ns_gid_refit_interval 5", "ns_gid_refit_interval 1000")
    text = text.replace(
        "residual_fractional_improvement_floor 0.0001",
        "residual_fractional_improvement_floor 0.0",
    )
    text = text.replace(
        "ns_gid_peak_probability_threshold 0.80",
        "ns_gid_peak_probability_threshold 0.999",
    )
    path.write_text(text)
    rf = wrapper(
        _make_long_window_gid_data(),
        engine_class(pfread(str(path))),
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf[qc_key]
    assert qc["ns_gid_final_refit_applied"]
    assert qc["ns_gid_refit_resume_count"] > 0
    assert qc["ns_gid_refit_epochs"] >= qc["ns_gid_refit_resume_count"] + 1
    assert qc["gid_maximum_iterations"] == 30
    assert qc["ns_gid_iterations"] == qc["gid_maximum_iterations"]
    assert qc["ns_gid_iterations"] <= qc["gid_maximum_iterations"]
    assert qc["ns_gid_stop_reason"] == "max_iterations"
    assert qc["gid_stop_reason"] == qc["ns_gid_stop_reason"]
    rows = sorted(
        int(key.split("_")[3])
        for key in qc.keys()
        if key.startswith("ns_gid_iteration_") and key.endswith("_accepted")
    )
    accepted_rows = [row for row in rows if qc[f"ns_gid_iteration_{row}_accepted"] == 1]
    assert len(accepted_rows) == qc["ns_gid_iterations"]
    assert qc["gid_number_spikes"] == qc["ns_gid_iterations"]
    assert len(accepted_rows) <= qc["gid_maximum_iterations"]
    refit_rows = [
        row
        for row in accepted_rows
        if qc[f"ns_gid_iteration_{row}_final_refit_applied"]
    ]
    assert refit_rows
    first_refit_row = refit_rows[0]
    post_refit_rows = [row for row in accepted_rows if row > first_refit_row]
    assert post_refit_rows
    accepted_lags = [
        qc[f"ns_gid_iteration_{row}_candidate_lag_samples"] for row in accepted_rows
    ]
    assert len(accepted_lags) == len(set(accepted_lags))
    # A post-refit accepted lag was absent from the support before that refit.
    first_post_refit_lag = qc[
        f"ns_gid_iteration_{post_refit_rows[0]}_candidate_lag_samples"
    ]
    assert first_post_refit_lag not in {
        qc[f"ns_gid_iteration_{row}_candidate_lag_samples"]
        for row in accepted_rows
        if row <= first_refit_row
    }


def _assert_ns_fractional_floor_uses_pre_refit_candidate(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """The fractional floor must ignore a ridge-refit residual increase."""
    _long_window_gid_pf(tmp_path, pf_name, residual_noise_ratio_floor=0.0)
    path = tmp_path / pf_name
    text = path.read_text()
    text = text.replace(
        "residual_fractional_improvement_floor 0.0001",
        "residual_fractional_improvement_floor 0.0",
    )
    text = text.replace("ns_gid_refit_interval 5", "ns_gid_refit_interval 2")
    text = text.replace("ns_gid_ridge_beta 1.0e-10", "ns_gid_ridge_beta 10.0")
    text = text.replace("ns_gid_max_spikes 0", "ns_gid_max_spikes 2")
    text = text.replace(
        "ns_gid_use_empirical_noise_threshold true",
        "ns_gid_use_empirical_noise_threshold false",
    )
    text = text.replace(
        "ns_gid_peak_sigma_threshold 0.5", "ns_gid_peak_sigma_threshold 1.0e-9"
    )
    path.write_text(text)
    engine = engine_class(pfread(str(path)))
    rf = wrapper(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf[qc_key]
    accepted = [
        i
        for i in range(qc["ns_gid_iterations"])
        if qc[f"ns_gid_iteration_{i}_accepted"]
    ]
    boundary = next(
        i for i in accepted if qc[f"ns_gid_iteration_{i}_periodic_refit_applied"]
    )
    before = qc[f"ns_gid_iteration_{boundary}_residual_l2_before_candidate"]
    trial = qc[f"ns_gid_iteration_{boundary}_residual_l2_trial_pre_refit"]
    post = qc[f"ns_gid_iteration_{boundary}_residual_l2_post_refit"]
    initial = qc["ns_gid_residual_l2_initial"]
    assert before > trial
    assert post > before
    assert qc[
        f"ns_gid_iteration_{boundary}_candidate_fractional_improvement"
    ] == pytest.approx((before - trial) / initial)
    assert qc[
        f"ns_gid_iteration_{boundary}_state_fractional_improvement"
    ] == pytest.approx((before - post) / initial)
    assert qc[f"ns_gid_iteration_{boundary}_candidate_fractional_improvement"] > 0.0
    assert qc[f"ns_gid_iteration_{boundary}_state_fractional_improvement"] < 0.0
    assert qc["ns_gid_stop_reason"] == "max_spikes"
    assert qc["ns_gid_fractional_improvement_final"] > 0.0
    assert np.isfinite(qc["ns_gid_fractional_improvement_state_final"])
    # The periodic refit left no dirty support, so the terminal pass correctly
    # avoids an identical second ridge solve.
    assert not qc["ns_gid_final_refit_applied"]
    terminal = max(
        i
        for i in range(qc["ns_gid_iterations"] + 1)
        if f"ns_gid_iteration_{i}_stop_condition" in qc
    )
    assert qc[f"ns_gid_iteration_{terminal}_stop_condition"] in (
        "continue",
        qc["ns_gid_stop_reason"],
    )


def _assert_ns_default_ridge_candidate_trace(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """Default ridge keeps only candidates that clear the strict trial gate."""
    engine = engine_class(_long_window_gid_pf(tmp_path, pf_name))
    rf = wrapper(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf[qc_key]
    assert qc["ns_gid_iterations"] == 3
    assert qc["ns_gid_stop_reason"] == "fractional_improvement_floor"
    accepted = [
        i
        for i in range(qc["ns_gid_iterations"] + 1)
        if qc[f"ns_gid_iteration_{i}_accepted"]
    ]
    assert len(accepted) == 3
    for i in accepted:
        before = qc[f"ns_gid_iteration_{i}_residual_l2_before_candidate"]
        trial = qc[f"ns_gid_iteration_{i}_residual_l2_trial_pre_refit"]
        assert before > trial
        assert qc[
            f"ns_gid_iteration_{i}_candidate_fractional_improvement"
        ] == pytest.approx((before - trial) / qc["ns_gid_residual_l2_initial"])
    assert qc["ns_gid_fractional_improvement_final"] == pytest.approx(
        qc[f"ns_gid_iteration_{accepted[-1]}_candidate_fractional_improvement"]
    )
    assert qc["ns_gid_final_refit_applied"]
    assert qc[f"ns_gid_iteration_{accepted[-1]}_final_refit_applied"]
    assert qc[f"ns_gid_iteration_{accepted[-1]}_stop_condition"] == "continue"
    rejected = qc["ns_gid_iterations"]
    prefix = f"ns_gid_iteration_{rejected}_"
    assert not qc[prefix + "accepted"]
    assert qc[prefix + "stop_condition"] == "fractional_improvement_floor_rejected"
    assert qc[prefix + "trial_evaluated"]
    # _long_window_gid_pf uses the shipped 1e-4 floor.  The fourth trial is
    # significant, but its 3.18e-5-scale reduction must not be committed or
    # bypassed by accepting any lower-ranked candidate in the same epoch.
    assert qc[prefix + "candidate_fractional_improvement"] < 1.0e-4
    assert qc["gid_number_spikes"] == len(accepted)
    assert f"ns_gid_iteration_{rejected + 1}_candidate_lag_samples" not in qc


def _assert_late_component_energy_does_not_change_auto_wavelet(
    engine_type, wrapper, pf_name, qc_key, tmp_path
):
    data = _make_long_window_gid_data()
    changed = Seismogram(data)
    for lag in (45.0, 72.0):
        index = int(round((lag - changed.t0) / changed.dt))
        changed.data[2, index] += 10.0
    first = engine_type(_long_window_gid_pf(tmp_path, pf_name))
    second = engine_type(_long_window_gid_pf(tmp_path, pf_name))
    first_rf = wrapper(
        data,
        first,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    second_rf = wrapper(
        changed,
        second,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    assert first_rf.live and second_rf.live
    assert not first_rf[qc_key]["gid_external_wavelet_used"]
    assert not second_rf[qc_key]["gid_external_wavelet_used"]
    assert np.allclose(
        np.asarray(first.actual_output().data),
        np.asarray(second.actual_output().data),
        atol=1.0e-10,
    )


def _make_external_noise_spectrum(power):
    return PowerSpectrum(
        Metadata(), DoubleVector([power, power, power]), 1.0, "valid", -1.0, 1.0, 3
    )


def _assert_nonfinite_noise_inputs_are_rejected(
    engine_class, pf_name, branch_name, tmp_path
):
    """Every GID noise ingress rejects NaN/Inf before processing starts."""
    modes = (
        "ns_gid",
        "group_sparse",
        "water_level",
        "least_square",
        "multi_taper",
        "cnr",
    )
    for bad_value in (np.nan, np.inf):
        internal = _make_gid_test_data(noise_level=None)
        sample = internal.sample_number(-20.0)
        for component in range(3):
            values = np.asarray(internal.data[component]).copy()
            values[sample] = bad_value
            internal.data[component, :] = DoubleVector(values)
        external = _make_external_noise()
        external.data[external.npts // 2] = bad_value
        for mode in modes:
            engine = engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, mode))
            valid = _make_gid_test_data(noise_level=None)
            assert (
                engine.load(valid, TimeWindow(-8.0, 20.0), TimeWindow(-35.0, -5.0)) == 0
            )
            engine.process()
            assert dict(engine.QCMetrics())["decon_processed"]
            with pytest.raises(MsPASSError, match="noise window contains nonfinite"):
                engine.load(internal, TimeWindow(-8.0, 20.0), TimeWindow(-35.0, -5.0))
            assert not dict(engine.QCMetrics())["decon_processed"]
            with pytest.raises(MsPASSError, match="valid (data|noise) window"):
                engine.process()

            engine = engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, mode))
            assert (
                engine.load(valid, TimeWindow(-8.0, 20.0), TimeWindow(-35.0, -5.0)) == 0
            )
            engine.process()
            with pytest.raises(MsPASSError, match="external noise contains nonfinite"):
                engine.loadnoise(external)
            assert not dict(engine.QCMetrics())["decon_processed"]
            with pytest.raises(MsPASSError, match="valid (data|noise) window"):
                engine.process()


def _assert_nonfinite_noise_spectra_are_rejected(
    engine_class, pf_name, branch_name, tmp_path
):
    """The NS/GROUP_SPARSE PowerSpectrum ingress has the same finite contract."""
    for bad_value in (np.nan, np.inf):
        for mode in ("ns_gid", "group_sparse"):
            engine = engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, mode))
            valid = _make_gid_test_data(noise_level=None)
            assert (
                engine.load(valid, TimeWindow(-8.0, 20.0), TimeWindow(-35.0, -5.0)) == 0
            )
            engine.process()
            with pytest.raises(MsPASSError, match="PowerSpectrum contains nonfinite"):
                engine.loadnoise(_make_external_noise_spectrum(bad_value))
            assert not dict(engine.QCMetrics())["decon_processed"]
            with pytest.raises(MsPASSError, match="valid (data|noise) window"):
                engine.process()


def _assert_valid_rf(rf):
    assert rf.live
    assert rf.npts > 0
    assert np.isfinite(rf.data).all()
    assert np.linalg.norm(rf.data) > 0.0


def _assert_single_penalty_footprint(lag_weights, effective_width):
    valid = lag_weights > 0.0
    changed = np.flatnonzero(valid & (lag_weights < 1.0 - 1.0e-10))
    assert changed.size == effective_width
    assert changed.size > 1
    assert np.all(np.diff(changed) == 1)
    footprint = lag_weights[changed]
    center = changed.size // 2
    assert np.argmin(footprint) == center
    assert footprint[center] == pytest.approx(float(lag_weights[valid].min()))
    assert footprint[center] < footprint[0]
    assert np.allclose(footprint, footprint[::-1], atol=1.0e-10)


def _assert_actual_and_output_shaping_are_distinct(
    actual_output, output_shaping_wavelet
):
    actual = np.asarray(actual_output.data)
    shaping = np.asarray(output_shaping_wavelet.data)
    if actual.shape == shaping.shape:
        assert not np.allclose(actual, shaping, atol=1.0e-10)
    else:
        assert actual.size != shaping.size


def _assert_single_spike_recovery(rf, ratio_tolerance):
    zrf = ExtractComponent(rf, 2)
    peak_sample = int(np.argmax(np.abs(zrf.data)))
    assert np.isclose(
        rf.data[0, peak_sample] / rf.data[2, peak_sample],
        0.2,
        atol=ratio_tolerance,
    )
    assert np.isclose(
        rf.data[1, peak_sample] / rf.data[2, peak_sample],
        -0.1,
        atol=ratio_tolerance,
    )


def _assert_group_sparse_qc(qc):
    assert qc["group_sparse_enabled"]
    assert "ns_gid_enabled" not in dict(qc)
    assert qc["group_sparse_inverse_operator"] == "ns_gid"
    assert qc["group_sparse_lambda_requested"] == pytest.approx(0.0)
    assert qc["group_sparse_lambda_scale"] == pytest.approx(1.0)
    assert qc["group_sparse_lambda_used"] >= 0.0
    assert qc["group_sparse_noise_threshold"] > 0.0
    assert qc["group_sparse_peak_threshold_empirical"] >= 0.0
    assert qc["group_sparse_peak_threshold_sigma"] > 0.0
    assert qc["group_sparse_noise_component_sigma_rms"] > 0.0
    assert qc["group_sparse_noise_component_sigma_rms_robust"] >= 0.0
    assert qc["group_sparse_noise_component_rms_aggregate"] > 0.0
    assert not qc["group_sparse_noise_component_sigma_rms_fallback_used"]
    assert qc["group_sparse_peak_threshold_sigma"] == pytest.approx(
        3.0 * qc["group_sparse_noise_component_sigma_rms"]
    )
    assert qc["group_sparse_noise_threshold"] == pytest.approx(
        max(
            qc["group_sparse_peak_threshold_empirical"],
            qc["group_sparse_peak_threshold_sigma"],
        )
    )
    assert qc["group_sparse_lambda_used"] == pytest.approx(
        qc["group_sparse_lambda_scale"] * qc["group_sparse_noise_threshold"]
    )
    assert qc["group_sparse_active_threshold"] == pytest.approx(0.02)
    assert qc["group_sparse_active_threshold_scale"] == pytest.approx(1.0)
    assert qc["group_sparse_active_threshold_quantile"] == pytest.approx(0.90)
    assert qc["group_sparse_active_threshold_quantile_value"] >= 0.0
    assert (
        qc["group_sparse_active_threshold_used"] >= qc["group_sparse_active_threshold"]
    )
    assert qc["group_sparse_iterations"] == qc["iteration_count"]
    assert qc["gid_maximum_iterations"] == qc["group_sparse_max_iterations"]
    assert qc["group_sparse_active_groups"] == qc["gid_number_spikes"]
    assert qc["group_sparse_boundary_policy"] == "centered_full_fir_support"
    assert qc["group_sparse_min_observed_energy_fraction"] == pytest.approx(1.0)
    assert (
        qc["group_sparse_min_observed_support_samples"] == qc["gid_actual_o_fir_npts"]
    )
    assert (
        qc["group_sparse_valid_lag_start_samples"]
        == qc["gid_actual_o_fir_zero_lag_index"]
    )
    assert qc["group_sparse_valid_lag_end_samples"] == (
        qc["gid_analysis_samples"]
        - qc["gid_actual_o_fir_npts"]
        + qc["gid_actual_o_fir_zero_lag_index"]
    )
    assert qc["group_sparse_boundary_candidates_rejected"] == (
        qc["gid_actual_o_fir_npts"] - 1
    )
    assert qc["group_sparse_objective_final"] <= qc["group_sparse_objective_initial"]
    assert 0.0 <= qc["group_sparse_relative_duality_gap"] <= 1.0
    assert (
        0.0
        <= qc["group_sparse_proximal_objective"]
        <= qc["group_sparse_objective_initial"]
    )
    assert qc["group_sparse_fractional_improvement_final"] >= 0.0
    assert np.isfinite(qc["group_sparse_debiased_objective_final"])
    assert np.isfinite(qc["group_sparse_debiased_fractional_improvement_final"])
    assert np.isfinite(qc["group_sparse_refit_gram_condition_number"])
    assert np.isfinite(qc["group_sparse_refit_relative_ridge_beta"])
    assert qc["group_sparse_refit_residual_l2_post"] <= (
        qc["group_sparse_refit_residual_l2_pre"] * (1.0 + 1.0e-10)
    )
    assert qc["group_sparse_inverse_operator_nfft"] > 0
    assert qc["group_sparse_inverse_gain_max_actual"] <= (
        qc["group_sparse_inverse_gain_max_requested"] * (1.0 + 1.0e-10)
    )
    assert qc["group_sparse_inverse_noise_amplification"] >= 0.0
    assert 0.0 <= qc["group_sparse_inverse_effective_bandwidth_fraction"] <= 1.0
    assert not qc["group_sparse_inverse_external_wavelet_used"]
    assert not qc["group_sparse_inverse_external_noise_used"]
    assert not qc["group_sparse_inverse_external_noise_spectrum_used"]
    assert not any(key.startswith("gid_penalty") for key in dict(qc))
    assert not any(key.startswith("lag_weight_penalty") for key in dict(qc))
    assert qc["gid_stop_reason"] in {
        "group_sparse_converged",
        "group_sparse_max_iterations",
    }


def _assert_group_sparse_disabled_qc(qc):
    keys = set(dict(qc).keys())
    assert not any(key.startswith("group_sparse") for key in keys)


def _assert_group_sparse_explicit_lambda_normalized_domain(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Fixed group-sparse controls are recorded in the normalized domain."""
    text = _replace_gid_deconvolution_type(
        (Path("./data/pf") / pf_name).read_text(), branch_name, "group_sparse"
    )
    text = text.replace(
        "        group_sparse_lambda 0.0",
        "        group_sparse_lambda 0.031",
        1,
    )
    text = text.replace(
        "        group_sparse_active_threshold 0.02",
        "        group_sparse_active_threshold 0.015",
        1,
    )
    path = tmp_path / f"explicit-{pf_name}"
    path.write_text(text)
    engine = engine_class(pfread(str(path)))
    rf = wrapper(
        _make_gid_test_data(noise_level=None),
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["group_sparse_lambda_requested"] == pytest.approx(0.031)
    assert qc["group_sparse_lambda_used"] == pytest.approx(0.031)
    assert qc["group_sparse_active_threshold"] == pytest.approx(0.015)
    assert qc["gid_inverse_domain_scaling_policy"] == "raw_zero_lag_normalized_v2"
    assert qc["gid_inverse_domain_scaling_valid"]
    assert qc["gid_inverse_domain_scaling_applied"]
    assert qc["gid_inverse_domain_scaling_modes"] == (
        "scalar_leaf_and_cnr_including_group_sparse"
    )


def _assert_group_sparse_empirical_threshold_can_be_disabled(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Automatic group-sparse lambda must honor the shared empirical switch."""
    path = tmp_path / f"empirical-disabled-{pf_name}"
    text = _replace_gid_deconvolution_type(
        (Path("data/pf") / pf_name).read_text(), branch_name, "group_sparse"
    )
    text = text.replace(
        "ns_gid_use_empirical_noise_threshold true",
        "ns_gid_use_empirical_noise_threshold false",
    ).replace("ns_gid_peak_sigma_threshold 3.0", "ns_gid_peak_sigma_threshold 0.01")
    path.write_text(text)
    rf = wrapper(
        _make_gid_test_data(noise_level=0.02),
        engine_class(pfread(str(path))),
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert (
        qc["group_sparse_peak_threshold_empirical"]
        > qc["group_sparse_peak_threshold_sigma"]
    )
    assert not qc["group_sparse_use_empirical_noise_threshold"]
    assert (
        qc["group_sparse_peak_threshold_controlling_term"] == "sigma_empirical_disabled"
    )
    assert qc["group_sparse_noise_threshold"] == pytest.approx(
        qc["group_sparse_peak_threshold_sigma"]
    )


def _make_single_spike_convolution_data():
    n = 1400
    dt = 0.05
    t0 = -45.0
    time_axis = np.arange(n) * dt + t0
    wavelet = np.exp(-((time_axis / 0.12) ** 2))
    wavelet /= np.max(wavelet)
    model = np.zeros((3, n))
    spike_sample = round((0.0 - t0) / dt)
    model[:, spike_sample] = [0.2, -0.1, 1.0]
    data_matrix = np.vstack(
        [
            np.convolve(model[k], wavelet, mode="same")
            + 1.0e-8 * np.sin(0.37 * np.arange(n) + k)
            for k in range(3)
        ]
    )

    data = Seismogram(n)
    data.set_t0(t0)
    data.set_dt(dt)
    data.set_live()
    data.tref = TimeReferenceType.Relative
    for k in range(3):
        data.data[k, :] = DoubleVector(data_matrix[k, :])
    return data


def _pf_with_mode(tmp_path, pf_name, branch_name, mode):
    src = Path("./data/pf") / pf_name
    text = src.read_text()
    text = _replace_gid_deconvolution_type(text, branch_name, mode)
    dst = tmp_path / pf_name
    dst.write_text(text)
    return pfread(str(dst))


def _pf_with_least_square_damping(
    tmp_path,
    pf_name,
    branch_name,
    damping,
    residual_ratio_floor=None,
    fractional_improvement_floor=None,
    maximum_iterations=None,
    lag_weight_linf_floor=None,
):
    """Select legacy least-square GID and set only its leaf damping."""
    src = Path("./data/pf") / pf_name
    text = _replace_gid_deconvolution_type(src.read_text(), branch_name, "least_square")
    old = (
        "    least_square &Arr{\n"
        "        target_sample_interval 0.05\n"
        "        operator_nfft 512\n"
        "        deconvolution_data_window_start -5.0\n"
        "        deconvolution_data_window_end 20.0\n"
        "        damping_factor 1.0"
    )
    new = old.rsplit(" ", 1)[0] + f" {damping}"
    assert text.count(old) == 1
    text = text.replace(old, new, 1)
    if residual_ratio_floor is not None:
        if "residual_ratio_floor 0.01" in text:
            text = text.replace(
                "residual_ratio_floor 0.01",
                f"residual_ratio_floor {residual_ratio_floor}",
                1,
            )
    if fractional_improvement_floor is not None:
        text = text.replace(
            "residual_fractional_improvement_floor 0.0001",
            f"residual_fractional_improvement_floor {fractional_improvement_floor}",
            1,
        )
    if maximum_iterations is not None:
        text = text.replace(
            "maximum_iterations 100", f"maximum_iterations {maximum_iterations}", 1
        )
    if lag_weight_linf_floor is not None:
        text = text.replace(
            "lag_weight_Linf_floor 0.01",
            f"lag_weight_Linf_floor {lag_weight_linf_floor}",
            1,
        )
    dst = tmp_path / pf_name
    dst.write_text(text)
    return pfread(str(dst))


def _assert_least_square_raw_gain_damping_invariance(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """A unit-peak GID kernel must not leave high-damping RFs at raw gain."""
    sparse_peaks = {}
    qcs = {}
    for damping in (1.0, 1.0e7):
        engine = engine_class(
            _pf_with_least_square_damping(tmp_path, pf_name, branch_name, damping)
        )
        rf = wrapper(
            _make_single_spike_convolution_data(),
            engine,
            signal_window=TimeWindow(-8.0, 20.0),
            noise_window=TimeWindow(-35.0, -8.0),
        )
        assert rf.live
        qc = rf[qc_key]
        sparse = engine.sparse_output()
        i0 = sparse.sample_number(0.0)
        sparse_peaks[damping] = float(np.linalg.norm(np.asarray(sparse.data)[:, i0]))
        qcs[damping] = qc
        assert qc["gid_leaf_raw_zero_lag_gain"] > 0.0
        assert qc["gid_inverse_domain_amplitude_scale"] == pytest.approx(
            1.0 / qc["gid_leaf_raw_zero_lag_gain"]
        )
        assert qc["gid_inverse_domain_scaling_policy"] == ("raw_zero_lag_normalized_v2")
        assert qc["gid_inverse_domain_scaling_valid"]
        assert qc["gid_inverse_domain_scaling_applied"]
        assert qc["gid_inverse_domain_scaling_modes"] == (
            "scalar_leaf_and_cnr_including_group_sparse"
        )

    assert qcs[1.0e7]["gid_leaf_raw_zero_lag_gain"] < (
        qcs[1.0]["gid_leaf_raw_zero_lag_gain"] * 1.0e-6
    )
    assert sparse_peaks[1.0] > 1.0e-3
    assert sparse_peaks[1.0e7] > 1.0e-3
    assert 0.05 < sparse_peaks[1.0e7] / sparse_peaks[1.0] < 20.0


def _assert_legacy_eq15_accepts_decreasing_before_global_stop(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """A sub-floor decreasing legacy trial is accepted before Eq.(15) stops."""
    engine = engine_class(
        _pf_with_least_square_damping(
            tmp_path,
            pf_name,
            branch_name,
            1.0,
            residual_ratio_floor=0.0,
        )
    )
    rf = wrapper(
        _make_single_spike_convolution_data(),
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["gid_legacy_eq15_candidate_policy"] == (
        "post_acceptance_state_improvement_v1;pretrial_scan_compat_v1"
    )
    assert qc["gid_number_spikes"] == 2
    assert qc["gid_legacy_eq15_candidates_tested"] == 2
    assert qc["gid_legacy_eq15_candidates_rejected"] == 0
    assert qc["gid_legacy_eq15_pretrial_scan_candidates_tested"] == 2
    assert qc["gid_legacy_eq15_post_acceptance_state_tests"] == 2
    assert qc["gid_legacy_eq15_post_acceptance_floor_stops"] == 1
    assert qc["gid_legacy_eq15_candidates_below_floor"] == 1
    assert qc["gid_stop_reason"] == "fractional_improvement_floor"
    assert qc["gid_legacy_eq15_stop_detail"] == (
        "post_acceptance_fractional_improvement_floor"
    )


def _assert_legacy_eq15_does_not_scan_past_global_floor(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """A perturbation cannot turn Eq.(15) into a lower-candidate scan."""
    data = _make_single_spike_convolution_data()
    data.data[0, data.sample_number(10.0)] += 1.1
    engine = engine_class(
        _pf_with_least_square_damping(
            tmp_path,
            pf_name,
            branch_name,
            1.0,
            residual_ratio_floor=0.0,
            fractional_improvement_floor=0.05,
        )
    )
    rf = wrapper(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["gid_legacy_eq15_candidates_rejected"] == 0
    assert qc["gid_legacy_eq15_candidates_below_floor"] >= 1
    assert qc["gid_stop_reason"] == "fractional_improvement_floor"
    assert qc["gid_legacy_eq15_stop_detail"] == (
        "post_acceptance_fractional_improvement_floor"
    )


def _assert_legacy_eq15_counter_skips_preceding_stop(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Only a reached post-acceptance Eq.(15) comparison is counted."""
    # Make the selected earlier convergence criterion unambiguously win on
    # the first accepted spike, before Eq.(15) can be reached.
    options = {"residual_ratio_floor": 1.0e6}
    expected_stop = "residual_ratio_floor"
    if "TimeDomain" in pf_name:
        options = {"lag_weight_linf_floor": 1.0e6}
        expected_stop = "lag_weight_linf_floor"
    engine = engine_class(
        _pf_with_least_square_damping(
            tmp_path,
            pf_name,
            branch_name,
            1.0,
            **options,
        )
    )
    rf = wrapper(
        _make_single_spike_convolution_data(),
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["gid_stop_reason"] == expected_stop
    assert qc["gid_number_spikes"] > 0
    assert qc["gid_legacy_eq15_post_acceptance_state_tests"] == 0
    assert qc["gid_legacy_eq15_post_acceptance_floor_stops"] == 0


def _assert_legacy_eq15_strict_equality_boundary(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Eq.(15) stops after accepting a trial equal to the state floor."""
    data = _make_single_spike_convolution_data()
    baseline_engine = engine_class(
        _pf_with_least_square_damping(
            tmp_path,
            pf_name,
            branch_name,
            1.0,
            residual_ratio_floor=0.0,
            fractional_improvement_floor=0.0,
            maximum_iterations=1,
        )
    )
    baseline = wrapper(
        data,
        baseline_engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    baseline_qc = baseline[qc_key]
    assert baseline_qc["gid_number_spikes"] == 1
    boundary = baseline_qc["gid_legacy_eq15_last_trial_fractional_improvement"]
    assert boundary > 0.0
    equality_engine = engine_class(
        _pf_with_least_square_damping(
            tmp_path,
            pf_name,
            branch_name,
            1.0,
            residual_ratio_floor=0.0,
            fractional_improvement_floor=format(boundary, ".17g"),
            maximum_iterations=1,
        )
    )
    equality = wrapper(
        data,
        equality_engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    equality_qc = equality[qc_key]
    assert equality_qc["gid_legacy_eq15_candidate_policy"] == (
        "post_acceptance_state_improvement_v1;pretrial_scan_compat_v1"
    )
    assert equality_qc["gid_number_spikes"] == 1
    if "TimeDomain" in pf_name:
        assert equality_qc["gid_legacy_eq15_candidates_below_floor"] == 0
        assert equality_qc["gid_stop_reason"] == "max_iterations"
        assert equality_qc["gid_legacy_eq15_post_acceptance_floor_stops"] == 0
        return
    assert equality_qc["gid_legacy_eq15_candidates_below_floor"] >= 1
    assert equality_qc["gid_legacy_eq15_candidates_rejected"] == 0
    assert equality_qc["gid_stop_reason"] == "fractional_improvement_floor"
    assert equality_qc["gid_legacy_eq15_stop_detail"] == (
        "post_acceptance_fractional_improvement_floor"
    )


def _assert_generic_residual_rms_qc(
    engine_class, wrapper, pf_name, branch_name, qc_key, tmp_path
):
    """Generic RMS QC is complete for every GID mode, including early returns."""
    for mode in (
        "ns_gid",
        "group_sparse",
        "water_level",
        "least_square",
        "multi_taper",
        "cnr",
    ):
        engine = engine_class(_pf_with_mode(tmp_path, pf_name, branch_name, mode))
        rf = wrapper(
            _make_gid_test_data(noise_level=None),
            engine,
            signal_window=TimeWindow(-8.0, 20.0),
            noise_window=TimeWindow(-25.0, -8.0),
        )
        assert rf.live
        qc = rf[qc_key]
        assert qc["deconvolution_type"] == mode
        assert qc["residual_rms_fraction_valid"]
        npts = qc["gid_analysis_samples"]
        assert npts > 0
        assert qc["residual_rms_initial"] == pytest.approx(
            qc["residual_L2_initial"] / np.sqrt(npts)
        )
        assert qc["residual_rms_final"] == pytest.approx(
            qc["residual_L2_final"] / np.sqrt(npts)
        )
        assert qc["residual_L2_metric"] == (
            "legacy_unnormalized_three_component_euclidean_norm_gain_normalized_inverse_domain"
        )
        assert qc["residual_3c_rms_initial"] == pytest.approx(
            qc["residual_L2_initial"] / np.sqrt(3.0 * npts)
        )
        assert qc["residual_3c_rms_final"] == pytest.approx(
            qc["residual_L2_final"] / np.sqrt(3.0 * npts)
        )
        assert qc["gid_leaf_raw_zero_lag_gain"] > 0.0
        assert qc["gid_inverse_domain_amplitude_scale"] == pytest.approx(
            1.0 / qc["gid_leaf_raw_zero_lag_gain"]
        )
        assert qc["gid_inverse_domain_scaling_policy"] == ("raw_zero_lag_normalized_v2")
        assert qc["gid_inverse_domain_scaling_valid"]
        assert qc["gid_inverse_domain_scaling_applied"]
        assert qc["gid_inverse_domain_scaling_modes"] == (
            "scalar_leaf_and_cnr_including_group_sparse"
        )
        assert qc["residual_rms_final_fraction"] == pytest.approx(
            qc["residual_L2_final"] / qc["residual_L2_initial"]
        )
        assert qc["residual_rms_reduction_fraction"] == pytest.approx(
            1.0 - qc["residual_rms_final_fraction"]
        )
        assert qc["residual_energy_final_fraction"] == pytest.approx(
            qc["residual_rms_final_fraction"] ** 2
        )
        assert qc["residual_energy_reduction_fraction"] == pytest.approx(
            1.0 - qc["residual_energy_final_fraction"]
        )
        if mode != "ns_gid":
            assert "ns_gid_stop_reason" not in qc
            assert "ns_gid_residual_rms_final_fraction" not in qc


def _assert_unprocessed_residual_rms_fraction_is_undefined(engine_class, pf):
    """Zero initial residual before processing is not reported as perfect."""
    qc = dict(engine_class(pf).QCMetrics())
    assert not qc["residual_rms_fraction_valid"]
    assert np.isnan(qc["residual_rms_final_fraction"])
    assert np.isnan(qc["residual_rms_reduction_fraction"])
    assert np.isnan(qc["residual_energy_final_fraction"])
    assert np.isnan(qc["residual_energy_reduction_fraction"])


def _assert_candidate_significance_filter_contract(
    engine_class, wrapper, pf_name, qc_key, tmp_path
):
    """A candidate stop is legal only when no valid raw peak exceeds threshold."""
    engine = engine_class(_shipped_default_long_window_gid_pf(tmp_path, pf_name))
    rf = wrapper(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    assert rf.live
    qc = rf[qc_key]
    assert qc["ns_gid_last_selected_candidate_weighted_amplitude"] == pytest.approx(
        qc["ns_gid_last_candidate_amplitude"]
        * qc["ns_gid_last_selected_candidate_lag_weight"]
    )
    assert qc["ns_gid_max_raw_candidate_significance"] == pytest.approx(
        qc["ns_gid_max_raw_candidate_amplitude"] / qc["ns_gid_peak_threshold"]
    )
    assert qc["ns_gid_last_scan_raw_significant_candidate_remaining"] == (
        qc["ns_gid_max_raw_candidate_significance"] >= 1.0
    )
    assert qc["ns_gid_final_scan_raw_significant_candidate_remaining"] == (
        qc["ns_gid_final_scan_max_raw_candidate_significance"] >= 1.0
    )
    if qc["ns_gid_stop_reason"] == "candidate_not_significant":
        assert not qc["ns_gid_final_scan_raw_significant_candidate_remaining"]
        assert qc["ns_gid_final_scan_max_raw_candidate_significance"] < 1.0
    assert qc["ns_gid_stop_reason"] != "post_refit_significant_candidate_remaining"


def test_TimeDomainGIDDecon_generic_residual_rms_qc_non_ns(tmp_path):
    _assert_generic_residual_rms_qc(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_group_sparse_explicit_lambda_normalized_domain(tmp_path):
    _assert_group_sparse_explicit_lambda_normalized_domain(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_group_sparse_empirical_threshold_can_be_disabled(
    tmp_path,
):
    _assert_group_sparse_empirical_threshold_can_be_disabled(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_least_square_raw_gain_damping_invariance(tmp_path):
    _assert_least_square_raw_gain_damping_invariance(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_legacy_eq15_accepts_decreasing_before_global_stop(
    tmp_path,
):
    _assert_legacy_eq15_accepts_decreasing_before_global_stop(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_legacy_eq15_does_not_scan_past_global_floor(
    tmp_path,
):
    _assert_legacy_eq15_does_not_scan_past_global_floor(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_legacy_eq15_counter_skips_lag_weight_stop(tmp_path):
    _assert_legacy_eq15_counter_skips_preceding_stop(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_legacy_eq15_stops_after_accepted_boundary(tmp_path):
    _assert_legacy_eq15_strict_equality_boundary(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_unprocessed_residual_fraction_is_undefined(tmp_path):
    _assert_unprocessed_residual_rms_fraction_is_undefined(
        TimeDomainGIDDecon, pfread("./data/pf/TimeDomainGIDDecon.pf")
    )


def test_TimeDomainGIDDecon_candidate_significance_filter_contract(tmp_path):
    _assert_candidate_significance_filter_contract(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def _pf_with_short_decon_window(
    tmp_path,
    pf_name,
    branch_name=None,
    mode=None,
    window_start=-0.5,
    window_end=0.5,
    fractional_floor=None,
):
    src = Path("./data/pf") / pf_name
    text = src.read_text()
    if mode is not None:
        text = _replace_gid_deconvolution_type(text, branch_name, mode)
    text = text.replace(
        "deconvolution_data_window_start -5.0",
        f"deconvolution_data_window_start {window_start}",
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0",
        f"deconvolution_data_window_end {window_end}",
    )
    text = text.replace(
        "full_data_window_start -8.0", f"full_data_window_start {window_start}"
    )
    text = text.replace(
        "full_data_window_end 20.0", f"full_data_window_end {window_end}"
    )
    text = text.replace(
        "wavelet_window_start -5.0", f"wavelet_window_start {window_start}"
    )
    text = text.replace("wavelet_window_end 20.0", f"wavelet_window_end {window_end}")
    if fractional_floor is not None:
        text = text.replace(
            "residual_fractional_improvement_floor 0.0001",
            f"residual_fractional_improvement_floor {fractional_floor}",
        )
    dst = tmp_path / pf_name
    dst.write_text(text)
    return pfread(str(dst))


def _make_external_wavelet_3c_data(noise_level=1.0e-4, conversion_scale=1.0, seed=421):
    n = 1400
    dt = 0.05
    t0 = -45.0
    w = TimeSeries(101)
    w.set_t0(-2.5)
    w.set_dt(dt)
    w.set_live()
    x = np.arange(w.npts) * dt + w.t0
    wv = np.exp(-0.5 * (x / 0.16) ** 2) - 0.35 * np.exp(-0.5 * ((x - 0.35) / 0.22) ** 2)
    wv /= np.max(np.abs(wv))
    for i, v in enumerate(wv):
        w.data[i] = v

    model = np.zeros((3, n))
    spike_times = [0.0, 3.0, 8.0, 18.0]
    amps = conversion_scale * np.array(
        [[0.45, -0.25, 0.18, 0.12], [-0.2, 0.15, -0.12, 0.05], [0.0, 0.0, 0.0, 0.0]]
    )
    for it, t in enumerate(spike_times):
        isamp = int(round((t - t0) / dt))
        model[:, isamp] = amps[:, it]
    data = Seismogram(n)
    data.set_t0(t0)
    data.set_dt(dt)
    data.set_live()
    data.tref = TimeReferenceType.Relative
    rng = np.random.default_rng(seed)
    for k in range(3):
        y = np.convolve(model[k], np.array(w.data), mode="same")
        y += noise_level * rng.standard_normal(n)
        data.data[k, :] = DoubleVector(y)
    return data, w, spike_times


def _ns_gid_pf(tmp_path, pf_name, branch_name, gain_max=30.0, peak_sigma=3.0):
    src = Path("./data/pf") / pf_name
    text = src.read_text()
    text = _replace_gid_deconvolution_type(text, branch_name, "ns_gid")
    text = text.replace("ns_gid_gain_max 1.0e3", f"ns_gid_gain_max {gain_max}")
    text = text.replace(
        "ns_gid_peak_sigma_threshold 3.0",
        f"ns_gid_peak_sigma_threshold {peak_sigma}",
    )
    text = text.replace(
        "ns_gid_peak_probability_threshold 0.995",
        "ns_gid_peak_probability_threshold 0.999",
    )
    dst = tmp_path / pf_name
    dst.write_text(text)
    return pfread(str(dst))


def test_NoiseStableDecon_enforces_gain_cap_on_notched_wavelet():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    md = pf.get_branch("deconvolution_operator_type").get_branch("ns_gid")
    md["ns_gid_gain_max"] = 12.5
    op = NoiseStableDecon(md)
    n = 501
    t = np.arange(n) * 0.05
    wavelet = np.sin(2.0 * np.pi * 0.55 * t) - np.sin(2.0 * np.pi * 0.56 * t)
    data = np.zeros(n)
    data[250] = 1.0
    op.loadwavelet(DoubleVector(wavelet))
    op.loaddata(DoubleVector(data))
    op.loadnoise(DoubleVector(0.02 * np.ones(n)))
    op.process()
    qc = dict(op.QCMetrics())
    assert qc["ns_gid_gain_max_actual"] <= 12.5 * (1.0 + 1.0e-10)
    assert qc["ns_gid_operator_nfft"] >= 2 * n - 1


def test_TimeDomainNSGID_uses_external_wavelet_and_rejects_noise_spikes(tmp_path):
    data, wavelet, spike_times = _make_external_wavelet_3c_data(noise_level=2.0e-4)
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )
    _assert_valid_rf(rf)
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["ns_gid_enabled"]
    assert qc["ns_gid_external_wavelet_used"]
    assert qc["ns_gid_gain_max_actual"] <= qc["ns_gid_gain_max_requested"] * (
        1.0 + 1.0e-10
    )
    assert qc["ns_gid_number_spikes"] <= 2 * len(spike_times)
    assert qc["ns_gid_stop_reason"] in {
        "candidate_not_significant",
        "fractional_improvement_floor",
        "residual_reached_noise_floor",
        "converged",
    }
    assert qc["ns_gid_stop_reason"] != "post_refit_significant_candidate_remaining"
    support = np.where(np.linalg.norm(np.asarray(rf.data), axis=0) > 1.0e-8)[0]
    picked_times = [rf.time(int(i)) for i in support]
    assert picked_times
    # The RF sparse output is now expressed in the physical analysis-time
    # coordinate.  An external wavelet's start time must not translate it.
    expected_times = spike_times[:2]
    for t in expected_times:
        assert min(abs(t - p) for p in picked_times) < 0.15


def test_TimeDomainGIDRFDecon_preserves_engine_external_state_between_calls(tmp_path):
    data = _make_gid_test_data(noise_level=1.0e-4)
    external_wavelet = make_simulation_wavelet()
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)

    rf_external = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
        external_wavelet=external_wavelet,
    )
    assert rf_external.live
    assert rf_external["TimeDomainGIDDecon_properties"]["ns_gid_external_wavelet_used"]

    rf_internal = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )
    assert rf_internal.live
    assert rf_internal["TimeDomainGIDDecon_properties"]["ns_gid_external_wavelet_used"]


def test_TimeDomainGIDDecon_rejects_empty_external_noise(tmp_path):
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    empty_noise = TimeSeries(0)
    empty_noise.set_live()

    with pytest.raises(MsPASSError, match="external noise is empty"):
        engine.loadnoise(empty_noise)


def test_TimeDomainGIDDecon_rejects_invalid_external_noise_spectrum(tmp_path):
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    dead_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0]), 1.0, "dead", 0.0, 1.0, 1
    )
    dead_spectrum.kill()
    live_empty_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([]), 1.0, "empty", 0.0, 1.0, 0
    )
    one_bin_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0]), 1.0, "one_bin", 0.0, 1.0, 1
    )
    missing_dc_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0]), 1.0, "missing_dc", 1.0, 1.0, 2
    )
    below_dc_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0]), 1.0, "below_dc", -10.0, 1.0, 2
    )
    dc_at_last_bin_spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0]), 1.0, "dc_at_last", -1.0, 1.0, 2
    )

    with pytest.raises(MsPASSError, match="PowerSpectrum is marked dead"):
        engine.loadnoise(dead_spectrum)
    with pytest.raises(MsPASSError, match="at least two frequency bins"):
        engine.loadnoise(live_empty_spectrum)
    with pytest.raises(MsPASSError, match="at least two frequency bins"):
        engine.loadnoise(one_bin_spectrum)
    with pytest.raises(MsPASSError, match="cover DC"):
        engine.loadnoise(missing_dc_spectrum)
    with pytest.raises(MsPASSError, match="cover DC"):
        engine.loadnoise(below_dc_spectrum)
    with pytest.raises(MsPASSError, match="cover DC"):
        engine.loadnoise(dc_at_last_bin_spectrum)


@pytest.mark.parametrize("mode", ["multi_taper", "least_square", "water_level", "cnr"])
def test_TimeDomainGIDDecon_rejects_power_spectrum_noise_without_ns_inverse(
    tmp_path, mode
):
    pf = _pf_with_mode(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        mode,
    )
    engine = TimeDomainGIDDecon(pf)
    spectrum = PowerSpectrum(
        Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
    )

    with pytest.raises(MsPASSError, match="only supported for ns_gid and group_sparse"):
        engine.loadnoise(spectrum)


def test_TimeDomainGIDDecon_rejects_dead_external_wavelet_and_noise(tmp_path):
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    dead_wavelet = TimeSeries(8)
    dead_wavelet.kill()
    dead_noise = TimeSeries(8)
    dead_noise.kill()

    with pytest.raises(MsPASSError, match="external wavelet is marked dead"):
        engine.loadwavelet(dead_wavelet)
    with pytest.raises(MsPASSError, match="external noise is marked dead"):
        engine.loadnoise(dead_noise)


def test_TimeDomainGIDDecon_rejects_external_timeseries_dt_mismatch(tmp_path):
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    wavelet = TimeSeries(8)
    wavelet.set_live()
    wavelet.set_dt(0.2)
    noise = TimeSeries(8)
    noise.set_live()
    noise.set_dt(0.2)

    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.loadwavelet(wavelet)
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.loadnoise(noise)


def test_TimeDomainGIDDecon_rejects_invalid_external_time_coordinates(tmp_path):
    _assert_external_timeseries_time_coordinate_guards(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        tmp_path,
    )


def test_TimeDomainNSGID_rejects_pure_noise(tmp_path):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.0)
    rng = np.random.default_rng(314)
    data.data[:, :] = 0.002 * rng.standard_normal((3, data.npts))
    pf = _ns_gid_pf(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        peak_sigma=8.0,
    )
    engine = TimeDomainGIDDecon(pf)
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
        external_wavelet=wavelet,
    )
    assert rf.live
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["ns_gid_enabled"]
    assert qc["ns_gid_number_spikes"] <= 2
    assert qc["ns_gid_stop_reason"] in {
        "candidate_not_significant",
        "fractional_improvement_floor",
        "residual_reached_noise_floor",
        "residual_linf_floor",
    }
    assert qc["ns_gid_stop_reason"] != "post_refit_significant_candidate_remaining"


def test_TimeDomainGIDDecon_binding_and_wrapper():
    np.random.seed(13)
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    signal_window = TimeWindow(-8.0, 20.0)
    noise_window = TimeWindow(-25.0, -8.0)

    rf, actual_output, output_shaping_wavelet = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=signal_window,
        noise_window=noise_window,
        return_wavelet=True,
    )

    _assert_valid_rf(rf)
    assert isinstance(actual_output, TimeSeries)
    assert isinstance(output_shaping_wavelet, TimeSeries)
    # Exercise the bound C++ methods directly, rather than only the wrapper.
    direct_actual_output = engine.actual_output()
    direct_output_shaping_wavelet = engine.output_shaping_wavelet()
    direct_ideal_output = engine.ideal_output()
    direct_resolution_kernel = engine.resolution_kernel()
    assert isinstance(direct_actual_output, TimeSeries)
    assert isinstance(direct_output_shaping_wavelet, TimeSeries)
    assert isinstance(direct_ideal_output, TimeSeries)
    assert isinstance(direct_resolution_kernel, TimeSeries)
    _assert_timeseries_alias(direct_ideal_output, direct_output_shaping_wavelet)
    _assert_timeseries_alias(direct_resolution_kernel, direct_actual_output)
    for direct, wrapped in (
        (direct_actual_output, actual_output),
        (direct_output_shaping_wavelet, output_shaping_wavelet),
    ):
        assert direct.live
        assert direct.npts == wrapped.npts
        assert direct.t0 == pytest.approx(wrapped.t0)
        assert direct.dt == pytest.approx(wrapped.dt)
        assert direct.tref == wrapped.tref
        assert np.allclose(np.asarray(direct.data), np.asarray(wrapped.data))
    assert isinstance(
        WindowData(
            direct_actual_output,
            direct_actual_output.t0,
            direct_actual_output.endtime(),
        ),
        TimeSeries,
    )
    assert isinstance(
        WindowData(
            direct_output_shaping_wavelet,
            direct_output_shaping_wavelet.t0,
            direct_output_shaping_wavelet.endtime(),
        ),
        TimeSeries,
    )
    assert actual_output.live
    assert output_shaping_wavelet.live
    _assert_actual_and_output_shaping_are_distinct(
        actual_output, output_shaping_wavelet
    )
    assert rf.is_defined("TimeDomainGIDDecon_properties")
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["decon_operator"] == "TimeDomainGIDDecon"
    assert qc["decon_processed"]
    assert qc["gid_processed"]
    assert qc["gid_stop_reason"] in {
        "converged",
        "fractional_improvement_floor",
        "lag_weight_linf_floor",
        "lag_weight_l2_floor",
        "max_iterations",
        "no_acceptable_candidate",
        "residual_linf_floor",
    }
    assert qc["gid_stop_reason"] != "post_refit_significant_candidate_remaining"
    assert qc["gid_penalty_function"] == "adaptive_memory"
    assert qc["gid_penalty_scale_factor"] == pytest.approx(0.35)
    assert qc["gid_penalty_width"] == 5
    assert qc["gid_penalty_effective_width"] >= 1
    assert qc["gid_adaptive_penalty_enabled"]
    assert qc["gid_penalty_last_immediate_strength"] == pytest.approx(
        qc["gid_penalty_last_confidence"]
    )
    assert qc["gid_penalty_last_decay_factor"] == pytest.approx(
        qc["gid_penalty_last_confidence"] * qc["gid_penalty_last_specificity"]
    )
    assert qc["iteration_count"] > 0
    assert qc["gid_actual_o_fir_npts"] > 0
    assert 0 <= qc["gid_actual_o_fir_zero_lag_index"] < qc["gid_actual_o_fir_npts"]
    assert qc["gid_actual_o_fir_peak_normalized"]
    assert qc["gid_actual_o_fir_npts"] <= actual_output.npts
    lag_weights = np.asarray(engine.lag_weight_vector())
    assert lag_weights.size > 0
    assert np.isfinite(lag_weights).all()
    assert 0.0 <= lag_weights.min() <= lag_weights.max() <= 1.0
    assert qc["lag_weight_Linf_final"] == pytest.approx(float(np.max(lag_weights)))
    assert qc["lag_weight_L2_final"] == pytest.approx(
        float(np.linalg.norm(lag_weights))
    )

    # This broad multi-arrival synthetic is a wrapper smoke test.  Strict
    # vector-ratio validation is done below with the isolated single-spike
    # synthetic, where the peak sample is mathematically unambiguous.
    zrf = ExtractComponent(rf, 2)
    peak_sample = int(np.argmax(np.abs(zrf.data)))
    assert signal_window.start <= zrf.time(peak_sample) <= signal_window.end
    assert np.isclose(
        rf.data[0, peak_sample] / rf.data[2, peak_sample], -0.1, atol=2.0e-3
    )
    assert np.isclose(
        rf.data[1, peak_sample] / rf.data[2, peak_sample],
        10.0 / 150.0,
        atol=1.0e-2,
    )


def test_TimeDomainGIDDecon_long_analysis_uses_short_wavelet_and_full_noise(tmp_path):
    """Regression for long NS-GID noise previously truncated to analysis size."""
    data = _make_long_window_gid_data()
    engine = TimeDomainGIDDecon(_long_window_gid_pf(tmp_path, "TimeDomainGIDDecon.pf"))
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    _assert_long_window_gid_result(rf, rf["TimeDomainGIDDecon_properties"])
    _assert_late_sparse_support(engine)


def test_TimeDomainGIDDecon_auto_wavelet_ignores_late_component_energy(tmp_path):
    _assert_late_component_energy_does_not_change_auto_wavelet(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_wavelet_start_preserves_sparse_arrival_times(tmp_path):
    _assert_wavelet_start_invariant_sparse_timing(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_residual_rms_stop_is_noise_length_stable(tmp_path):
    _assert_residual_rms_stop_is_noise_length_stable(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_ns_terminal_trace_controls(tmp_path):
    _assert_ns_terminal_trace_controls(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_all_leaves_preserve_physical_lag_support(tmp_path):
    _assert_all_leaf_physical_lag_alignment(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_controlled_external_source_alignment(tmp_path):
    _assert_controlled_external_alignment(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_group_sparse_boundary_support(tmp_path):
    _assert_group_sparse_boundary_support(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_shipped_defaults_recover_weak_conversion():
    _assert_shipped_default_recovers_weak_conversion(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
    )


def test_TimeDomainGIDDecon_missing_peak_sigma_uses_shipped_fallback(tmp_path):
    _assert_missing_peak_sigma_uses_shipped_fallback(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_quantized_nonzero_noise_uses_sigma_fallback(tmp_path):
    _assert_quantized_nonzero_noise_uses_sigma_fallback(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        tmp_path,
    )


@pytest.mark.parametrize(
    "multiplier,empirical_enabled,noise_value",
    [
        ("1.0e-323", False, 0.01),
        ("1.0e308", True, 1.0e10),
    ],
)
def test_TimeDomainGIDDecon_invalid_sigma_threshold_product_is_rejected(
    tmp_path, multiplier, empirical_enabled, noise_value
):
    _assert_invalid_sigma_threshold_product_is_rejected(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        tmp_path,
        multiplier,
        empirical_enabled,
        noise_value,
    )


def test_TimeDomainGIDDecon_mantle_profile_weak_and_noise_control(tmp_path):
    _assert_mantle_profile_weak_and_noise_control(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_terminal_refit_canonicalizes_final_noise_floor(
    tmp_path,
):
    _assert_terminal_refit_final_noise_floor_canonicalization(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_internal_and_external_wavelets_are_equivalent():
    _assert_internal_external_wavelet_equivalence(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
    )


def test_TimeDomainGIDDecon_ridge_refit_reports_final_residual_state(tmp_path):
    _assert_ridge_refit_reports_final_residual_state(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_final_refit_audit_does_not_bypass_first_floor(tmp_path):
    _assert_final_refit_audit_does_not_bypass_first_floor(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_final_refit_reopens_candidate_significance(tmp_path):
    _assert_final_refit_reopens_candidate_significance(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_shipped_defaults_recover_long_window_phases(tmp_path):
    _assert_shipped_default_long_window_result(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
        # The fourth significant candidate is rejected before model commit:
        # its trial reduction is below the shipped fractional-improvement
        # floor, so the three physical synthetic arrivals remain.
        expected_spikes=3,
        expected_stop="fractional_improvement_floor",
    )


def test_TimeDomainGIDDecon_rejected_residual_trial_audit(tmp_path):
    _assert_td_rejected_residual_trial_audit(tmp_path)


def test_TimeDomainGIDDecon_fractional_floor_uses_pre_refit_candidate(tmp_path):
    _assert_ns_fractional_floor_uses_pre_refit_candidate(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_default_ridge_candidate_trace(tmp_path):
    _assert_ns_default_ridge_candidate_trace(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_legacy_wavelet_window_defaults_to_analysis(tmp_path):
    text = Path("./data/pf/TimeDomainGIDDecon.pf").read_text()
    text = text.replace("        wavelet_window_start -5.0\n", "")
    text = text.replace("        wavelet_window_end 20.0\n", "")
    path = tmp_path / "TimeDomainGIDDecon_legacy_wavelet_window.pf"
    path.write_text(text)
    engine = TimeDomainGIDDecon(pfread(str(path)))
    assert engine.wavelet_window_start() == pytest.approx(-5.0)
    assert engine.wavelet_window_end() == pytest.approx(20.0)


def test_TimeDomainGIDDecon_constructor_metadata_compatibility(tmp_path):
    _assert_gid_constructor_metadata_compatibility(
        TimeDomainGIDDecon, "TimeDomainGIDDecon.pf", tmp_path
    )


def test_TimeDomainGIDDecon_constructor_rejects_oversized_window_without_allocation(
    tmp_path,
):
    _assert_gid_constructor_rejects_oversized_window_without_allocation(
        TimeDomainGIDDecon, "TimeDomainGIDDecon.pf", tmp_path
    )


def test_TimeDomainGIDRFDecon_rejects_missing_automatic_wavelet_window(tmp_path):
    _assert_auto_wavelet_window_rejection(
        TimeDomainGIDDecon, TimeDomainGIDRFDecon, "TimeDomainGIDDecon.pf", tmp_path
    )


def test_TimeDomainGIDDecon_direct_load_guards_and_auto_source():
    _assert_direct_gid_load_guards(
        TimeDomainGIDDecon, "TimeDomainGIDDecon.pf", _make_gid_test_data(None)
    )


def test_TimeDomainGIDDecon_zero_residual_is_rejected(tmp_path):
    _assert_zero_residual_is_rejected(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        tmp_path,
    )


def test_TimeDomainGIDDecon_nonfinite_analysis_residual_is_rejected(tmp_path):
    _assert_nonfinite_analysis_residual_is_rejected(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        tmp_path,
    )


def test_TimeDomainGIDDecon_nonfinite_noise_inputs_are_rejected(tmp_path):
    _assert_nonfinite_noise_inputs_are_rejected(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        tmp_path,
    )
    _assert_nonfinite_noise_spectra_are_rejected(
        TimeDomainGIDDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        tmp_path,
    )


def test_TimeDomainGIDDecon_cnr_resizes_for_external_inputs(tmp_path):
    _assert_cnr_resizes_for_external_inputs(
        TimeDomainGIDDecon,
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "TimeDomainGIDDecon_properties",
        tmp_path,
    )


def test_TimeDomainGIDDecon_resizes_for_runtime_long_noise_and_keeps_output_window():
    data = _make_long_window_gid_data()
    engine = TimeDomainGIDDecon(pfread("./data/pf/TimeDomainGIDDecon.pf"))
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    qc = rf["TimeDomainGIDDecon_properties"]
    assert rf.live
    assert rf.t0 == pytest.approx(-8.0)
    assert rf.endtime() == pytest.approx(20.0)
    assert qc["gid_noise_samples_loaded"] == qc["gid_noise_samples_used"] == 3801
    assert not qc["gid_noise_truncated"]
    assert qc["gid_inverse_operator_nfft"] >= 8192


def test_TimeDomainGIDDecon_rejects_wavelet_window_changeparameter():
    engine = TimeDomainGIDDecon(pfread("./data/pf/TimeDomainGIDDecon.pf"))
    with pytest.raises(MsPASSError, match="wavelet_window_start"):
        engine.changeparameter(Metadata({"wavelet_window_start": -4.0}))


def test_TimeDomainGIDDecon_rejects_signal_window_missing_configured_output():
    data = _make_gid_test_data(noise_level=None)
    engine = TimeDomainGIDDecon(pfread("./data/pf/TimeDomainGIDDecon.pf"))
    assert engine.load(data, TimeWindow(-5.0, 20.0)) == 1
    rf = TimeDomainGIDRFDecon(
        data,
        TimeDomainGIDDecon(pfread("./data/pf/TimeDomainGIDDecon.pf")),
        signal_window=TimeWindow(-5.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert not rf.live


def test_TimeDomainGIDDecon_allows_wavelet_window_outside_output_window(tmp_path):
    engine = TimeDomainGIDDecon(
        _long_window_gid_pf(
            tmp_path,
            "TimeDomainGIDDecon.pf",
            wavelet_window_start=-20.0,
            wavelet_window_end=-5.0,
        )
    )
    rf = TimeDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-20.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
    )
    assert rf.live
    assert rf.t0 == pytest.approx(-10.0)


def test_TimeDomainGIDDecon_external_wavelet_does_not_require_auto_window(tmp_path):
    wavelet = TimeSeries(101)
    wavelet.set_t0(-2.5)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for i in range(wavelet.npts):
        wavelet.data[i] = np.exp(-(((i - 50) / 5.0) ** 2))
    engine = TimeDomainGIDDecon(
        _long_window_gid_pf(
            tmp_path,
            "TimeDomainGIDDecon.pf",
            wavelet_window_start=-20.0,
            wavelet_window_end=-5.0,
        )
    )
    rf = TimeDomainGIDRFDecon(
        _make_long_window_gid_data(),
        engine,
        signal_window=TimeWindow(-10.0, 160.0),
        noise_window=TimeWindow(-200.0, -10.0),
        external_wavelet=wavelet,
    )
    assert rf.live
    assert rf["TimeDomainGIDDecon_properties"]["gid_external_wavelet_used"]


def test_TimeDomainGIDRFDecon_external_wavelet_wrapper_error_contract():
    _assert_external_wavelet_wrapper_error_contract(
        TimeDomainGIDDecon(pfread("./data/pf/TimeDomainGIDDecon.pf")),
        TimeDomainGIDRFDecon,
        "TimeDomainGIDDecon_properties",
    )


@pytest.mark.parametrize(
    ("mode", "leaf_uses_external_noise"),
    [("ns_gid", True), ("cnr", True), ("least_square", False)],
)
def test_TimeDomainGIDDecon_noise_qc_is_outer_consistent_and_leaf_specific(
    tmp_path, mode, leaf_uses_external_noise
):
    data = _make_gid_test_data(noise_level=None)
    engine = TimeDomainGIDDecon(
        _pf_with_mode(
            tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution", mode
        )
    )
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        external_noise=_make_external_noise(),
    )
    qc = rf["TimeDomainGIDDecon_properties"]
    # GID-level noise describes the residual/stopping record, irrespective of
    # which leaf inverse operator is selected.  The configured -35:-5 window
    # at 0.05 s contains 601 samples.
    assert qc["gid_noise_samples_loaded"] == 601
    assert qc["gid_noise_samples_used"] == 601
    assert not qc["gid_noise_truncated"]
    assert not qc["gid_residual_external_noise_used"]
    if leaf_uses_external_noise:
        assert qc["gid_leaf_noise_samples_loaded"] == 300
        assert qc["gid_leaf_noise_samples_used"] == 300
        assert qc["gid_leaf_external_noise_used"]
        assert qc["gid_external_noise_used"]
    else:
        assert qc["gid_leaf_noise_samples_loaded"] == 0
        assert qc["gid_leaf_noise_samples_used"] == 0
        assert not qc["gid_leaf_external_noise_used"]
        assert not qc["gid_external_noise_used"]


@pytest.mark.parametrize(
    ("mode", "leaf_uses_external_noise"),
    [("least_square", False), ("ns_gid", True), ("cnr", True)],
)
def test_TimeDomainGIDDecon_direct_external_noise_reports_residual_provenance(
    tmp_path, mode, leaf_uses_external_noise
):
    data = _make_gid_test_data(noise_level=None)
    external_noise = _make_external_noise()
    engine = TimeDomainGIDDecon(
        _pf_with_mode(
            tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution", mode
        )
    )
    assert engine.loadnoise(external_noise) == 0
    assert engine.load(data, TimeWindow(-8.0, 20.0)) == 0
    engine.process()
    qc = dict(engine.QCMetrics())

    assert qc["gid_noise_samples_loaded"] == external_noise.npts
    assert qc["gid_noise_samples_used"] == external_noise.npts
    assert qc["gid_residual_external_noise_used"]
    assert qc["gid_external_noise_used"]
    assert qc["gid_leaf_external_noise_used"] == leaf_uses_external_noise
    if leaf_uses_external_noise:
        assert qc["gid_leaf_noise_samples_loaded"] == external_noise.npts
        assert qc["gid_leaf_noise_samples_used"] == external_noise.npts
    else:
        assert qc["gid_leaf_noise_samples_loaded"] == 0
        assert qc["gid_leaf_noise_samples_used"] == 0


def test_TimeDomainGIDDecon_penalty_reduces_multispike_residual(tmp_path):
    np.random.seed(13)
    data = _make_gid_test_data(noise_level=None)
    signal_window = TimeWindow(-8.0, 20.0)
    noise_window = TimeWindow(-25.0, -8.0)

    penalty_pf = tmp_path / "TimeDomainGIDDecon_penalty.pf"
    no_penalty_pf = tmp_path / "TimeDomainGIDDecon_no_penalty.pf"
    text = Path("./data/pf/TimeDomainGIDDecon.pf").read_text()
    text = _replace_gid_deconvolution_type(
        text, "time_domain_gid_deconvolution", "least_square"
    )
    penalty_pf.write_text(text)
    no_penalty_pf.write_text(
        text.replace(
            "lag_weight_penalty_function adaptive_memory",
            "lag_weight_penalty_function none",
        )
    )

    penalty_rf = TimeDomainGIDRFDecon(
        data,
        TimeDomainGIDDecon(pfread(str(penalty_pf))),
        signal_window=signal_window,
        noise_window=noise_window,
    )
    no_penalty_rf = TimeDomainGIDRFDecon(
        data,
        TimeDomainGIDDecon(pfread(str(no_penalty_pf))),
        signal_window=signal_window,
        noise_window=noise_window,
    )

    penalty_qc = penalty_rf["TimeDomainGIDDecon_properties"]
    no_penalty_qc = no_penalty_rf["TimeDomainGIDDecon_properties"]
    assert penalty_qc["gid_penalty_function"] == "adaptive_memory"
    assert penalty_qc["gid_penalty_effective_width"] >= 1
    assert no_penalty_qc["gid_penalty_function"] == "none"
    assert no_penalty_qc["gid_penalty_scale_factor"] == pytest.approx(0.35)
    assert no_penalty_qc["gid_penalty_width"] == 5
    assert no_penalty_qc["gid_penalty_effective_width"] == 1
    assert penalty_qc["residual_L2_final"] < no_penalty_qc["residual_L2_final"]
    assert penalty_qc["lag_weight_L2_final"] < no_penalty_qc["lag_weight_L2_final"]


@pytest.mark.parametrize(
    "penalty_function", ["shaping_wavelet", "resolution_kernel", "adaptive_memory"]
)
def test_TimeDomainGIDDecon_kernel_penalty_modes_are_adaptive(
    tmp_path, penalty_function
):
    data = _make_gid_test_data(noise_level=None)
    signal_window = TimeWindow(-8.0, 20.0)
    noise_window = TimeWindow(-25.0, -8.0)

    pf = tmp_path / f"TimeDomainGIDDecon_{penalty_function}.pf"
    text = Path("./data/pf/TimeDomainGIDDecon.pf").read_text()
    text = _replace_gid_deconvolution_type(
        text, "time_domain_gid_deconvolution", "least_square"
    )
    text = text.replace(
        "lag_weight_penalty_function adaptive_memory",
        f"lag_weight_penalty_function {penalty_function}",
    )
    text = text.replace("lag_weight_function_width 5", "lag_weight_function_width 101")
    text = text.replace("maximum_iterations 100", "maximum_iterations 1")
    pf.write_text(text)

    engine = TimeDomainGIDDecon(pfread(str(pf)))
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=signal_window,
        noise_window=noise_window,
    )

    assert rf.live
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["gid_penalty_function"] == penalty_function
    assert qc["gid_penalty_width"] == 101
    assert qc["gid_penalty_effective_width"] != qc["gid_penalty_width"]
    assert qc["gid_adaptive_penalty_enabled"] == (penalty_function == "adaptive_memory")
    assert 0.0 <= qc["gid_penalty_last_confidence"] < 1.0
    assert 0.0 <= qc["gid_penalty_last_immediate_strength"] < 1.0
    assert 0.0 <= qc["gid_penalty_last_specificity"] <= 1.0
    assert 0.0 <= qc["gid_penalty_last_decay_factor"] < 1.0
    assert qc["gid_penalty_valid_lags"] > 0
    if penalty_function == "adaptive_memory":
        assert qc["gid_penalty_effective_width"] >= 1
        assert qc["gid_penalty_noise_amplitude"] > 0.0
        assert qc["gid_penalty_memory_Linf_final"] > 0.0
        assert qc["gid_penalty_memory_L2_final"] > 0.0
    else:
        assert qc["gid_penalty_effective_width"] > 1
        assert qc["gid_penalty_memory_Linf_final"] == pytest.approx(0.0)
        assert qc["gid_penalty_memory_L2_final"] == pytest.approx(0.0)
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]
    lag_weights = np.asarray(engine.lag_weight_vector())
    assert lag_weights.size > 0
    assert np.isfinite(lag_weights).all()
    assert 0.0 <= lag_weights.min() <= lag_weights.max() <= 1.0
    assert qc["lag_weight_L2_final"] == pytest.approx(
        float(np.linalg.norm(lag_weights))
    )
    _assert_single_penalty_footprint(lag_weights, qc["gid_penalty_effective_width"])


def test_TimeDomainGIDDecon_iteration_cap_returns_best_result(tmp_path):
    data = _make_gid_test_data(noise_level=None)
    capped_pf = tmp_path / "TimeDomainGIDDecon_capped.pf"
    text = Path("./data/pf/TimeDomainGIDDecon.pf").read_text()
    capped_pf.write_text(text.replace("maximum_iterations 100", "maximum_iterations 1"))
    engine = TimeDomainGIDDecon(pfread(str(capped_pf)))

    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )

    assert rf.live
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["iteration_count"] == 1
    assert qc["gid_iterations"] == 1
    assert qc["gid_stop_reason"] == "max_iterations"
    assert not qc["gid_converged"]
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]


def test_TimeDomainGIDRFDecon_uses_custom_algorithm_name_in_qc():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)

    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        alg_name="CustomTimeGID",
    )

    assert rf.live
    assert rf["TimeDomainGIDDecon_properties"]["algorithm"] == "CustomTimeGID"


def test_TimeDomainGIDDecon_engine_is_pickleable_for_wrapper_use():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    restored = pickle.loads(pickle.dumps(engine))

    rf1 = TimeDomainGIDRFDecon(
        Seismogram(data),
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    rf2 = TimeDomainGIDRFDecon(
        Seismogram(data),
        restored,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    assert rf1.live
    assert rf2.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf2.data))

    restored_after_use = pickle.loads(pickle.dumps(engine))
    rf3 = TimeDomainGIDRFDecon(
        Seismogram(data),
        restored_after_use,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf3.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf3.data))

    restored_cloudpickle = cloudpickle.loads(cloudpickle.dumps(engine))
    rf4 = TimeDomainGIDRFDecon(
        Seismogram(data),
        restored_cloudpickle,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf4.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf4.data))

    changed = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["damping_factor"] = 100.0
    changed.changeparameter(leaf_md)
    rf_changed = TimeDomainGIDRFDecon(
        Seismogram(data),
        changed,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    for restored_changed in (
        pickle.loads(pickle.dumps(changed)),
        cloudpickle.loads(cloudpickle.dumps(changed)),
    ):
        rf_restored = TimeDomainGIDRFDecon(
            Seismogram(data),
            restored_changed,
            signal_window=TimeWindow(-10.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
        )
        assert rf_restored.live
        assert np.allclose(np.asarray(rf_changed.data), np.asarray(rf_restored.data))


def test_TimeDomainGIDDecon_engine_is_dask_serializable_for_wrapper_use():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)

    rf1 = TimeDomainGIDRFDecon(
        Seismogram(data),
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    restored_dask = _distributed_roundtrip(engine)
    rf2 = TimeDomainGIDRFDecon(
        Seismogram(data),
        restored_dask,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    assert rf1.live
    assert rf2.live
    assert np.allclose(np.asarray(rf1.data), np.asarray(rf2.data))

    changed = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["damping_factor"] = 100.0
    changed.changeparameter(leaf_md)
    rf_changed = TimeDomainGIDRFDecon(
        Seismogram(data),
        changed,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    restored_changed = _distributed_roundtrip(changed)
    rf_restored = TimeDomainGIDRFDecon(
        Seismogram(data),
        restored_changed,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert rf_restored.live
    assert np.allclose(np.asarray(rf_changed.data), np.asarray(rf_restored.data))


def test_TimeDomainGIDDecon_pickle_preserves_external_wavelet_and_noise(tmp_path):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=2.0e-4)
    noise = _make_external_noise()
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    engine.loadwavelet(wavelet)
    engine.loadnoise(noise)
    restored = pickle.loads(pickle.dumps(engine))

    rf = TimeDomainGIDRFDecon(
        data,
        restored,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )

    assert rf.live
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["ns_gid_external_wavelet_used"]
    assert qc["ns_gid_external_noise_used"]

    spectrum_engine = TimeDomainGIDDecon(pf)
    spectrum_engine.loadwavelet(wavelet)
    spectrum_engine.loadnoise(
        PowerSpectrum(
            Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
        )
    )
    restored_spectrum = pickle.loads(pickle.dumps(spectrum_engine))
    rf_spectrum = TimeDomainGIDRFDecon(
        data,
        restored_spectrum,
        signal_window=TimeWindow(-8.0, 22.0),
        noise_window=TimeWindow(-35.0, -8.0),
    )
    assert rf_spectrum.live
    qc_spectrum = rf_spectrum["TimeDomainGIDDecon_properties"]
    assert qc_spectrum["ns_gid_external_wavelet_used"]
    assert qc_spectrum["ns_gid_external_noise_spectrum_used"]


def test_TimeDomainGIDDecon_group_sparse_honors_external_noise_spectrum(tmp_path):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=2.0e-4)
    pf = _pf_with_mode(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "group_sparse",
    )

    def run_with_spectrum(power):
        engine = TimeDomainGIDDecon(pf)
        engine.loadwavelet(wavelet)
        engine.loadnoise(_make_external_noise_spectrum(power))
        rf = TimeDomainGIDRFDecon(
            data,
            engine,
            signal_window=TimeWindow(-8.0, 22.0),
            noise_window=TimeWindow(-35.0, -8.0),
        )
        assert rf.live
        return rf["TimeDomainGIDDecon_properties"]

    low_qc = run_with_spectrum(1.0e-8)
    high_qc = run_with_spectrum(1.0e6)

    assert low_qc["group_sparse_inverse_external_wavelet_used"]
    assert high_qc["group_sparse_inverse_external_wavelet_used"]
    assert low_qc["group_sparse_inverse_external_noise_spectrum_used"]
    assert high_qc["group_sparse_inverse_external_noise_spectrum_used"]
    for qc in (low_qc, high_qc):
        assert qc["group_sparse_noise_threshold"] == pytest.approx(
            qc["group_sparse_noise_threshold_normalized_inverse_domain"]
        )
        assert qc["group_sparse_noise_threshold"] == pytest.approx(
            qc["group_sparse_noise_threshold_raw_inverse_domain"]
            * qc["gid_inverse_domain_amplitude_scale"]
        )
        assert qc["group_sparse_lambda_used"] == pytest.approx(
            qc["group_sparse_lambda_scale"] * qc["group_sparse_noise_threshold"]
        )
        assert qc["group_sparse_noise_threshold_raw_inverse_domain"] > 0.0
    assert high_qc["group_sparse_inverse_noise_amplification"] != pytest.approx(
        low_qc["group_sparse_inverse_noise_amplification"]
    )


def test_TimeDomainGIDDecon_clear_external_state_drops_pickle_payload(tmp_path):
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    baseline_size = len(pickle.dumps(engine))

    large_wavelet = _make_external_noise(npts=50000)
    engine.loadwavelet(large_wavelet)
    loaded_wavelet_size = len(pickle.dumps(engine))
    assert loaded_wavelet_size > baseline_size + 100000

    engine.clear_external_wavelet()
    cleared_wavelet_size = len(pickle.dumps(engine))
    assert cleared_wavelet_size < baseline_size * 2

    large_noise = _make_external_noise(npts=50000)
    engine.loadnoise(large_noise)
    loaded_noise_size = len(pickle.dumps(engine))
    assert loaded_noise_size > baseline_size + 100000

    engine.clear_external_noise()
    cleared_noise_size = len(pickle.dumps(engine))
    assert cleared_noise_size < baseline_size * 2


def test_TimeDomainGIDDecon_switching_external_noise_drops_inactive_payload(
    tmp_path,
):
    pf = _ns_gid_pf(tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution")
    engine = TimeDomainGIDDecon(pf)
    baseline_size = len(pickle.dumps(engine))

    engine.loadnoise(_make_external_noise(npts=50000))
    loaded_timeseries_size = len(pickle.dumps(engine))
    assert loaded_timeseries_size > baseline_size + 100000

    engine.loadnoise(
        PowerSpectrum(
            Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
        )
    )
    spectrum_size = len(pickle.dumps(engine))
    assert spectrum_size < baseline_size * 2


def test_TimeDomainGIDDecon_powerspectrum_noise_still_requires_residual_noise(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
    )
    engine = TimeDomainGIDDecon(pf)
    engine.loadnoise(
        PowerSpectrum(
            Metadata(), DoubleVector([1.0, 1.0, 1.0]), 1.0, "valid", -1.0, 1.0, 3
        )
    )
    assert engine.load(data, TimeWindow(-10.0, 20.0)) == 0
    with pytest.raises(MsPASSError, match="valid noise window has not been loaded"):
        engine.process()


def test_TimeDomainGIDDecon_engine_reuse_is_stable():
    np.random.seed(13)
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    signal_window = TimeWindow(-8.0, 20.0)
    noise_window = TimeWindow(-25.0, -8.0)

    rf1 = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=signal_window,
        noise_window=noise_window,
    )
    rf2 = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=signal_window,
        noise_window=noise_window,
    )

    _assert_valid_rf(rf1)
    _assert_valid_rf(rf2)
    assert np.allclose(rf1.data, rf2.data)


def test_TimeDomainGIDDecon_repeated_process_preserves_loaded_noise():
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    assert engine.load(data, TimeWindow(-8.0, 20.0), TimeWindow(-25.0, -8.0)) == 0

    engine.process()
    first_result = np.asarray(engine.getresult().data, dtype=np.float64).copy()
    first_lag_weights = np.asarray(engine.lag_weight_vector(), dtype=np.float64).copy()
    first_qc = dict(engine.QCMetrics())

    engine.process()
    second_result = np.asarray(engine.getresult().data, dtype=np.float64)
    second_lag_weights = np.asarray(engine.lag_weight_vector(), dtype=np.float64)
    second_qc = dict(engine.QCMetrics())

    assert np.allclose(second_result, first_result)
    assert np.allclose(second_lag_weights, first_lag_weights)
    assert second_qc["gid_stop_reason"] == first_qc["gid_stop_reason"]
    for key in (
        "iteration_count",
        "gid_penalty_noise_amplitude",
        "residual_L2_final",
        "lag_weight_L2_final",
        "gid_penalty_last_confidence",
        "gid_penalty_memory_L2_final",
    ):
        assert second_qc[key] == pytest.approx(first_qc[key])


def test_TimeDomainGIDDecon_validates_single_spike_recovery():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)

    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    _assert_valid_rf(rf)
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["iteration_count"] > 0
    assert qc["residual_Linf_final"] < qc["residual_Linf_initial"]
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]

    _assert_single_spike_recovery(rf, ratio_tolerance=2.0e-3)


@pytest.mark.parametrize(
    "mode", ["least_square", "water_level", "multi_taper", "cnr", "group_sparse"]
)
def test_TimeDomainGIDDecon_inverse_modes_are_valid(tmp_path, mode):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution", mode
    )
    engine = TimeDomainGIDDecon(pf)

    rf, actual_output, output_shaping_wavelet = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
        return_wavelet=True,
    )

    _assert_valid_rf(rf)
    assert actual_output.live
    assert output_shaping_wavelet.live
    _assert_actual_and_output_shaping_are_distinct(
        actual_output, output_shaping_wavelet
    )
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["iteration_count"] > 0
    assert qc["residual_L2_final"] < qc["residual_L2_initial"]
    if mode == "group_sparse":
        _assert_group_sparse_qc(qc)
    else:
        _assert_group_sparse_disabled_qc(qc)
    _assert_single_spike_recovery(rf, ratio_tolerance=5.0e-2)


def test_TimeDomainGIDDecon_cnr_honors_external_noise(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution", "cnr"
    )

    outputs = []
    for scale in (0.1, 100.0):
        engine = TimeDomainGIDDecon(pf)
        rf = TimeDomainGIDRFDecon(
            Seismogram(data),
            engine,
            signal_window=TimeWindow(-10.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
            external_noise=_make_external_noise(npts=600, scale=scale),
        )
        _assert_valid_rf(rf)
        outputs.append(np.asarray(rf.data, dtype=np.float64))

    difference_norm = np.linalg.norm(outputs[0] - outputs[1])
    assert difference_norm / np.linalg.norm(outputs[0]) > 1.0e-3


def test_TimeDomainGIDDecon_short_kernel_crop_is_bounded(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_short_decon_window(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "least_square",
    )
    engine = TimeDomainGIDDecon(pf)

    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-1.5, 1.5),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    _assert_valid_rf(rf)
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["gid_actual_o_fir_npts"] <= rf.npts


def test_TimeDomainGIDDecon_changeparameter_handles_cnr_mode(tmp_path):
    pf = _pf_with_mode(
        tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution", "cnr"
    )
    engine = TimeDomainGIDDecon(pf)
    cnr_md = pf.get_branch("deconvolution_operator_type").get_branch("cnr")

    engine.changeparameter(cnr_md)


def test_TimeDomainGIDDecon_QCMetrics_rejects_unsupported_changed_leaf_metadata():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("ns_gid")
    leaf_md["diagnostic_object"] = [1, 2, 3]
    engine.changeparameter(leaf_md)

    with pytest.raises(
        MsPASSError, match="unsupported Metadata type.*diagnostic_object"
    ):
        engine.QCMetrics()


def test_TimeDomainGIDDecon_preprocess_outputs_are_guarded():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    qc = dict(engine.QCMetrics())

    assert qc["gid_processed"] is False
    assert qc["iteration_count"] == 0
    assert qc["residual_Linf_final"] == 0.0
    assert qc["residual_L2_final"] == 0.0
    for method in (
        engine.getresult,
        engine.sparse_output,
        engine.actual_output,
        engine.inverse_wavelet,
    ):
        with pytest.raises(MsPASSError, match="process must be called first"):
            method()


def test_TimeDomainGIDDecon_changeparameter_invalidates_outer_state():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    engine.changeparameter(leaf_md)

    qc = dict(engine.QCMetrics())
    assert qc["gid_processed"] is False
    assert qc["iteration_count"] == 0
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.actual_output()


def test_TimeDomainGIDDecon_failed_changeparameter_invalidates_without_poisoning_leaf(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "least_square",
    )
    engine = TimeDomainGIDDecon(pf)
    TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["damping_factor"] = -1.0
    with pytest.raises(MsPASSError, match="damping_factor"):
        engine.changeparameter(leaf_md)

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    engine.process()
    assert dict(engine.QCMetrics())["gid_processed"] is True


def test_TimeDomainGIDDecon_load_invalidates_outer_state():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    assert engine.load(data, TimeWindow(-10.0, 20.0)) == 0

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()


def test_TimeDomainGIDDecon_failed_load_invalidates_and_clears_old_data():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    assert engine.load(data, TimeWindow(30.0, 40.0)) == 1

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    with pytest.raises(MsPASSError, match="valid data window"):
        engine.process()


def test_TimeDomainGIDDecon_failed_combined_load_invalidates_old_output():
    data = _make_single_spike_convolution_data()
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )
    assert dict(engine.QCMetrics())["gid_processed"] is True

    assert engine.load(data, TimeWindow(30.0, 40.0), TimeWindow(-35.0, -5.0)) == 1

    assert dict(engine.QCMetrics())["gid_processed"] is False
    with pytest.raises(MsPASSError, match="process must be called first"):
        engine.getresult()
    with pytest.raises(MsPASSError, match="valid data window"):
        engine.process()


def test_TimeDomainGIDDecon_combined_load_preserves_external_noise_until_clear(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        gain_max=20.0,
    )
    dwin = TimeWindow(-10.0, 20.0)
    nwin = TimeWindow(-35.0, -5.0)
    external_noise = TimeSeries(300)
    external_noise.set_t0(-35.0)
    external_noise.set_dt(0.05)
    external_noise.set_live()
    for i in range(external_noise.npts):
        external_noise.data[i] = 100.0 * np.sin(0.11 * i)

    windowed_engine = TimeDomainGIDDecon(pf)
    assert windowed_engine.load(data, dwin, nwin) == 0
    windowed_engine.process()

    switched_engine = TimeDomainGIDDecon(pf)
    switched_engine.loadnoise(external_noise)
    assert switched_engine.load(data, dwin, nwin) == 0
    switched_engine.process()
    switched_qc = dict(switched_engine.QCMetrics())
    assert switched_qc["ns_gid_external_noise_used"]

    switched_engine.clear_external_noise()
    assert switched_engine.load(data, dwin, nwin) == 0
    switched_engine.process()

    windowed_qc = dict(windowed_engine.QCMetrics())
    switched_qc = dict(switched_engine.QCMetrics())
    assert not switched_qc["ns_gid_external_noise_used"]
    assert np.isclose(
        switched_qc["ns_gid_noise_amplification"],
        windowed_qc["ns_gid_noise_amplification"],
    )
    assert np.isclose(
        switched_qc["ns_gid_gain_max_actual"],
        windowed_qc["ns_gid_gain_max_actual"],
    )
    assert np.allclose(
        np.asarray(switched_engine.getresult().data),
        np.asarray(windowed_engine.getresult().data),
    )


def test_TimeDomainGIDDecon_replacing_external_noise_refreshes_threshold(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
    )
    dwin = TimeWindow(-10.0, 20.0)
    low_noise = _make_external_noise(scale=1.0)
    high_noise = _make_external_noise(scale=1000.0)

    engine = TimeDomainGIDDecon(pf)
    engine.loadnoise(low_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    low_threshold = dict(engine.QCMetrics())["ns_gid_peak_threshold"]

    engine.loadnoise(high_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    high_threshold = dict(engine.QCMetrics())["ns_gid_peak_threshold"]

    assert high_threshold > 10.0 * low_threshold


def test_TimeDomainGIDDecon_group_sparse_external_noise_sets_lambda(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
        "group_sparse",
    )
    dwin = TimeWindow(-10.0, 20.0)
    low_noise = _make_external_noise(scale=1.0)
    high_noise = _make_external_noise(scale=1000.0)

    engine = TimeDomainGIDDecon(pf)
    engine.loadnoise(low_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    low_qc = dict(engine.QCMetrics())

    engine.loadnoise(high_noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    high_qc = dict(engine.QCMetrics())

    assert low_qc["group_sparse_inverse_external_noise_used"]
    assert high_qc["group_sparse_inverse_external_noise_used"]
    assert high_qc["group_sparse_noise_threshold"] > (
        10.0 * low_qc["group_sparse_noise_threshold"]
    )
    assert high_qc["group_sparse_lambda_used"] > (
        10.0 * low_qc["group_sparse_lambda_used"]
    )
    for qc in (low_qc, high_qc):
        assert qc["group_sparse_noise_threshold"] == pytest.approx(
            max(
                qc["group_sparse_peak_threshold_empirical"],
                qc["group_sparse_peak_threshold_sigma"],
            )
        )
        assert qc["group_sparse_lambda_used"] == pytest.approx(
            qc["group_sparse_lambda_scale"] * qc["group_sparse_noise_threshold"]
        )


def test_TimeDomainGIDDecon_failed_external_noise_replacement_invalidates_state(
    tmp_path,
):
    data = _make_single_spike_convolution_data()
    pf = _ns_gid_pf(
        tmp_path,
        "TimeDomainGIDDecon.pf",
        "time_domain_gid_deconvolution",
    )
    dwin = TimeWindow(-10.0, 20.0)
    noise = _make_external_noise(scale=2.0)

    engine = TimeDomainGIDDecon(pf)
    engine.loadnoise(noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    original_qc = dict(engine.QCMetrics())

    bad_noise = TimeSeries(noise)
    bad_noise.set_dt(noise.dt * 2.0)
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.loadnoise(bad_noise)

    assert not dict(engine.QCMetrics())["decon_processed"]
    assert engine.load(data, dwin) == 0
    with pytest.raises(MsPASSError, match="valid noise window"):
        engine.process()
    engine.loadnoise(noise)
    assert engine.load(data, dwin) == 0
    engine.process()
    recovered_qc = dict(engine.QCMetrics())
    assert recovered_qc["ns_gid_external_noise_used"]
    assert np.isclose(
        recovered_qc["ns_gid_peak_threshold"],
        original_qc["ns_gid_peak_threshold"],
    )


def test_TimeDomainGIDDecon_changeparameter_rejects_leaf_window_drift(tmp_path):
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["deconvolution_data_window_start"] = (
        leaf_md.get_double("deconvolution_data_window_start") + 1.0
    )

    with pytest.raises(MsPASSError, match="does not match"):
        engine.changeparameter(leaf_md)


def test_TimeDomainGIDDecon_changeparameter_rejects_leaf_dt_drift():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["target_sample_interval"] = 0.1

    with pytest.raises(MsPASSError, match="target_sample_interval"):
        engine.changeparameter(leaf_md)


def test_TimeDomainGIDDecon_changeparameter_rejects_leaf_shaping_dt_drift():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md["shaping_wavelet_dt"] = 0.1

    with pytest.raises(MsPASSError, match="shaping_wavelet_dt"):
        engine.changeparameter(leaf_md)


@pytest.mark.parametrize(
    ("key", "match"),
    [
        ("target_sample_interval", "leaf target_sample_interval"),
        ("shaping_wavelet_dt", "leaf shaping_wavelet_dt"),
    ],
)
def test_TimeDomainGIDDecon_constructor_rejects_selected_leaf_dt_drift(
    tmp_path, key, match
):
    text = Path("data/pf/TimeDomainGIDDecon.pf").read_text()
    text = _replace_gid_deconvolution_type(
        text, "time_domain_gid_deconvolution", "least_square"
    )
    prefix, leaf = text.split("least_square &Arr{", maxsplit=1)
    old = f"{key} 0.05"
    assert leaf.count(old) >= 1
    text = prefix + "least_square &Arr{" + leaf.replace(old, f"{key} 0.1", 1)
    pf = tmp_path / f"TimeDomainGIDDecon_bad_leaf_{key}.pf"
    pf.write_text(text)

    with pytest.raises(MsPASSError, match=match):
        TimeDomainGIDDecon(pfread(str(pf)))


def test_TimeDomainGIDDecon_constructor_accepts_matching_selected_leaf_metadata():
    TimeDomainGIDDecon(pfread("data/pf/TimeDomainGIDDecon.pf"))


def test_TimeDomainGIDDecon_constructor_rejects_outer_shaping_dt_drift(tmp_path):
    text = Path("data/pf/TimeDomainGIDDecon.pf").read_text()
    assert text.count("shaping_wavelet_dt 0.05") >= 1
    text = text.replace("shaping_wavelet_dt 0.05", "shaping_wavelet_dt 0.1", 1)
    pf = tmp_path / "TimeDomainGIDDecon_bad_outer_shaping_dt.pf"
    pf.write_text(text)

    with pytest.raises(MsPASSError, match="shaping_wavelet_dt must match"):
        TimeDomainGIDDecon(pfread(str(pf)))


@pytest.mark.parametrize(
    "old,new,match",
    [
        (
            "residual_noise_rms_probability_floor 0.95",
            "residual_noise_rms_probability_floor -0.5",
            "residual_noise_rms_probability_floor",
        ),
        (
            "ns_gid_peak_probability_threshold 0.995",
            "ns_gid_peak_probability_threshold 2.0",
            "ns_gid_peak_probability_threshold",
        ),
        (
            "lag_weight_function_width 5",
            "lag_weight_function_width -3",
            "lag_weight_function_width",
        ),
        (
            "lag_weight_penalty_scale_factor 0.35",
            "lag_weight_penalty_scale_factor 0.0",
            "lag_weight_penalty_scale_factor",
        ),
        (
            "lag_weight_penalty_function adaptive_memory",
            "lag_weight_penalty_function invalid_penalty",
            "lag_weight_penalty_function",
        ),
        (
            "group_sparse_lambda 0.0",
            "group_sparse_lambda -1.0",
            "group_sparse_lambda",
        ),
        (
            "group_sparse_lambda_scale 1.0",
            "group_sparse_lambda_scale -1.0",
            "group_sparse_lambda_scale",
        ),
        (
            "group_sparse_tolerance 1.0e-4",
            "group_sparse_tolerance 0.0",
            "group_sparse_tolerance",
        ),
        (
            "group_sparse_max_iterations 200",
            "group_sparse_max_iterations 0",
            "group_sparse_max_iterations",
        ),
        (
            "group_sparse_active_threshold 0.02",
            "group_sparse_active_threshold -0.01",
            "group_sparse_active_threshold",
        ),
        (
            "group_sparse_active_threshold_scale 1.0",
            "group_sparse_active_threshold_scale -0.01",
            "group_sparse_active_threshold_scale",
        ),
        (
            "group_sparse_active_threshold_quantile 0.90",
            "group_sparse_active_threshold_quantile 1.5",
            "group_sparse_active_threshold_quantile",
        ),
        (
            "maximum_iterations 100",
            "maximum_iterations 0",
            "maximum_iterations",
        ),
        (
            "maximum_iterations 100",
            "maximum_iterations -1",
            "maximum_iterations",
        ),
        (
            "noise_component 2",
            "noise_component 3",
            "noise_component",
        ),
        (
            "noise_component 2",
            "noise_component -1",
            "noise_component",
        ),
        (
            "full_data_window_start -8.0\n        full_data_window_end 20.0",
            "full_data_window_start 20.0\n        full_data_window_end -8.0",
            "full_data_window",
        ),
        (
            "deconvolution_data_window_start -5.0\n        deconvolution_data_window_end 20.0",
            "deconvolution_data_window_start 10.0\n        deconvolution_data_window_end 0.0",
            "deconvolution_data_window",
        ),
        (
            "noise_window_start -35.0\n        noise_window_end -5.0",
            "noise_window_start 0.0\n        noise_window_end -10.0",
            "noise_window",
        ),
    ],
)
def test_TimeDomainGIDDecon_rejects_invalid_probability_and_lag_parameters(
    tmp_path, old, new, match
):
    with open("data/pf/TimeDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    pf = tmp_path / "TimeDomainGIDDecon.pf"
    pf.write_text(text.replace(old, new))

    with pytest.raises(MsPASSError, match=match) as excinfo:
        TimeDomainGIDDecon(pfread(str(pf)))
    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_TimeDomainGIDDecon_defaults_missing_lag_penalty_function_to_none(
    tmp_path,
):
    with open("data/pf/TimeDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    text = text.replace("        lag_weight_penalty_function adaptive_memory\n", "")
    pf = tmp_path / "TimeDomainGIDDecon_legacy_no_penalty_function.pf"
    pf.write_text(text)

    data = _make_gid_test_data(noise_level=None)
    engine = TimeDomainGIDDecon(pfread(str(pf)))
    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
    )

    _assert_valid_rf(rf)
    qc = rf["TimeDomainGIDDecon_properties"]
    assert qc["gid_penalty_function"] == "none"
    assert qc["gid_penalty_effective_width"] == 1


def test_TimeDomainGIDDecon_reports_missing_fixed_penalty_width(tmp_path):
    with open("data/pf/TimeDomainGIDDecon.pf", encoding="utf-8") as fp:
        text = fp.read()
    text = text.replace(
        "lag_weight_penalty_function adaptive_memory",
        "lag_weight_penalty_function cosine_taper",
    )
    text = text.replace("        lag_weight_function_width 5\n", "")
    pf = tmp_path / "TimeDomainGIDDecon_missing_penalty_width.pf"
    pf.write_text(text)

    with pytest.raises(MsPASSError, match="lag_weight_function_width") as excinfo:
        TimeDomainGIDDecon(pfread(str(pf)))
    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_TimeDomainGIDDecon_changeparameter_rejects_gid_level_metadata():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    gid_md = pf.get_branch("deconvolution_operator_type").get_branch(
        "time_domain_gid_deconvolution"
    )

    with pytest.raises(MsPASSError, match="GID-level") as excinfo:
        engine.changeparameter(gid_md)
    assert excinfo.value.severity == ErrorSeverity.Fatal


@pytest.mark.parametrize(
    "key,value",
    [
        ("residual_fractional_improvement_floor", 1.0e-3),
        ("ns_gid_refit_interval", 2),
        ("lag_weight_penalty_scale_factor", 0.5),
        ("lag_weight_function_width", 5),
        ("group_sparse_lambda_scale", 1.0),
        ("noise_window_start", -30.0),
        ("noise_window_end", -3.0),
    ],
)
def test_TimeDomainGIDDecon_changeparameter_rejects_gid_keys_on_leaf(key, value):
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    leaf_md = pf.get_branch("deconvolution_operator_type").get_branch("least_square")
    leaf_md[key] = value

    with pytest.raises(MsPASSError, match=key) as excinfo:
        engine.changeparameter(leaf_md)
    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_TimeDomainGIDDecon_accepts_legacy_cnr3c_mode_alias(tmp_path):
    data = _make_single_spike_convolution_data()
    pf = _pf_with_mode(
        tmp_path, "TimeDomainGIDDecon.pf", "time_domain_gid_deconvolution", "cnr3c"
    )
    engine = TimeDomainGIDDecon(pf)

    rf = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-10.0, 20.0),
        noise_window=TimeWindow(-35.0, -5.0),
    )

    _assert_valid_rf(rf)


def test_TimeDomainGIDRFDecon_argument_validation():
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)
    data = _make_gid_test_data(noise_level=None)
    impl = TimeDomainGIDRFDecon.__wrapped__

    with pytest.raises(TypeError):
        impl("not a seismogram", engine)
    with pytest.raises(TypeError):
        impl(data, object())
    with pytest.raises(TypeError):
        impl(data, engine, signal_window=(-8.0, 20.0))
    with pytest.raises(TypeError):
        impl(data, engine, noise_window=(-25.0, -8.0))

    dead = Seismogram(data)
    dead.kill()
    assert impl(dead, engine).dead()
    dead_result = impl(dead, engine, return_wavelet=True)
    assert dead_result[0].dead()
    assert dead_result[1] is None
    assert dead_result[2] is None


def test_TimeDomainGIDRFDecon_error_return_and_optional_qc():
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")

    # A too-short analysis window cannot contain the inverse wavelet transient.
    engine = TimeDomainGIDDecon(pf)
    bad_result = TimeDomainGIDRFDecon(
        data,
        engine,
        signal_window=TimeWindow(-2.0, 2.0),
        noise_window=TimeWindow(-25.0, -8.0),
        return_wavelet=True,
    )
    assert bad_result[0].dead()
    assert bad_result[1] is None
    assert bad_result[2] is None
    assert bad_result[0].elog.size() > 0

    engine = TimeDomainGIDDecon(pf)
    rf = TimeDomainGIDRFDecon(data, engine, QCdata_key=None)
    _assert_valid_rf(rf)
    assert not rf.is_defined("TimeDomainGIDDecon_properties")


@pytest.mark.parametrize("accessor", ["actual_output", "output_shaping_wavelet"])
def test_TimeDomainGIDRFDecon_diagnostic_failure_returns_dead_triplet(
    monkeypatch, accessor
):
    """Recoverable diagnostic failures retain the documented list contract."""
    data = _make_gid_test_data(noise_level=None)
    engine = TimeDomainGIDDecon(pfread("./data/pf/TimeDomainGIDDecon.pf"))

    def raise_diagnostic_error(_self):
        raise RuntimeError("synthetic diagnostic accessor failure")

    monkeypatch.setattr(type(engine), accessor, raise_diagnostic_error)
    result = TimeDomainGIDRFDecon.__wrapped__(
        data,
        engine,
        signal_window=TimeWindow(-8.0, 20.0),
        noise_window=TimeWindow(-25.0, -8.0),
        return_wavelet=True,
    )
    assert isinstance(result, list)
    assert result[0].dead()
    assert result[1] is None
    assert result[2] is None
    assert result[0].elog.size() > 0


def test_TimeDomainGIDDecon_rejects_invalid_runtime_noise_window():
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)

    with pytest.raises(MsPASSError, match="noise_window") as excinfo:
        engine.load(data, TimeWindow(-10.0, 20.0), TimeWindow(0.0, -10.0))

    assert excinfo.value.severity == ErrorSeverity.Fatal

    engine = TimeDomainGIDDecon(pf)
    with pytest.raises(MsPASSError, match="noise_window") as excinfo:
        engine.loadnoise(data, TimeWindow(0.0, -10.0))

    assert excinfo.value.severity == ErrorSeverity.Fatal


def test_TimeDomainGIDDecon_rejects_invalid_runtime_signal_window():
    data = _make_gid_test_data(noise_level=None)
    pf = pfread("./data/pf/TimeDomainGIDDecon.pf")
    engine = TimeDomainGIDDecon(pf)

    with pytest.raises(MsPASSError, match="signal_window") as excinfo:
        engine.load(data, TimeWindow(20.0, -10.0), TimeWindow(-35.0, -5.0))

    assert excinfo.value.severity == ErrorSeverity.Fatal
