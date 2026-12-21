#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import sys
import os
import pickle
import cloudpickle
from contextlib import contextmanager
from pathlib import Path
import numpy as np
import pytest

# needed to access the helper module
sys.path.append("python/tests")
sys.path.append("python/tests/algorithms")
from helper import (
    get_live_seismogram,
    get_live_timeseries,
    get_sin_timeseries,
    get_live_timeseries_ensemble,
    get_live_seismogram_ensemble,
)
from decon_data_generators import (
    addnoise,
    convolve_wavelet,
    make_impulse_data,
    make_simulation_wavelet,
)
from mspasspy.algorithms.window import WindowData
from mspasspy.algorithms.RFdeconProcessor import (
    DEFAULT_RF_PRESET,
    RFdeconProcessor,
    RFdecon,
    _gid_default_pf,
    make_gid_engine,
    make_gid_pf,
    make_gid_pf_text,
)
from mspasspy.algorithms.TimeDomainGIDDecon import TimeDomainGIDRFDecon
from mspasspy.algorithms.FrequencyDomainGIDDecon import FrequencyDomainGIDRFDecon
from mspasspy.ccore.seismic import (
    DoubleVector,
    Seismogram,
    TimeReferenceType,
    TimeSeries,
)
from mspasspy.ccore.utility import AntelopePf, ErrorSeverity, Metadata, MsPASSError
from mspasspy.ccore.algorithms.basic import TimeWindow
from mspasspy.algorithms.basic import ExtractComponent
from mspasspy.util.seismic import print_metadata

DEFAULT_GID_DECONVOLUTION_TYPE = "ns_gid"
GID_SWITCHING_ALGORITHMS = ("TimeDomainGID", "FrequencyDomainGID")
PUBLIC_GID_SWITCHING_MODES = ("ns_gid", "least_square", "group_sparse")


@contextmanager
def _test_pfpath(path="./data/pf"):
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = path
    try:
        yield
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def _distributed_roundtrip(obj):
    distributed_protocol = pytest.importorskip("distributed.protocol")
    header, frames = distributed_protocol.serialize(obj)
    return distributed_protocol.deserialize(header, frames)


def _make_gid_switching_data(noise_scale=1.0e-4):
    wavelet = make_simulation_wavelet()
    impulses = make_impulse_data()
    data = addnoise(
        convolve_wavelet(impulses, wavelet), nscale=noise_scale, padlength=800
    )
    data["low_f_band_edge"] = 0.02
    data["high_f_band_edge"] = 2.0
    return data


def _make_noise_stable_gid_fixture():
    """Synthetic GID input with deterministic, finite pre-event noise."""
    data = addnoise(
        convolve_wavelet(make_impulse_data(), make_simulation_wavelet()),
        nscale=0.0,
        padlength=800,
    )
    times = data.t0 + data.dt * np.arange(data.npts)
    preevent = times < -5.0
    for component in range(3):
        values = np.asarray(data.data[component]).copy()
        values[preevent] += 1.0e-4 * np.sin(0.13 * np.flatnonzero(preevent) + component)
        data.data[component, :] = DoubleVector(values)
    return data


def _gid_branch_name_for_test(alg):
    return (
        "frequency_domain_gid_deconvolution"
        if alg == "FrequencyDomainGID"
        else "time_domain_gid_deconvolution"
    )


def _gid_qc_key_for_test(alg):
    return (
        "FrequencyDomainGIDDecon_properties"
        if alg == "FrequencyDomainGID"
        else "TimeDomainGIDDecon_properties"
    )


def _assert_public_gid_mode_qc(qc, mode):
    assert qc["deconvolution_type"] == mode
    if mode == "group_sparse":
        assert qc["group_sparse_enabled"]
        assert qc["group_sparse_inverse_operator"] == "ns_gid"
    else:
        assert not any(key.startswith("group_sparse") for key in dict(qc))


def _run_public_gid_engine(alg, **kwargs):
    engine = make_gid_engine(alg=alg, **kwargs)
    data = _make_gid_switching_data()
    if alg == "FrequencyDomainGID":
        rf = FrequencyDomainGIDRFDecon(
            data,
            engine,
            signal_window=TimeWindow(-10.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
        )
    else:
        rf = TimeDomainGIDRFDecon(
            data,
            engine,
            signal_window=TimeWindow(-10.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
        )
    assert rf.live
    return rf[_gid_qc_key_for_test(alg)]


@pytest.mark.parametrize("alg", ("TimeDomainGID", "FrequencyDomainGID"))
def test_gid_accepted_spike_lag_and_component_trace_on_known_synthetic(alg):
    """The synthetic has an explicit three-component spike at t=0.  QC must
    retain a parallel accepted-spike trace with the same physical lag axis."""
    with _test_pfpath():
        qc = dict(_run_public_gid_engine(alg))
    lags = [
        float(value)
        for value in qc["gid_accepted_spike_lag_seconds"].split(",")
        if value
    ]
    components = [
        {int(value) for value in token.split("+") if value}
        for token in qc["gid_accepted_spike_components"].split(",")
        if token
    ]
    assert lags
    assert len(lags) == len(components)
    assert all(
        component_set <= {0, 1, 2} and component_set for component_set in components
    )
    assert any(
        abs(lag) <= 2 * 0.05 and component_set & {0, 1} and 2 in component_set
        for lag, component_set in zip(lags, components)
    )


def _gid_pf_with_mode(tmp_path, mode, pf_name="TimeDomainGIDDecon.pf"):
    with open(f"data/pf/{pf_name}", encoding="utf-8") as fp:
        text = fp.read()
    old = (
        "time_domain_gid_deconvolution &Arr{\n        "
        f"deconvolution_type {DEFAULT_GID_DECONVOLUTION_TYPE}"
    )
    new = f"time_domain_gid_deconvolution &Arr{{\n        deconvolution_type {mode}"
    assert text.count(old) == 1
    text = text.replace(old, new, 1)
    pf = tmp_path / pf_name
    pf.write_text(text)
    return pf


@pytest.mark.parametrize(
    ("alg", "pf_name"),
    [
        ("TimeDomainGID", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_gid_signal_window_includes_automatic_wavelet_union(
    tmp_path, alg, pf_name
):
    text = (Path("data/pf") / pf_name).read_text()
    text = text.replace("full_data_window_start -8.0", "full_data_window_start -10.0")
    text = text.replace("full_data_window_end 20.0", "full_data_window_end 160.0")
    text = text.replace(
        "deconvolution_data_window_start -5.0", "deconvolution_data_window_start -10.0"
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0", "deconvolution_data_window_end 160.0"
    )
    text = text.replace("wavelet_window_start -5.0", "wavelet_window_start -20.0")
    text = text.replace("wavelet_window_end 20.0", "wavelet_window_end -5.0")
    pf = tmp_path / pf_name
    pf.write_text(text)
    processor = RFdeconProcessor(alg=alg, pf=str(pf))
    automatic = processor._gid_signal_window()
    assert automatic.start == pytest.approx(-20.0)
    assert automatic.end == pytest.approx(160.0)

    wavelet = TimeSeries(101)
    wavelet.set_t0(-2.5)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for i in range(wavelet.npts):
        wavelet.data[i] = np.exp(-(((i - 50) / 5.0) ** 2))
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    external = processor._gid_signal_window()
    assert external.start == pytest.approx(-10.0)
    assert external.end == pytest.approx(160.0)


@pytest.mark.parametrize(
    ("alg", "pf_name"),
    [
        ("TimeDomainGID", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_gid_signal_window_legacy_wavelet_falls_back_to_analysis(
    tmp_path, alg, pf_name
):
    text = (Path("data/pf") / pf_name).read_text()
    text = text.replace("full_data_window_start -8.0", "full_data_window_start -12.0")
    text = text.replace("full_data_window_end 20.0", "full_data_window_end 170.0")
    text = text.replace(
        "deconvolution_data_window_start -5.0",
        "deconvolution_data_window_start -10.0",
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0",
        "deconvolution_data_window_end 160.0",
    )
    text = text.replace("        wavelet_window_start -5.0\n", "")
    text = text.replace("        wavelet_window_end 20.0\n", "")
    assert "wavelet_window_start" not in text
    assert "wavelet_window_end" not in text
    pf = tmp_path / pf_name
    pf.write_text(text)
    engine = make_gid_engine(alg=alg, pf=str(pf))
    assert engine.wavelet_window_start() == pytest.approx(-10.0)
    assert engine.wavelet_window_end() == pytest.approx(160.0)
    window = RFdeconProcessor(alg=alg, pf=str(pf))._gid_signal_window()
    assert window.start == pytest.approx(-12.0)
    assert window.end == pytest.approx(170.0)


@pytest.mark.parametrize(
    ("alg", "pf_name"),
    [
        ("TimeDomainGID", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_gid_diagnostic_accessors_return_timeseries(alg, pf_name):
    """Public processor diagnostics must work with metadata-aware APIs."""
    processor = RFdeconProcessor(alg=alg, pf=str(Path("data/pf") / pf_name))
    result = processor.apply_3c(_make_gid_switching_data())
    assert result.live
    for diagnostic in (
        processor.actual_output(),
        processor.output_shaping_wavelet(),
    ):
        assert isinstance(diagnostic, TimeSeries)
        windowed = WindowData(diagnostic, diagnostic.t0, diagnostic.endtime())
        assert isinstance(windowed, TimeSeries)
        assert windowed.live


def _gid_processor_wavelet_outside_output_data():
    """Build 3C input whose automatic source precedes the output window."""
    dt = 0.05
    t0 = -40.0
    npts = int(round((160.0 - t0) / dt)) + 1
    t = t0 + dt * np.arange(npts)

    def pulse(center, amplitude, width=0.16):
        return amplitude * np.exp(-(((t - center) / width) ** 2))

    data = Seismogram(npts)
    data.set_t0(t0)
    data.set_dt(dt)
    data.set_live()
    components = (
        pulse(45.0, 0.75) + pulse(72.0, -0.55),
        pulse(45.0, -0.45) + pulse(72.0, 0.35),
        pulse(-10.0, 1.0) + pulse(45.0, 0.30) + pulse(72.0, -0.25),
    )
    for k, values in enumerate(components):
        data.data[k, :] = values + 0.002 * np.sin(0.13 * np.arange(npts) + k)
    return data


@pytest.mark.parametrize(
    ("alg", "pf_name"),
    [
        ("TimeDomainGID", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_apply_3c_loads_automatic_wavelet_outside_output(
    tmp_path, alg, pf_name
):
    """``apply_3c`` must load the source window even when output excludes it."""
    text = (Path("data/pf") / pf_name).read_text()
    text = text.replace("full_data_window_start -8.0", "full_data_window_start -10.0")
    text = text.replace("full_data_window_end 20.0", "full_data_window_end 160.0")
    text = text.replace(
        "deconvolution_data_window_start -5.0", "deconvolution_data_window_start -10.0"
    )
    text = text.replace(
        "deconvolution_data_window_end 20.0", "deconvolution_data_window_end 160.0"
    )
    text = text.replace("wavelet_window_start -5.0", "wavelet_window_start -20.0")
    text = text.replace("wavelet_window_end 20.0", "wavelet_window_end -5.0")
    pf = tmp_path / pf_name
    pf.write_text(text)

    result = RFdeconProcessor(alg=alg, pf=str(pf)).apply_3c(
        _gid_processor_wavelet_outside_output_data()
    )
    assert result.live
    assert result.t0 == pytest.approx(-10.0)
    assert result.endtime() == pytest.approx(160.0)


def prediction_error_norm(ao, io):
    """
    Used below to evaluate result of actual_output and ideal_output
    methods.  Returns the ratio norm(ao-io)/norm(io) where norm is L2.
    Should assert ao and io are same size before calling this function.
    """
    prediction_error = ao.data - io.data
    enrm = np.linalg.norm(prediction_error)
    ionrm = np.linalg.norm(io.data)
    print("actual_output norm=", np.linalg.norm(ao.data))
    print("ideal_output norm=", ionrm)
    return enrm / ionrm


def test_RFdeconProcessor():
    """
    Test program for RFdeconProcessor class.  Duplicates some
    testing of RFdecon which uses this class.
    """
    # needed to find pf file in engine constructor
    os.environ["PFPATH"] = "./data/pf"
    # Run the same sequence for all algorithms defined for
    # RFdeconProcessor
    alglist = [
        "MultiTaperPowerXcor",
        "MultiTaperPowerSpecDiv",
        "LeastSquares",
        "TimeDomainLeastSquares",
        "WaterLevel",
    ]
    expected_operator_names = {
        "MultiTaperPowerXcor": "MultiTaperXcorDecon",
        "MultiTaperPowerSpecDiv": "MultiTaperSpecDivDecon",
        "LeastSquares": "LeastSquareDecon",
        "TimeDomainLeastSquares": "TimeDomainLeastSquareDecon",
        "WaterLevel": "WaterLevelDecon",
    }
    decon_processor = RFdeconProcessor(alg="MultiTaperPowerXcor")

    np.random.seed(20240602)
    seis_data0 = get_live_seismogram()
    seis_wavelet0 = get_live_seismogram()
    seis_noise0 = get_live_seismogram()

    for alg in alglist:
        print("testing algorithm=", alg)
        seis_data = Seismogram(seis_data0)
        seis_wavelet = Seismogram(seis_wavelet0)
        seis_noise = Seismogram(seis_noise0)
        processor = RFdeconProcessor(alg=alg)
        processor.loaddata(seis_data)
        processor.loadwavelet(seis_wavelet)
        if processor.uses_noise:
            processor.loadnoise(seis_noise)
        # first verify pickle work correctly
        processor_cpy = pickle.loads(pickle.dumps(processor))
        data = pickle.dumps(processor)
        processor_cpy = pickle.loads(data)

        assert (processor.dvector == processor_cpy.dvector).all()
        assert (processor.wvector == processor_cpy.wvector).all()
        if processor.uses_noise:
            assert (processor.nvector == processor_cpy.nvector).all()
        for k in processor.md.keys():
            assert processor.md[k] == processor_cpy.md[k]
        result = processor.apply()
        qc = processor.QCMetrics()
        assert qc["decon_operator"] == expected_operator_names[alg]
        assert qc["decon_processed"]
        assert qc["decon_input_loaded"]
        assert qc["decon_data_npts"] > 0
        assert qc["decon_wavelet_npts"] > 0
        assert qc["decon_output_npts"] > 0
        assert qc["decon_shaping_wavelet_nfft"] > 0
        assert np.isfinite(qc["decon_shaping_wavelet_dt"])
        # in this test the output is meaningless - just verify length
        # assert len(result) == 1024
        ao = processor.actual_output()
        io = processor.output_shaping_wavelet()
        assert isinstance(ao, TimeSeries)
        assert isinstance(io, TimeSeries)
        assert isinstance(processor.ideal_output(), TimeSeries)
        assert isinstance(WindowData(ao, ao.t0, ao.endtime()), TimeSeries)
        assert isinstance(WindowData(io, io.t0, io.endtime()), TimeSeries)
        if alg == "TimeDomainLeastSquares":
            ao_data = np.asarray(ao.data)
            assert np.isfinite(ao_data).all()
            assert np.linalg.norm(ao_data) > 0.0
            assert ao.t0 < 0.0
            assert abs(ao.time(ao.sample_number(0.0))) <= ao.dt
        elif alg in (
            "MultiTaperPowerXcor",
            "MultiTaperPowerSpecDiv",
        ):
            # Multitaper operators return effective multitaper resolution
            # kernels, which need not match the ideal shaping wavelet as
            # closely as scalar water-level style operators.
            prederr = prediction_error_norm(ao, io)
            print("prederr=", prederr)
            assert np.isfinite(prederr)
            ao_data = np.asarray(ao.data)
            assert np.isfinite(ao_data).all()
            assert np.linalg.norm(ao_data) > 0.0
        else:
            prederr = prediction_error_norm(ao, io)
            print("prederr=", prederr)
            assert prederr < 0.2

    # this must be cleared to keep later pytest scripts from failing
    os.environ.pop("PFPATH", None)


def test_RFdeconProcessor_gid_defaults_resolve_from_package_pf_path():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "python/mspasspy/data/pf"
    try:
        for alg in ("GeneralizedIterative", "TimeDomainGID", "FrequencyDomainGID"):
            processor = RFdeconProcessor(alg=alg)
            assert processor.is_3c_engine
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdeconProcessor_default_is_mtz_plane_wave_lowfreq_with_auditable_qc():
    with _test_pfpath():
        processor = RFdeconProcessor(alg="WaterLevel")
    assert Path(processor.pf).name == "RFdeconMTZ.pf"
    assert processor.md["rf_preset"] == DEFAULT_RF_PRESET
    assert processor.dwin.start == pytest.approx(-10.0)
    assert processor.dwin.end == pytest.approx(120.0)
    assert processor.waveletwin.start == pytest.approx(-5.0)
    assert processor.waveletwin.end == pytest.approx(20.0)
    assert processor.md["shaping_wavelet_type"] == "ricker"
    assert processor.md["shaping_wavelet_frequency"] == pytest.approx(0.125)
    processor.loaddata(np.ones(64), dtype="raw_vector")
    processor.loadwavelet(
        np.ones(64), dtype="raw_vector", wavelet_t0=processor.dwin.start
    )
    processor.apply()
    assert processor.QCMetrics()["rf_preset"] == DEFAULT_RF_PRESET


@pytest.mark.parametrize("alg", ["GeneralizedIterative", "FrequencyDomainGID"])
def test_RFdeconProcessor_default_gid_uses_labeled_mtz_sensitivity_profile(alg):
    with _test_pfpath():
        processor = RFdeconProcessor(alg=alg)
    assert Path(processor.pf).name == "RFdeconGIDMTZ.pf"
    assert processor.md["rf_preset"] == DEFAULT_RF_PRESET
    assert processor.md["gid_workflow"] == "experimental_sensitivity"
    assert processor.dwin.start == pytest.approx(-10.0)
    assert processor.dwin.end == pytest.approx(120.0)
    assert processor.md["shaping_wavelet_frequency"] == pytest.approx(0.125)

    # The legacy short-record PF route uses the same physical output wavelet.
    with _test_pfpath():
        for mode in ("ns_gid", "group_sparse", "cnr"):
            native = RFdeconProcessor(
                alg=alg, pf="RFdeconProcessor.pf", deconvolution_type=mode
            )
            pulse = native.processor.output_shaping_wavelet()
            samples = np.asarray(pulse.data)
            freq = np.fft.rfftfreq(len(samples), pulse.dt)
            assert freq[np.argmax(abs(np.fft.rfft(samples)))] == pytest.approx(
                0.125, abs=freq[1]
            )
            assert np.max(abs(samples[np.r_[:8, -8:0]])) < 1e-7 * np.max(abs(samples))
        custom = RFdeconProcessor(
            alg=alg,
            pf="RFdeconProcessor.pf",
            gid_parameters={"shaping_wavelet_frequency": 0.25},
        )
    assert custom.md["shaping_wavelet_frequency"] == pytest.approx(0.25)


def test_RFdeconProcessor_internal_presets_do_not_require_pfpath_or_repo_cwd(
    tmp_path, monkeypatch
):
    """No-argument RF processors resolve their packaged profiles themselves."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PFPATH", raising=False)
    monkeypatch.delenv("MSPASS_HOME", raising=False)

    scalar = RFdeconProcessor(alg="WaterLevel")
    gid = RFdeconProcessor(alg="GeneralizedIterative")

    assert Path(scalar.pf).name == "RFdeconMTZ.pf"
    assert scalar.md["rf_preset"] == DEFAULT_RF_PRESET
    assert Path(gid.pf).name == "RFdeconGIDMTZ.pf"
    assert gid.md["rf_preset"] == DEFAULT_RF_PRESET
    assert gid.md["gid_workflow"] == "experimental_sensitivity"


@pytest.mark.parametrize(
    ("preset", "mode", "source_end", "wavelet_samples"),
    [
        ("mtz_ns_gid_80s", "ns_gid", 80, 1701),
        ("mtz_group_sparse_65s", "group_sparse", 65, 1401),
    ],
)
def test_frequency_domain_mtz_presets_on_native_data(
    preset, mode, source_end, wavelet_samples, tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PFPATH", raising=False)
    monkeypatch.delenv("MSPASS_HOME", raising=False)

    processor = RFdeconProcessor(alg="FrequencyDomainGID", preset=preset)
    assert processor.is_3c_engine
    assert processor.md["rf_preset"] == preset
    assert processor.md["deconvolution_type"] == mode
    assert processor.md["shaping_wavelet_frequency"] == pytest.approx(0.125)
    assert (processor.dwin.start, processor.dwin.end) == (-10, 190)
    assert (processor.waveletwin.start, processor.waveletwin.end) == (-5, source_end)
    assert (processor.md["noise_window_start"], processor.md["noise_window_end"]) == (
        -200,
        -10,
    )

    datum = Seismogram(8201)
    datum.set_t0(-200.0)
    datum.set_dt(0.05)
    datum.tref = TimeReferenceType.Relative
    datum.set_live()
    clock = datum.t0 + datum.dt * np.arange(datum.npts)
    values = np.asarray(datum.data)
    values[:] = np.random.default_rng(104).normal(0.0, 0.002, values.shape)
    values[2] += np.exp(-0.5 * clock**2)
    values[1] += 0.15 * np.exp(-0.5 * (clock - 43.0) ** 2)

    restored = pickle.loads(pickle.dumps(processor))
    assert restored.md["rf_preset"] == preset
    # Exercise both public preset entry points without repeating the long solve.
    if mode == "ns_gid":
        result = RFdecon(datum, alg="FrequencyDomainGID", preset=preset)
    else:
        result = RFdecon(datum, engine=restored)
    assert result.live and result.npts == 4001
    assert np.isfinite(result.data).all()
    qc = result["RFdecon_properties"]
    assert qc["rf_preset"] == preset
    assert qc["gid_wavelet_samples"] == wavelet_samples
    if mode == "ns_gid":
        assert qc["ns_gid_candidate_scan_policy"] == "first_decreasing"
        assert qc["residual_fractional_improvement_floor"] == pytest.approx(1.0e-4)
        assert qc["maximum_iterations"] == 800
    else:
        assert qc["group_sparse_output_mode"] == "penalized"
        assert qc["group_sparse_lambda_scale"] == 1.0
        assert qc["group_sparse_tolerance"] == pytest.approx(1.0e-4)
        assert qc["group_sparse_max_iterations"] == 800


def test_frequency_domain_mtz_presets_reject_incompatible_arguments():
    with pytest.raises(ValueError, match="requires alg="):
        RFdeconProcessor(alg="TimeDomainGID", preset="mtz_ns_gid_80s")
    with pytest.raises(ValueError, match="requires 'group_sparse' mode"):
        RFdeconProcessor(
            alg="FrequencyDomainGID",
            preset="mtz_group_sparse_65s",
            gid_parameters={"deconvolution_type": "ns_gid"},
        )
    with pytest.raises(ValueError, match="specify either pf"):
        RFdeconProcessor(
            alg="FrequencyDomainGID",
            preset="mtz_ns_gid_80s",
            pf="FrequencyDomainGIDDecon.pf",
        )


def test_RFdeconProcessor_scalar_timeseries_wavelet_preserves_independent_origin():
    with _test_pfpath():
        processor = RFdeconProcessor(alg="WaterLevel")
    wavelet = TimeSeries(3)
    wavelet.set_t0(-5.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    wavelet.data[0] = 1.0
    wavelet.data[1] = 2.0
    wavelet.data[2] = 3.0
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    expected_offset = int(round((-5.0 - processor.dwin.start) / 0.05))
    assert len(processor.wvector) == 2601
    assert np.allclose(
        processor.wvector[expected_offset : expected_offset + 3], [1, 2, 3]
    )
    assert np.count_nonzero(processor.wvector) == 3


def test_RFdeconProcessor_loaddata_timeseries_without_and_with_window():
    """TimeSeries loading must use d.data and leave the input state unchanged."""
    with _test_pfpath():
        processor = RFdeconProcessor(alg="WaterLevel")
    data = TimeSeries(3001)
    data.set_t0(-20.0)
    data.set_dt(0.05)
    data.set_live()
    values = np.linspace(-2.0, 3.0, data.npts)
    data.data[:] = DoubleVector(values)
    original_state = (data.live, data.t0, data.dt, data.npts)

    processor.loaddata(data, dtype="TimeSeries", window=False)
    assert np.array_equal(processor.dvector, values)
    assert (data.live, data.t0, data.dt, data.npts) == original_state

    expected = WindowData(data, processor.dwin.start, processor.dwin.end)
    processor.loaddata(data, dtype="TimeSeries", window=True)
    assert np.array_equal(processor.dvector, np.asarray(expected.data))
    assert (data.live, data.t0, data.dt, data.npts) == original_state


def test_RFdeconProcessor_scalar_vector_wavelet_t0_matches_timeseries():
    with _test_pfpath():
        time_aware = RFdeconProcessor(alg="WaterLevel")
        vector_aware = RFdeconProcessor(alg="WaterLevel")
        legacy = RFdeconProcessor(alg="WaterLevel")
    wavelet = TimeSeries(3)
    wavelet.set_t0(-5.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    wavelet.data[:] = DoubleVector([1.0, 2.0, 3.0])

    time_aware.loadwavelet(wavelet, dtype="TimeSeries")
    vector_aware.loadwavelet(
        np.asarray(wavelet.data), dtype="raw_vector", wavelet_t0=wavelet.t0
    )
    assert np.array_equal(vector_aware.wvector, time_aware.wvector)

    with pytest.warns(UserWarning, match="legacy deconvolution analysis-window origin"):
        legacy.loadwavelet(np.asarray(wavelet.data), dtype="raw_vector")
    assert np.array_equal(legacy.wvector, np.asarray(wavelet.data))
    assert np.count_nonzero(legacy.wvector) == 3

    with pytest.raises(ValueError, match="wavelet_t0 must be finite"):
        vector_aware.loadwavelet(
            np.asarray(wavelet.data), dtype="raw_vector", wavelet_t0=np.nan
        )
    with pytest.raises(ValueError, match="only valid for raw_vector"):
        vector_aware.loadwavelet(wavelet, dtype="TimeSeries", wavelet_t0=wavelet.t0)


def test_RFdeconProcessor_scalar_timeseries_wavelet_validation_is_transactional():
    with _test_pfpath():
        processor = RFdeconProcessor(alg="WaterLevel")
    wavelet = TimeSeries(101)
    wavelet.set_t0(-5.0)
    wavelet.set_dt(0.05)
    wavelet.set_live()
    for i in range(wavelet.npts):
        wavelet.data[i] = np.exp(-0.5 * ((i - 50) / 6.0) ** 2)

    data = np.zeros(2601)
    offset = int(round((wavelet.t0 - processor.dwin.start) / wavelet.dt))
    data[offset : offset + wavelet.npts] = np.asarray(wavelet.data)
    processor.loaddata(data, dtype="raw_vector")
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    baseline = np.asarray(processor.apply()).copy()
    cached_wavelet = processor.wvector.copy()

    bad_wavelets = []
    dead = TimeSeries(wavelet)
    dead.kill()
    bad_wavelets.append(dead)
    empty = TimeSeries()
    empty.set_live()
    bad_wavelets.append(empty)
    for attribute, value in (
        ("dt", 0.0500005),
        ("dt", float("nan")),
        ("dt", float("inf")),
        ("dt", 0.0),
        ("t0", float("nan")),
        ("t0", float("inf")),
    ):
        bad = TimeSeries(wavelet)
        if attribute == "dt":
            bad.set_dt(value)
        else:
            bad.set_t0(value)
        bad_wavelets.append(bad)
    for value in (float("nan"), float("inf")):
        bad = TimeSeries(wavelet)
        bad.data[0] = value
        bad_wavelets.append(bad)
    off_grid = TimeSeries(wavelet)
    off_grid.set_t0(wavelet.t0 + 0.25 * wavelet.dt)
    bad_wavelets.append(off_grid)

    for bad_wavelet in bad_wavelets:
        with pytest.raises(MsPASSError):
            processor.loadwavelet(bad_wavelet, dtype="TimeSeries")
        assert np.array_equal(processor.wvector, cached_wavelet)
        assert np.array_equal(np.asarray(processor.apply()), baseline)

    seismogram = Seismogram(data.size)
    seismogram.set_t0(processor.dwin.start)
    seismogram.set_dt(0.05)
    seismogram.set_live()
    for component in range(3):
        seismogram.data[component, :] = DoubleVector(data)
    rejected = RFdecon(seismogram, engine=processor, wavelet=bad_wavelets[-1])
    assert rejected.dead()
    assert rejected.elog.size() > 0
    assert np.array_equal(processor.wvector, cached_wavelet)
    assert np.array_equal(np.asarray(processor.apply()), baseline)


@pytest.mark.parametrize("dtype", ["TimeSeries", "Seismogram"])
def test_RFdeconProcessor_loadwavelet_validates_the_actual_window(dtype):
    """window=True validates only the source samples that will be loaded."""
    with _test_pfpath():
        processor = RFdeconProcessor(alg="WaterLevel")
    t0 = -10.0
    dt = processor.md.get_double("target_sample_interval")
    npts = int(round((25.0 - t0) / dt)) + 1
    source = TimeSeries(npts)
    source.set_t0(t0)
    source.set_dt(dt)
    source.set_live()
    source.data[:] = DoubleVector(np.ones(npts))
    outside_index = source.sample_number(-8.0)
    inside_index = source.sample_number(0.0)

    def as_input(ts):
        if dtype == "TimeSeries":
            return TimeSeries(ts)
        seis = Seismogram(ts.npts)
        seis.set_t0(ts.t0)
        seis.set_dt(ts.dt)
        seis.set_live()
        seis.tref = ts.tref
        for component in range(3):
            seis.data[component, :] = ts.data
        return seis

    outside_bad = TimeSeries(source)
    outside_bad.data[outside_index] = float("nan")
    processor.loadwavelet(as_input(outside_bad), dtype=dtype, window=True)
    cached = processor.wvector.copy()
    assert np.isfinite(cached).all()

    inside_bad = TimeSeries(source)
    inside_bad.data[inside_index] = float("nan")
    with pytest.raises(MsPASSError, match="nonfinite samples"):
        processor.loadwavelet(as_input(inside_bad), dtype=dtype, window=True)
    assert np.array_equal(processor.wvector, cached)

    with pytest.raises(MsPASSError, match="nonfinite samples"):
        processor.loadwavelet(as_input(outside_bad), dtype=dtype, window=False)
    assert np.array_equal(processor.wvector, cached)


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_make_gid_pf_text_overrides_mode_and_penalty_without_pf_edits(alg):
    with _test_pfpath():
        text = make_gid_pf_text(
            alg=alg,
            gid_mode="least_square",
            gid_penalty_function="cosine_taper",
            gid_parameters={"maximum_iterations": 7},
        )

    assert f"{_gid_branch_name_for_test(alg)} &Arr" in text
    assert "deconvolution_type least_square" in text
    assert "lag_weight_penalty_function cosine_taper" in text
    assert "maximum_iterations 7" in text


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_make_gid_pf_text_accepts_numpy_scalar_gid_parameters(alg):
    with _test_pfpath():
        text = make_gid_pf_text(
            alg=alg,
            gid_parameters={
                "maximum_iterations": np.int64(9),
                "group_sparse_lambda_scale": np.float64(0.75),
                "ns_gid_use_empirical_noise_threshold": np.bool_(False),
            },
        )

    assert "maximum_iterations 9" in text
    assert "group_sparse_lambda_scale 0.75" in text
    assert "ns_gid_use_empirical_noise_threshold false" in text


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_make_gid_pf_text_overrides_top_level_keys_that_exist_in_leaf_branches(alg):
    with _test_pfpath():
        pf = make_gid_pf(
            alg=alg,
            gid_parameters={
                "target_sample_interval": 1,
                "deconvolution_data_window_start": -4,
            },
        )

    operator_branch = pf.get_branch("deconvolution_operator_type")
    gid_md = Metadata(operator_branch.get_branch(_gid_branch_name_for_test(alg)))
    least_square_md = Metadata(operator_branch.get_branch("least_square"))
    assert gid_md["target_sample_interval"] == 1
    assert gid_md["deconvolution_data_window_start"] == -4
    assert least_square_md["target_sample_interval"] == pytest.approx(0.05)
    assert least_square_md["deconvolution_data_window_start"] == pytest.approx(-5.0)


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_make_gid_pf_applies_public_aliases_without_pf_edits(alg):
    with _test_pfpath():
        pf = make_gid_pf(
            alg=alg,
            gid_mode="group_sparse",
            lag_weight_penalty_function="none",
            gid_parameters={"group_sparse_lambda_scale": 0.5},
        )

    branch_md = Metadata(
        pf.get_branch("deconvolution_operator_type").get_branch(
            _gid_branch_name_for_test(alg)
        )
    )
    assert branch_md["deconvolution_type"] == "group_sparse"
    assert branch_md["lag_weight_penalty_function"] == "none"
    assert branch_md["group_sparse_lambda_scale"] == pytest.approx(0.5)


def test_make_gid_pf_accepts_cxx_gid_mode_aliases_without_pf_edits():
    with _test_pfpath():
        ns_pf = make_gid_pf(alg="TimeDomainGID", gid_mode="noise_stable")
        group_pf = make_gid_pf(alg="FrequencyDomainGID", gid_mode="group_lasso")

    ns_md = Metadata(
        ns_pf.get_branch("deconvolution_operator_type").get_branch(
            "time_domain_gid_deconvolution"
        )
    )
    group_md = Metadata(
        group_pf.get_branch("deconvolution_operator_type").get_branch(
            "frequency_domain_gid_deconvolution"
        )
    )
    assert ns_md["deconvolution_type"] == "noise_stable"
    assert group_md["deconvolution_type"] == "group_lasso"


def test_gid_public_helpers_reject_conflicting_or_invalid_options():
    with _test_pfpath():
        with pytest.raises(ValueError, match="conflicting GID deconvolution_type"):
            make_gid_pf_text(
                alg="TimeDomainGID",
                deconvolution_type="ns_gid",
                gid_mode="least_square",
            )
        with pytest.raises(ValueError, match="unsupported GID deconvolution_type"):
            make_gid_pf_text(alg="TimeDomainGID", deconvolution_type="bad_mode")
        with pytest.raises(ValueError, match="unsupported GID lag_weight"):
            make_gid_pf_text(
                alg="TimeDomainGID",
                lag_weight_penalty_function="bad_penalty",
            )
        with pytest.raises(MsPASSError, match="no_such_gid_key"):
            make_gid_pf_text(
                alg="TimeDomainGID",
                gid_parameters={"no_such_gid_key": 1},
            )


def test_gid_keywords_reject_non_gid_algorithms_and_existing_engines():
    with _test_pfpath():
        with pytest.raises(ValueError, match="GID configuration keywords require"):
            RFdeconProcessor(alg="LeastSquares", deconvolution_type="ns_gid")

        processor = RFdeconProcessor(alg="TimeDomainGID")
        result = RFdecon(
            Seismogram(_make_gid_switching_data()),
            engine=processor,
            gid_mode="least_square",
        )
        assert result.dead()
        assert result.elog.size() > 0


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
@pytest.mark.parametrize("mode", PUBLIC_GID_SWITCHING_MODES)
def test_make_gid_engine_switches_modes_without_pf_edits(alg, mode):
    with _test_pfpath():
        qc = _run_public_gid_engine(alg, deconvolution_type=mode)

    _assert_public_gid_mode_qc(qc, mode)


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_RFdeconProcessor_gid_keywords_switch_penalty_without_pf_edits(alg):
    with _test_pfpath():
        processor = RFdeconProcessor(
            alg=alg,
            pf=_gid_default_pf(alg),
            deconvolution_type="least_square",
            lag_weight_penalty_function="cosine_taper",
            gid_parameters={"maximum_iterations": 8},
        )
        rf = RFdecon(Seismogram(_make_gid_switching_data()), engine=processor)

    assert rf.live
    qc = rf["RFdecon_properties"]
    _assert_public_gid_mode_qc(qc, "least_square")
    assert qc["gid_penalty_function"] == "cosine_taper"
    assert qc["maximum_iterations"] == 8


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
@pytest.mark.parametrize("mode", PUBLIC_GID_SWITCHING_MODES)
def test_RFdecon_gid_keywords_switch_modes_without_pf_edits(alg, mode):
    gid_parameters = {}
    if mode == "group_sparse":
        gid_parameters["group_sparse_lambda_scale"] = 0.5

    with _test_pfpath():
        rf = RFdecon(
            Seismogram(_make_gid_switching_data()),
            alg=alg,
            pf=_gid_default_pf(alg),
            gid_mode=mode,
            gid_penalty_function="none",
            gid_parameters=gid_parameters,
        )

    assert rf.live
    qc = rf["RFdecon_properties"]
    _assert_public_gid_mode_qc(qc, mode)
    if mode == "group_sparse":
        assert qc["group_sparse_lambda_scale"] == pytest.approx(0.5)
        assert "gid_penalty_function" not in qc
        assert "lag_weight_penalty_function" not in qc
    else:
        assert qc["gid_penalty_function"] == "none"


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_RFdecon_gid_accepts_integral_values_for_double_parameters(alg):
    with _test_pfpath():
        rf = RFdecon(
            Seismogram(_make_gid_switching_data()),
            alg=alg,
            pf=_gid_default_pf(alg),
            gid_mode="group_sparse",
            gid_parameters={"group_sparse_lambda_scale": 2},
        )

    assert rf.live
    qc = rf["RFdecon_properties"]
    assert qc["group_sparse_enabled"]
    assert qc["group_sparse_lambda_scale"] == pytest.approx(2.0)


@pytest.mark.parametrize("alg", GID_SWITCHING_ALGORITHMS)
def test_RFdecon_gid_accepts_integral_lag_penalty_double_parameters(alg):
    with _test_pfpath():
        rf = RFdecon(
            Seismogram(_make_gid_switching_data()),
            alg=alg,
            pf=_gid_default_pf(alg),
            gid_mode="least_square",
            gid_penalty_function="cosine_taper",
            gid_parameters={"lag_weight_penalty_scale_factor": 1},
        )

    assert rf.live
    qc = rf["RFdecon_properties"]
    _assert_public_gid_mode_qc(qc, "least_square")
    assert qc["gid_penalty_function"] == "cosine_taper"
    assert qc["gid_penalty_scale_factor"] == pytest.approx(1.0)
    assert not any(key.startswith("group_sparse") for key in dict(qc))


@pytest.mark.parametrize(
    "alg,pf",
    [
        ("GeneralizedIterative", "TimeDomainGIDDecon.pf"),
        ("TimeDomainGID", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_gid_pickle_supports_distributed_use(alg, pf):
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = _make_noise_stable_gid_fixture()
        processor = RFdeconProcessor(alg=alg, pf=pf)
        processor2 = pickle.loads(pickle.dumps(processor))
        os.environ.pop("PFPATH", None)

        rf1 = RFdecon(Seismogram(seis0), alg=alg, engine=processor)
        rf2 = RFdecon(Seismogram(seis0), alg=alg, engine=processor2)
        processor3 = cloudpickle.loads(cloudpickle.dumps(processor))
        rf3 = RFdecon(Seismogram(seis0), alg=alg, engine=processor3)

        assert rf1.live
        assert rf2.live
        assert rf3.live
        assert np.allclose(np.asarray(rf1.data), np.asarray(rf2.data))
        assert np.allclose(np.asarray(rf1.data), np.asarray(rf3.data))
    finally:
        os.environ.pop("PFPATH", None)


@pytest.mark.parametrize(
    "alg,pf",
    [
        ("GeneralizedIterative", "TimeDomainGIDDecon.pf"),
        ("TimeDomainGID", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_gid_dask_serialization_supports_distributed_use(alg, pf):
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = _make_noise_stable_gid_fixture()
        processor = RFdeconProcessor(alg=alg, pf=pf)
        os.environ.pop("PFPATH", None)

        rf1 = RFdecon(Seismogram(seis0), alg=alg, engine=processor)
        processor2 = _distributed_roundtrip(processor)
        rf2 = RFdecon(Seismogram(seis0), alg=alg, engine=processor2)

        assert rf1.live
        assert rf2.live
        assert np.allclose(np.asarray(rf1.data), np.asarray(rf2.data))
    finally:
        os.environ.pop("PFPATH", None)


@pytest.mark.parametrize(
    "alg",
    [
        "LeastSquares",
        "MultiTaperPowerXcor",
        "GeneralizedIterative",
        "FrequencyDomainGID",
    ],
)
def test_RFdeconProcessor_pickle_is_self_contained_without_pfpath(alg):
    os.environ["PFPATH"] = "./data/pf"
    try:
        processor = RFdeconProcessor(alg=alg)
        payload = pickle.dumps(processor)
        os.environ.pop("PFPATH", None)
        restored = pickle.loads(payload)
        assert restored.algorithm == processor.algorithm
        assert dict(restored.md) == dict(processor.md)
    finally:
        os.environ.pop("PFPATH", None)


def test_RFdeconProcessor_change_parameters_uses_public_engine_api():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        processor = RFdeconProcessor(alg="LeastSquares")
        md = Metadata(processor.md)
        processor.change_parameters(md)
        assert dict(processor.md) == dict(md)

        gid_processor = RFdeconProcessor(
            alg="GeneralizedIterative", pf="TimeDomainGIDDecon.pf"
        )
        leaf_md = Metadata(
            AntelopePf("TimeDomainGIDDecon.pf")
            .get_branch("deconvolution_operator_type")
            .get_branch("least_square")
        )
        leaf_md["damping_factor"] = 100.0
        gid_processor.change_parameters(leaf_md)
        payloads = [
            pickle.loads(pickle.dumps(gid_processor)),
            cloudpickle.loads(cloudpickle.dumps(gid_processor)),
        ]

        seis0 = _make_noise_stable_gid_fixture()
        rf_changed = RFdecon(
            Seismogram(seis0), alg="GeneralizedIterative", engine=gid_processor
        )
        assert rf_changed.live
        assert rf_changed["RFdecon_properties"][
            "gid_leaf_damping_factor"
        ] == pytest.approx(100.0)
        assert rf_changed["RFdecon_properties"]["gid_leaf_parameters_changed"]
        for restored in payloads:
            rf_restored = RFdecon(
                Seismogram(seis0), alg="GeneralizedIterative", engine=restored
            )
            assert rf_restored.live
            assert rf_restored["RFdecon_properties"][
                "gid_leaf_damping_factor"
            ] == pytest.approx(100.0)
            assert np.allclose(
                np.asarray(rf_changed.data), np.asarray(rf_restored.data)
            )
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdeconProcessor_change_parameters_normalizes_numpy_scalars():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        processor = RFdeconProcessor(alg="MultiTaperPowerXcor")
        md = Metadata(processor.md)
        md["damping_factor"] = np.float32(0.25)
        md["number_tapers"] = np.int64(4)
        processor.change_parameters(md)
        assert processor.md["damping_factor"] == pytest.approx(0.25)
        assert processor.md["number_tapers"] == 4

        with pytest.raises(TypeError, match="must be scalar"):
            processor.change_parameters({"damping_factor": np.array([0.25])})
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


@pytest.mark.parametrize("wcomp", [True, np.bool_(True), 2.0, "2"])
def test_RFdecon_rejects_non_integer_component_indexes(wcomp):
    data = _make_gid_switching_data()
    rf = RFdecon(Seismogram(data), alg="LeastSquares", wcomp=wcomp)
    assert rf.dead()
    assert rf.elog.size() > 0
    assert "wcomp" in rf.elog.get_error_log()[-1].message


def test_RFdecon_accepts_numpy_integer_component_indexes():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = get_live_seismogram(3000, 20.0)
        seis0.t0 = -35.0
        rf = RFdecon(
            Seismogram(seis0),
            alg="LeastSquares",
            pf="RFdeconProcessor.pf",
            wcomp=np.int64(2),
            ncomp=np.int64(2),
        )
        assert rf.live
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdeconProcessor_change_parameters_preserved_by_dask_serialization():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        gid_processor = RFdeconProcessor(
            alg="GeneralizedIterative", pf="TimeDomainGIDDecon.pf"
        )
        leaf_md = Metadata(
            AntelopePf("TimeDomainGIDDecon.pf")
            .get_branch("deconvolution_operator_type")
            .get_branch("least_square")
        )
        leaf_md["damping_factor"] = 100.0
        gid_processor.change_parameters(leaf_md)
        restored = _distributed_roundtrip(gid_processor)

        seis0 = _make_noise_stable_gid_fixture()
        rf_changed = RFdecon(
            Seismogram(seis0), alg="GeneralizedIterative", engine=gid_processor
        )
        rf_restored = RFdecon(
            Seismogram(seis0), alg="GeneralizedIterative", engine=restored
        )
        assert rf_restored.live
        assert rf_restored["RFdecon_properties"][
            "gid_leaf_damping_factor"
        ] == pytest.approx(100.0)
        assert np.allclose(np.asarray(rf_changed.data), np.asarray(rf_restored.data))
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


@pytest.mark.parametrize(
    "alg,metadata_key,replacement",
    [
        (
            "LeastSquares",
            "damping_factor",
            ("damping_factor 1.0", "damping_factor 0.123"),
        ),
        (
            "GeneralizedIterative",
            "maximum_iterations",
            ("maximum_iterations 100", "maximum_iterations 7"),
        ),
        (
            "FrequencyDomainGID",
            "maximum_iterations",
            ("maximum_iterations 100", "maximum_iterations 7"),
        ),
    ],
)
def test_RFdeconProcessor_pickle_uses_same_pf_when_pfpath_has_multiple_matches(
    tmp_path, alg, metadata_key, replacement
):
    pf1 = tmp_path / "pf1"
    pf2 = tmp_path / "pf2"
    pf1.mkdir()
    pf2.mkdir()
    if alg == "FrequencyDomainGID":
        pf_name = "FrequencyDomainGIDDecon.pf"
    elif alg == "GeneralizedIterative":
        pf_name = "TimeDomainGIDDecon.pf"
    else:
        pf_name = "RFdeconProcessor.pf"
    with open(f"data/pf/{pf_name}", encoding="utf-8") as fp:
        text = fp.read()
    (pf1 / pf_name).write_text(text)
    (pf2 / pf_name).write_text(text.replace(replacement[0], replacement[1], 1))
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = f"{pf1}:{pf2}"
    try:
        processor = RFdeconProcessor(alg=alg, pf=pf_name)
        original_value = processor.md[metadata_key]
        payload = pickle.dumps(processor)
        os.environ.pop("PFPATH", None)
        restored = pickle.loads(payload)
        assert restored.md[metadata_key] == original_value
        assert dict(restored.md) == dict(processor.md)
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdecon():
    """
    Test program for RFdecon function.

    This function tests that RFdecon behaves correctly in the normal mode
    of operation where the input is a waveform segment that contains
    all the data required for the RF forms of decon.   That means we
    extract signal and noise from components.  Some algorithms also
    need to extract data from a preevent noise window.  That is tested
    independently here.
    """
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        # note this definition of 3000 samples at 20 sps and setting t0 to
        # -35 s must be consistent with data window parameters in the
        # RFdeconProcessor.pf file stored data/pf.
        seis0 = get_live_seismogram(3000, 20.0)
        seis0.t0 = -35.0
        # this is a list of algorithms supported by the RFdecon function
        # They can be enabled by a parameter on the function or by
        # passing an instance of the engine.  We test both below
        alglist = [
            "LeastSquares",
            "TimeDomainLeastSquares",
            "WaterLevel",
            "MultiTaperPowerSpecDiv",
            "MultiTaperPowerXcor",
        ]
        # first test case where the operator is instantiated on each call
        # to RFdecon
        for alg in alglist:
            d = Seismogram(seis0)
            # first verify it works without returning actual and ideal wavelets
            d_decon = RFdecon(d, alg=alg, pf="RFdeconProcessor.pf")
            assert d_decon.live
            print(alg, d_decon.npts)

        # repeat the same loop as above but pass the engine as an argument
        # Main difference here is we try before and after running the engine
        # through pickle.  That simulates how dask/spark would handle this
        # if RFdecon is used in a map operator
        for alg in alglist:
            print("Testing RFdecon with alg=", alg)
            d = Seismogram(seis0)
            deconengine = RFdeconProcessor(alg=alg, pf="RFdeconProcessor.pf")
            d_decon = RFdecon(d, alg=alg, engine=deconengine)
            assert d_decon.live
            print_metadata(d_decon)
            d = Seismogram(seis0)
            engine2 = pickle.loads(pickle.dumps(deconengine))
            d_decon2 = RFdecon(d, alg=alg, engine=engine2)
            # d_decon2 = RFdecon(d, alg=alg, engine=deconengine)
            assert d_decon2.live
            assert np.isclose(d_decon.data, d_decon2.data).all()
        # test variant of passing prewindowed data instead of v
        for alg in alglist:
            deconengine = RFdeconProcessor(alg=alg, pf="RFdeconProcessor.pf")
            d = Seismogram(seis0)
            n = WindowData(d, -30.0, -5.0)
            n = ExtractComponent(n, 2)
            w = WindowData(d, deconengine.dwin.start, deconengine.dwin.end)
            w = ExtractComponent(w, 2)
            d_decon = RFdecon(
                d,
                alg=alg,
                engine=deconengine,
                noisedata=n.data,
                wavelet=w.data,
                wavelet_t0=w.t0,
            )
            assert d_decon.live
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdecon_enables_generalized_iterative():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = _make_noise_stable_gid_fixture()

        rf = RFdecon(seis0, alg="GeneralizedIterative", pf="TimeDomainGIDDecon.pf")

        assert rf.live
        assert rf.npts > 0
        assert np.isfinite(rf.data).all()
        assert rf.is_defined("RFdecon_properties")
        qc = rf["RFdecon_properties"]
        assert qc["algorithm"] == "GeneralizedIterative"
        assert qc["iteration_count"] > 0
        assert qc["deconvolution_type"] == DEFAULT_GID_DECONVOLUTION_TYPE
        assert qc["ns_gid_enabled"]
        assert qc["ns_gid_peak_sigma_threshold"] == pytest.approx(3.0)
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdecon_gid_qc_namespaces_leaf_metadata(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "cnr")

    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = addnoise(convolve_wavelet(truth, wavelet), nscale=1.0e-4, padlength=800)
    data["low_f_band_edge"] = 0.02
    data["high_f_band_edge"] = 2.0

    rf = RFdecon(data, alg="GeneralizedIterative", pf=str(pf))

    assert rf.live
    qc = rf["RFdecon_properties"]
    assert qc["shaping_wavelet_type"] == "ricker"
    assert qc["shaping_wavelet_frequency"] == pytest.approx(0.125)
    assert qc["gid_leaf_shaping_wavelet_type"] == "butterworth"
    assert qc["gid_leaf_damping_factor"] == pytest.approx(1.0)
    assert "damping_factor" not in qc
    assert not qc["gid_leaf_parameters_changed"]


@pytest.mark.parametrize("alg", ["GeneralizedIterative", "FrequencyDomainGID"])
def test_RFdeconProcessor_gid_default_pf_routes_to_gid_parameter_file(alg):
    os.environ["PFPATH"] = "./data/pf"
    try:
        processor = RFdeconProcessor(alg=alg)
        assert processor.is_3c_engine
        assert processor.dwin.start <= processor.processor.deconvolution_window_start()
    finally:
        os.environ.pop("PFPATH", None)


def test_RFdecon_generalized_iterative_accepts_external_wavelet():
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = _make_noise_stable_gid_fixture()
        wavelet = make_simulation_wavelet()

        rf = RFdecon(
            seis0,
            alg="GeneralizedIterative",
            pf="TimeDomainGIDDecon.pf",
            wavelet=wavelet,
        )

        assert rf.live
        assert rf.npts > 0
        assert np.isfinite(rf.data).all()
        assert rf.is_defined("RFdecon_properties")
        qc = rf["RFdecon_properties"]
        assert qc["iteration_count"] > 0
        assert "prediction_error" not in qc
        assert qc["deconvolution_type"] == DEFAULT_GID_DECONVOLUTION_TYPE
        assert "deconvolution_data_window_start" in qc
        assert "target_sample_interval" in qc
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdecon_scalar_vector_wavelet_t0_matches_timeseries_and_zero_lag():
    """A bare scalar source with t0 must be identical to its TimeSeries form."""
    data = _make_noise_stable_gid_fixture()
    wavelet = make_simulation_wavelet()
    with _test_pfpath():
        from_timeseries = RFdecon(
            Seismogram(data),
            alg="WaterLevel",
            pf="RFdeconProcessor.pf",
            wavelet=wavelet,
        )
        from_vector = RFdecon(
            Seismogram(data),
            alg="WaterLevel",
            pf="RFdeconProcessor.pf",
            wavelet=np.asarray(wavelet.data),
            wavelet_t0=wavelet.t0,
        )

    assert from_timeseries.live
    assert from_vector.live
    assert np.allclose(
        np.asarray(from_vector.data), np.asarray(from_timeseries.data), atol=1.0e-12
    )
    direct_index = int(np.argmax(np.abs(np.asarray(from_vector.data[2]))))
    assert abs(from_vector.time(direct_index)) <= 2.0 * from_vector.dt


@pytest.mark.parametrize(
    ("alg", "pf", "wrapper", "qc_key"),
    [
        (
            "TimeDomainGID",
            "TimeDomainGIDDecon.pf",
            TimeDomainGIDRFDecon,
            "TimeDomainGIDDecon_properties",
        ),
        (
            "FrequencyDomainGID",
            "FrequencyDomainGIDDecon.pf",
            FrequencyDomainGIDRFDecon,
            "FrequencyDomainGIDDecon_properties",
        ),
    ],
)
def test_gid_public_wrapper_vector_wavelet_t0_matches_timeseries_and_zero_lag(
    alg, pf, wrapper, qc_key
):
    """Both public GID wrappers must preserve a vector's explicit origin."""
    data = _make_noise_stable_gid_fixture()
    wavelet = make_simulation_wavelet()
    common = {
        "signal_window": TimeWindow(-8.0, 20.0),
        "noise_window": TimeWindow(-35.0, -5.0),
    }
    with _test_pfpath():
        timeseries_engine = make_gid_engine(alg=alg, pf=pf)
        vector_engine = make_gid_engine(alg=alg, pf=pf)
        from_timeseries = wrapper(
            Seismogram(data),
            timeseries_engine,
            external_wavelet=wavelet,
            **common,
        )
        from_vector = wrapper(
            Seismogram(data),
            vector_engine,
            external_wavelet=np.asarray(wavelet.data),
            wavelet_t0=wavelet.t0,
            **common,
        )

    assert from_timeseries.live
    assert from_vector.live
    assert np.allclose(
        np.asarray(from_vector.data), np.asarray(from_timeseries.data), atol=1.0e-11
    )
    assert from_vector[qc_key]["gid_wavelet_t0"] == pytest.approx(wavelet.t0)
    direct_index = int(np.argmax(np.abs(np.asarray(from_vector.data[2]))))
    assert abs(from_vector.time(direct_index)) <= 2.0 * from_vector.dt


def test_gid_public_wrapper_vector_wavelet_t0_validation_contract():
    data = _make_noise_stable_gid_fixture()
    wavelet = make_simulation_wavelet()
    with _test_pfpath():
        engine = make_gid_engine(alg="TimeDomainGID", pf="TimeDomainGIDDecon.pf")
        bad = np.asarray(wavelet.data).copy()
        bad[2] = np.nan
        rejected = TimeDomainGIDRFDecon(
            Seismogram(data),
            engine,
            signal_window=TimeWindow(-8.0, 20.0),
            noise_window=TimeWindow(-35.0, -5.0),
            external_wavelet=bad,
            wavelet_t0=wavelet.t0,
        )
    assert rejected.dead()
    assert rejected.elog.size() > 0
    assert not engine.external_wavelet_is_loaded()


@pytest.mark.parametrize(
    "alg,pf",
    [
        ("GeneralizedIterative", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdecon_gid_accepts_raw_vector_wavelet_and_noise(alg, pf):
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = _make_noise_stable_gid_fixture()
        wavelet = make_simulation_wavelet()
        processor = RFdeconProcessor(alg=alg, pf=pf)
        noise = WindowData(seis0, processor.nwin.start, processor.nwin.end)
        noise = ExtractComponent(noise, 2)

        rf = RFdecon(
            seis0,
            alg=alg,
            pf=pf,
            wavelet=np.asarray(wavelet.data),
            wavelet_t0=wavelet.t0,
            noisedata=np.asarray(noise.data),
        )

        assert rf.live
        assert rf.npts > 0
        assert np.isfinite(rf.data).all()
        assert rf.is_defined("RFdecon_properties")
        assert rf["RFdecon_properties"]["iteration_count"] > 0
        assert rf["RFdecon_properties"]["gid_wavelet_t0"] == pytest.approx(wavelet.t0)
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


def test_RFdecon_preserves_preconfigured_gid_external_wavelet_when_omitted(tmp_path):
    os.environ["PFPATH"] = "./data/pf"
    try:
        pf = _gid_pf_with_mode(tmp_path, "ns_gid")
        seis0 = _make_noise_stable_gid_fixture()
        wavelet = make_simulation_wavelet()
        processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))

        rf_external = RFdecon(
            Seismogram(seis0),
            alg="GeneralizedIterative",
            engine=processor,
            wavelet=wavelet,
        )
        assert rf_external.live
        assert rf_external["RFdecon_properties"]["ns_gid_external_wavelet_used"]

        rf_preserved = RFdecon(
            Seismogram(seis0), alg="GeneralizedIterative", engine=processor
        )
        assert rf_preserved.live
        assert rf_preserved["RFdecon_properties"]["ns_gid_external_wavelet_used"]
        assert np.allclose(np.asarray(rf_external.data), np.asarray(rf_preserved.data))

        processor.clear_external_wavelet()
        rf_internal = RFdecon(
            Seismogram(seis0), alg="GeneralizedIterative", engine=processor
        )
        assert rf_internal.live
        assert not rf_internal["RFdecon_properties"]["ns_gid_external_wavelet_used"]
    finally:
        os.environ.pop("PFPATH", None)


def test_RFdeconProcessor_apply_3c_reports_failed_gid_load():
    os.environ["PFPATH"] = "./data/pf"
    try:
        processor = RFdeconProcessor(
            alg="GeneralizedIterative", pf="TimeDomainGIDDecon.pf"
        )
        bad_data = get_live_seismogram(3000, 20.0)
        bad_data.t0 = 1000.0

        with pytest.raises(MsPASSError, match="could not be loaded"):
            processor.apply_3c(Seismogram(bad_data))
    finally:
        os.environ.pop("PFPATH", None)


def test_RFdecon_error_handlers():
    """
    This test function tests error handlers for RFdecon function.
    Key things to test are not dependent upon the algorithm so we don't
    need a loop of algorithm names like the tests above.   Most errors
    just kill the return but the content can be variable.  All the possible
    variations in what would be posted to elog are too difficult to cover
    so we only test generic handling as kills.
    """
    old_pfpath = os.environ.get("PFPATH")
    os.environ["PFPATH"] = "./data/pf"
    try:
        # this starting point will work with defaults. We dither copies of it
        # to test error handling of common issues
        seis0 = get_live_seismogram(3000, 20.0)
        seis0.t0 = -35.0
        # which algorithm we used doesn't matter here - use defaults
        engine = RFdeconProcessor()
        # first a simple type test of arg0
        with pytest.raises(TypeError, match="RFdecon:  arg0 is of type="):
            foo = RFdecon("badarg0")
        # test handling dead datum
        d = Seismogram(seis0)
        d.kill()
        dret = RFdecon(d)
        assert dret.dead()
        # loose test for returning copy
        assert dret.t0 == d.t0
        assert dret.npts == d.npts
        # test error in data window
        # done here by dithering t0
        d = Seismogram(seis0)
        d.t0 += 1000.0
        dret = RFdecon(d)
        assert dret.dead()
        assert dret.elog.size() > 0
        # slight variant with invalid noise window but valid data window
        # requires an algorithm that needs a noise window so use multitaper decon
        d = Seismogram(seis0)
        # assumes default data window start is -5
        d.t0 = -1.0
        dret = RFdecon(d, alg="MultiTaperPowerXcor")
        assert dret.dead()
        assert dret.elog.size() > 0
        # minor variant passing engine
        engine = RFdeconProcessor(alg="MultiTaperPowerXcor")
        dret = RFdecon(d, engine=engine)
        assert dret.dead()
        assert dret.elog.size() > 0
    finally:
        if old_pfpath is None:
            os.environ.pop("PFPATH", None)
        else:
            os.environ["PFPATH"] = old_pfpath


@pytest.mark.parametrize(
    "legacy_alg",
    ["MultiTaperXcor", "MultiTaperSpecDiv"],
)
def test_RFdeconProcessor_multitaper_legacy_names_warn(legacy_alg):
    os.environ["PFPATH"] = "./data/pf"
    try:
        with pytest.warns(DeprecationWarning, match="deprecated compatibility"):
            RFdeconProcessor(alg=legacy_alg)
    finally:
        os.environ.pop("PFPATH", None)


@pytest.mark.parametrize(
    "preferred_alg,legacy_alg",
    [
        ("MultiTaperPowerXcor", "MultiTaperXcor"),
        ("MultiTaperPowerSpecDiv", "MultiTaperSpecDiv"),
    ],
)
def test_RFdeconProcessor_multitaper_legacy_names_match_preferred_output(
    preferred_alg, legacy_alg
):
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = get_live_seismogram()
        preferred = RFdeconProcessor(alg=preferred_alg)
        preferred.loaddata(Seismogram(seis0))
        preferred.loadwavelet(Seismogram(seis0))
        preferred.loadnoise(Seismogram(seis0))
        preferred_result = np.asarray(preferred.apply(), dtype=np.float64)

        with pytest.warns(DeprecationWarning, match="deprecated compatibility"):
            legacy = RFdeconProcessor(alg=legacy_alg)
        legacy.loaddata(Seismogram(seis0))
        legacy.loadwavelet(Seismogram(seis0))
        legacy.loadnoise(Seismogram(seis0))
        legacy_result = np.asarray(legacy.apply(), dtype=np.float64)

        assert np.allclose(preferred_result, legacy_result)
    finally:
        os.environ.pop("PFPATH", None)


@pytest.mark.parametrize(
    "preferred_alg,malformed_text,expected_message",
    [
        (
            "MultiTaperPowerXcor",
            """MultiTaperPowerXcor &Arr{
damping_factor -1.0
shaping_wavelet_dt 0.05
shaping_wavelet_type none
target_sample_interval 0.05
operator_nfft 1024
time_bandwidth_product 2.5
number_tapers 4
deconvolution_data_window_start -5.0
deconvolution_data_window_end 30.0
noise_window_start -35.0
noise_window_end -5.0
}
""",
            "damping_factor must be positive",
        ),
        (
            "MultiTaperPowerSpecDiv",
            """MultiTaperPowerSpecDiv &Arr{
damping_factor -1.0
shaping_wavelet_dt 0.05
shaping_wavelet_type none
target_sample_interval 0.05
operator_nfft 1024
time_bandwidth_product 2.5
number_tapers 4
deconvolution_data_window_start -5.0
deconvolution_data_window_end 30.0
noise_window_start -35.0
noise_window_end -5.0
}
""",
            "damping_factor must be positive",
        ),
        (
            "MultiTaperPowerXcor",
            "MultiTaperPowerXcor 5\n",
            "defined but is not an &Arr",
        ),
        (
            "MultiTaperPowerSpecDiv",
            "MultiTaperPowerSpecDiv 5\n",
            "defined but is not an &Arr",
        ),
        (
            "MultiTaperPowerXcor",
            """MultiTaperPowerXcor &Tbl{
bad
}
""",
            "defined but is not an &Arr",
        ),
        (
            "MultiTaperPowerSpecDiv",
            """MultiTaperPowerSpecDiv &Tbl{
bad
}
""",
            "defined but is not an &Arr",
        ),
    ],
)
def test_RFdeconProcessor_malformed_preferred_multitaper_branch_does_not_fallback(
    tmp_path, preferred_alg, malformed_text, expected_message
):
    with open("data/pf/RFdeconProcessor.pf", encoding="utf-8") as fp:
        pf_text = fp.read()
    pf_text += malformed_text
    pf = tmp_path / "RFdeconProcessor_bad_preferred.pf"
    pf.write_text(pf_text)

    with pytest.raises(MsPASSError, match=expected_message) as excinfo:
        RFdeconProcessor(alg=preferred_alg, pf=str(pf))
    assert excinfo.value.severity == ErrorSeverity.Fatal


@pytest.mark.parametrize(
    "alg,pf",
    [
        ("LeastSquares", "RFdeconProcessor.pf"),
        ("TimeDomainLeastSquares", "RFdeconProcessor.pf"),
        ("WaterLevel", "RFdeconProcessor.pf"),
        ("MultiTaperPowerSpecDiv", "RFdeconProcessor.pf"),
        ("MultiTaperPowerXcor", "RFdeconProcessor.pf"),
        ("GeneralizedIterative", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdecon_invalid_configured_windows_return_dead_without_qc(alg, pf):
    os.environ["PFPATH"] = "./data/pf"
    try:
        seis0 = get_live_seismogram(3000, 20.0)
        seis0.t0 = 1000.0

        result = RFdecon(Seismogram(seis0), alg=alg, pf=pf)

        assert result.dead(), alg
        assert result.elog.size() > 0, alg
        assert not result.is_defined("RFdecon_properties"), alg
    finally:
        os.environ.pop("PFPATH", None)


def test_RFdeconProcessor_apply_3c_uses_loaded_external_wavelet(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "ns_gid")

    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = convolve_wavelet(truth, wavelet)
    data = addnoise(data, nscale=1.0e-4, padlength=800)
    data["low_f_band_edge"] = 0.02
    data["high_f_band_edge"] = 2.0

    processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    processor.loadnoise(data, dtype="Seismogram", component=2, window=True)
    state = processor.__getstate__()
    assert "processor" in state
    assert "_pf_text" not in state
    assert "wvector" not in state
    assert "wtimeseries" not in state
    assert "nvector" not in state
    assert "ntimeseries" not in state

    payload = cloudpickle.dumps(processor)
    old_pfpath = os.environ.get("PFPATH")
    os.environ.pop("PFPATH", None)
    try:
        restored = cloudpickle.loads(payload)
    finally:
        if old_pfpath is not None:
            os.environ["PFPATH"] = old_pfpath
    result = processor.apply_3c(data)
    restored_result = restored.apply_3c(Seismogram(data))

    assert result.live
    assert restored_result.live
    assert np.allclose(np.asarray(result.data), np.asarray(restored_result.data))
    qc = dict(processor.processor.QCMetrics())
    assert qc["ns_gid_enabled"]
    assert qc["ns_gid_external_wavelet_used"]


def test_RFdeconProcessor_apply_3c_external_wavelet_is_dask_serializable(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "ns_gid")

    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = convolve_wavelet(truth, wavelet)
    data = addnoise(data, nscale=1.0e-4, padlength=800)
    data["low_f_band_edge"] = 0.02
    data["high_f_band_edge"] = 2.0

    processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    processor.loadnoise(data, dtype="Seismogram", component=2, window=True)
    old_pfpath = os.environ.get("PFPATH")
    os.environ.pop("PFPATH", None)
    try:
        restored_dask = _distributed_roundtrip(processor)
    finally:
        if old_pfpath is not None:
            os.environ["PFPATH"] = old_pfpath
    result = processor.apply_3c(data)
    restored_dask_result = restored_dask.apply_3c(Seismogram(data))

    assert result.live
    assert restored_dask_result.live
    assert np.allclose(np.asarray(result.data), np.asarray(restored_dask_result.data))


def test_RFdeconProcessor_clear_external_state_drops_pickle_payload(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "ns_gid")

    processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))
    baseline_size = len(pickle.dumps(processor))

    large_wavelet = TimeSeries(50000)
    large_wavelet.set_t0(-10.0)
    large_wavelet.set_dt(0.05)
    large_wavelet.set_live()
    for i in range(large_wavelet.npts):
        large_wavelet.data[i] = np.sin(0.01 * i)
    processor.loadwavelet(large_wavelet, dtype="TimeSeries")
    loaded_wavelet_size = len(pickle.dumps(processor))
    assert loaded_wavelet_size > baseline_size + 100000

    processor.clear_external_wavelet()
    cleared_wavelet_size = len(pickle.dumps(processor))
    assert cleared_wavelet_size < baseline_size * 2

    large_noise = TimeSeries(50000)
    large_noise.set_t0(-35.0)
    large_noise.set_dt(0.05)
    large_noise.set_live()
    for i in range(large_noise.npts):
        large_noise.data[i] = 0.01 * np.cos(0.02 * i)
    processor.loadnoise(large_noise, dtype="TimeSeries")
    loaded_noise_size = len(pickle.dumps(processor))
    assert loaded_noise_size > baseline_size + 100000

    processor.clear_external_noise()
    cleared_noise_size = len(pickle.dumps(processor))
    assert cleared_noise_size < baseline_size * 2


def test_RFdeconProcessor_clear_external_methods_are_gid_only():
    os.environ["PFPATH"] = "./data/pf"
    try:
        processor = RFdeconProcessor(alg="LeastSquares")
        seis_data = get_live_seismogram()
        processor.loaddata(seis_data)
        processor.loadwavelet(seis_data)
        with pytest.raises(RuntimeError, match="only valid for GID"):
            processor.clear_external_wavelet()
        with pytest.raises(RuntimeError, match="only valid for GID"):
            processor.clear_external_noise()
        assert hasattr(processor, "wvector")
    finally:
        os.environ.pop("PFPATH", None)


@pytest.mark.parametrize(
    ("alg", "pf"),
    [
        ("GeneralizedIterative", "TimeDomainGIDDecon.pf"),
        ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf"),
    ],
)
def test_RFdeconProcessor_gid_loadwavelet_is_transactional(alg, pf):
    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = addnoise(convolve_wavelet(truth, wavelet), nscale=1.0e-4, padlength=800)

    with _test_pfpath():
        processor = RFdeconProcessor(alg=alg, pf=pf)
    close_dt_wavelet = TimeSeries(1)
    close_dt_wavelet.set_t0(0.0)
    close_dt_wavelet.set_dt(0.0500005)
    close_dt_wavelet.set_live()
    close_dt_wavelet.data[0] = 1.0
    processor.loadwavelet(close_dt_wavelet, dtype="TimeSeries")
    assert processor.processor.external_wavelet_is_loaded()
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    first = processor.apply_3c(Seismogram(data))
    assert first.live
    assert dict(processor.processor.QCMetrics())["ns_gid_external_wavelet_used"]
    cached_samples = np.asarray(processor.wtimeseries.data).copy()

    bad_wavelets = []
    dead = TimeSeries(wavelet)
    dead.kill()
    bad_wavelets.append(dead)
    empty = TimeSeries()
    empty.set_live()
    bad_wavelets.append(empty)
    for attribute, value in (
        ("dt", wavelet.dt * 2.0),
        ("dt", float("nan")),
        ("dt", float("inf")),
        ("t0", float("nan")),
        ("t0", float("inf")),
    ):
        bad = TimeSeries(wavelet)
        if attribute == "dt":
            bad.set_dt(value)
        else:
            bad.set_t0(value)
        bad_wavelets.append(bad)
    for value in (float("nan"), float("inf")):
        bad = TimeSeries(wavelet)
        bad.data[0] = value
        bad_wavelets.append(bad)

    for bad_wavelet in bad_wavelets:
        with pytest.raises(MsPASSError):
            processor.loadwavelet(bad_wavelet, dtype="TimeSeries")
        assert np.array_equal(np.asarray(processor.wtimeseries.data), cached_samples)
        second = processor.apply_3c(Seismogram(data))
        assert second.live
        qc = dict(processor.processor.QCMetrics())
        assert qc["ns_gid_external_wavelet_used"]
        assert qc["gid_wavelet_t0"] == pytest.approx(wavelet.t0)
        assert np.array_equal(np.asarray(first.data), np.asarray(second.data))

    # Direct processor loading has no datum context, so both coordinates are
    # intrinsically valid.  Restore the good source before testing RFdecon's
    # datum-aware transactional preflight.
    context_only_cases = []
    wrong_tref = TimeSeries(wavelet)
    wrong_tref.tref = TimeReferenceType.UTC
    context_only_cases.append(wrong_tref)
    off_grid = TimeSeries(wavelet)
    off_grid.set_t0(wavelet.t0 + 0.25 * wavelet.dt)
    context_only_cases.append(off_grid)
    for candidate in context_only_cases:
        processor.loadwavelet(candidate, dtype="TimeSeries")
        assert processor.processor.external_wavelet_is_loaded()
    processor.loadwavelet(wavelet, dtype="TimeSeries")

    for candidate in context_only_cases:
        bad_call = RFdecon(Seismogram(data), engine=processor, wavelet=candidate)
        assert bad_call.dead()
        assert np.array_equal(np.asarray(processor.wtimeseries.data), cached_samples)
        recovered = processor.apply_3c(Seismogram(data))
        assert recovered.live
        assert dict(processor.processor.QCMetrics())["ns_gid_external_wavelet_used"]
        assert np.array_equal(np.asarray(first.data), np.asarray(recovered.data))

    utc_epoch = 1.7e9
    utc_data = Seismogram(data)
    utc_data.set_t0(utc_data.t0 + utc_epoch)
    utc_data.tref = TimeReferenceType.UTC
    utc_wavelet = TimeSeries(wavelet)
    utc_wavelet.set_t0(utc_wavelet.t0 + utc_epoch)
    utc_wavelet.tref = TimeReferenceType.UTC
    utc_result = RFdecon(utc_data, engine=processor, wavelet=utc_wavelet)
    assert utc_result.dead()
    assert utc_result.elog.size() > 0
    assert "ator(P-arrival epoch)" in utc_result.elog.get_error_log()[-1].message
    assert np.array_equal(np.asarray(processor.wtimeseries.data), cached_samples)
    recovered = processor.apply_3c(Seismogram(data))
    assert recovered.live
    assert np.array_equal(np.asarray(first.data), np.asarray(recovered.data))


def test_RFdeconProcessor_gid_loadnoise_timeseries_and_clear(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "ns_gid")

    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = addnoise(convolve_wavelet(truth, wavelet), nscale=1.0e-4, padlength=800)
    noise = TimeSeries(wavelet)
    for i in range(noise.npts):
        noise.data[i] = 0.01 * np.sin(0.17 * i)

    processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    processor.loadnoise(noise, dtype="TimeSeries", window=False)
    external = processor.apply_3c(Seismogram(data))
    assert external.live
    assert dict(processor.processor.QCMetrics())["ns_gid_external_noise_used"]

    bad_noise = TimeSeries(noise)
    bad_noise.set_dt(noise.dt * 2.0)
    with pytest.raises(MsPASSError, match="target_sample_interval"):
        processor.loadnoise(bad_noise, dtype="TimeSeries", window=False)
    recovered = processor.apply_3c(Seismogram(data))
    assert recovered.live
    assert dict(processor.processor.QCMetrics())["ns_gid_external_noise_used"]

    processor.clear_external_noise()
    internal = processor.apply_3c(Seismogram(data))
    assert internal.live
    assert not dict(processor.processor.QCMetrics())["ns_gid_external_noise_used"]


def test_RFdeconProcessor_gid_getstate_does_not_invalidate_processed_state(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "ns_gid")

    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = addnoise(convolve_wavelet(truth, wavelet), nscale=1.0e-4, padlength=800)

    processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    processor.loadnoise(data, dtype="Seismogram", component=2, window=True)
    result = processor.apply_3c(data)
    assert result.live
    assert dict(processor.processor.QCMetrics())["gid_processed"]
    actual_before = processor.processor.actual_output()

    cloudpickle.dumps(processor)

    assert dict(processor.processor.QCMetrics())["gid_processed"]
    actual_after = processor.processor.actual_output()
    assert np.allclose(np.asarray(actual_before.data), np.asarray(actual_after.data))


def test_RFdeconProcessor_gid_dask_roundtrip_does_not_invalidate_state(tmp_path):
    pf = _gid_pf_with_mode(tmp_path, "ns_gid")

    wavelet = make_simulation_wavelet()
    truth = make_impulse_data()
    data = addnoise(convolve_wavelet(truth, wavelet), nscale=1.0e-4, padlength=800)

    processor = RFdeconProcessor(alg="GeneralizedIterative", pf=str(pf))
    processor.loadwavelet(wavelet, dtype="TimeSeries")
    processor.loadnoise(data, dtype="Seismogram", component=2, window=True)
    result = processor.apply_3c(data)
    assert result.live
    assert dict(processor.processor.QCMetrics())["gid_processed"]
    actual_before = processor.processor.actual_output()

    _distributed_roundtrip(processor)

    assert dict(processor.processor.QCMetrics())["gid_processed"]
    actual_after = processor.processor.actual_output()
    assert np.allclose(np.asarray(actual_before.data), np.asarray(actual_after.data))


_FRACTIONAL_WINDOWS = {
    "signal_window": TimeWindow(-8.0, 20.0),
    "noise_window": TimeWindow(-35.0, -5.0),
}
_FRACTIONAL_APPROACHES = [
    ("TimeDomainGID", "TimeDomainGIDDecon.pf", TimeDomainGIDRFDecon),
    ("FrequencyDomainGID", "FrequencyDomainGIDDecon.pf", FrequencyDomainGIDRFDecon),
]
_FRACTIONAL_WRAPPERS = [
    (*row[:2], wrapper)
    for row in _FRACTIONAL_APPROACHES
    for wrapper in (row[2], RFdecon)
]


def _fractional_fixture(offset):
    datum = _make_noise_stable_gid_fixture()
    datum.set_t0(datum.t0 + offset)
    source = ExtractComponent(WindowData(datum, -5.0, 20.0), 2)
    assert datum.live and source.live
    assert abs(source.t0 - (-5.0 + offset)) < 1e-10
    return datum, source


def _fractional_build(algorithm, pf, wrapper):
    if wrapper is RFdecon:
        processor = RFdeconProcessor(alg=algorithm, pf=pf)
        return processor, processor.processor
    engine = make_gid_engine(alg=algorithm, pf=pf)
    return engine, engine


def _fractional_decon(wrapper, data, engine, wavelet=None):
    datum = Seismogram(data)
    if wrapper is RFdecon:
        return RFdecon(datum, engine=engine, wavelet=wavelet)
    return wrapper(datum, engine, external_wavelet=wavelet, **_FRACTIONAL_WINDOWS)


@pytest.mark.parametrize("algorithm,pf,wrapper", _FRACTIONAL_WRAPPERS)
def test_aligned_fractional_external_wavelet_matches_native(algorithm, pf, wrapper):
    datum, source = _fractional_fixture(-0.017 if wrapper is RFdecon else 0.017)
    with _test_pfpath():
        wrapped, _ = _fractional_build(algorithm, pf, wrapper)
        native = make_gid_engine(alg=algorithm, pf=pf)
        native.loadwavelet(source)
        signal = (
            wrapped._gid_signal_window()
            if wrapper is RFdecon
            else _FRACTIONAL_WINDOWS["signal_window"]
        )
        noise = (
            wrapped.nwin if wrapper is RFdecon else _FRACTIONAL_WINDOWS["noise_window"]
        )
        assert native.load(Seismogram(datum), signal, noise) == 0
        native.process()
        reference = native.getresult()
        result = _fractional_decon(wrapper, datum, wrapped, source)
    assert reference.live and result.live, [
        e.message for e in result.elog.get_error_log()
    ]
    np.testing.assert_array_equal(np.asarray(result.data), np.asarray(reference.data))
    assert result.t0 == reference.t0
    assert result.dt == reference.dt
    assert result.npts == reference.npts
    assert abs(result.t0 - round(result.t0 / result.dt) * result.dt) > 1e-3


@pytest.mark.parametrize("algorithm,pf,wrapper", _FRACTIONAL_WRAPPERS)
def test_rejected_fractional_external_wavelet_does_not_change_engine(
    algorithm, pf, wrapper
):
    datum, source = _fractional_fixture(-0.017)
    with _test_pfpath():
        engine, native = _fractional_build(algorithm, pf, wrapper)
        bad = []
        off_grid = TimeSeries(source)
        off_grid.set_t0(source.t0 + 0.25 * datum.dt)
        bad.append((off_grid, "wavelet start"))
        wrong_dt = TimeSeries(source)
        wrong_dt.set_dt(source.dt * 2)
        bad.append((wrong_dt, "dt does not match"))
        bad_end = TimeSeries(source)
        bad_end.set_dt(source.dt + 5e-7)
        bad.append((bad_end, "wavelet endpoint"))
        # The endpoint itself lands on the grid, one sample past the
        # position implied by npts.  A close nominal dt alone is insufficient.
        drift = TimeSeries(100_001)
        drift.set_live()
        drift.set_t0(source.t0)
        drift.set_dt(source.dt * (1.0 + 1.0e-5))
        drift.tref = source.tref
        bad.append((drift, "endpoint does not match its sample count"))
        too_far = TimeSeries(source)
        too_far.set_t0(source.t0 + (2**31 + 10) * datum.dt)
        bad.append((too_far, "signed-int grid limit"))
        utc = TimeSeries(source)
        utc.tref = TimeReferenceType.UTC
        bad.append((utc, "TimeReferenceType"))

        for invalid, match in bad:
            rejected = _fractional_decon(wrapper, datum, engine, invalid)
            assert rejected.dead()
            assert any(match in e.message for e in rejected.elog.get_error_log())
            assert not native.external_wavelet_is_loaded()
            if wrapper is RFdecon:
                assert not hasattr(engine, "wvector")

        original = _fractional_decon(wrapper, datum, engine, source)
        assert original.live
        for invalid, match in bad:
            rejected = _fractional_decon(wrapper, datum, engine, invalid)
            assert rejected.dead()
            assert any(match in e.message for e in rejected.elog.get_error_log())
            assert native.external_wavelet_is_loaded()
        # Each rejection kept the native source loaded. One final replay
        # checks that the source values and effective engine state survived.
        again = _fractional_decon(wrapper, datum, engine)
        assert again.live
        np.testing.assert_array_equal(again.data, original.data)


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_frequency_gid_raw_inverse_recovers_resolution_kernel(mode):
    data = _make_noise_stable_gid_fixture()
    with _test_pfpath():
        processor = RFdeconProcessor(
            alg="FrequencyDomainGID",
            pf=_gid_default_pf("FrequencyDomainGID"),
            gid_mode=mode,
        )
        result = processor.apply_3c(Seismogram(data))
    assert result.live
    qc = dict(processor.processor.QCMetrics())
    inverse = processor.inverse_filter()
    actual = processor.actual_output()
    assert inverse.npts == actual.npts == qc["gid_inverse_operator_nfft"]
    assert inverse.t0 == 0.0

    # Rebuild this fixture's local L source on the padded analysis grid.
    start = data.sample_number(qc["gid_wavelet_t0"])
    offset = round((qc["gid_wavelet_t0"] - qc["gid_analysis_t0"]) / data.dt)
    count = qc["gid_wavelet_samples"]
    assert 0 <= offset <= qc["gid_analysis_samples"] - count
    source = np.zeros(inverse.npts)
    source[offset : offset + count] = np.asarray(data.data)[2, start : start + count]
    raw = np.fft.irfft(np.fft.rfft(source) * np.fft.rfft(inverse.data))
    assert abs(raw[0]) == pytest.approx(qc["gid_leaf_raw_zero_lag_gain"])
    assert abs(raw[0]) * qc["gid_inverse_domain_amplitude_scale"] == pytest.approx(1.0)
    zero = actual.sample_number(0.0)
    assert zero == inverse.npts // 2
    centered = np.roll(raw, zero) / np.linalg.norm(raw)
    np.testing.assert_allclose(centered, actual.data, rtol=1e-10, atol=1e-12)


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_frequency_gid_equivalent_external_noise_power(mode):
    from mspasspy.ccore.seismic import PowerSpectrum

    data = _make_noise_stable_gid_fixture()
    # Keep the noise penalty above the regularization floor in some bins.
    pre = data.t0 + data.dt * np.arange(data.npts) < -5.0
    longitudinal = np.asarray(data.data)[2]
    amplitude = 0.02 * np.max(np.abs(longitudinal))
    longitudinal[pre] = amplitude * np.sin(0.13 * np.flatnonzero(pre))
    with _test_pfpath():
        processor = RFdeconProcessor(
            alg="FrequencyDomainGID",
            pf=_gid_default_pf("FrequencyDomainGID"),
            gid_mode=mode,
        )
        reference = RFdecon(Seismogram(data), engine=processor)
        assert reference.live
        qc = reference["RFdecon_properties"]
        nfft = qc["gid_inverse_operator_nfft"]
        first = data.sample_number(processor.nwin.start)
        count = qc["gid_noise_samples_used"]
        noise = np.asarray(data.data)[2, first : first + count]
        power = np.abs(np.fft.rfft(noise, nfft)) ** 2

        def spectrum(values):
            return PowerSpectrum(
                Metadata(),
                DoubleVector(values),
                1.0 / (nfft * data.dt),
                "FFT power",
                0.0,
                data.dt,
                count,
            )

        matched = RFdecon(Seismogram(data), engine=processor, noisedata=spectrum(power))
        doubled = RFdecon(
            Seismogram(data), engine=processor, noisedata=spectrum(2.0 * power)
        )
        assert doubled.live
        assert (
            doubled["RFdecon_properties"]["gid_leaf_raw_zero_lag_gain"]
            < qc["gid_leaf_raw_zero_lag_gain"] - 1e-8
        )
    assert matched.live
    external = matched["RFdecon_properties"]
    assert external["gid_external_noise_spectrum_used"]
    assert not qc["gid_external_noise_spectrum_used"]
    assert external["gid_noise_samples_used"] == count > 0
    assert external["gid_leaf_raw_zero_lag_gain"] == pytest.approx(
        qc["gid_leaf_raw_zero_lag_gain"], rel=1e-10
    )
    np.testing.assert_allclose(matched.data, reference.data, rtol=1e-9, atol=1e-11)
