"""Regression tests for source-aperture noise weighting in frequency-domain GID."""

from pathlib import Path
import re

import numpy as np
import pytest

from mspasspy.algorithms.FrequencyDomainGIDDecon import FrequencyDomainGIDRFDecon
from mspasspy.algorithms.RFdeconProcessor import (
    RFdecon,
    RFdeconProcessor,
    make_gid_pf_text,
)
from mspasspy.algorithms.window import WindowData
from mspasspy.ccore.algorithms.basic import TimeWindow
from mspasspy.ccore.algorithms.deconvolution import FrequencyDomainGIDDecon
from mspasspy.ccore.seismic import DoubleVector, PowerSpectrum
from mspasspy.ccore.utility import Metadata, MsPASSError, pfread

from test_TimeDomainGIDDecon import (
    _make_external_noise,
    _make_external_wavelet_3c_data,
    _replace_gid_deconvolution_type,
)


PF_DIRECTORY = Path(__file__).resolve().parents[3] / "data" / "pf"
NOISE_WINDOW = TimeWindow(-35.0, -5.0)
QC_KEY = "FrequencyDomainGIDDecon_properties"


def parameter_file(tmp_path, mode, estimator=None):
    source = (PF_DIRECTORY / "FrequencyDomainGIDDecon.pf").read_text()
    source = _replace_gid_deconvolution_type(
        source, "frequency_domain_gid_deconvolution", mode
    )
    source = re.sub(
        r"^[^\S\n]*ns_gid_noise_estimator[^\S\n]+\S+[^\S\n]*\n", "", source, flags=re.M
    )
    if estimator is not None:
        anchor = f"        deconvolution_type {mode}\n"
        assert anchor in source
        source = source.replace(
            anchor, f"{anchor}        ns_gid_noise_estimator {estimator}\n", 1
        )
    path = tmp_path / f"{mode}-{estimator}.pf"
    path.write_text(source)
    return pfread(str(path))


def run_gid(data, engine, wavelet=None, noise=None):
    result = FrequencyDomainGIDRFDecon(
        data,
        engine,
        noise_window=NOISE_WINDOW,
        external_wavelet=wavelet,
        external_noise=noise,
    )
    assert result.live, [err.message for err in result.elog.get_error_log()]
    return np.asarray(result.data).copy(), result[QC_KEY]


def assert_estimator(qc, name, samples, count):
    assert qc["ns_gid_noise_estimator_used"] == name
    assert qc["ns_gid_noise_segment_samples"] == samples
    assert qc["ns_gid_noise_segment_count"] == count


def reference_spectrum(samples, source_npts, starts, nfft, dt):
    length = min(len(samples), source_npts)
    segments = np.stack([samples[start : start + length] for start in starts])
    power = np.mean(np.abs(np.fft.rfft(segments, n=nfft, axis=1)) ** 2, axis=0)
    power *= source_npts / length
    return PowerSpectrum(
        Metadata(),
        DoubleVector(power.tolist()),
        1.0 / (nfft * dt),
        "source-aperture reference",
        0.0,
        dt,
        length,
    )


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_noise_estimator_defaults_to_periodogram(tmp_path, mode):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.01)
    default, default_qc = run_gid(
        data, FrequencyDomainGIDDecon(parameter_file(tmp_path, mode)), wavelet
    )
    explicit, explicit_qc = run_gid(
        data,
        FrequencyDomainGIDDecon(parameter_file(tmp_path, mode, "periodogram")),
        wavelet,
    )
    assert_estimator(default_qc, "periodogram", 601, 1)
    assert_estimator(explicit_qc, "periodogram", 601, 1)
    np.testing.assert_array_equal(default, explicit)


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
@pytest.mark.parametrize(
    "source_npts,external_length,starts",
    [
        # Internal noise length 601, with exactly five source lengths of span.
        (101, None, list(range(0, 501, 50))),
        # Indivisible tail span tests that both endpoints enter the estimate.
        (101, 347, [0, 49, 98, 147, 196, 246]),
        # A single 40-sample FFT has source-aperture scaling 101/40.
        (101, 40, [0]),
        # This aperture selects the short autocorrelation implementation.
        (11, 37, [0, 5, 10, 15, 20, 26]),
    ],
)
def test_wavelet_welch_matches_reference_spectrum(
    tmp_path, mode, source_npts, external_length, starts
):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.02)
    if source_npts == 11:
        wavelet = WindowData(wavelet, -0.25, 0.25)
    assert wavelet.npts == source_npts
    if external_length is None:
        noise = None
        windowed = WindowData(data, NOISE_WINDOW.start, NOISE_WINDOW.end)
        samples = np.asarray(windowed.data)[2]
    else:
        noise = _make_external_noise(npts=external_length, scale=5.0)
        samples = np.asarray(noise.data)
    pf = parameter_file(tmp_path, mode, "wavelet_welch")
    engine = FrequencyDomainGIDDecon(pf)
    got, got_qc = run_gid(data, engine, wavelet, noise)
    nfft = got_qc["gid_inverse_operator_nfft"]
    spectrum = reference_spectrum(samples, wavelet.npts, starts, nfft, data.dt)
    # Reuse the engine to check that switching provenance invalidates prior noise QC.
    expected, expected_qc = run_gid(data, engine, wavelet, spectrum)

    assert_estimator(
        got_qc, "wavelet_welch", min(len(samples), wavelet.npts), len(starts)
    )
    assert_estimator(expected_qc, "external_spectrum", 0, 0)
    if noise is None:
        engine.clear_external_noise()
        reset, reset_qc = run_gid(data, engine, wavelet)
        assert_estimator(reset_qc, "wavelet_welch", wavelet.npts, len(starts))
        np.testing.assert_array_equal(reset, got)
    for qc in (got_qc, expected_qc):
        assert qc["gid_noise_samples_loaded"] == qc["gid_noise_samples_used"] == 601
        assert not qc["gid_residual_external_noise_used"]
    raw_gain_key = "gid_leaf_raw_zero_lag_gain"
    np.testing.assert_allclose(
        got_qc[raw_gain_key], expected_qc[raw_gain_key], rtol=1e-10
    )
    np.testing.assert_allclose(got, expected, rtol=1e-9, atol=1e-10)
    noise_threshold = {
        "ns_gid": "ns_gid_peak_threshold",
        "group_sparse": "group_sparse_lambda_used",
    }[mode]
    assert got_qc[noise_threshold] == pytest.approx(
        expected_qc[noise_threshold], rel=1e-10
    )


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_wavelet_welch_repeated_noise_preserves_calibration(tmp_path, mode):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.02)
    one = _make_external_noise(npts=101)
    repeated = _make_external_noise(npts=301)
    for noise in (one, repeated):
        samples = 0.08 * np.sin(2 * np.pi * (np.arange(noise.npts) % 50) / 50)
        noise.data = DoubleVector(samples.tolist())
    legacy = FrequencyDomainGIDDecon(parameter_file(tmp_path, mode, "periodogram"))
    baseline, baseline_qc = run_gid(data, legacy, wavelet, one)
    _, legacy_repeated_qc = run_gid(data, legacy, wavelet, repeated)
    assert (
        abs(
            legacy_repeated_qc["gid_leaf_raw_zero_lag_gain"]
            - baseline_qc["gid_leaf_raw_zero_lag_gain"]
        )
        > 1e-4
    )
    welch = FrequencyDomainGIDDecon(parameter_file(tmp_path, mode, "wavelet_welch"))
    single, single_qc = run_gid(data, welch, wavelet, one)
    multiple, multiple_qc = run_gid(data, welch, wavelet, repeated)
    assert_estimator(single_qc, "wavelet_welch", 101, 1)
    assert_estimator(multiple_qc, "wavelet_welch", 101, 5)
    for qc in (single_qc, multiple_qc):
        assert qc["gid_leaf_raw_zero_lag_gain"] == pytest.approx(
            baseline_qc["gid_leaf_raw_zero_lag_gain"], rel=1e-10
        )
    np.testing.assert_allclose(single, baseline, rtol=1e-9, atol=1e-10)
    np.testing.assert_allclose(multiple, single, rtol=1e-9, atol=1e-10)


def test_invalid_noise_estimator_fails_at_construction(tmp_path):
    with pytest.raises(MsPASSError, match="ns_gid_noise_estimator"):
        FrequencyDomainGIDDecon(parameter_file(tmp_path, "ns_gid", "unknown"))


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_wavelet_welch_is_available_through_public_rfdecon(mode):
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.02)
    options = {"ns_gid_noise_estimator": "wavelet_welch"}
    # The MTZ preset must expose the same outer control as the short-window PF.
    RFdeconProcessor(
        alg="FrequencyDomainGID",
        deconvolution_type=mode,
        gid_parameters=options,
    )
    result = RFdecon(
        data,
        alg="FrequencyDomainGID",
        pf=str(PF_DIRECTORY / "FrequencyDomainGIDDecon.pf"),
        deconvolution_type=mode,
        gid_parameters=options,
        wavelet=wavelet,
    )
    assert result.live, [err.message for err in result.elog.get_error_log()]
    qc = result["RFdecon_properties"]
    assert_estimator(qc, "wavelet_welch", 101, 11)
    assert ("ns_gid_stop_reason" in qc) == (mode == "ns_gid")
    if mode == "group_sparse":
        assert {key for key in qc if key.startswith("ns_gid_")} == {
            "ns_gid_noise_estimator_used",
            "ns_gid_noise_segment_samples",
            "ns_gid_noise_segment_count",
        }


@pytest.mark.parametrize("mode", ["ns_gid", "group_sparse"])
def test_wavelet_welch_override_supports_legacy_parameter_file(tmp_path, mode):
    path = tmp_path / "legacy.pf"
    source = (PF_DIRECTORY / "FrequencyDomainGIDDecon.pf").read_text()
    scalar = "        ns_gid_noise_estimator periodogram\n"
    assert source.count(scalar) == 1
    path.write_text(source.replace(scalar, ""))
    data, wavelet, _ = _make_external_wavelet_3c_data(noise_level=0.02)
    result = RFdecon(
        data,
        alg="FrequencyDomainGID",
        pf=str(path),
        deconvolution_type=mode,
        gid_parameters={"ns_gid_noise_estimator": "wavelet_welch"},
        wavelet=wavelet,
    )
    assert result.live, [err.message for err in result.elog.get_error_log()]
    assert_estimator(result["RFdecon_properties"], "wavelet_welch", 101, 11)


@pytest.mark.parametrize(
    "replacement",
    (
        "        ns_gid_noise_estimator periodogram\n        ns_gid_noise_estimator wavelet_welch\n",
        "        ns_gid_noise_estimator # missing value\n",
        "        child &Arr{\n            ns_gid_noise_estimator periodogram\n        }\n",
    ),
)
def test_legacy_optional_key_does_not_mask_malformed_declarations(replacement):
    source = (PF_DIRECTORY / "FrequencyDomainGIDDecon.pf").read_text()
    scalar = "        ns_gid_noise_estimator periodogram\n"
    assert source.count(scalar) == 1
    with pytest.raises(MsPASSError, match="expected one scalar key"):
        make_gid_pf_text(
            "FrequencyDomainGID",
            gid_parameters={"ns_gid_noise_estimator": "wavelet_welch"},
            _pf_text=source.replace(scalar, replacement),
        )


def test_wavelet_welch_override_requires_native_support(monkeypatch):
    import importlib

    module = importlib.import_module("mspasspy.algorithms.RFdeconProcessor")

    class LegacyFrequencyDomainGID:
        def __init__(self, pf):
            pass

        def QCMetrics(self):
            return Metadata()

    monkeypatch.setattr(module, "FrequencyDomainGIDDecon", LegacyFrequencyDomainGID)
    with pytest.raises(MsPASSError, match="build with Welch support"):
        RFdeconProcessor(
            alg="FrequencyDomainGID",
            gid_parameters={"ns_gid_noise_estimator": "wavelet_welch"},
        )


def test_wavelet_welch_rejects_non_noise_stable_mode():
    with pytest.raises(MsPASSError, match="ns_gid or group_sparse solver"):
        RFdeconProcessor(
            alg="FrequencyDomainGID",
            deconvolution_type="least_square",
            gid_parameters={"ns_gid_noise_estimator": "wavelet_welch"},
        )
