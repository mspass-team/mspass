"""Public and native contracts for the frequency-domain group sparse output."""

from importlib.resources import files
import pickle
import re

import numpy as np
import pytest

from mspasspy.algorithms.RFdeconProcessor import RFdecon, RFdeconProcessor
from mspasspy.algorithms.rf_event import RFdecon_event
from mspasspy.ccore.seismic import Seismogram
from mspasspy.ccore.utility import AntelopePf, Metadata, MsPASSError
from test_rf_event import _assert_unchanged, _ensemble, _member, _snapshot


MODE_KEY = "group_sparse_output_mode"
QC_KEY = "RFdecon_properties"
SETTINGS = {
    "group_sparse_lambda": 0.01,
    "group_sparse_max_iterations": 8,
    "maximum_iterations": 12,
    "group_sparse_active_threshold": 50.0,
}


def _processor(
    output_mode=None, *, algorithm="FrequencyDomainGID", mode="group_sparse", **options
):
    parameters = {**SETTINGS, **options}
    if output_mode is not None:
        parameters[MODE_KEY] = output_mode
    pf = files("mspasspy").joinpath("data", "pf", "FrequencyDomainGIDDecon.pf")
    return RFdeconProcessor(
        alg=algorithm, pf=str(pf), gid_mode=mode, gid_parameters=parameters
    )


def _datum(station="A", seed=29):
    dt, start = 0.05, -35.0
    time = start + np.arange(1101) * dt

    def ricker(center):
        squared = (np.pi * 1.0 * (time - center)) ** 2
        return (1 - 2 * squared) * np.exp(-squared)

    rng = np.random.default_rng(seed)
    data = 0.003 * rng.standard_normal((3, time.size))
    data[2] += ricker(0) - 0.1 * ricker(1.5)
    data[1] += 0.31 * ricker(3) - 0.24 * ricker(7)
    data[0] += 0.1 * ricker(5)
    return _member(data, dt=dt, t0=start, sta=station)


def _apply(datum, engine):
    rf = RFdecon(Seismogram(datum), engine=engine)
    assert rf.live
    assert np.isfinite(rf.data).all()
    return rf


def test_penalized_ignores_active_threshold_and_preserves_proximal_fit():
    datum = _datum()
    refit = _apply(datum, _processor("refit"))
    penalized = _apply(datum, _processor("penalized"))
    small_threshold = _apply(
        datum,
        _processor(
            "penalized",
            group_sparse_active_threshold=1e-8,
            group_sparse_active_threshold_scale=0.0,
        ),
    )
    before, after = refit[QC_KEY], penalized[QC_KEY]
    assert before[MODE_KEY] == "refit"
    assert before["group_sparse_refit_attempted"]
    assert before["group_sparse_active_threshold_used"] >= 50
    assert before["group_sparse_active_groups"] == 0
    assert 0.0 <= after["group_sparse_relative_duality_gap"] <= 1.0
    assert after["group_sparse_proximal_objective"] == pytest.approx(
        after["group_sparse_objective_final"]
    )
    assert (
        before["group_sparse_proximal_objective"]
        < before["group_sparse_objective_final"]
    )
    for key in ("group_sparse_proximal_objective", "group_sparse_relative_duality_gap"):
        assert before[key] == after[key] == small_threshold[QC_KEY][key]
    assert not np.any(refit.data)

    assert after[MODE_KEY] == "penalized"
    assert not after["group_sparse_refit_attempted"]
    assert after["group_sparse_active_threshold_used"] == 0
    assert after["group_sparse_active_groups"] > 0
    assert np.any(np.asarray(penalized.data)[1])
    assert (
        after["group_sparse_objective_final"] < after["group_sparse_objective_initial"]
    )
    assert (
        after["group_sparse_objective_final"] < before["group_sparse_objective_final"]
    )
    for key in (
        "group_sparse_lambda_used",
        "group_sparse_iterations",
        "group_sparse_converged",
        "gid_stop_reason",
    ):
        assert after[key] == before[key]
    assert (
        after["group_sparse_objective_final"]
        == small_threshold[QC_KEY]["group_sparse_objective_final"]
    )
    np.testing.assert_array_equal(penalized.data, small_threshold.data)
    assert (
        after["group_sparse_active_groups"]
        == small_threshold[QC_KEY]["group_sparse_active_groups"]
    )


def test_refit_default_matches_legacy_without_output_key(tmp_path):
    configured = _processor("refit", group_sparse_active_threshold=0.02)
    legacy_pf = tmp_path / "legacy.pf"
    legacy_pf.write_text(
        re.sub(r"(?m)^\s*group_sparse_output_mode[^\n]*\n", "", configured._pf_text)
    )
    legacy = RFdeconProcessor(alg="FrequencyDomainGID", pf=str(legacy_pf))
    assert not legacy.md.is_defined(MODE_KEY)
    datum = _datum()
    expected = _apply(datum, configured)
    actual = _apply(datum, legacy)
    assert np.any(actual.data)
    assert actual[QC_KEY][MODE_KEY] == "refit"
    assert actual[QC_KEY]["group_sparse_refit_attempted"]
    assert actual[QC_KEY] == expected[QC_KEY]
    np.testing.assert_array_equal(actual.data, expected.data)


@pytest.mark.parametrize("value", ["unknown", "2", "Penalized"])
def test_native_rejects_invalid_mode(value):
    with pytest.raises(MsPASSError, match=MODE_KEY):
        _processor(value)


@pytest.mark.parametrize("mode", ["ns_gid", "least_square"])
def test_refit_key_in_shared_pf_leaves_other_methods_unchanged(tmp_path, mode):
    explicit = _processor("refit", mode=mode)
    legacy_pf = tmp_path / "shared.pf"
    legacy_pf.write_text(
        re.sub(r"(?m)^\s*group_sparse_output_mode[^\n]*\n", "", explicit._pf_text)
    )
    legacy = RFdeconProcessor(alg="FrequencyDomainGID", pf=str(legacy_pf))
    datum = _datum()
    a, b = _apply(datum, explicit), _apply(datum, legacy)
    assert a[QC_KEY] == b[QC_KEY]
    assert MODE_KEY not in a[QC_KEY]
    np.testing.assert_array_equal(a.data, b.data)
    with pytest.raises(MsPASSError, match=MODE_KEY):
        _processor("penalized", mode=mode)


def test_penalized_survives_pickle_and_parameter_change_rejection():
    engine = _processor("penalized", group_sparse_solver="fista")
    datum = _datum()
    expected = _apply(datum, engine)
    restored = pickle.loads(pickle.dumps(engine))
    with pytest.raises(MsPASSError, match=MODE_KEY):
        restored.change_parameters(Metadata({MODE_KEY: "refit"}))
    recovered = _apply(datum, restored)
    assert recovered[QC_KEY][MODE_KEY] == "penalized"
    assert recovered[QC_KEY]["group_sparse_solver"] == "fista"
    assert recovered[QC_KEY]["group_sparse_stopping_policy"] == "relative_duality_gap"
    with pytest.raises(MsPASSError, match="group_sparse_solver"):
        _processor("penalized", group_sparse_solver="unknown")
    assert not recovered[QC_KEY]["group_sparse_refit_attempted"]
    assert recovered[QC_KEY] == expected[QC_KEY]
    np.testing.assert_array_equal(recovered.data, expected.data)


def test_event_retries_penalized_mode_after_parameter_change_and_pickle():
    stations = _ensemble([_datum(f"R{i}", seed=29 + i) for i in range(3)])
    stations.member[1].kill()
    before = _snapshot(stations)
    first = _processor("penalized", group_sparse_max_iterations=1)
    reference = _processor("penalized", group_sparse_max_iterations=6)
    leaf = AntelopePf(first.pf).get_branch("deconvolution_operator_type")
    leaf = Metadata(leaf.get_branch("ns_gid"))
    leaf["ns_gid_mu_min"] = 0.3
    first.change_parameters(leaf)
    reference.change_parameters(leaf)
    first = pickle.loads(pickle.dumps(first))
    options = dict(
        min_p_snr=0.0,
        min_stations=2,
        method="group_sparse",
        data_window=(first.dwin.start, first.dwin.end),
        noise_window=(first.nwin.start, first.nwin.end),
    )
    actual = RFdecon_event(stations, engine=first, retry_max_iterations=6, **options)
    expected = RFdecon_event(stations, engine=reference, **options)
    _assert_unchanged(stations, before)
    np.testing.assert_array_equal(actual["indices"], [0, 2])
    np.testing.assert_array_equal(actual["diagnostics"]["retried_indices"], [0, 2])
    for row, rf, direct in zip(
        actual["diagnostics"]["stations"],
        actual["ensemble"].member,
        expected["ensemble"].member,
        strict=True,
    ):
        assert row["initial_qc"]["gid_stop_reason"] == "group_sparse_max_iterations"
        assert row["initial_qc"][MODE_KEY] == row["qc"][MODE_KEY] == "penalized"
        assert not row["qc"]["group_sparse_refit_attempted"]
        assert row["qc"]["group_sparse_max_iterations"] == 6
        assert row["initial_qc"]["group_sparse_inverse_mu_min"] == 0.3
        assert row["qc"]["group_sparse_inverse_mu_min"] == 0.3
        assert row["qc"] == rf[QC_KEY] == direct[QC_KEY]
        np.testing.assert_array_equal(rf.data, direct.data)
