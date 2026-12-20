import numpy as np
import pytest

from mspasspy.algorithms import rf_event
from test_rf_event import _assert_unchanged, _ensemble, _member, _snapshot, _trace


@pytest.fixture
def stations():
    members = [
        _member(
            _trace(n=7001, dt=0.05, t0=-200.0, seed=i),
            dt=0.05,
            t0=-200.0,
            sta=f"R{i}",
        )
        for i in range(4)
    ]
    members[1].kill()
    return _ensemble(members)


@pytest.mark.parametrize(
    ("method", "key", "reason"),
    [
        ("ns_gid", "maximum_iterations", "max_iterations"),
        (
            "group_sparse",
            "group_sparse_max_iterations",
            "group_sparse_max_iterations",
        ),
    ],
)
def test_retry_uses_effective_pf_and_returns_native_final_qc(
    stations, method, key, reason, tmp_path
):
    options = {key: 1, "ns_gid_ridge_beta": 0.125, "group_sparse_lambda_scale": 0.25}
    template = rf_event.RFdeconProcessor(alg="FrequencyDomainGID", gid_mode=method)
    pf = tmp_path / "custom.pf"
    pf.write_text(template._pf_text)
    engine = rf_event.RFdeconProcessor(
        alg="FrequencyDomainGID", pf=str(pf), gid_mode=method, gid_parameters=options
    )
    # The original file is no longer readable as a PF. The processor retains
    # the effective text, including the configuration overrides.
    pf.write_text("invalid parameter file")
    pf_text = engine._pf_text
    before = _snapshot(stations)
    kwargs = dict(engine=engine, method=method, min_p_snr=0)
    initial = rf_event.RFdecon_event(stations, **kwargs)
    actual = rf_event.RFdecon_event(
        stations, retry_max_iterations=np.int64(10), **kwargs
    )
    reference = rf_event.RFdecon_event(
        stations,
        min_p_snr=0,
        method=method,
        gid_options={"gid_parameters": {**options, key: 10}},
    )

    _assert_unchanged(stations, before)
    assert engine._pf_text == pf_text
    assert engine.md.get_long(key) == 1
    assert "retried_indices" not in initial["diagnostics"]
    np.testing.assert_array_equal(actual["diagnostics"]["retried_indices"], [0, 2, 3])
    assert actual["rejected"] == [{"index": 1, "reason": "dead"}]
    for row, first, out, expected in zip(
        actual["diagnostics"]["stations"],
        initial["diagnostics"]["stations"],
        actual["ensemble"].member,
        reference["ensemble"].member,
        strict=True,
    ):
        assert row["initial_qc"] == first["qc"]
        assert row["initial_qc"]["gid_stop_reason"] == reason
        assert row["qc"] == out["RFdecon_properties"] == expected["RFdecon_properties"]
        assert row["qc"][key] == 10
        np.testing.assert_array_equal(out.data, expected.data)


def test_group_sparse_retry_with_legacy_implicit_mode_limit(stations):
    template = rf_event.RFdeconProcessor(
        alg="FrequencyDomainGID",
        gid_mode="group_sparse",
        gid_parameters={"maximum_iterations": 1},
    )
    lines = [
        line
        for line in template._pf_text.splitlines()
        if not line.lstrip().startswith("group_sparse_max_iterations ")
    ]
    engine = rf_event.RFdeconProcessor(
        alg="FrequencyDomainGID", _pf_text="\n".join(lines) + "\n"
    )
    assert not engine.md.is_defined("group_sparse_max_iterations")
    result = rf_event.RFdecon_event(
        stations,
        engine=engine,
        method="group_sparse",
        min_p_snr=0,
        retry_max_iterations=2,
    )
    np.testing.assert_array_equal(result["diagnostics"]["retried_indices"], [0, 2, 3])
    for row in result["diagnostics"]["stations"]:
        assert row["qc"]["gid_stop_reason"] == "group_sparse_max_iterations"
        assert row["qc"]["maximum_iterations"] == 1
        assert row["qc"]["group_sparse_max_iterations"] == 2


@pytest.mark.parametrize(
    "limit", [True, np.bool_(True), 0, -3, 1, 9.0, int(np.iinfo(np.intc).max) + 1]
)
def test_retry_cap_validation(stations, limit):
    with pytest.raises(ValueError, match="retry_max_iterations"):
        rf_event.RFdecon_event(
            stations,
            min_p_snr=0,
            gid_options={"gid_parameters": {"maximum_iterations": 1}},
            retry_max_iterations=limit,
        )


def test_retry_rejects_array_and_time_domain_methods(stations):
    with pytest.raises(ValueError, match="native GID"):
        rf_event.RFdecon_event(
            stations, min_p_snr=0, method="array", retry_max_iterations=300
        )
    with pytest.raises(ValueError, match="FrequencyDomainGID"):
        rf_event.RFdecon_event(
            stations,
            min_p_snr=0,
            engine=rf_event.RFdeconProcessor(alg="TimeDomainGID", gid_mode="ns_gid"),
            retry_max_iterations=300,
        )


@pytest.mark.parametrize("fail_kind", ["raises", "dead", "nonfinite", "zero"])
def test_retry_zero_first_output_and_final_failure_are_reported(
    monkeypatch, stations, fail_kind
):
    calls = []

    def solve(datum, *, engine, wavelet):
        calls.append((datum["sta"], engine.md.get_long("maximum_iterations")))
        assert wavelet is None
        datum["RFdecon_properties"] = {"gid_stop_reason": "max_iterations"}
        if engine.md.get_long("maximum_iterations") == 1:
            np.asarray(datum.data)[:] = 0.0
        elif fail_kind == "raises":
            raise RuntimeError("retry test")
        elif fail_kind == "dead":
            datum.kill()
        elif fail_kind == "nonfinite":
            np.asarray(datum.data)[0, 0] = np.nan
        elif fail_kind == "zero":
            np.asarray(datum.data)[:] = 0.0
        return datum

    monkeypatch.setattr(rf_event, "RFdecon", solve)
    before = _snapshot(stations)
    actual = rf_event.RFdecon_event(
        stations,
        min_p_snr=0,
        gid_options={"gid_parameters": {"maximum_iterations": 1}},
        retry_max_iterations=2,
    )
    _assert_unchanged(stations, before)
    np.testing.assert_array_equal(actual["diagnostics"]["retried_indices"], [0, 2, 3])
    assert calls == [(f"R{i}", cap) for i in (0, 2, 3) for cap in (1, 2)]
    assert not actual["ensemble"].live
    statuses = {
        "raises": "solver_error",
        "dead": "dead_output",
        "nonfinite": "nonfinite_output",
        "zero": "zero_output",
    }
    for row in actual["diagnostics"]["stations"]:
        assert row["status"] == statuses[fail_kind]
        assert row["initial_qc"]["gid_stop_reason"] == "max_iterations"
        if fail_kind != "raises":
            assert row["qc"]["gid_stop_reason"] == "max_iterations"
        else:
            assert row["error"] == "retry test"


def test_external_wavelets_and_station_selection_are_reused(monkeypatch, stations):
    generated = []
    calls = {}
    processors = set()

    def estimate(wavelets, noise, dt, starts, folds, **options):
        generated.append(wavelets.copy())
        return {"robust": wavelets.copy()}

    def solve(datum, *, engine, wavelet):
        calls.setdefault(datum["sta"], []).append(wavelet)
        processors.add(engine)
        assert wavelet.live
        assert datum.tref == wavelet.tref
        assert not hasattr(engine, "wtimeseries")
        assert not hasattr(engine, "ntimeseries")
        engine.loadwavelet(wavelet, dtype="TimeSeries")
        engine.loadnoise(np.asarray(datum.data)[2, :3801], dtype="raw_vector")
        datum["RFdecon_properties"] = {
            "gid_stop_reason": (
                "max_iterations" if datum["sta"] != "R2" else "no_valid_candidate"
            )
        }
        return datum

    monkeypatch.setattr(rf_event, "estimate_array_wavelets", estimate)
    monkeypatch.setattr(rf_event, "RFdecon", solve)
    # The numeric fold calculation belongs to the source estimator. Here the
    # test supplies occupied folds to exercise the same source reuse.
    monkeypatch.setattr(rf_event, "_event_folds", lambda *args: [0, 1, 2])
    result = rf_event.RFdecon_event(
        stations,
        min_p_snr=0,
        source="robust",
        gid_options={"gid_parameters": {"maximum_iterations": 1}},
        retry_max_iterations=2,
    )
    assert len(generated) == 1 and len(processors) == 2
    np.testing.assert_array_equal(result["indices"], [0, 2, 3])
    np.testing.assert_array_equal(result["diagnostics"]["retried_indices"], [0, 3])
    assert len(calls["R2"]) == 1
    for station in ("R0", "R3"):
        initial, retry = calls[station]
        assert retry is initial
    for engine in processors:
        assert not hasattr(engine, "wtimeseries")
        assert not hasattr(engine, "ntimeseries")
        assert not hasattr(engine, "nvector")


def test_nonfinite_dead_and_solver_errors_never_retry(monkeypatch, stations):
    calls = []

    def solve(datum, *, engine, wavelet):
        station = datum["sta"]
        calls.append(station)
        datum["RFdecon_properties"] = {"gid_stop_reason": "max_iterations"}
        if station == "R0":
            np.asarray(datum.data)[0, 0] = np.inf
        elif station == "R2":
            datum.kill()
        else:
            raise RuntimeError("initial test")
        return datum

    monkeypatch.setattr(rf_event, "RFdecon", solve)
    result = rf_event.RFdecon_event(
        stations,
        min_p_snr=0,
        gid_options={"gid_parameters": {"maximum_iterations": 1}},
        retry_max_iterations=2,
    )
    assert calls == ["R0", "R2", "R3"]
    assert result["diagnostics"]["retried_indices"].size == 0
    assert [(row["index"], row["reason"]) for row in result["rejected"]] == [
        (0, "nonfinite_output"),
        (1, "dead"),
        (2, "dead_output"),
        (3, "solver_error"),
    ]


def test_retry_indices_on_insufficient_stations(stations):
    result = rf_event.RFdecon_event(
        stations, min_p_snr=0, min_stations=4, retry_max_iterations=400
    )
    assert result["status"] == "insufficient_stations"
    assert result["diagnostics"]["retried_indices"].size == 0
    assert result["diagnostics"]["retried_indices"].dtype.kind == "i"
