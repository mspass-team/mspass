"""Screening, clock and station-order contracts for event receiver functions."""

import numpy as np
import pytest
from scipy.signal import butter, detrend, sosfiltfilt

from mspasspy.algorithms import rf_event
from mspasspy.ccore.seismic import (
    Seismogram,
    SeismogramEnsemble,
    TimeReferenceType,
)
from mspasspy.ccore.utility import dmatrix


def _trace(n=701, dt=0.5, t0=-220.0, seed=1, scale=1.0):
    rng = np.random.default_rng(seed)
    times = t0 + dt * np.arange(n)
    transverse = 0.025 * rng.standard_normal(n)
    sv = 0.45 * np.exp(-0.5 * ((times - 4.0) / 1.2) ** 2)
    sv += 0.02 * rng.standard_normal(n)
    longitudinal = 0.9 * np.exp(-0.5 * (times / 1.0) ** 2)
    longitudinal += 0.025 * rng.standard_normal(n)
    return scale * np.stack((transverse, sv, longitudinal))


def _member(values=None, *, dt=0.5, t0=-220.0, event="ev0", sta="S00", pick=None):
    values = _trace(dt=dt, t0=t0) if values is None else np.asarray(values, dtype=float)
    datum = Seismogram()
    datum.set_live()
    datum.dt = dt
    datum.t0 = t0
    datum.npts = values.shape[1]
    datum.tref = TimeReferenceType.Relative if pick is None else TimeReferenceType.UTC
    datum.data = dmatrix(values)
    datum["source_id"] = event
    datum["net"] = "XX"
    datum["sta"] = sta
    if pick is not None:
        datum["P_utc"] = float(pick)
    return datum


def _ensemble(members, *, event="ev0"):
    ensemble = SeismogramEnsemble()
    ensemble["source_id"] = event
    ensemble.member.extend(members)
    ensemble.set_live()
    return ensemble


def _snapshot(ensemble):
    return [
        (
            datum.t0,
            datum.dt,
            datum.npts,
            dict(datum),
            np.array(datum.data, copy=True),
            datum.live,
            datum.time_is_UTC(),
        )
        for datum in ensemble.member
    ]


def _assert_unchanged(ensemble, before):
    assert len(ensemble.member) == len(before)
    for datum, original in zip(ensemble.member, before, strict=True):
        assert datum.t0 == original[0]
        assert datum.dt == original[1]
        assert datum.npts == original[2]
        assert dict(datum) == original[3]
        np.testing.assert_array_equal(datum.data, original[4])
        assert datum.live == original[5]
        assert datum.time_is_UTC() == original[6]


def test_prepare_rf_event_aligns_relative_and_utc_picks_on_native_sample_grid():
    epoch = 1_700_000_000.0
    relative = _member(_trace(seed=10), t0=-220.0, sta="A")
    absolute = _member(
        _trace(t0=-220.25, seed=11),
        t0=epoch - 220.25,
        sta="B",
        pick=epoch,
    )
    ensemble = _ensemble([relative, absolute])
    original = _snapshot(ensemble)

    result = rf_event.prepare_rf_event(
        ensemble,
        preprocessing="legacy",
        min_p_snr=2.0,
        arrival_key="P_utc",
    )

    _assert_unchanged(ensemble, original)
    assert result["status"] == "insufficient_stations"  # default threshold is 3
    assert result["indices"].tolist() == [0, 1]
    assert result["rejected"] == []
    assert result["ensemble"].dead()
    assert result["ensemble"].member[0].time_is_relative()
    assert result["ensemble"].member[1].time_is_relative()
    assert result["ensemble"].member[0].t0 == pytest.approx(-220.0)
    assert result["ensemble"].member[1].t0 == pytest.approx(-220.25)
    assert result["dt"] == pytest.approx(0.5)
    assert result["t0"].tolist() == pytest.approx([-10.0, -9.75])
    assert result["wavelet_t0"].tolist() == pytest.approx([-5.0, -4.75])
    assert result["wavelet_zero"].tolist() == [10, 10]
    assert result["sv"].shape == (2, 261)
    assert result["wavelets"].shape == (2, 51)
    assert result["noise"].shape == (2, 261)
    assert result["sv_noise"].shape == (2, 261)
    # The selected crops are native samples at the rounded physical window
    # endpoints. The fractional UTC offset is carried by each member's t0.
    np.testing.assert_array_equal(
        result["sv"][0], np.asarray(relative.data)[1, 420:681]
    )
    np.testing.assert_array_equal(
        result["sv"][1], np.asarray(absolute.data)[1, 421:682]
    )


def test_prepare_rf_event_hard_excludes_bad_rows_and_maps_survivors_to_input_indices():
    rows = [
        _member(_trace(seed=20), sta="A"),
        _member(_trace(seed=21), sta="B"),
        _member(_trace(seed=22), sta="C"),
    ]

    missing = _member(_trace(seed=23), sta="D")
    del missing["net"]
    rows.append(missing)

    low_snr_values = _trace(seed=24)
    low_snr_values[2] = 0.025 * np.random.default_rng(25).standard_normal(701)
    rows.append(_member(low_snr_values, sta="E"))

    gap_values = _trace(seed=26)
    gap_values[:, 470:475] = 0.0  # 2.5 s all-axis zero-filled interior gap
    rows.append(_member(gap_values, sta="F"))

    dead = _member(_trace(seed=27), sta="G")
    dead.kill()
    rows.append(dead)

    flat_sv_values = _trace(seed=28)
    flat_sv_values[1, 420:681] = 0.0
    rows.append(_member(flat_sv_values, sta="H"))

    flat_l_values = _trace(seed=29)
    flat_l_values[2, 430:481] = 0.0
    rows.append(_member(flat_l_values, sta="I"))

    zero_noise_values = _trace(seed=30)
    zero_noise_values[2, 50:311] = 0.0
    rows.append(_member(zero_noise_values, sta="J"))

    nonfinite_values = _trace(seed=31)
    nonfinite_values[1, 500] = np.nan
    rows.append(_member(nonfinite_values, sta="K"))

    # A valid but different native interval loses the event's modal grid.
    rows.append(_member(_trace(n=1401, dt=0.25, seed=32), dt=0.25, sta="L"))

    # Both copies of this identity must be excluded as duplicates.
    rows.extend((_member(_trace(seed=33), sta="A"), _member(_trace(seed=34), sta="A")))
    ensemble = _ensemble(rows)
    original = _snapshot(ensemble)

    result = rf_event.prepare_rf_event(
        ensemble, preprocessing="legacy", min_p_snr=5.0, min_stations=2
    )

    _assert_unchanged(ensemble, original)
    assert result["status"] == "ok"
    assert result["indices"].tolist() == [1, 2]
    rejected = {item["index"]: item for item in result["rejected"]}
    assert set(rejected) == set(range(len(rows))) - {1, 2}
    assert rejected[0]["reason"] == "duplicate_station"
    assert rejected[3]["reason"] == "missing_station"
    assert rejected[4]["reason"] == "low_p_snr"
    assert rejected[4]["snr"] > 0
    assert rejected[5]["reason"] == "interior_zero_fill"
    assert rejected[6]["reason"] == "dead"
    assert rejected[7]["reason"] == "flat_sv_window"
    assert rejected[8]["reason"] == "flat_l_wavelet"
    assert rejected[9]["reason"] == "zero_l_noise"
    assert rejected[10]["reason"] == "invalid_samples"
    assert rejected[11]["reason"] == "inconsistent_dt"
    assert rejected[12]["reason"] == "duplicate_station"


def test_prepare_rf_event_rejects_mixed_events_and_preserves_dead_ensemble():
    mixed = _ensemble(
        [
            _member(_trace(seed=40), event="ev0", sta="A"),
            _member(_trace(seed=41), event="ev1", sta="B"),
        ]
    )
    with pytest.raises(ValueError, match="more than one event"):
        rf_event.prepare_rf_event(mixed, preprocessing="legacy", min_p_snr=0.0)

    dead_ensemble = _ensemble([_member(_trace(seed=42), sta="A")])
    dead_ensemble.kill()
    result = rf_event.prepare_rf_event(
        dead_ensemble, preprocessing="legacy", min_p_snr=0.0
    )
    assert result["status"] == "insufficient_stations"
    assert result["indices"].size == 0
    assert result["rejected"] == [{"index": 0, "reason": "dead_ensemble"}]
    assert result["dt"] != result["dt"]  # no accepted interval: NaN


@pytest.mark.parametrize(
    "method,source", [("ns_gid", "local"), ("group_sparse", "robust")]
)
def test_gid_excludes_incompatible_records_before_source_estimation(method, source):
    def station(i, t0, dt):
        data = _trace(n=7001, dt=dt, t0=t0, seed=i)
        return _member(data, dt=dt, t0=t0, sta=f"N{i}")

    event = _ensemble(
        [station(i, -200.0 + i * 0.003, 0.05) for i in range(6)]
        + [station(6, -196.0, 0.05), station(7, -200.0, 0.06)]
    )
    before = _snapshot(event)
    key = "maximum_iterations" if method == "ns_gid" else "group_sparse_max_iterations"
    result = rf_event.RFdecon_event(
        event,
        preprocessing="legacy",
        min_p_snr=2.0,
        method=method,
        source=source,
        gid_options={"gid_parameters": {key: 3}},
    )
    _assert_unchanged(event, before)
    assert result["status"] == "ok"
    assert result["indices"].tolist() == list(range(6))
    if source == "robust":
        assert result["diagnostics"]["wavelet"]["robust"].shape == (6, 501)
    assert result["rejected"] == [
        {"index": 6, "reason": "gid_window_coverage"},
        {"index": 7, "reason": "gid_sample_interval"},
    ]
    for member, row in zip(
        result["ensemble"].member, result["diagnostics"]["stations"], strict=True
    ):
        assert member.live
        qc = member["RFdecon_properties"]
        assert qc["gid_external_wavelet_used"] is (source == "robust")
        assert qc["gid_analysis_t0"] == pytest.approx(-10.0 + row["index"] * 0.003)
        assert qc["gid_wavelet_t0"] == pytest.approx(-5.0 + row["index"] * 0.003)
        assert row["full_source_lag_range_s"] == pytest.approx((-5.0, 100.0))
        assert "full_source_lag_range_s" not in qc


def test_consensus_prediction_diagnostics_follow_prepared_station_order(monkeypatch):
    dt = 0.05
    members = []
    for index in range(13):
        t0 = -200.0 + 0.001 * index
        samples = _trace(n=7001, dt=dt, t0=t0, seed=index)
        clock = t0 + dt * np.arange(samples.shape[1])
        samples[2] += 0.35 * np.exp(-0.5 * ((clock - 13.0) / 0.8) ** 2)
        members.append(_member(samples, dt=dt, t0=t0, sta=f"C{index:02d}"))
    members[1].kill()
    event = _ensemble(members)
    before = _snapshot(event)
    passed_wavelets = {}

    def solve(datum, *, engine, wavelet):
        passed_wavelets[datum["sta"]] = (wavelet.t0, np.array(wavelet.data))
        if datum["sta"] == "C03":
            datum.kill()
        return datum

    monkeypatch.setattr(rf_event, "RFdecon", solve)
    options = dict(min_p_snr=2.0, source="consensus")
    result = rf_event.RFdecon_event(
        event,
        preprocessing="legacy",
        wavelet_options={"prediction_window": (10.0, 18.0)},
        **options,
    )
    diagnostics = result["diagnostics"]
    prepared = diagnostics["prepared_indices"]
    kept = result["indices"]
    np.testing.assert_array_equal(prepared, np.delete(np.arange(13), 1))
    np.testing.assert_array_equal(kept, np.delete(np.arange(13), [1, 3]))
    assert result["rejected"] == [
        {"index": 1, "reason": "dead"},
        {"index": 3, "reason": "dead_output"},
    ]
    rows = np.searchsorted(prepared, kept)
    np.testing.assert_array_equal(prepared[rows], kept)
    wavelet = diagnostics["wavelet"]
    assert np.unique(diagnostics["folds"]).size == 5
    assert np.all(wavelet["prediction_count"] > 0)
    assert np.all(
        (wavelet["prediction_scale"] > 0) & (wavelet["prediction_scale"] <= 1)
    )
    for group in np.unique(diagnostics["folds"]):
        held = diagnostics["folds"] == group
        for name in ("prediction_scale", "prediction_count"):
            assert np.unique(wavelet[name][held]).size == 1
    for row, index, member in zip(rows, kept, result["ensemble"].member, strict=True):
        assert member["sta"] == f"C{index:02d}"
        t0, samples = passed_wavelets[member["sta"]]
        assert t0 == pytest.approx(-5.0 + 0.001 * index)
        np.testing.assert_array_equal(samples, wavelet["consensus"][row])

    without_prediction = rf_event.RFdecon_event(
        event, preprocessing="legacy", **options
    )
    np.testing.assert_array_equal(
        wavelet["consensus"], without_prediction["diagnostics"]["wavelet"]["consensus"]
    )
    _assert_unchanged(event, before)


def test_native_lag_range_requires_valid_complete_solver_metadata():
    qc = {
        "gid_analysis_t0": -2.015,
        "gid_analysis_samples": 8,
        "gid_wavelet_t0": -0.735,
        "gid_wavelet_samples": 8,
    }
    assert rf_event._full_source_lag_range(qc, 0.05) == pytest.approx((-1.28, -1.28))
    for invalid in (
        None,
        {},
        qc | {"gid_wavelet_samples": 9},
        qc | {"gid_wavelet_samples": 0},
        qc | {"gid_wavelet_samples": True},
        qc | {"gid_analysis_t0": np.nan},
        qc | {"gid_wavelet_t0": np.inf},
    ):
        assert rf_event._full_source_lag_range(invalid, 0.05) is None


def test_native_lag_range_uses_only_final_retry_metadata(monkeypatch):
    def solve(datum, *, engine, wavelet):
        retry = engine.md.get_long("maximum_iterations") == 2
        datum["RFdecon_properties"] = {
            "gid_stop_reason": "converged" if retry else "max_iterations",
            "gid_analysis_t0": -2.015,
            "gid_analysis_samples": 8 if retry else 3,
            "gid_wavelet_t0": -0.735,
            "gid_wavelet_samples": 4,
        }
        return datum

    monkeypatch.setattr(rf_event, "RFdecon", solve)
    member = _member(_trace(n=7001, dt=0.05, t0=-200.0), dt=0.05, t0=-200.0)
    result = rf_event.RFdecon_event(
        _ensemble([member]),
        min_p_snr=0.0,
        min_stations=1,
        gid_options={"gid_parameters": {"maximum_iterations": 1}},
        retry_max_iterations=2,
    )
    assert result["diagnostics"]["retried_indices"].tolist() == [0]
    row = result["diagnostics"]["stations"][0]
    assert row["initial_qc"]["gid_analysis_samples"] == 3
    assert row["full_source_lag_range_s"] == pytest.approx((-1.28, -1.08))


def test_conditioning_precedes_cropping_and_preserves_original():
    event = _ensemble([_member()])
    before = _snapshot(event)
    result = rf_event.prepare_rf_event(
        event,
        preprocessing="legacy",
        min_p_snr=0.0,
        min_stations=1,
        detrend="linear",
        bandpass=(0.05, 0.7),
    )
    expected = sosfiltfilt(
        butter(3, (0.05, 0.7), btype="bandpass", fs=2.0, output="sos"),
        detrend(np.asarray(event.member[0].data)),
    )
    np.testing.assert_allclose(result["sv"][0], expected[1, 420:681])
    np.testing.assert_allclose(result["noise"][0], expected[2, 50:311])
    _assert_unchanged(event, before)
    invalid = rf_event.prepare_rf_event(
        event, preprocessing="legacy", min_p_snr=0.0, bandpass=(0.1, 1.0)
    )
    assert invalid["rejected"] == [{"index": 0, "reason": "unsupported_bandpass"}]


def test_matched_bandpass_isolates_noise_from_late_p():
    values = _trace()
    stronger = values.copy()
    stronger[:, 440:452] += 100.0
    t0 = -220.017  # Fractional P alignment on the native 0.5 s clock.
    event = _ensemble([_member(values, t0=t0), _member(stronger, sta="S01", t0=t0)])
    before = _snapshot(event)
    options = dict(min_p_snr=0, min_stations=1, detrend="linear")
    cutoffs = (0.064, 0.12)
    noise_slice = slice(50, 351)  # P−195 through P−45 inclusive.
    sos = butter(3, cutoffs, btype="bandpass", fs=2.0, output="sos")
    expected = sosfiltfilt(sos, detrend(values[:, : noise_slice.stop]))[:, noise_slice]
    for filter_options in (
        {"bandpass": cutoffs},
        {"effective_band": {"mode": "fixed", "limits_hz": cutoffs}},
    ):
        prepared = rf_event.prepare_rf_event(event, **options, **filter_options)
        one, two = (np.asarray(member.data) for member in prepared["ensemble"].member)
        np.testing.assert_array_equal(one[:, noise_slice], expected)
        np.testing.assert_array_equal(two[:, noise_slice], expected)
        assert not np.allclose(one[:, 440:452], two[:, 440:452])
    overlap = rf_event.prepare_rf_event(
        event,
        preprocessing="matched",
        noise_window=(-195, -25),
        bandpass=cutoffs,
        **options,
    )
    assert {row["reason"] for row in overlap["rejected"]} == {
        "bandpass_overlapping_noise_window"
    }
    preset = rf_event.RFdeconProcessor(
        alg="FrequencyDomainGID", preset="mtz_ns_gid_matched"
    )
    text = preset._pf_text.replace("0.050000000000000003", "0.5")
    text = text.replace("noise_window_end -30.050000000000001", "noise_window_end -31")
    processor = rf_event.RFdeconProcessor(alg="FrequencyDomainGID", _pf_text=text)
    native_slice = slice(40, 379)  # P−200 through P−31 inclusive.
    native = rf_event.prepare_rf_event(
        event, preprocessing="matched", engine=processor, bandpass=cutoffs, **options
    )
    common = rf_event.prepare_rf_event(
        event,
        preprocessing="matched",
        engine=processor,
        bandpass=cutoffs,
        noise_window=(-200, -31),
        **options,
    )
    np.testing.assert_array_equal(
        native["noise"], np.broadcast_to(expected[2], (2, 301))
    )
    np.testing.assert_array_equal(
        native["sv_noise"], np.broadcast_to(expected[1], (2, 301))
    )
    expected_native = sosfiltfilt(sos, detrend(values[:, : native_slice.stop]))[
        :, native_slice
    ]
    for trace in native["ensemble"].member:
        np.testing.assert_array_equal(
            np.asarray(trace.data)[:, native_slice], expected_native
        )
    for key in ("wavelets", "sv", "wavelet_zero", "wavelet_t0", "t0"):
        np.testing.assert_array_equal(native[key], common[key])
    _assert_unchanged(event, before)


def test_joint_nonconvergence_is_visible_on_each_output():
    event = _ensemble([_member(_trace(seed=i), sta=f"A{i}") for i in range(3)])
    result = rf_event.RFdecon_event(
        event,
        preprocessing="legacy",
        min_p_snr=2.0,
        method="array",
        comparison_times_key=lambda m: [2.0, 4.0, 6.0],
        group_penalty=0.001,
        array_options={"max_iterations": 1},
    )
    assert result["status"] == "review_nonconvergence"
    assert result["ensemble"].live
    assert all(
        not m["RFdecon_properties"]["converged"] for m in result["ensemble"].member
    )


def test_RFdecon_event_array_passes_member_times_and_keeps_original_indices(
    monkeypatch,
):
    starts = (-220.0, -220.125, -220.25, -220.375)
    members = [
        _member(_trace(t0=start, seed=60 + i), t0=start, sta=f"A{i}")
        for i, start in enumerate(starts)
    ]
    members[1].kill()
    for i, member in enumerate(members):
        member["conversion_times"] = [2.0 + 0.1 * i, 4.0 + 0.1 * i, 6.0 + 0.1 * i]
    ensemble = _ensemble(members)
    original = _snapshot(ensemble)
    calls = []

    def fake_array(sv, wavelets, dt, t0, zero, times, *, group_penalty, **kwargs):
        calls.append(
            dict(
                sv=np.array(sv, copy=True),
                wavelets=np.array(wavelets, copy=True),
                dt=dt,
                t0=np.array(t0, copy=True),
                zero=zero,
                times=np.array(times, copy=True),
                group_penalty=group_penalty,
                kwargs=kwargs,
            )
        )
        return {
            "receiver_functions": np.full((len(sv), 5), 0.25),
            "converged": True,
            "iterations": 3,
            "optimality": 1.0e-9,
        }

    monkeypatch.setattr(rf_event, "array_deconvolution", fake_array)
    result = rf_event.RFdecon_event(
        ensemble,
        preprocessing="legacy",
        min_p_snr=2.0,
        method="array",
        comparison_times_key="conversion_times",
        group_penalty=0.1,
    )

    _assert_unchanged(ensemble, original)
    assert result["indices"].tolist() == [0, 2, 3]
    assert result["rejected"] == [{"index": 1, "reason": "dead"}]
    assert result["diagnostics"]["status"] == "ok"
    assert len(calls) == 1
    call = calls[0]
    assert call["sv"].shape == (3, 261)
    assert call["wavelets"].shape == (3, 51)
    assert call["dt"] == pytest.approx(0.5)
    assert call["zero"] == 10
    assert call["t0"].shape == (3,)
    assert len(np.unique(call["t0"])) == 3
    np.testing.assert_allclose(
        call["times"],
        np.array([[2.0, 4.0, 6.0], [2.2, 4.2, 6.2], [2.3, 4.3, 6.3]]),
    )
    assert call["group_penalty"] == pytest.approx(0.1)
    assert [member.t0 for member in result["ensemble"].member] == pytest.approx(
        call["t0"].tolist()
    )
    assert [member.npts for member in result["ensemble"].member] == [5, 5, 5]
    assert all(np.allclose(member.data, 0.25) for member in result["ensemble"].member)


def _precision(gather):
    return rf_event.rf_event_precision(
        gather, event_key="source_id", station_key="sta", leverage_key="illumination"
    )


@pytest.mark.parametrize("scalar", [False, True])
def test_event_precision_matches_covariance_on_native_clocks(scalar):
    from mspasspy.ccore.algorithms.basic import _ExtractComponent
    from mspasspy.ccore.seismic import TimeSeriesEnsemble

    traces = []
    for j, leverage in enumerate([1.0, 3.0, 4.0, 0.0, 1.0]):
        tr = _member(_trace(seed=j), t0=-220 + j * 0.08, sta=str(j))
        tr["illumination"] = leverage
        traces.append(tr)
    if scalar:
        gather = TimeSeriesEnsemble()
        gather.member.extend([_ExtractComponent(tr, 0) for tr in traces])
        gather.set_live()
    else:
        gather = _ensemble(traces)
    gather.member[4].kill()
    before = _snapshot(gather)
    y = np.stack(
        [
            np.interp(
                np.arange(30, 98.01, 0.5),
                tr.t0 + tr.dt * np.arange(tr.npts),
                np.asarray(tr.data)[0],
            )
            for tr in traces[:3]
        ]
    )
    c = np.cov(y, bias=True)
    a = np.array([1, 3, 4]) / 8
    got = _precision(gather)
    np.testing.assert_allclose(got["joint"], 1 / (a @ c @ a))
    np.testing.assert_allclose(got["diagonal"], 1 / ((a * a) @ np.diag(c)))
    np.testing.assert_allclose(got["uniform"], 1 / c.mean())
    assert got["effective_stations"] == pytest.approx(1 / (a @ a))
    assert got["used_indices"] == [0, 1, 2]
    assert got["zero_leverage_indices"] == [3]
    assert got["dead_indices"] == [4]
    _assert_unchanged(gather, before)


def test_event_precision_rejects_invalid_support_and_cancellation():
    a, b = _member(), _member(sta="S01")
    for tr in [a, b]:
        tr["illumination"] = 1.0
    d = _ensemble([a, b])
    original = _precision(d)
    assert original["diagonal"] == pytest.approx(2 * original["joint"])
    np.asarray(d.member[1].data)[0] *= -1
    with pytest.raises(ValueError, match="degenerate"):
        _precision(d)
    for key, value, reason in [
        ("source_id", "other", "one event"),
        ("sta", "S00", "distinct"),
        ("illumination", -1.0, "leverage"),
        ("illumination", 0.0, "two illuminated"),
        ("has_gap", True, "ungapped"),
    ]:
        d = _ensemble([a, b])
        d.member[1][key] = value
        with pytest.raises(ValueError, match=reason):
            _precision(d)
    d = _ensemble([a, b])
    d.member[1].tref = TimeReferenceType.UTC
    with pytest.raises(ValueError, match="relative"):
        _precision(d)
    d = _ensemble([a, b])
    d.member[1].t0 = -260.0
    with pytest.raises(ValueError, match="incomplete SH window"):
        _precision(d)
    d = _ensemble([a, b])
    d.member[1].dt = 0.4
    with pytest.raises(ValueError, match="resample"):
        _precision(d)
    d.kill()
    with pytest.raises(ValueError, match="live"):
        _precision(d)


def test_event_precision_ignores_sv_and_does_not_reward_silent_sh():
    a, b = _member(), _member(_trace(seed=3), sta="S01")
    for tr in (a, b):
        tr["illumination"] = 3.0
    gather = _ensemble([a, b])
    initial = _precision(gather)
    for tr in gather.member:
        np.asarray(tr.data)[1:] *= -100.0
        tr["illumination"] = 0.5
    assert _precision(gather) == initial
    for tr in gather.member:
        np.asarray(tr.data)[0] *= 2
    assert _precision(gather)["joint"] == pytest.approx(initial["joint"] / 4)
    np.asarray(gather.member[0].data)[0] = 0.0
    with pytest.raises(ValueError, match="nonconstant"):
        _precision(gather)


def test_audit_rf_input_before_mixing_and_in_native_sample_order():
    x = np.random.default_rng(211).normal(size=(3, 400))
    x[0, :40] = 0
    x[0, 70:110] = 0
    x[1, 250:291] = 0.25
    x[2, -4:] = -20
    datum = _member(x, dt=0.025, pick=50.0)
    before = np.asarray(datum.data).copy()
    report = rf_event.audit_rf_input(datum)
    assert report["decision"] == "review"
    assert report["reasons"] == [
        "possible_zero_fill",
        "constant_run",
        "extreme_plateau",
    ]
    assert report["runs"] == [
        dict(reason="possible_zero_fill", component=0, start=0, stop=40, value=0),
        dict(reason="constant_run", component=1, start=250, stop=291, value=0.25),
        dict(reason="extreme_plateau", component=2, start=396, stop=400, value=-20),
    ]
    assert datum.live and datum.time_is_UTC()
    np.testing.assert_array_equal(datum.data, before)
    assert (
        rf_event.audit_rf_input(datum, flat_seconds=2, extreme_samples=5)["decision"]
        == "accept"
    )


def test_audit_rf_input_scalar_and_independent_repeated_extremes():
    from mspasspy.ccore.seismic import TimeSeries

    d = TimeSeries(100)
    d.dt = 0.01
    d.t0 = 0.0
    d.set_live()
    a = np.asarray(d.data)
    a[:] = np.arange(100)
    a[::10] = 321
    assert rf_event.audit_rf_input(d)["decision"] == "accept"
    a[22:26] = 321
    a[61:67] = 321
    assert rf_event.audit_rf_input(d)["runs"] == [
        dict(reason="extreme_plateau", component=0, start=60, stop=67, value=321)
    ]
    d["filled"] = True
    assert rf_event.audit_rf_input(d, gap_key="filled")["reasons"] == ["gapped"]
    d.kill()
    assert rf_event.audit_rf_input(d)["reasons"] == ["dead"]


def test_audit_rf_input_respects_gap_flags_before_and_after_processing():
    for key in ("has_gap", "has_gaps", "gaps"):
        d = _member()
        d[key] = True
        assert rf_event.audit_rf_input(d)["reasons"] == ["gapped"]
        report = rf_event.prepare_rf_event(
            _ensemble([d]), preprocessing="legacy", min_p_snr=0.0
        )
        assert report["rejected"] == [{"index": 0, "reason": "gapped"}]
        d[key] = False
        assert rf_event.audit_rf_input(d)["decision"] == "accept"


def test_audit_rf_input_rejects_invalid_inputs_and_options():
    d = _member()
    np.asarray(d.data)[1, :] = 0
    assert rf_event.audit_rf_input(d)["reasons"] == ["flat_component"]
    np.asarray(d.data)[1, 5] = np.nan
    assert rf_event.audit_rf_input(d)["reasons"] == ["invalid_samples"]
    d.dt = 0.0
    assert rf_event.audit_rf_input(d)["reasons"] == ["invalid_clock"]
    with pytest.raises(TypeError):
        rf_event.audit_rf_input(np.ones(100))
    for args in (
        dict(flat_seconds=True),
        dict(flat_seconds=0),
        dict(flat_seconds=np.inf),
        dict(extreme_samples=1),
        dict(extreme_samples=2.4),
        dict(gap_key=""),
    ):
        with pytest.raises(ValueError):
            rf_event.audit_rf_input(d, **args)


@pytest.mark.parametrize("method", ["ns_gid", "group_sparse"])
def test_event_default_matches_conditioned_native_window(method):
    from scipy.signal import detrend

    dt, start = 0.05, -200.017
    samples = _trace(n=6501, dt=dt, t0=start) + np.linspace(-1, 1, 6501)
    raw = _member(samples, dt=dt, t0=start, sta="raw")
    raw["units"] = "counts"
    event = _ensemble([_member(samples, dt=dt, t0=start), raw])
    before = _snapshot(event)
    options = (
        {"preset": "mtz_group_sparse_matched"} if method == "group_sparse" else None
    )
    output = rf_event.RFdecon_event(
        event,
        method=method,
        min_p_snr=0.0,
        min_stations=1,
        gid_options=options,
    )
    assert output["rejected"] == [
        {"index": 1, "reason": "full_response_correction_required"}
    ]
    _assert_unchanged(event, before)
    assert output["status"] == "ok"
    rf = output["ensemble"].member[0]
    qc = rf["RFdecon_properties"]
    assert qc["gid_analysis_samples"] == qc["gid_wavelet_samples"] == 3001
    assert rf.t0 == pytest.approx(-30.017)
    assert output["diagnostics"]["preprocessing"]["taper_fraction"] == 0.05
    assert qc["rf_preset"] == f"mtz_{method}_matched"
    if method == "ns_gid":
        assert qc["ns_gid_candidate_scan_policy"] == "all_significant"
        assert qc["residual_fractional_improvement_floor"] == 1.0e-4
        assert not qc["ns_gid_save_iteration_history"]
        assert "ns_gid_iteration_0_candidate_lag_samples" not in qc
        replay = rf_event.RFdecon_event(
            event,
            method=method,
            min_p_snr=0.0,
            min_stations=1,
            gid_options={"gid_parameters": {"ns_gid_save_iteration_history": True}},
        )["ensemble"].member[0]
        detailed = replay["RFdecon_properties"]
        assert detailed["ns_gid_save_iteration_history"]
        assert "ns_gid_iteration_0_candidate_lag_samples" in detailed
        assert detailed["ns_gid_iterations"] == qc["ns_gid_iterations"]
        np.testing.assert_array_equal(replay.data, rf.data)

    prepared = rf_event.prepare_rf_event(event, min_p_snr=0.0, min_stations=1)
    assert prepared["sv"].shape == prepared["sv_noise"].shape == (1, 3001)
    assert prepared["wavelet_t0"].tolist() == pytest.approx([-30.017])
    conditioned = np.asarray(prepared["ensemble"].member[0].data)
    expected = detrend(samples[:, 3400:6401], axis=-1)
    ramp = 0.5 * (1 - np.cos(np.pi * np.arange(150) / 150))
    expected[:, :150] *= ramp
    expected[:, -150:] *= ramp[::-1]
    np.testing.assert_array_equal(conditioned[:, 3400:6401], expected)
    np.testing.assert_array_equal(conditioned[:, :3400], samples[:, :3400])


def test_effective_band_rejects_unresolved_source_spectrum():
    from mspasspy.algorithms.rf_bandwidth import estimate_rf_effective_band

    dt = 0.25
    samples = 41
    rng = np.random.default_rng(259)
    noise = rng.normal(size=250)
    out = estimate_rf_effective_band(
        noise[:samples], noise, dt, limits_hz=(0.025, 0.14)
    )
    assert out["status"] == "insufficient_spectral_resolution"
    assert out["frequency_resolution_hz"] == pytest.approx(1.0 / (dt * samples))
    assert "low_hz" not in out


@pytest.mark.parametrize("method", ["ns_gid", "group_sparse"])
def test_effective_band_reaches_native_solver_at_measured_passband(method):
    dt, start = 0.05, -201.0
    samples = _trace(n=6601, dt=dt, t0=start)
    event = _ensemble([_member(samples, dt=dt, t0=start)])
    before = _snapshot(event)
    options = dict(min_p_snr=0.0, min_stations=1, method=method)
    result = rf_event.RFdecon_event(event, effective_band={}, **options)
    assert result["status"] == "ok"
    rf = result["ensemble"].member[0]
    band = rf["RF_effective_band"]
    assert band == result["diagnostics"]["effective_band"][0]
    assert band["mode"] == "measured"
    assert 0.025 <= band["low_hz"] < band["high_hz"] <= 0.35
    cutoffs = band["low_hz"], band["high_hz"]
    for rule in (
        dict(bandpass=cutoffs),
        dict(effective_band={"mode": "fixed", "limits_hz": cutoffs}),
    ):
        explicit = rf_event.RFdecon_event(event, **rule, **options)
        assert explicit["status"] == "ok"
        assert explicit["ensemble"].member[0].t0 == rf.t0
        np.testing.assert_array_equal(explicit["ensemble"].member[0].data, rf.data)
    _assert_unchanged(event, before)


@pytest.mark.parametrize("method", ["ns_gid", "group_sparse"])
def test_matched_resolution_support_roundtrip(method, monkeypatch):
    from pickle import dumps, loads

    capped = method == "ns_gid"
    target = 1.0 if capped else 0.95
    settings = {"gid_resolution_energy": target}
    settings["ns_gid_max_spikes" if capped else "group_sparse_max_iterations"] = (
        1 if capped else 2
    )
    event = _ensemble([_member(_trace(n=6501, dt=0.05, t0=-200.0), dt=0.05, t0=-200.0)])
    options = dict(method=method, min_p_snr=0.0, min_stations=1)
    if not capped:
        options["bandpass"] = (0.064, 0.120)
    response, solve = [], rf_event._native_event_solve

    def capture(member, processor, *args, **kwargs):
        result = solve(member, processor, *args, **kwargs)
        response.append(np.asarray(processor.processor.actual_output().data).copy())
        return result

    monkeypatch.setattr(rf_event, "_native_event_solve", capture)
    overrides = {"gid_parameters": settings}
    proc = rf_event._event_engine(
        method, None, dict(overrides, preset=f"mtz_{method}_matched")
    )
    first = rf_event.RFdecon_event(event, gid_options=overrides, **options)
    second = rf_event.RFdecon_event(event, engine=loads(dumps(proc)), **options)
    a, b = (r["ensemble"].member[0] for r in (first, second))
    np.testing.assert_array_equal(a.data, b.data)
    spikes = rf_event.RFdecon_event(
        event, engine=proc, gid_output="spikes", **options
    )["ensemble"].member[0]
    assert spikes["RF_gid_output"] == "spikes"
    assert spikes["sta"] == a["sta"]
    wavelet = proc.processor.output_shaping_wavelet()
    zero = wavelet.sample_number(0.0)
    for series, shaped in zip(np.asarray(spikes.data), np.asarray(a.data), strict=True):
        restored = np.convolve(series, np.asarray(wavelet.data))[zero : zero + a.npts]
        np.testing.assert_allclose(restored, shaped, atol=1e-12)
    qc = a["RFdecon_properties"]
    assert qc["gid_resolution_energy"] == target
    assert qc["gid_resolution_support_capped"] == capped
    half = qc["gid_actual_o_fir_zero_lag_index"]
    assert qc["gid_actual_o_fir_npts"] == 2 * half + 1
    h = response[0] ** 2 / np.sum(response[0] ** 2)
    z = h.size // 2
    used = h[z - half : z + half + 1]
    assert qc["gid_resolution_energy_achieved"] == pytest.approx(used.sum())
    if capped:
        assert half == 600 and used.sum() < target
    else:
        assert used[1:-1].sum() < target <= used.sum()
