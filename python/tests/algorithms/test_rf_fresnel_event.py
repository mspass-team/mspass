import sys
import types

import numpy as np
import pytest

from mspasspy.algorithms import rf_fresnel_event
from mspasspy.algorithms.rf_ps import PsRayTable
from mspasspy.ccore.seismic import (
    Seismogram,
    SeismogramEnsemble,
    TimeReferenceType,
    TimeSeries,
)


# These checks exercise lag-grid wiring without requiring a converged fit.
_WIRING_GID = {"gid_parameters": {"group_sparse_max_iterations": 12}}


def _event(name, invalid_index=None):
    ensemble = SeismogramEnsemble()
    t = np.arange(6401) * 0.05 - 200.0
    rng = np.random.default_rng(sum(map(ord, name)))
    for i in range(3):
        trace = Seismogram(len(t))
        trace.t0, trace.dt, trace.tref = t[0], 0.05, TimeReferenceType.Relative
        trace["source_id"], trace["net"], trace["sta"] = name, "XX", f"S{i}"
        trace["record_id"] = f"{name}/XX/S{i}"
        trace.set_live()
        a = np.asarray(trace.data)
        a[:] = rng.normal(0, 0.001, a.shape)
        a[2] += np.exp(-(t**2))
        a[1] -= 0.3 * np.exp(-((t - (25.0 + 0.1 * i)) ** 2))
        ensemble.member.append(trace)
    ensemble.set_live()
    lag = np.tile([24.0, 25.0, 26.0], (3, 1))
    shift = np.tile([[0.0], [0.1], [0.2]], (1, 3))
    valid = np.ones_like(lag, dtype=bool)
    if invalid_index is not None:
        valid[invalid_index, 0] = False
    table = PsRayTable(
        ensemble,
        dict(
            lag=lag,
            dt=shift,
            lat=np.full_like(lag, 41.0),
            lon=np.full_like(lag, -90.0),
            valid=valid,
            depth=[390.0, 400.0, 410.0],
        ),
    )
    return ensemble, table


def test_adapter_joins_station_geometry_and_preserves_p_clock(monkeypatch):
    events, tables = zip(_event("e0", invalid_index=1), _event("e1"), _event("e2"))
    # Reordering after tracing must preserve station P-relative comparison times.
    original = events[1]
    reordered = SeismogramEnsemble(original, 3)
    for k in (2, 0, 1):
        reordered.member.append(original.member[k])
    reordered.set_live()
    events = [events[0], reordered, events[2]]

    def solve(
        sv, l, dt, t0, source_t0, noise, times, lat, lon, depth, event_ids, **opts
    ):
        assert sv.shape == l.shape == noise.shape == (8, 3001)
        assert dt == 0.05
        np.testing.assert_allclose(t0, -30.0)
        np.testing.assert_allclose(source_t0, t0)
        np.testing.assert_allclose(
            times[:, 1], [25.0, 25.2, 25.2, 25.0, 25.1, 25.0, 25.1, 25.2]
        )
        np.testing.assert_array_equal(event_ids, [0, 0, 1, 1, 1, 2, 2, 2])
        np.testing.assert_array_equal(opts["weights"], [1, 3, 4, 5, 6, 7, 8, 9])
        np.testing.assert_array_equal(
            opts["band_support"], bands[[0, 2, 3, 4, 5, 6, 7, 8]]
        )
        r = np.zeros_like(times)
        r[:, 1] = -0.3
        return dict(reflectivity=r, local_reflectivity=np.zeros_like(r))

    bands = np.ones((9, 3), dtype=bool)
    bands[[1, 3, 6], [1, 2, 0]] = False
    monkeypatch.setattr(rf_fresnel_event, "fresnel_deconvolve", solve)
    rf = rf_fresnel_event.RFdecon_fresnel_events(
        events,
        tables,
        solver_options={"weights": np.arange(1, 10), "band_support": bands},
    )
    assert rf["rejected"] == [
        {"event_index": 0, "index": 1, "reason": "unsupported_ps_ray"}
    ]
    assert rf["indices"].tolist() == [
        [0, 0],
        [0, 2],
        [1, 0],
        [1, 1],
        [1, 2],
        [2, 0],
        [2, 1],
        [2, 2],
    ]
    for i, j in rf["indices"]:
        diag = rf["diagnostics"]
        expected = diag["times"][(rf["indices"] == [i, j]).all(axis=1), 1][0]
        out = next(
            x for x in rf["ensembles"][i].member if x["RF_fresnel"]["index"] == j
        )
        assert out["record_id"] == events[i].member[j]["record_id"]
        assert out.npts == 3001 and out.dt == 0.05 and out.t0 == pytest.approx(-30.0)
        assert out.t0 + out.dt * np.argmin(np.asarray(out.data)) == pytest.approx(
            expected
        )
        local = next(
            x
            for x in rf["local_ensembles"][i].member
            if x["record_id"] == out["record_id"]
        )
        assert local.live and not np.any(np.asarray(local.data))
        assert events[i].member[j].t0 == -200.0


def test_fresnel_native_synthetic():
    events, tables = zip(_event("e0"), _event("e1"), _event("e2"))
    rf = rf_fresnel_event.RFdecon_fresnel_events(events, tables)
    assert rf["status"] == "ok" and len(rf["indices"]) == 9
    for k in ("reflectivity", "local_reflectivity"):
        r = rf["diagnostics"]["fit"][k]
        assert r.shape == (9, 3) and np.isfinite(r).all()
        np.testing.assert_allclose(r[:, 1], -0.3, atol=0.005)
        np.testing.assert_array_equal(r[:, [0, 2]], 0.0)


def test_penalty_weights_preserve_mean_and_neutral_gaps():
    native = np.arange(-5.0, 21.0)
    scale = rf_fresnel_event._native_penalty_grid(
        np.array([0.0, 1.0, 3.0, np.nan, 17.0, 20.0]),
        np.array([0.0, 1.0, 0.5, 0.0, 0.1, 0.0]),
        np.array([True, True, True, False, True, True]),
        native,
        0.5,
    )
    assert scale.mean() == pytest.approx(1.0)
    assert scale[native == 1] < 1.0 and scale[native == 20] > 1.0
    np.testing.assert_array_equal(
        scale[(native < 0.0) | ((native > 3.0) & (native < 17.0))], 1.0
    )


def test_fresnel_donors_must_have_native_lag_support(monkeypatch):
    # Fix the matched statistics to isolate the geometric donor count.
    monkeypatch.setattr(rf_fresnel_event, "_filtered", lambda trace, _: trace[:, None])
    monkeypatch.setattr(
        rf_fresnel_event, "_matched", lambda *args: (lambda data: data.copy(), None)
    )
    native = np.arange(5.0)
    ray = np.array([[1.0, 2.0, 3.0], [41.0] * 3, [-90.0] * 3])
    prep = {
        "t0": [0.0],
        "wavelet_t0": [0.0],
        "sv": np.array([[10.0, 10.0, 1.0]]),
        "wavelets": np.ones((1, 3)),
        "sv_noise": np.ones((1, 3)),
    }
    # At lag 1 the target has only one usable donor. Lag 2 has two and
    # is reinforced. Lag 3 balances its weight without supporting a spike.
    clocks = (
        native,
        np.where(native <= 3, native, np.nan),
        np.where(native >= 2, native, np.nan),
        np.full_like(native, np.nan),
    )
    rows = [(i, 0, i, ray, prep, 0, clock, None) for i, clock in enumerate(clocks)]
    scales = rf_fresnel_event._native_penalties(
        rows,
        np.array([390.0, 410.0, 430.0]),
        1.0,
        len(rows),
        bands=((0.064, 0.12),),
        min_events=2,
    )
    np.testing.assert_array_equal(scales[0], [1.0, 1.0, 0.75, 1.25, 1.0])
    np.testing.assert_array_equal(scales[-1], np.ones_like(native))
    np.testing.assert_allclose(np.mean(scales, axis=1), 1.0)


def test_native_sparse_spatial_control_uses_identical_native_dictionary():
    from mspasspy.algorithms.rf_event import RFdecon_event

    events, tables = zip(_event("e0", invalid_index=1), _event("e1"), _event("e2"))
    # Include quiet Ps lags as well as the common signal to exercise the
    # mean-preserving redistribution across the native time samples.
    for table in tables:
        rays = table.rays
        for key in ("dt", "lat", "lon", "valid"):
            rays[key] = np.pad(rays[key], ((0, 0), (1, 2)), mode="edge")
        rays["lag"] = np.tile([10.0, 24.0, 25.0, 26.0, 40.0, 55.0], (3, 1))
        rays["depth"] = [200.0, 390.0, 400.0, 410.0, 560.0, 720.0]
    rng = np.random.default_rng(987)
    for event in events:
        for trace in event.member:
            data = np.asarray(trace.data)
            data[1] += rng.normal(0, 0.05, trace.npts)
    options = dict(
        min_p_snr=1.0,
        min_stations=1,
        gid_options=_WIRING_GID,
        gid_output="spikes",
    )
    native = RFdecon_event(events[0], method="group_sparse", **options)
    fit = rf_fresnel_event.RFdecon_group_sparse_events(events, tables, **options)
    unity = rf_fresnel_event.RFdecon_group_sparse_events(
        events, tables, spatial_options={"min_events": 3}, **options
    )
    assert len(fit["indices"]) == 9  # The partially covered ray retains its local RF.
    np.testing.assert_array_equal(fit["indices"], unity["indices"])
    for actual, standard in zip(
        fit["local_ensembles"][0].member, native["ensemble"].member, strict=True
    ):
        np.testing.assert_array_equal(
            np.asarray(actual.data), np.asarray(standard.data)
        )
    for standard, no_coherence in zip(
        fit["local_ensembles"], unity["ensembles"], strict=True
    ):
        for original, result in zip(standard.member, no_coherence.member, strict=True):
            np.testing.assert_array_equal(
                np.asarray(original.data), np.asarray(result.data)
            )
            assert result["RF_spatial_group_sparse"]["status"] == "unity"
    assert all(
        rf["RF_gid_output"] == "spikes"
        for event in fit["ensembles"]
        for rf in event.member
    )
    adjusted = [r for r in fit["diagnostics"]["stations"] if "min_scale" in r]
    assert adjusted and all(r["min_scale"] < 1 < r["max_scale"] for r in adjusted)
    assert all(r["status"] == "ok" for r in adjusted)

    assert any(
        not np.array_equal(np.asarray(a.data), np.asarray(b.data))
        for joint, local in zip(fit["ensembles"], fit["local_ensembles"], strict=True)
        for a, b in zip(joint.member, local.member, strict=True)
    )


def test_native_sparse_spatial_indices_after_quality_control():
    events, tables = zip(_event("e0"), _event("e1"), _event("e2"))
    events[0].kill()
    events[1].member[0].kill()
    result = rf_fresnel_event.RFdecon_group_sparse_events(
        events, tables, min_stations=1, min_p_snr=3.0, gid_options=_WIRING_GID
    )
    assert result["ensembles"][0].dead()
    assert result["indices"].tolist() == [[1, 1], [1, 2], [2, 0], [2, 1], [2, 2]]
    assert all(row["status"] == "unity" for row in result["diagnostics"]["stations"])


def test_native_sparse_uses_aligned_sensitivity_tile():
    from scipy.sparse import csr_matrix
    from mspasspy.algorithms.rf_sensitivity import SensitivityKernelTile

    events, tables = zip(_event("e0"), _event("e1"), _event("e2"))
    depths = tables[0].rays["depth"]
    shape = (9, 1, len(depths))
    h = np.ones(shape)
    h[3:6] *= -1
    innovations = np.zeros(shape)
    innovations[..., 1] = 40 * h[..., 1]
    identities = tuple(
        tuple(member[key] for key in table.keys)
        for event, table in zip(events, tables)
        for member in event.member
    )
    kernel = SensitivityKernelTile(
        csr_matrix(h.reshape(-1, 1)),
        innovations,
        np.ones(shape),
        identities,
        [[0.064, 0.12]],
        depths,
    )
    result = rf_fresnel_event.RFdecon_group_sparse_events(
        events,
        tables,
        min_stations=1,
        min_p_snr=1.0,
        gid_options=_WIRING_GID,
        spatial_options={"sensitivity_kernel": kernel, "threshold": 1.0},
    )
    rows = result["diagnostics"]["stations"]
    assert len(rows) == 9 and all(
        row["evidence"] == "sensitivity_kernel" for row in rows
    )
    assert any(row.get("min_scale", 1.0) < 1.0 for row in rows)
    kernel.identities = identities[::-1]
    with pytest.raises(ValueError, match="identities"):
        rf_fresnel_event.RFdecon_group_sparse_events(
            events,
            tables,
            min_stations=1,
            min_p_snr=1.0,
            gid_options=_WIRING_GID,
            spatial_options={"sensitivity_kernel": kernel},
        )


def test_native_sparse_weights_for_one_held_out_model_gather():
    from dataclasses import replace
    from mspasspy.algorithms.rf_sensitivity import HeldOutRFModel

    event, table = _event("target")
    depths = table.rays["depth"]
    shape = (len(event.member), 1, len(depths))
    innovations = np.ones(shape)
    predicted = np.zeros(shape)
    predicted[..., 1] = 40.0
    lags = table.rays["lag"] + table.rays["dt"]
    tile = HeldOutRFModel(
        innovations,
        predicted,
        np.ones(shape),
        tuple(tuple(m[k] for k in table.keys) for m in event.member),
        [[0.064, 0.12]],
        depths,
        lags,
        ("train0", "train1"),
        2,
    )

    def run(tile):
        return rf_fresnel_event.RFdecon_group_sparse_events(
            [event],
            [table],
            min_stations=1,
            min_p_snr=1.0,
            gid_options=_WIRING_GID,
            spatial_options={"model_prediction": tile, "threshold": 1.0},
        )

    result = run(tile)
    rows = result["diagnostics"]["stations"]
    assert rows and all(r["evidence"] == "model_prediction" for r in rows)
    assert any(r.get("min_scale", 1.0) < 1.0 < r.get("max_scale", 1.0) for r in rows)
    tiny = run(replace(tile, innovations=innovations * 1e-8))
    adjustments = [
        abs(r.get(name, 1.0) - 1.0)
        for r in tiny["diagnostics"]["stations"]
        for name in ("min_scale", "max_scale")
    ]
    assert 0.0 < max(adjustments) < 1e-8
    neutral = run(replace(tile, event_count=1))
    for local, RF in zip(
        result["local_ensembles"][0].member, neutral["ensembles"][0].member, strict=True
    ):
        np.testing.assert_array_equal(np.asarray(local.data), np.asarray(RF.data))
        assert RF["RF_spatial_group_sparse"]["status"] == "unity"
    with pytest.raises(ValueError, match="overlap"):
        run(replace(tile, training_events=("target", "train1")))
    with pytest.raises(ValueError, match="lags"):
        run(replace(tile, lags=lags + 0.5))


def test_shape_native_grid_preserves_signed_edges_without_wrapping():
    t = 0.05 * np.arange(401) - 8.01
    series = np.zeros_like(t)
    series[[0, 200, 400]] = [1, -2, 0.2]
    sparse = series != 0
    shape = rf_fresnel_event.shape_spikes
    np.testing.assert_allclose(
        shape(series, t, 0.05, t[0], len(t)),
        shape(series[sparse], t[sparse], 0.05, t[0], len(t)),
        atol=1e-13,
    )


def test_ns_gid_spatial_recovery_uses_signed_donors_in_same_split():
    events, tables = zip(_event("e0"), _event("e1"), _event("e2"))
    donors = [{}, {}, {}]
    # e1 and e2 illuminate all three target stations. The target does not
    # supply donor observations. One target observes the opposite polarity.
    np.asarray(events[0].member[2].data)[1] *= -1
    for e in (1, 2):
        for j, member in enumerate(events[e].member):
            ts = TimeSeries(3001)
            ts.t0, ts.dt, ts.tref = -30.0, 0.05, TimeReferenceType.Relative
            ts["source_id"], ts["net"], ts["sta"] = (
                member["source_id"],
                member["net"],
                member["sta"],
            )
            ts.set_live()
            np.asarray(ts.data)[1100 + 2 * j] = -0.3
            donors[e][j] = ts

    family = [10, 40, 20]

    def evaluate(splits, order=(0, 1, 2), members=(0, 1, 2)):
        tiles, sources = [], []
        for e in order:
            ensemble = SeismogramEnsemble()
            for j in members:
                ensemble.member.append(events[e].member[j])
            ensemble.set_live()
            tiles.append(ensemble)
            sources.append(
                {i: donors[e][j] for i, j in enumerate(members) if j in donors[e]}
            )
        return rf_fresnel_event.RFdecon_ns_gid_events(
            tiles,
            [tables[i] for i in order],
            directions=order,
            source_families=[family[i] for i in order],
            splits=[splits[i] for i in order],
            donor_spikes=sources,
            min_p_snr=0.01,
            preprocessing="matched",
            gid_output="spikes",
        )

    result = evaluate([0, 0, 0])
    active = result["diagnostics"]["stations"]
    assert [r["index"] for r in active if "min_scale" in r] == [0, 1]
    assert all(0.5 <= r["min_scale"] < 1.0 for r in active[:2])
    assert all(r["qc"]["ns_gid_assisted_supported_lags"] > 0 for r in active[:2])
    reversed_order = evaluate([0, 0, 0], order=(2, 0, 1), members=(2, 1, 0))
    rows = {rf["record_id"]: rf for rf in reversed_order["ensembles"][1].member}
    for rf in result["ensembles"][0].member:
        reordered = rows[rf["record_id"]]
        np.testing.assert_array_equal(rf.data, reordered.data)
        old, new = rf["RF_spatial_ns_gid"], reordered["RF_spatial_ns_gid"]
        assert old.get("min_scale") == new.get("min_scale")
        qc, reorder_qc = rf["RFdecon_properties"], reordered["RFdecon_properties"]
        assert qc == reorder_qc
    held = evaluate([0, 0, 1])
    assert np.array_equal(held["indices"], result["indices"])
    assert all("min_scale" not in r for r in held["diagnostics"]["stations"])
    for local, joint in zip(held["local_ensembles"], held["ensembles"], strict=True):
        for x, y in zip(local.member, joint.member, strict=True):
            np.testing.assert_array_equal(x.data, y.data)


def test_signed_native_evidence_crosses_zero_but_leaves_gaps_neutral():
    clock = np.arange(11, dtype=float)
    value, covered = rf_fresnel_event._native_evidence_grid(
        np.array([0, 2, 5, 8, 10], dtype=float),
        np.array([0.8, -0.8, 1.0, 0.2, 0.6]),
        np.array([True, True, False, True, True]),
        clock,
    )
    np.testing.assert_allclose(
        value, [0.8, 0.0, -0.8, 0.0, 0.0, 0.0, 0.0, 0.0, 0.2, 0.4, 0.6]
    )
    assert covered[1] and not covered[5]


def test_fold_codes_reject_missing_and_rank_numerically():
    np.testing.assert_array_equal(
        rf_fresnel_event._ordered_fold_codes([12, "east", 2, 2.0]), [1, 2, 0, 0]
    )
    for invalid in (None, np.nan, [], float("inf"), ""):
        with pytest.raises(ValueError, match="fold labels"):
            rf_fresnel_event._ordered_fold_codes([invalid])


def test_coda_selector_separates_spatial_and_p_synchronous_votes(monkeypatch):
    from mspasspy.algorithms import rf_coda

    rows = []
    for event in range(3):
        for station, lon in enumerate([0.0, -3.0, 3.0]):
            votes = [-8.0, np.nan, 0.0] if station == 0 else [0.0, np.nan, 0.0]
            if event == 0:
                votes[2] = 8.0
            rows.append(
                dict(
                    event_index=event,
                    station=(event, station),
                    ray=([20.0, 30.0, 40.0], [0.0] * 3, [lon] * 3),
                    spikes=np.ones(1),
                    clock=np.arange(19.0, 42.0),
                    fixture_votes=votes,
                )
            )

    def observed_and_predicted(tile, depth, dt, bands, correlations):
        # A delay of 1 s is resolvable for this white unit-pulse control.
        correlations[:] = [np.array([[1.0, 0.0]]) for _ in tile]
        votes = np.asarray([row["fixture_votes"] for row in tile])[:, None, :]
        return votes, votes

    monkeypatch.setattr(rf_coda, "_band_projections", observed_and_predicted)
    args = (rows, np.array([390.0, 400.0, 410.0]), 1.0)
    options = dict(
        directions=(0, 1, 2),
        source_families=(0, 1, 2),
        splits=(0, 0, 0),
        bands=((0.08, 0.12),),
    )
    neutral, _ = rf_coda.coda_penalties(*args, **options)
    assert neutral[0][1] < 1.0 and neutral[0][21] == 1.0
    for row in rows[1:3]:
        row["ray"][0][-1] = 41.0
        row["fixture_votes"][1] = 8.0
    scales, diagnostics = rf_coda.coda_penalties(*args, **options)
    assert scales[0][1] < 1.0 < scales[0][21]
    np.testing.assert_array_equal(scales[0][2:21], 1.0)
    assert diagnostics[0]["structure_by_band"] == diagnostics[0]["coda_by_band"] == [1]


def test_coda_keeps_ensemble_event_identity_and_station_qc():
    events, tables = zip(_event("e0"), _event("e1"))
    events[0]["source_id"] = "e0"
    for member in events[0].member:
        member.erase("source_id")
    events[0].member[0].erase("sta")
    events[1].member[0]["sta"] = events[1].member[1]["sta"]
    options = dict(min_stations=1, min_p_snr=1.0, gid_options=_WIRING_GID)
    coda_options = dict(
        directions=(0, 1),
        source_families=(0, 1),
        splits=(0, 0),
        coherence_strength=0.0,
    )
    result = rf_fresnel_event.RFdecon_group_sparse_events(
        events, tables, coda_options=coda_options, **options
    )
    assert result["indices"].tolist() == [[0, 1], [0, 2], [1, 2]]
    rejected = {(r["event_index"], r["index"]): r["reason"] for r in result["rejected"]}
    assert rejected == {
        (0, 0): "missing_station",
        (1, 0): "duplicate_station",
        (1, 1): "duplicate_station",
    }
    assert not events[0].member[1].is_defined("source_id")
    assert result["ensembles"][0].member[0]["source_id"] == "e0"
    events[0].member[1]["source_id"] = "unrelated"
    with pytest.raises(ValueError, match="one event identity"):
        rf_fresnel_event.RFdecon_group_sparse_events(
            events, tables, coda_options=coda_options, **options
        )


def test_coda_interpolates_only_the_shared_frequency_bands():
    from mspasspy.algorithms.rf_coda import _band_update

    valid = np.array([[True, False, False], [False, True, True], [False, True, False]])
    weights = np.array([[0.4, 0, 0], [0, -0.2, -0.4], [0, 0.8, 0]])
    update = _band_update(
        np.array([1.0, 2.0, 3.0]), weights, valid, np.arange(1.0, 3.1, 0.5)
    )
    np.testing.assert_allclose(update, [0.4, 0.0, 0.3, -0.3, -0.4])


def test_native_joint_fit_updates_only_sv_on_the_same_clock(monkeypatch):
    event, table = _event("e0")
    event.member[1].kill()
    coordinates = np.array([[0.0, 0.0], [10.0, 0.0], [20.0, 10.0]])
    seen, native_l = [], []

    def fit(
        sv, longitudinal, spikes, xy_km, dt, t0, *, valid, band_hz, longitudinal_spikes
    ):
        assert (
            sv.shape
            == longitudinal.shape
            == spikes.shape
            == valid.shape
            == longitudinal_spikes.shape
        )
        native_l.append(longitudinal_spikes.copy())
        np.testing.assert_array_equal(xy_km, coordinates[[0, 2]])
        np.testing.assert_allclose(band_hz, [[0.0, 10.0], [0.0, 10.0]])
        assert dt == 0.05 and t0 == -30.0
        k = np.flatnonzero(valid[0])[len(np.flatnonzero(valid[0])) // 2]
        changed = spikes.copy()
        changed[0, k] += 0.1
        seen.append(k)
        return dict(
            spikes=changed,
            slope=changed * 0,
            incident=longitudinal,
            path=sv * 0,
            diagnostics={"status": "ok"},
        )

    module = types.ModuleType("mspasspy.algorithms.rf_joint_fit")
    module.fit_event_wavefield = fit
    monkeypatch.setitem(sys.modules, module.__name__, module)
    results = [
        rf_fresnel_event.RFdecon_group_sparse_events(
            [event],
            None if output == "spikes" else [table],
            joint_options={"coordinates_km": [coordinates]},
            gid_output=output,
            min_stations=1,
            min_p_snr=1.0,
            gid_options=_WIRING_GID,
        )
        for output in ("spikes", "shaped")
    ]
    assert seen[0] == seen[1]
    local_l = np.stack(
        [np.asarray(rf.data)[2] for rf in results[0]["local_ensembles"][0].member]
    )
    assert np.any(local_l)
    for captured in native_l:
        np.testing.assert_array_equal(captured, local_l)
    for result in results:
        assert result["indices"].tolist() == [[0, 0], [0, 2]]
        assert result["diagnostics"]["wavefield"][0]["indices"].tolist() == [0, 2]
        for idx, (out, local) in enumerate(
            zip(result["ensembles"][0].member, result["local_ensembles"][0].member)
        ):
            np.testing.assert_array_equal(
                np.asarray(out.data)[[0, 2]], np.asarray(local.data)[[0, 2]]
            )
            if idx:
                np.testing.assert_array_equal(
                    np.asarray(out.data), np.asarray(local.data)
                )
    inc = [
        np.asarray(r["ensembles"][0].member[0].data)[1]
        - np.asarray(r["local_ensembles"][0].member[0].data)[1]
        for r in results
    ]
    np.testing.assert_allclose(inc[0][seen[0]], 0.1)
    assert np.count_nonzero(inc[0]) == 1 < np.count_nonzero(inc[1])
    assert np.argmax(np.abs(inc[1])) == seen[1]


def test_native_sparse_combines_covariance_and_independent_signed_donors():
    events, tables = zip(_event("e0"), _event("e1"), _event("e2"))
    for table in tables:
        rays = table.rays
        for key in ("dt", "lat", "lon", "valid"):
            rays[key] = np.pad(rays[key], ((0, 0), (1, 2)), mode="edge")
        rays["lag"] = np.tile([10.0, 24.0, 25.0, 26.0, 40.0, 55.0], (3, 1))
        rays["depth"] = [200.0, 390.0, 400.0, 410.0, 560.0, 720.0]
    rng = np.random.default_rng(987)
    for event in events:
        for trace in event.member:
            np.asarray(trace.data)[1] += rng.normal(0, 0.05, trace.npts)
    folds = {
        "threshold": 1.0,
        "directions": [0, 1, 2],
        "source_families": ["A", "B", "C"],
        "splits": ["tile", "tile", "tile"],
    }

    def fit(labels):
        return rf_fresnel_event.RFdecon_group_sparse_events(
            events,
            tables,
            min_stations=1,
            min_p_snr=1.0,
            gid_output="spikes",
            gid_options={
                "gid_parameters": {
                    "group_sparse_max_iterations": 12,
                    "group_sparse_noise_covariance": True,
                }
            },
            spatial_options=labels,
        )

    joint = fit(folds)
    rows = joint["diagnostics"]["stations"]
    assert any(row["status"] == "ok" for row in rows)
    for ensembles in (joint["local_ensembles"], joint["ensembles"]):
        assert all(
            trace["RFdecon_properties"]["group_sparse_noise_covariance_applied"]
            for ensemble in ensembles
            for trace in ensemble.member
        )

    separated = fit({**folds, "splits": ["tile", "tile", "other"]})
    np.testing.assert_array_equal(joint["indices"], separated["indices"])
    assert all(
        row["status"] == "unity" for row in separated["diagnostics"]["stations"]
    )
    for local, result in zip(
        separated["local_ensembles"], separated["ensembles"], strict=True
    ):
        for original, trace in zip(local.member, result.member, strict=True):
            np.testing.assert_array_equal(original.data, trace.data)
