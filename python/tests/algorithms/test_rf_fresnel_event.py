import numpy as np
import pytest

from mspasspy.algorithms import rf_fresnel_event
from mspasspy.algorithms.rf_ps import PsRayTable
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeReferenceType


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
