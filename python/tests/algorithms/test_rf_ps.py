import pickle

import numpy as np
import pytest

from mspasspy.algorithms.rf_ps import PsRayTable
from mspasspy.algorithms.rf_ray3d import SphericalPerturbationGrid
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble


def test_ps_moveout_keeps_station_identity_after_filtering():
    event = SeismogramEnsemble()
    for i in range(3):
        m = Seismogram(100)
        m["source_id"], m["net"], m["sta"] = "quake", "TA", f"A{i}"
        m["site_lat"], m["site_lon"], m["baz"], m["p_s_km"] = (
            0.0,
            0.0,
            90.0,
            0.04 + i * 0.01,
        )
        m.set_live()
        event.member.append(m)
    event.set_live()
    velocity = np.zeros((2, 2, 2))
    grid = SphericalPerturbationGrid(
        np.array([0.0, 700.0]),
        np.array([-15.0, 15.0]),
        np.array([-15.0, 15.0]),
        velocity + 0.01,
        velocity,
    )
    table = PsRayTable.trace(
        event,
        grid,
        lambda z, phase: np.full_like(z, 8.0 if phase == "p" else 4.0),
        [410.0, 660.0],
    )
    worker = pickle.loads(pickle.dumps(table))
    np.testing.assert_array_equal(worker.rays["depth"], [410.0, 660.0])
    expected = table.rays["lag"] + table.rays["dt"]
    assert not np.allclose(expected[0], expected[2])
    for i in (2, 0):
        np.testing.assert_array_equal(worker(event.member[i]), expected[i])
    worker.rays["valid"][0, -1] = False
    with pytest.raises(ValueError, match="unsupported"):
        worker(event.member[0])
    event.member[2]["sta"] = "A0"
    with pytest.raises(ValueError, match="duplicate"):
        PsRayTable(event, table.rays)
