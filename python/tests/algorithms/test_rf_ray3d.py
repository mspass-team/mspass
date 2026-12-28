import numpy as np
import pytest
from mspasspy.algorithms.rf_ray3d import SphericalPerturbationGrid, trace_ps_legs


def radial(z, phase):
    return np.full_like(z, 8.0 if phase == "p" else 4.0)


def grid(p_velocity, s_velocity):
    axis = np.array([-10.0, 0.0, 10.0])
    depth = np.array([0.0, 800.0])
    return SphericalPerturbationGrid(
        depth,
        axis,
        axis,
        np.broadcast_to(p_velocity, (2, 3, 3)),
        np.broadcast_to(s_velocity, (2, 3, 3)),
    )


def test_reference_and_positive_ps_time():
    depths = [410.0, 660.0]
    s = trace_ps_legs(grid(0.0, 0.0), radial, 0.0, 0.0, 90.0, 0.06, depths)
    np.testing.assert_allclose(s["dt"], 0.0, atol=1e-12)
    np.testing.assert_allclose(s["lon"], s["lon_ref"], atol=1e-12)
    f = trace_ps_legs(grid(0.025, 0.0), radial, 0.0, 0.0, 90.0, 0.06, depths)
    assert np.all(f["valid"] & (f["dt"] > 0))
    assert f["dt"][0, 1] > f["dt"][0, 0]


def test_integer_reference_velocities_match_float_reference():
    model = grid(0.0, 0.0)
    args = (0.0, 0.0, 90.0, 0.06, [410.0, 660.0])
    expected = trace_ps_legs(model, radial, *args)
    actual = trace_ps_legs(model, lambda z, phase: radial(z, phase).astype(int), *args)
    for key, value in expected.items():
        np.testing.assert_array_equal(actual[key], value)


def test_lateral_gradient_and_step_convergence():
    # A northward gradient in Vs bends the receiver S leg to the north.
    # With a fixed terminal slowness, the outgoing station momentum tilts
    # towards the fast side to satisfy the gradient condition.
    model = grid(0.0, np.array([-0.05, 0.0, 0.05])[None, :, None])
    a = trace_ps_legs(
        model, radial, [0.0, 0.0], 0.0, [90.0, 105.0], 0.05, [410.0, 660.0], step_km=5.0
    )
    b = trace_ps_legs(
        model, radial, [0.0, 0.0], 0.0, [90.0, 105.0], 0.05, [410.0, 660.0], step_km=2.5
    )
    assert np.all(a["valid"])
    assert np.all(a["lat"][0] > a["lat_ref"][0])
    np.testing.assert_allclose(a["dt"], b["dt"], atol=0.002)
    np.testing.assert_allclose(a["lat"], b["lat"], atol=3e-4)


def test_turning_ray_is_not_extrapolated():
    answer = trace_ps_legs(
        grid(0.0, 0.0), radial, 0.0, 0.0, 30.0, 0.115, [250.0, 660.0, 780.0]
    )
    assert np.array_equal(answer["valid"][0], [True, False, False])
    assert np.isnan(answer["dt"][0, 1:]).all()
    assert np.isnan(answer["lat"][0, 1:]).all()


def test_nearly_cartesian_chart_accepts_lists_and_finishes_shooting():
    radius = 1.0e8
    geographic_deg = np.rad2deg(np.array([-1000, 0, 1000]) / radius).tolist()
    vs = np.broadcast_to(np.array([-0.05, 0.0, 0.05])[None, :, None], (2, 3, 3))
    model = SphericalPerturbationGrid(
        [0, 800],
        geographic_deg,
        geographic_deg,
        np.zeros_like(vs).tolist(),
        vs.tolist(),
    )
    rays = trace_ps_legs(
        model, radial, [0], [0], [90], [0.05], [410, 660], earth_radius_km=radius
    )
    assert rays["valid"].all()
    assert np.all(rays["lat"] > rays["lat_ref"])
    assert rays["residual_s"].max() < 0.35 * radius / 6371.0


@pytest.mark.parametrize(
    "option",
    [
        {"step_km": np.inf},
        {"earth_radius_km": np.inf},
        {"momentum_tol_s": np.inf},
        {"iterations": 1.5},
        {"radial_knots": [np.nan]},
    ],
)
def test_invalid_integration_options(option):
    with pytest.raises(ValueError):
        trace_ps_legs(grid(0.0, 0.0), radial, 0.0, 0.0, 90.0, 0.05, [410], **option)
