import numpy as np
import pytest

from mspasspy.algorithms.rf_dgrtm import DGRtmRFMeasurement


def test_radial_vertical_receiver_dual():
    rng = np.random.default_rng(218)
    dt = 0.5
    velocity = rng.normal(size=(129, 3, 3))
    direction = rng.normal(size=velocity.shape)
    lags = np.array([[0, 3.2, 22], [2, 4.4, 27], [1, 6.1, 29]])
    options = dict(horizontal_slowness=(0.042, -0.018))
    bands = [(0.064, 0.09), (0.09, 0.12)]
    operator = DGRtmRFMeasurement(velocity, dt, lags, bands, **options)
    y = rng.normal(size=operator.prediction.shape)
    dual = operator.adjoint(y)
    assert dual.dtype == np.float64 and dual.flags.c_contiguous
    assert np.linalg.norm(dual[:, :, 0]) > 0
    np.testing.assert_allclose(
        np.vdot(dual, direction), np.vdot(y, operator.tangent(direction))
    )
    np.testing.assert_allclose(
        options["horizontal_slowness"][1] * dual[:, :, 1],
        options["horizontal_slowness"][0] * dual[:, :, 2],
        atol=1e-14,
    )
    step = 1e-5
    np.testing.assert_allclose(
        operator.tangent(direction),
        (
            operator.measure(velocity + step * direction)
            - operator.measure(velocity - step * direction)
        )
        / (2 * step),
        rtol=1e-7,
        atol=1e-10,
    )
    precision = [[0.0, 2.0, 1.0], [3.0, 1.0, 0.0]]
    obj, objective_dual = operator.objective(
        operator.prediction - y, precision=precision
    )
    np.testing.assert_allclose(obj, 0.5 * np.sum(precision * y**2))
    np.testing.assert_allclose(objective_dual, operator.adjoint(precision * y))
    with pytest.raises(ValueError, match="precision"):
        operator.objective(y, precision=-1)


def test_native_rotation_validation_and_station_order():
    rng = np.random.default_rng(42)
    v = rng.normal(size=(121, 2, 3))
    r = np.array([[[0, 1, 0], [2, 0, 0]], [[0, 0, -1], [1, 0.2, 0]]])
    lags = np.array([[0.0, 4.0], [9.0, 20.0]])
    bands = [(0.064, 0.12)]
    op = DGRtmRFMeasurement(v, 0.5, lags, bands, rotation=r)
    reversed_op = DGRtmRFMeasurement(
        v[:, ::-1], 0.5, lags[::-1], bands, rotation=r[::-1]
    )
    np.testing.assert_array_equal(op.prediction, reversed_op.prediction[::-1])
    with pytest.raises(ValueError, match="independent"):
        DGRtmRFMeasurement(v, 0.5, lags, bands, rotation=np.ones((2, 3)))
    with pytest.raises(ValueError, match="nonzero"):
        DGRtmRFMeasurement(v, 0.5, lags, bands, horizontal_slowness=(0, 0))
