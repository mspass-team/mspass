import numpy as np
import pytest

from mspasspy.algorithms.rf_dgrtm import DGRtmRelativePDelay, DGRtmRFMeasurement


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


def test_relinearize_preserves_measurement_and_updates_derivative():
    rng = np.random.default_rng(28)
    reference, direction = rng.normal(size=(2, 121, 4, 3))
    op = DGRtmRFMeasurement(
        reference,
        0.5,
        np.tile([7.1, 11.3], (4, 1)),
        [(0.064, 0.12)],
        horizontal_slowness=(0.042, -0.018),
    )
    weights = rng.normal(size=op.prediction.shape)
    prior_dual = op.adjoint(weights)
    prediction = 4.0 * reference + direction
    updated = op.relinearize(prediction)
    np.testing.assert_array_equal(updated.prediction, op.measure(prediction))
    np.testing.assert_array_equal(op.adjoint(weights), prior_dual)
    assert not np.array_equal(updated.adjoint(weights), prior_dual)
    step = 1.0e-5
    finite = (
        op.measure(prediction + step * direction)
        - op.measure(prediction - step * direction)
    ) / (2 * step)
    tangent = updated.tangent(direction)
    np.testing.assert_allclose(tangent, finite, rtol=1.0e-7, atol=1.0e-10)
    np.testing.assert_allclose(
        np.vdot(tangent, weights),
        np.vdot(direction, updated.adjoint(weights)),
        atol=1.0e-13,
    )


def test_relative_p_delay_sign_mean_projection_and_adjoint():
    rng = np.random.default_rng(152)
    dt = 0.25
    reference = rng.normal(size=(21, 3, 3))
    polarization = [[0.8, 0.0, 0.4], [0.5, 0.1, 0.0], [0.0, -1.0, 1.5]]
    window = rng.uniform(size=reference.shape[:2])
    op = DGRtmRelativePDelay(reference, dt, window, polarization=polarization)
    derivative = np.gradient(reference, dt, axis=0)
    delays = np.array([0.1, -0.25, 0.4])
    np.testing.assert_allclose(
        op.tangent(-derivative * delays[None, :, None]), delays - delays.mean()
    )
    np.testing.assert_allclose(op.tangent(-0.2 * derivative), 0.0, atol=1e-15)
    np.testing.assert_array_equal(op.adjoint(np.ones(3)), 0.0)
    direction = rng.normal(size=reference.shape)
    delay_dual = np.array([-2.0, 0.4, 1.0])
    dual = op.adjoint(delay_dual)
    assert dual.dtype == np.float64 and dual.flags.c_contiguous
    np.testing.assert_allclose(
        np.vdot(dual, direction), np.vdot(delay_dual, op.tangent(direction))
    )
    window[:, 1] = -1.0
    with pytest.raises(ValueError, match="nonnegative"):
        DGRtmRelativePDelay(reference, dt, window, polarization=polarization)
    window[:, 1] = 0.0
    with pytest.raises(ValueError, match="derivative energy"):
        DGRtmRelativePDelay(reference, dt, window, polarization=polarization)
