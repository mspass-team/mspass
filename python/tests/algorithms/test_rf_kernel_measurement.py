import numpy as np
import pytest

from mspasspy.algorithms.rf_kernel_measurement import RFKernelMeasurement


@pytest.mark.parametrize("nfft", [105, 210])
def test_stabilized_ratio_linearization(nfft):
    rng = np.random.default_rng(57)
    ref = rng.normal(size=(3, 2, 105))
    op = RFKernelMeasurement(
        ref,
        0.5,
        np.tile([0.0, 2.11, 2.11, 52.0], (3, 1)),
        [(0.0, 0.2), (0.2, 0.5)],
        nfft=nfft,
        gaussian_hz=0.22,
    )
    dx = rng.normal(size=ref.shape)
    tangent = op.tangent(dx)
    y = rng.normal(size=tangent.shape)
    fd = (op.measure(ref + 1.0e-6 * dx) - op.measure(ref - 1.0e-6 * dx)) / 2.0e-6
    np.testing.assert_allclose(tangent, fd, atol=1.0e-8, rtol=1.0e-7)
    np.testing.assert_allclose(
        np.vdot(y, tangent), np.vdot(op.adjoint(y), dx), atol=1.0e-12
    )


def test_known_delay_and_denominator_response():
    ref = np.zeros((1, 2, 101))
    ref[0, 0, 18] = ref[0, 1, 12] = 1
    op = RFKernelMeasurement(ref, 0.5, [[2.0, 3.0, 4.0]], [(0.0, 1.0)], nfft=201)
    np.testing.assert_allclose(op.measure(ref), [[[0.0, 1 / 1.01, 0.0]]], atol=1.0e-14)
    dx = ref.copy()
    dx[:, 0] = 0.0
    np.testing.assert_allclose(op.tangent(dx)[0, 0, 1], -0.99 / 1.01**2)
    with pytest.raises(ValueError, match="denominator"):
        RFKernelMeasurement(ref[:, ::-1] * 0.0, 0.5, [[3.0]], [(0.0, 1.0)])
