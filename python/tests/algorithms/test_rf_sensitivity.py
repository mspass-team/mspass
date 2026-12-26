import numpy as np
from scipy.sparse import csr_matrix

from mspasspy.algorithms.rf_sensitivity import SensitivityKernelTile, kernel_evidence


def test_kernel_evidence_predicts_opposite_polarity_and_marginalizes_volume():
    h = csr_matrix([[2.0], [2.0], [-2.0], [2.0], [2.0]])
    shape = (5, 1, 1)
    data = np.array([0.0, 1e5, -20.0, 20.0, -1e5]).reshape(shape)
    identities = (
        ("A", "XX", "a"),
        ("A", "XX", "b"),
        ("B", "XX", "c"),
        ("C", "XX", "d"),
        ("D", "XX", "e"),
    )
    tile = SensitivityKernelTile(
        h, data, np.ones(shape), identities, [[0.06, 0.12]], [400.0]
    )
    events = np.array([0, 0, 1, 2, 3])
    longitude = np.array([[0.0], [0.0], [0.0], [0.0], [20.0]])

    def score():
        return kernel_evidence(
            tile.prepare(identities, tile.bands, tile.depths),
            np.arange(5),
            np.ones(shape),
            np.zeros((5, 1)),
            longitude,
            tile.depths,
            events,
            np.full(shape, 100.0),
            2,
        )[1][0, 0, 0]

    independent_score = score()
    assert independent_score > 6
    tile.innovations[1] = -1e8
    assert score() == independent_score  # Entire target event is excluded.
    tile.volume = 10 * h.copy()
    assert 0 < score() < independent_score / 5
    tile.volume = None
    tile.innovations[3] = -20.0
    assert abs(score()) < 1e-12  # Signed boundary projections cancel.


def test_displaced_phase_support_centers_on_signed_arrival_and_respects_gaps():
    from mspasspy.algorithms.rf_fresnel_event import _arrival_penalty_grid

    lag = np.arange(30.0, 50.01, 0.25)
    clock = np.arange(30.0, 50.01, 0.125)
    center = np.flatnonzero(lag == 40.0)
    # At the old phase center the reference sign is negative. The separate
    # positive phase is stronger in both modeled and observed records.
    reference = -np.exp(-0.5 * ((lag - 40.0) / 1.5) ** 2)[None, :]
    forecast = (
        -np.exp(-0.5 * ((lag - 41.0) / 1.5) ** 2)
        + 3.0 * np.exp(-0.5 * ((lag - 45.0) / 0.4) ** 2)
    )[None, :]
    noise = np.full_like(reference, 0.02)
    observed = forecast.copy()
    innovation = (forecast - reference) / noise
    available = np.ones_like(reference, dtype=bool)

    def weights(obs, mask, coefficient_clock=clock, predicted=innovation):
        return _arrival_penalty_grid(
            lag,
            coefficient_clock,
            ((obs - reference) / noise, predicted, reference, noise, mask),
            center,
            8.0,
            3.0,
            0.5,
        )

    scale = weights(observed, available)
    assert clock[np.argmin(scale)] == 41.0 and scale.min() < 0.8
    assert scale.max() == 1.0
    assert scale[clock == 45.0] == 1.0
    assert lag[np.abs(innovation[0]).argmax()] != 41.0
    wrong_sign = observed.copy()
    wrong_sign[:, lag == 41.0] *= -1.0
    assert weights(wrong_sign, available)[clock == 41.0] == 1.0

    np.testing.assert_array_equal(weights(reference, available), 1.0)
    np.testing.assert_array_equal(
        weights(observed, available, predicted=np.zeros_like(innovation)), 1.0
    )
    np.testing.assert_array_equal(
        weights(observed, available, predicted=100.0 * innovation), 1.0
    )
    np.testing.assert_array_equal(
        weights(
            reference + 1e-3 * (observed - reference),
            available,
            predicted=1e-3 * innovation,
        ),
        1.0,
    )
    unavailable_center = available.copy()
    unavailable_center[:, center] = False
    np.testing.assert_array_equal(weights(observed, unavailable_center), 1.0)
    gap = available.copy()
    gap[:, lag == 40.5] = False
    np.testing.assert_array_equal(weights(observed, gap)[clock >= 40.5], 1.0)
    native_gap = np.where(clock == 40.625, np.nan, clock)
    np.testing.assert_array_equal(
        weights(observed, available, native_gap)[clock >= 40.625], 1.0
    )
