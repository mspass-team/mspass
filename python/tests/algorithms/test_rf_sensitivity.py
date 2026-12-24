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
