"""Signed receiver-function sensitivity kernels for cross-event prediction."""

from dataclasses import dataclass

import numpy as np
from scipy.linalg import cho_factor, cho_solve
from scipy.sparse import csr_matrix
from scipy.spatial import cKDTree


@dataclass
class SensitivityKernelTile:
    """Linearized signed RF measurement derivatives and observed innovations.

    The two CSR matrices use C-order rows (original flattened input trace,
    frequency band, trial depth). Boundary and volume columns describe changes
    per one prior standard deviation in common physical parameters. Their
    priors are centered, independent between the two spaces, and identity in
    the supplied column bases. Each derivative has the same units as the
    observed-minus-reference innovation. Noise scales are standard deviations
    in those units and assume independent measurement errors within a solve.
    NaN innovations indicate unavailable measurements.

    Identities are tuples of PsRayTable metadata values in key order, with
    None allowed for dead input members. Bands are in Hz and depths in km.
    Both the observations and the derivative rows must use the same signed
    RF measurement, reference model, windows, and component conventions.
    """

    boundary: csr_matrix
    innovations: np.ndarray
    noise_scale: np.ndarray
    identities: tuple
    bands: np.ndarray
    depths: np.ndarray
    volume: csr_matrix | None = None

    def prepare(self, identities, bands, depths):
        """Check the tile and transform its measurements into noise units."""
        if tuple(self.identities) != tuple(identities):
            raise ValueError("sensitivity kernel identities must match input order")
        if not (
            np.array_equal(self.bands, bands) and np.array_equal(self.depths, depths)
        ):
            raise ValueError(
                "sensitivity kernel bands and depths must match the solver"
            )
        shape = (len(identities), len(bands), len(depths))
        if not np.isrealobj(self.noise_scale) or not np.isrealobj(self.innovations):
            raise ValueError("sensitivity innovations and noise scales must be real")
        scale = np.asarray(self.noise_scale, dtype=float)
        data = np.asarray(self.innovations, dtype=float)
        if (
            data.shape != shape
            or scale.shape != shape
            or np.isinf(data).any()
            or not np.isfinite(scale).all()
            or np.any(scale <= 0)
        ):
            raise ValueError(
                "sensitivity innovations and positive noise scales must match the measurement grid"
            )

        def whiten(matrix):
            if (
                getattr(matrix, "format", None) != "csr"
                or matrix.shape[0] != data.size
                or not np.isrealobj(matrix.data)
                or not np.isfinite(matrix.data).all()
            ):
                raise ValueError(
                    "sensitivity Jacobians must be finite real CSR arrays with one row per measurement"
                )
            result = (
                csr_matrix(matrix, dtype=float)
                .multiply(1.0 / scale.reshape(-1, 1))
                .tocsr()
            )
            result.sum_duplicates()
            if not np.isfinite(result.data).all():
                raise ValueError("nonfinite whitened sensitivity Jacobian")
            return result

        h = whiten(self.boundary)
        v = (
            whiten(self.volume)
            if self.volume is not None
            else csr_matrix((data.size, 0))
        )
        if not h.shape[1]:
            raise ValueError("at least one boundary sensitivity column is required")
        with np.errstate(over="ignore", invalid="ignore"):
            innovations = data / scale
        if np.isinf(innovations).any():
            raise ValueError("nonfinite whitened sensitivity innovations")
        return h, v, innovations


@dataclass
class HeldOutRFModel:
    """RF innovations and independent full-wavefield predictions for one tile.

    Arrays have shape (original flattened trace, band, depth). Lags use
    (trace, depth) in seconds. Use the same reference and RF measurement
    for observed-minus-reference innovations and modeled-minus-reference
    predictions. Supply their combined error standard deviation in
    noise_scale. NaN data or prediction marks an unavailable sample.
    Identities follow PsRayTable keys. Declare distinct training event
    identities as used by event_key and the number supporting each
    prediction in event_count. The count can be a scalar or broadcast
    over the measurement grid. Counts and model provenance are supplied
    by the caller.
    """

    innovations: np.ndarray
    prediction: np.ndarray
    noise_scale: np.ndarray
    identities: tuple
    bands: np.ndarray
    depths: np.ndarray
    lags: np.ndarray
    training_events: tuple
    event_count: np.ndarray | int

    def prepare(self, identities, bands, depths, lags, target_events):
        """Validate the prediction grid, training exclusions and noise units."""
        if tuple(self.identities) != tuple(identities):
            raise ValueError("model prediction identities must match input order")
        if not (
            np.array_equal(self.bands, bands) and np.array_equal(self.depths, depths)
        ):
            raise ValueError("model prediction bands and depths must match the solver")
        if isinstance(self.training_events, (str, bytes)):
            raise ValueError("training_events must contain distinct event IDs")
        training = tuple(self.training_events)
        try:
            unique = set(training)
        except TypeError as error:
            raise ValueError("training events require scalar event IDs") from error
        if len(unique) != len(training) or any(
            e is None
            or isinstance(e, (bool, np.bool_))
            or (isinstance(e, str) and not e.strip())
            or (isinstance(e, (float, np.floating)) and not np.isfinite(e))
            for e in training
        ):
            raise ValueError("training_events must contain distinct valid event IDs")
        if unique.intersection(target_events):
            raise ValueError("model prediction training events overlap target events")
        supplied = np.asarray(self.lags)
        good = np.isfinite(lags)
        if (
            supplied.shape != lags.shape
            or not np.isrealobj(supplied)
            or np.isinf(supplied).any()
            or not np.allclose(supplied[good], lags[good], rtol=0.0, atol=1e-8)
        ):
            raise ValueError("model prediction lags must match supported Ps ray lags")
        shape = (len(identities), len(bands), len(depths))
        fields = self.innovations, self.prediction, self.noise_scale, self.event_count
        if any(not np.isrealobj(x) for x in fields):
            raise ValueError("model prediction values, noise and counts must be real")
        data, prediction, noise, count = (np.asarray(x, dtype=float) for x in fields)
        if (
            any(x.shape != shape for x in (data, prediction, noise))
            or np.isinf(data).any()
            or np.isinf(prediction).any()
            or not np.isfinite(noise).all()
            or np.any(noise <= 0.0)
        ):
            raise ValueError(
                "model prediction data and positive noise must match the measurement grid"
            )
        try:
            count = np.broadcast_to(count, shape)
        except ValueError as error:
            raise ValueError(
                "event_count must broadcast to the measurement grid"
            ) from error
        if (
            not np.isfinite(count).all()
            or np.any(count < 0)
            or np.any(count != np.floor(count))
            or np.any(count > len(unique))
        ):
            raise ValueError(
                "event_count must give independent counts within the declared training set"
            )
        with np.errstate(over="ignore"):
            local, modeled = data / noise, prediction / noise
        if np.isinf(local).any() or np.isinf(modeled).any():
            raise ValueError("nonfinite standardized model prediction")
        return local, modeled, count


def _predict_boundary(h, v, y, target, donors, distance_precision, transfer):
    """Condition the signed boundary term on the selected donor measurements."""
    hb, vb = h[donors], v[donors]
    covariance = (hb @ hb.T + vb @ vb.T).toarray()
    covariance.flat[:: len(donors) + 1] += 1.0 / distance_precision
    projection = cho_solve(cho_factor(covariance), transfer)
    h_target, v_target = h[[target]], v[[target]]
    remaining = h_target.data @ h_target.data - projection @ transfer
    variance = 1.0 + v_target.data @ v_target.data + max(0.0, remaining)
    return (projection @ y[donors]) / np.sqrt(variance)


def kernel_evidence(
    kernel, flat_indices, evidence, lat, lon, depths, events, radius, min_events
):
    """Predict each target from other events inside its band-specific Fresnel zone."""
    h, v, innovations = kernel
    local = np.where(np.isfinite(evidence), innovations[flat_indices], np.nan)
    target_prediction = np.full(local.shape, np.nan)
    event_rows = [np.flatnonzero(events == event) for event in np.unique(events)]
    bands = local.shape[1]
    nd = len(depths)
    n = len(local)
    for z, depth in enumerate(depths):
        phi, longitude = np.deg2rad(lat[:, z]), np.deg2rad(lon[:, z])
        xyz = (6371.0 - depth) * np.column_stack(
            (
                np.cos(phi) * np.cos(longitude),
                np.cos(phi) * np.sin(longitude),
                np.sin(phi),
            )
        )
        distance_limit = radius[0, :, z]
        for band in range(bands):
            rows = (flat_indices * bands + band) * nd + z
            eligible = np.isfinite(local[:, band, z]) & np.isfinite(xyz).all(axis=1)
            active = np.flatnonzero(eligible)
            if len(active) == 0:
                continue
            neighbors = [[] for _ in range(n)]
            for source in event_rows:
                source = source[eligible[source]]
                if not len(source):
                    continue
                targets = active[events[active] != events[source[0]]]
                k = min(4, len(source))
                distance, donor = cKDTree(xyz[source]).query(
                    xyz[targets],
                    k=list(range(1, k + 1)),
                    distance_upper_bound=distance_limit[band],
                )
                for i, distances, indices in zip(targets, distance, donor, strict=True):
                    kept = np.isfinite(distances)
                    if kept.any():
                        neighbors[i].append((source[indices[kept]], distances[kept]))
            for i in active:
                if len(neighbors[i]) < min_events:
                    continue
                donor, distance = (
                    np.concatenate(part) for part in zip(*neighbors[i], strict=True)
                )
                boundary_overlap = (h[rows[donor]] @ h[rows[[i]]].T).toarray().ravel()
                if len(np.unique(events[donor[boundary_overlap != 0]])) < min_events:
                    continue
                precision = np.exp(-2.0 * (distance / distance_limit[band]) ** 2)
                target_prediction[i, band, z] = _predict_boundary(
                    h,
                    v,
                    innovations.ravel(),
                    rows[i],
                    rows[donor],
                    precision,
                    boundary_overlap,
                )
    return local, target_prediction
