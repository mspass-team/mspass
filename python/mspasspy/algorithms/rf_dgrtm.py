"""Bridge an RF waveform measurement to DGRtm's native receiver dual."""

from copy import copy

import numpy as np

from mspasspy.algorithms.rf_kernel_measurement import RFKernelMeasurement


class DGRtmRFMeasurement:
    """Linearize an RF measurement at a DGRtm native velocity gather.

    Supply calibrated velocity as (time, station, component), with native
    components (up, east, north) and stations in exact deck order. The
    rotation maps native components to numerator and denominator (e.g.
    radial and vertical or SV and L). A fixed, per-station rotation is
    allowed. The default uses the horizontal P slowness for positive radial
    and up for vertical. Explicit rotation permits a fixed free-surface
    transform with gain factors. Its transpose always applies to the dual.

    lags and bands follow RFKernelMeasurement. The lags are relative to
    zero on the RF output clock. The underlying three-component traces
    have a common, equally sampled clock. Any calibration, time alignment
    and windows applied to those traces must also be transposed before the
    result is used as an adjoint source on a different native clock.
    """

    def __init__(
        self,
        reference,
        dt,
        lags,
        bands,
        *,
        horizontal_slowness=None,
        rotation=None,
        water_level=0.01,
        nfft=None,
        gaussian_hz=None,
    ):
        self.shape = np.shape(reference)
        if (
            len(self.shape) != 3
            or self.shape[-1] != 3
            or self.shape[0] < 2
            or self.shape[1] < 1
        ):
            raise ValueError("expected (time, station, up/east/north) velocity")
        if rotation is None:
            p = np.asarray(horizontal_slowness)
            if p.shape != (2,) or not np.isrealobj(p) or not np.isfinite(p).all():
                raise ValueError("supply finite east and north horizontal slowness")
            norm = np.hypot(*p)
            if not np.isfinite(norm) or norm <= 0:
                raise ValueError("radial rotation requires nonzero horizontal slowness")
            east, north = p / norm
            rotation = [[0.0, east, north], [1.0, 0.0, 0.0]]
        elif horizontal_slowness is not None:
            raise ValueError("specify one of horizontal_slowness and rotation")
        r = np.asarray(rotation)
        if (
            r.shape not in ((2, 3), (self.shape[1], 2, 3))
            or not np.isrealobj(r)
            or not np.isfinite(r).all()
            or np.any(np.linalg.matrix_rank(r) != 2)
        ):
            raise ValueError("rotation must give two independent rows per station")
        self.rotation = np.broadcast_to(r, (self.shape[1], 2, 3)).copy()
        self.rotation.setflags(write=False)
        self.operator = RFKernelMeasurement(
            self._project(reference),
            dt,
            lags,
            bands,
            water_level=water_level,
            nfft=2 * self.shape[0] if nfft is None else nfft,
            gaussian_hz=gaussian_hz,
        )
        self.prediction = self.measure(reference)
        self.prediction.setflags(write=False)

    def relinearize(self, reference):
        """Return a new linearization at a predicted native velocity gather."""
        projected = self._project(reference)
        updated = copy(self)
        updated.operator = self.operator.relinearize(projected)
        updated.prediction = updated.operator.measure(projected)
        updated.prediction.setflags(write=False)
        return updated

    def _project(self, velocity):
        v = np.asarray(velocity)
        if v.shape != self.shape or not np.isrealobj(v) or not np.isfinite(v).all():
            raise ValueError("velocity must match the finite real reference gather")
        return np.einsum("tsp,scp->sct", v, self.rotation)

    def measure(self, velocity):
        """Evaluate RF samples with the fixed reference water level."""
        return self.operator.measure(self._project(velocity))

    def tangent(self, delta_velocity):
        """Map a native velocity perturbation to a signed RF change."""
        return self.operator.tangent(self._project(delta_velocity))

    def adjoint(self, measurement_dual):
        """Return a C-contiguous FP64 source on the native DGRtm receiver clock."""
        dual = self.operator.adjoint(measurement_dual)
        return np.ascontiguousarray(
            np.einsum("sct,scp->tsp", dual, self.rotation), dtype=np.float64
        )

    def objective(self, observed_rf, *, precision=1.0):
        """Return half the weighted RF residual norm and its velocity dual.

        precision is an inverse variance, scalar or broadcastable to
        (station, band, lag). Zero weights omit samples. Observations must be
        on the same RF measurement grid and use the same water level.
        """
        target, weight = map(np.asarray, (observed_rf, precision))
        if (
            target.shape != self.prediction.shape
            or not np.isrealobj(target)
            or not np.isfinite(target).all()
        ):
            raise ValueError("observed RF must match the finite real prediction")
        if (
            not np.isrealobj(weight)
            or not np.isfinite(weight).all()
            or np.any(weight < 0)
        ):
            raise ValueError("precision must be finite, real and nonnegative")
        residual = self.prediction - target
        weighted = np.broadcast_to(weight, residual.shape) * residual
        return 0.5 * np.vdot(residual, weighted), self.adjoint(weighted)
