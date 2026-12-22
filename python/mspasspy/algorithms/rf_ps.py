"""Station-keyed Ps moveout for native event array deconvolution."""

import numpy as np
from mspasspy.algorithms.rf_ray3d import trace_ps_legs


class PsRayTable:
    """Supply comparison times to RFdecon_event with method="array".

    Each column is a common trial depth. Ray rows must follow the input
    ensemble before QC. The solver looks up surviving members by metadata,
    so filtering or reordering the ensemble preserves timing associations.
    The forward model uses lag + dt in seconds. Use rays["lat"] and
    rays["lon"] for the associated conversion points in downstream imaging.

    Use trace to compute rays on an event worker, or pass a precomputed
    trace_ps_legs result to the constructor. Select depths supported at
    all participating stations. Turning and failed rays are not extrapolated.
    """

    def __init__(self, ensemble, rays, *, keys=("source_id", "net", "sta")):
        if (
            isinstance(keys, str)
            or not keys
            or not all(isinstance(k, str) and k for k in keys)
        ):
            raise ValueError("keys must specify event and station metadata")
        self.keys = tuple(keys)
        self.rays = rays
        lag = np.asarray(rays["lag"])
        if lag.ndim != 2 or lag.shape[0] != len(ensemble.member) or not lag.shape[1]:
            raise ValueError("expected one ray row per member and at least one depth")
        if any(
            np.shape(rays[key]) != lag.shape for key in ("dt", "valid", "lat", "lon")
        ):
            raise ValueError("ray arrays must have the same station-by-depth shape")
        self._rows = {}
        for i, member in enumerate(ensemble.member):
            if member.dead():
                continue
            key = self._identity(member)
            if key in self._rows:
                raise ValueError(f"duplicate ray identity {key}")
            self._rows[key] = i

    def _identity(self, member):
        if not all(member.is_defined(k) for k in self.keys):
            raise ValueError(f"missing ray identity fields {self.keys}")
        key = tuple(member[k] for k in self.keys)
        if any(v is None or isinstance(v, str) and not v.strip() for v in key):
            raise ValueError("empty ray identity")
        return key

    def __call__(self, member):
        """Return predicted relative Ps lags for a retained station."""
        key = self._identity(member)
        i = self._rows[key]
        t = np.asarray(self.rays["lag"][i]) + np.asarray(self.rays["dt"][i])
        if not (
            np.all(self.rays["valid"][i])
            and np.isfinite(t).all()
            and np.all(np.diff(t) > 0)
        ):
            raise ValueError(f"unsupported or nonmonotone Ps times for {key}")
        return t

    @classmethod
    def trace(
        cls,
        ensemble,
        model,
        reference,
        depths_km,
        *,
        geometry_keys=("site_lat", "site_lon", "baz", "p_s_km"),
        keys=("source_id", "net", "sta"),
        **options,
    ):
        """Trace one live event using the geometry stored in each member.

        The four fields are station latitude, longitude and back azimuth in
        degrees, then incident horizontal slowness in s/km. Additional options
        go to trace_ps_legs.
        """
        if isinstance(geometry_keys, str) or len(geometry_keys) != 4:
            raise ValueError("need latitude, longitude, back azimuth and slowness keys")
        if not len(ensemble.member) or any(m.dead() for m in ensemble.member):
            raise ValueError("supply a nonempty ensemble of live seismograms")
        paths = trace_ps_legs(
            model,
            reference,
            *([m[k] for m in ensemble.member] for k in geometry_keys),
            depths_km,
            **options,
        )
        paths["depth"] = np.array(depths_km, dtype=float, copy=True)
        return cls(ensemble, paths, keys=keys)
