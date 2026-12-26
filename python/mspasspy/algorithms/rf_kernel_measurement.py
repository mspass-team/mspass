"""Finite-band RF measurements and their waveform-space linearization."""

from copy import copy

import numpy as np
from scipy.fft import irfft, next_fast_len, rfft, rfftfreq


class RFKernelMeasurement:
    """Sample stabilized spectral ratios at predicted conversion lags.

    Supply calibrated, identically windowed real waveforms with shape
    (station records, 2, samples), ordered SV and L, or radial and vertical.
    Both components must share an origin. The positive lag grid in seconds
    has shape (records, trial depths). Sampling uses linear interpolation.
    Each band is a half-open interval in Hz. Returned measurements have shape
    (records, bands, depths), in the same order as a sensitivity tile.

    The regularizer is fixed per record at water_level times the maximum
    reference L power. An optional Gaussian multiplies the spectra by
    exp(-f**2 / (4 * gaussian_hz**2)). This adapts the ratio in de Jong et
    al. (2023), doi:10.1093/gji/ggad274, eq. 11. The adjoint here is the
    exact transpose of this discrete measurement derivative at fixed water
    level. The propagation solver must supply the separate wavefield
    derivative or its transpose. No GID output is differentiated.
    """

    def __init__(
        self,
        reference,
        dt,
        lags,
        bands,
        *,
        water_level=0.01,
        nfft=None,
        gaussian_hz=None,
    ):
        self.shape = np.shape(reference)
        if (
            len(self.shape) != 3
            or self.shape[1] != 2
            or self.shape[0] == 0
            or self.shape[2] < 2
            or not np.isfinite(dt)
            or dt <= 0
            or not np.isfinite(water_level)
            or water_level <= 0
        ):
            raise ValueError(
                "invalid reference shape, sampling interval or water level"
            )
        n = self.shape[-1]
        if nfft is None:
            nfft = next_fast_len(2 * n - 1, real=True)
        if not isinstance(nfft, (int, np.integer)) or nfft < n:
            raise ValueError("FFT length must cover the full input")
        self.nfft = int(nfft)
        lags = np.asarray(lags, dtype=float)
        if (
            lags.ndim != 2
            or lags.shape[0] != self.shape[0]
            or not lags.shape[1]
            or not np.isfinite(lags).all()
            or np.any(lags < 0)
            or np.any(lags > (n - 1) * dt)
        ):
            raise ValueError("lags must be finite and within the input duration")
        self.left = np.minimum(np.floor(lags / dt).astype(int), n - 2)
        self.frac = lags / dt - self.left
        self.rows = np.arange(self.shape[0])[:, None]
        edges = np.asarray(bands, dtype=float)
        if (
            edges.ndim != 2
            or edges.shape[1] != 2
            or not len(edges)
            or not np.isfinite(edges).all()
            or np.any(edges[:, 0] < 0)
            or np.any(edges[:, 0] >= edges[:, 1])
            or np.any(edges[:, 1] > 0.5 / dt)
            or np.any(edges[1:, 0] < edges[:-1, 1])
        ):
            raise ValueError("supply ordered nonoverlapping bands up to Nyquist")
        f = rfftfreq(self.nfft, dt)
        self.filters = ((edges[:, 0, None] <= f) & (f < edges[:, 1, None])).astype(
            float
        )
        if not self.filters.any(axis=1).all():
            raise ValueError("each band must contain at least one Fourier bin")
        if gaussian_hz is not None:
            if not np.isfinite(gaussian_hz) or gaussian_hz <= 0:
                raise ValueError("expected positive Gaussian frequency")
            self.filters *= np.exp(-0.25 * (f / gaussian_hz) ** 2)
        u, v = self._spectra(reference)
        power = abs(v) ** 2
        self.floor = water_level * power.max(axis=1, keepdims=True)
        if not np.isfinite(self.floor).all() or np.any(self.floor <= 0):
            raise ValueError("reference denominator needs finite positive power")
        for array in (self.floor, self.filters, self.rows, self.left, self.frac):
            array.setflags(write=False)
        self._set_linearization(u, v)

    def _set_linearization(self, u, v):
        den = abs(v) ** 2 + self.floor
        self.a = v.conj() / den
        self.b = -u * self.a**2
        self.c = u * (self.floor / den) / den

    def relinearize(self, reference):
        """Return a new derivative at reference using the original RF grid and floor."""
        u, v = self._spectra(reference)
        updated = copy(self)
        updated._set_linearization(u, v)
        return updated

    def _spectra(self, waves):
        x = np.asarray(waves)
        if x.shape != self.shape or not np.isrealobj(x) or not np.isfinite(x).all():
            raise ValueError("expected finite real waveforms matching the reference")
        return rfft(x.astype(float, copy=False), self.nfft, axis=-1).transpose(1, 0, 2)

    def _sample(self, spectrum):
        result = []
        for window in self.filters:
            x = irfft(spectrum * window, self.nfft, axis=-1)
            result.append(
                (1 - self.frac) * x[self.rows, self.left]
                + self.frac * x[self.rows, self.left + 1]
            )
        return np.stack(result, axis=1)

    def measure(self, waves):
        """Evaluate the nonlinear measurement with the reference regularizer."""
        u, v = self._spectra(waves)
        return self._sample(u * v.conj() / (abs(v) ** 2 + self.floor))

    def tangent(self, delta_waves):
        """Map one physical waveform perturbation to a Jacobian column."""
        du, dv = self._spectra(delta_waves)
        return self._sample(self.a * du + self.b * dv + self.c * dv.conj())

    def adjoint(self, weights):
        """Return two real adjoint sources on the original sample clock."""
        w = np.asarray(weights)
        if (
            w.shape != (self.shape[0], len(self.filters), self.left.shape[1])
            or not np.isrealobj(w)
            or not np.isfinite(w).all()
        ):
            raise ValueError("expected finite real trace-by-band-by-depth weights")
        z = np.zeros_like(self.a)
        for j, window in enumerate(self.filters):
            x = np.zeros((self.shape[0], self.nfft))
            np.add.at(x, (self.rows, self.left), w[:, j] * (1 - self.frac))
            np.add.at(x, (self.rows, self.left + 1), w[:, j] * self.frac)
            z += window * rfft(x, axis=-1)
        sources = np.stack(
            [self.a.conj() * z, self.b.conj() * z + self.c * z.conj()], axis=1
        )
        return irfft(sources, self.nfft, axis=-1)[..., : self.shape[-1]]
