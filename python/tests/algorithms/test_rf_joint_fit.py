"""A moving SV arrival already absorbed by the native receiver estimate."""

import numpy as np

from mspasspy.algorithms.rf_joint_fit import fit_event_wavefield


def test_event_separates_steered_energy_from_local_spikes():
    rng = np.random.default_rng(25)
    n, dt = 30, 0.25
    t = np.arange(-120, 481) * dt
    xy = rng.integers(-10, 11, size=(n, 2)) * 62.5
    q = np.array([0.016, -0.012])
    delay = 60.0 + xy @ q

    def pulse(time):
        z = (np.pi * 0.125 * time) ** 2
        return (1 - 2 * z) * np.exp(-z)

    incident = np.tile(pulse(t), (n, 1))
    moving = 0.18 * pulse(t - delay[:, None])
    sv = moving + 0.04 * pulse(t - 34.0)
    h = np.zeros_like(sv)
    h[:, 256] = 0.04
    h[np.arange(n), np.rint((delay - t[0]) / dt).astype(int)] = 0.18
    valid = np.broadcast_to(t > 25.0, h.shape)
    fit = fit_event_wavefield(sv, incident, h, xy, dt, t[0], valid=valid)
    report = fit["diagnostics"]
    np.testing.assert_allclose(report["slowness_s_km"], q, atol=0.0011)
    assert report["status"] == "ok" and np.max(np.diff(report["objective"])) <= 1.0e-12
    assert np.sum(fit["path"] * moving) > 0.4 * np.sum(moving**2)
    assert np.linalg.norm(fit["slope"]) > 0.0
    assert np.linalg.norm(fit["incident"] - incident) > 0.0
    np.testing.assert_array_equal(fit["spikes"][~valid], h[~valid])
    assert np.max(np.abs(fit["spikes"][:, 256] - 0.04)) < 0.005
    # A signed station-dependent native resolution gain changes RF units only.
    gain = np.linspace(0.6, 2.2, n)[:, None]
    gain[::3] *= -1
    ll = np.zeros_like(h)
    ll[:, 120] = gain[:, 0]
    scaled = fit_event_wavefield(
        sv, incident, h * gain, xy, dt, t[0], valid=valid, longitudinal_spikes=ll
    )
    for key in ("spikes", "slope"):
        np.testing.assert_allclose(scaled[key], fit[key] * gain, atol=1e-11)
    for key in ("path", "incident"):
        np.testing.assert_allclose(scaled[key], fit[key], atol=1e-11)
    # Removing the geometry cannot justify the same reassignment.
    null = fit_event_wavefield(sv, incident, h, xy[rng.permutation(n)], dt, t[0])
    assert null["diagnostics"]["status"] == "unresolved_path"
    np.testing.assert_array_equal(null["spikes"], h)


def test_opposite_receiver_slopes_at_one_native_lag():
    rng = np.random.default_rng(432)
    xy = rng.uniform(-360.0, 360.0, (24, 2))
    x = 0.25 * np.arange(-120, 481)
    z = (np.pi * 0.12 * x) ** 2
    pulse = (1.0 - 2 * z) * np.exp(-z)
    u = (np.fft.rfftfreq(len(x), 0.25) - 0.1325) / 0.0875
    signs = np.where(np.arange(len(xy)) % 2 == 0, -1.0, 1.0)
    spectra = np.fft.rfft(pulse) * (0.065 + 0.035 * signs[:, None] * u)
    data = np.roll(np.fft.irfft(spectra, len(x)), 120, axis=1)
    q = np.array([0.012, -0.016])
    path = np.stack([np.interp(x - 70.0 - delay, x, pulse) for delay in xy @ q])
    h = np.zeros_like(data)
    h[:, 240] = 0.05
    fit = fit_event_wavefield(
        data + 0.17 * path,
        np.tile(pulse, (len(xy), 1)),
        h,
        xy,
        0.25,
        -30.0,
        slownesses=[q],
    )
    assert np.median(signs * fit["slope"][:, 240]) > 0.01
