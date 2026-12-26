import numpy as np
import pytest

from mspasspy.algorithms.rf_fresnel import fresnel_deconvolve, fresnel_radius


def _fixture():
    rng = np.random.default_rng(83)
    dt = 0.5
    t = np.arange(-20.0, 80.0, dt)
    tw = np.arange(-15.0, 15.0, dt)
    frequencies = np.linspace(0.08, 0.18, 10)
    argument = (np.pi * frequencies[:, None] * tw) ** 2
    wavelets = (1.0 - 2.0 * argument) * np.exp(-argument)
    times = np.broadcast_to([18.25, 31.5, 39.75, 53.5, 60.0], (10, 5)).copy()
    amplitudes = np.array([0.08] * 7 + [0.01, 0.0, 0.055])
    data = amplitudes[:, None] * np.stack(
        [
            np.interp(t - tau, tw, w, left=0.0, right=0.0)
            for tau, w in zip(times[:, 2], wavelets, strict=True)
        ]
    )
    data += 0.012 * rng.normal(size=data.shape)
    data[8] = 0.0
    latitude = np.full_like(times, 42.0)
    latitude[9] += 9.0
    return dict(
        data=data,
        wavelets=wavelets,
        dt=dt,
        data_t0=t[0],
        wavelet_t0=tw[0],
        noise=0.012 * rng.normal(size=(len(data), 260)),
        times=times,
        latitude=latitude,
        longitude=np.full_like(times, -86.0),
        depths=np.arange(250.0, 700.0, 90.0),
        event_ids=np.arange(len(data)),
        threshold=3.0,
        local_threshold=10.0,
        max_spikes=1,
    )


def test_fresnel_selects_weak_spike_with_local_signed_amplitude():
    args = _fixture()
    result = fresnel_deconvolve(**args)
    assert result["local_reflectivity"][7, 2] == 0.0
    assert result["reflectivity"][7, 2] == pytest.approx(0.01, abs=0.006)
    assert result["reflectivity"][0, 2] == pytest.approx(0.08, abs=0.009)
    assert not np.any(result["reflectivity"][8])
    assert not np.any(result["event_counts"][9])
    np.testing.assert_array_equal(
        result["reflectivity"][9], result["local_reflectivity"][9]
    )
    assert np.linalg.norm(result["residual"][0]) < np.linalg.norm(args["data"][0])


def test_fresnel_withheld_event_and_polarity():
    args = _fixture()
    args["data"][7] *= -1.0
    flipped = fresnel_deconvolve(
        **args, polarity=np.where(np.arange(10)[:, None] == 7, -np.ones((10, 5)), 1.0)
    )
    assert flipped["reflectivity"][7, 2] == pytest.approx(-0.01, abs=0.006)
    args["event_ids"].fill(7)
    single = fresnel_deconvolve(**args)
    np.testing.assert_array_equal(single["reflectivity"], single["local_reflectivity"])
    assert np.all(single["event_counts"] == 0)


def test_fresnel_footprint_wider_at_low_frequency():
    args = _fixture()
    args["latitude"][9] = 44.0  # about 207 km from the other rays at this depth
    result = fresnel_deconvolve(**args)
    assert result["event_counts"][9, 0, 2] > 0
    assert result["event_counts"][9, -1, 2] == 0
    v, f, length = 5.0, 0.125, 600.0
    radius = fresnel_radius(length, f, v)
    assert (np.hypot(length, radius) - length) / v == pytest.approx(0.5 / f)


def test_sparse_group_signed_spatial_regularization_and_unsupported_bands():
    args = _fixture()
    args["latitude"][9] = 44.0
    n = len(args["event_ids"])
    band_support = np.ones((n, 3), dtype=bool)
    band_support[7, 0] = False
    band_support[8, :] = False
    opts = dict(solver="group_sparse", band_support=band_support)
    baseline = fresnel_deconvolve(**args, **opts, coherence_strength=0.0)
    result = fresnel_deconvolve(**args, **opts)
    np.testing.assert_array_equal(
        baseline["reflectivity"], result["local_reflectivity"]
    )
    assert np.all(result["sparse_converged"])
    assert result["reflectivity"][2, 2] > baseline["reflectivity"][2, 2] > 0
    assert not np.any(result["band_reflectivity"][7, 0])
    assert not np.any(result["band_reflectivity"][8])
    assert not np.any(result["event_counts"][9, -1])
    assert result["event_counts"][9, 0, 2] > 0
    args["data"][2] *= -1
    opposite = fresnel_deconvolve(**args, **opts)
    np.testing.assert_array_equal(
        opposite["band_reflectivity"][2], opposite["local_band_reflectivity"][2]
    )
    args["event_ids"].fill(0)
    isolated = fresnel_deconvolve(**args, **opts)
    np.testing.assert_array_equal(
        isolated["band_reflectivity"], isolated["local_band_reflectivity"]
    )


def test_sparse_group_matches_closed_form_proximal_solution():
    from mspasspy.algorithms._rf_spatial_sparse import _solve

    rng = np.random.default_rng(33)
    b, n = 3, 12
    score = rng.normal(size=(b, n))
    positive = rng.uniform(0.1, 0.5, (b, n))
    negative = rng.uniform(0.1, 0.5, (b, n))
    group = rng.uniform(0.1, 0.5, n)
    soft = np.maximum(score - positive, 0) + np.minimum(score + negative, 0)
    expected = soft * np.maximum(0, 1 - group / np.linalg.norm(soft, axis=0))
    coeff, _, converged, residual = _solve(
        np.repeat(np.eye(n)[None], b, axis=0),
        score,
        positive,
        negative,
        group,
        100,
        1e-10,
    )
    assert converged and residual <= 1e-10
    np.testing.assert_allclose(coeff, expected, rtol=0, atol=1e-10)
