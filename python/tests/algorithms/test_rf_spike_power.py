import numpy as np
import pytest

from mspasspy.algorithms.rf_spike_power import fit_spike_power, spike_power


def test_spike_power_matches_dense_signed_pair_oracle():
    f = np.linspace(0, 0.5, 11)
    arrivals = np.array([0.31, 0.73, -0.42, 1.13])
    pos = np.array([[0, 0], [2, 0], [5, 0], [5, 4]])
    edges = [0, 3, 6, 10, 15]
    z = np.array([1.5 + 0.5j, -1.0j, -2.0, 0.1])
    n = np.array([2.0, -0.4j, 0.0, 0.2])
    phase = np.exp(-2j * np.pi * arrivals[:, None] * f)
    H = np.arange(1, 1 + len(z) * len(f), dtype=float).reshape(len(z), len(f))
    H[-1, 6:] = 0
    transfer = z[:, None] * phase * H
    # A disturbed edge sample belongs to neither of these bands.
    transfer[:, 5] += 100
    attributes = dict(
        frequency_hz=f,
        transfer=transfer,
        resolution=H,
        bands=[[0.06, f[5]], [f[6], 0.49]],
    )
    result = spike_power(
        attributes,
        arrivals,
        pos,
        edges,
        noise=n[:, None] * phase * H,
    )
    all_distances = np.linalg.norm(pos[:, None] - pos, axis=2)
    upper = np.triu(np.ones(all_distances.shape, bool), k=1)
    full = (z[:, None] * z.conj() - n[:, None] * n.conj()).real
    np.testing.assert_allclose(result["frequency_hz"], [0.155, 0.395])
    for k, supported in enumerate([np.ones(len(z), bool), [True, True, True, False]]):
        assert result["station_counts"][k] == np.sum(supported)
        assert result["station_power"][k] == pytest.approx(
            np.diag(full)[supported].mean()
        )
        valid = np.outer(supported, supported)
        for i, (lo, hi) in enumerate(zip(edges[:-1], edges[1:])):
            in_range = upper & (all_distances >= lo) & (all_distances < hi)
            assert result["counts"][i] == in_range.sum()
            if np.any(in_range):
                assert result["distance_km"][i] == pytest.approx(
                    all_distances[in_range].mean()
                )
            keep = in_range & valid
            assert result["pair_counts"][k, i] == keep.sum()
            if np.any(keep):
                assert result["pair_power"][k, i] == pytest.approx(full[keep].mean())
            else:
                assert np.isnan(result["pair_power"][k, i])
    assert np.any(result["pair_power"] < 0)
    with pytest.raises(ValueError, match="ordered and disjoint"):
        spike_power(
            dict(attributes, bands=[[0.06, 0.25], [0.24, 0.49]]),
            arrivals,
            pos,
            edges,
        )


def gaussian_summary(width, jitter, lateral, scale):
    f = np.linspace(0.045, 0.35, 13)
    distance = np.linspace(20.0, 600.0, 12)
    w2 = (2 * np.pi * f) ** 2
    P = 0.7 * np.exp(-w2 * width**2)
    decay = -np.expm1(-0.5 * (distance / scale) ** 2)
    C = P[:, None] * np.exp(-w2[:, None] * (jitter**2 + lateral**2 * decay))
    return dict(frequency_hz=f, distance_km=distance, station_power=P, pair_power=C)


def test_fit_spike_power_recovers_conditional_gaussian_parameters():
    summary = gaussian_summary(0.95, 0.27, 0.64, 160.0)
    fit = fit_spike_power(summary)
    assert fit["diagnostics"]["scale_status"] == "turnover_fit"
    for key, value in [
        ("P0", 0.7),
        ("width_s", 0.95),
        ("jitter_s", 0.27),
        ("lateral_s", 0.64),
        ("scale_km", 160.0),
    ]:
        assert fit[key] == pytest.approx(value, rel=3e-5)
    np.testing.assert_allclose(
        fit["diagnostics"]["pair_prediction"], summary["pair_power"]
    )


def test_fit_spike_power_reports_unresolved_scale_and_retains_signed_moments():
    summary = gaussian_summary(0.95, 0.27, 0.0, 160.0)
    fit = fit_spike_power(summary)
    assert np.isnan(fit["scale_km"])
    assert fit["effective_jitter_s"] == pytest.approx(0.27, rel=1e-4)
    summary["pair_power"][-1] = -0.1
    copy = summary["pair_power"].copy()
    noisy = fit_spike_power(summary)
    assert noisy["width_s"] == pytest.approx(0.95, rel=1e-4)
    assert noisy["diagnostics"]["pair_rms"] >= 0.1 * np.sqrt(
        1 / len(summary["frequency_hz"])
    )
    np.testing.assert_array_equal(summary["pair_power"], copy)
    summary["distance_km"] = np.array([20.0, 60.0])
    summary["pair_power"] = copy[:, :2]
    assert (
        fit_spike_power(summary)["diagnostics"]["scale_status"]
        == "insufficient_distances"
    )


def test_fit_spike_power_against_matched_flat_reference():
    reference = gaussian_summary(0.7, 0.15, 0.4, 320.0)
    added = gaussian_summary(0.95, 0.27, 0.64, 160.0)
    observed = dict(reference)
    for key in ("station_power", "pair_power"):
        observed[key] = reference[key] * added[key]
    reference["pair_power"][0, 0] = -1
    reference["pair_power"][0, 1] = 1e-20

    fit = fit_spike_power(observed, reference)
    assert fit["diagnostics"]["scale_status"] == "relative_turnover_fit"
    for key, expected in [
        ("width_s", 0.95),
        ("jitter_s", 0.27),
        ("lateral_s", 0.64),
        ("scale_km", 160.0),
    ]:
        assert fit[key] == pytest.approx(expected, rel=3e-5)
    assert np.isnan(fit["diagnostics"]["pair_prediction"][0, :2]).all()

    identical = fit_spike_power(reference, reference)
    assert np.isnan(identical["scale_km"])
    assert identical["width_s"] == identical["effective_jitter_s"] == 0.0
    assert identical["diagnostics"]["scale_status"] == "no_relative_turnover"
    empty = fit_spike_power(
        reference, dict(reference, station_power=np.zeros_like(added["station_power"]))
    )
    assert np.isnan(empty["width_s"])
    assert empty["diagnostics"]["scale_status"] == "insufficient_reference_power"
    with pytest.raises(ValueError, match="must match the summary grid"):
        fit_spike_power(
            reference, dict(reference, distance_km=reference["distance_km"] + 1)
        )


def test_fit_spike_power_zero_broadening_with_low_frequencies():
    frequency = np.array([0.0175, 0.0305, 0.0435, 0.057])
    flat = dict(
        frequency_hz=frequency,
        distance_km=np.array([40.0, 90.0, 150.0, 300.0]),
        station_power=np.ones(4),
        pair_power=np.ones((4, 4)),
    )
    for reference in (None, flat):
        fit = fit_spike_power(flat, reference)
        assert fit["width_s"] == fit["effective_jitter_s"] == 0.0
        assert np.isnan(fit["scale_km"])
