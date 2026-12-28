import numpy as np
import pytest

from mspasspy.algorithms.rf_event import RFdecon_event
from mspasspy.algorithms.rf_incident import predict_incident_wavefield
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeReferenceType


def pulse(t, width=1.0):
    return np.exp(-((t / width) ** 2))


def test_predicted_coda_never_uses_held_fold():
    n, dt = 20, 0.1
    t = np.arange(-15, 45.1, dt)
    x = np.linspace(-100.0, 100.0, n)
    prior = 0.004 * x
    data = np.stack(
        [
            pulse(t - d) + (0.5 + 0.001 * i) * pulse(t - 17 - d)
            for d, i in zip(prior, x, strict=True)
        ]
    )
    rng = np.random.default_rng(432)
    noise = rng.normal(0, 0.03, (n, 300))
    xy = np.column_stack((x, np.zeros(len(x))))
    folds = np.arange(n) % 5

    def run(values, include_coda=True):
        return predict_incident_wavefield(
            values,
            noise,
            dt,
            np.full(n, t[0]),
            xy,
            folds,
            travel_times=prior,
            include_coda=include_coda,
            bandwidth_km=65.0,
            calibrate_gain=False,
        )

    model = run(data)
    hold = folds == 1
    modified = data.copy()
    modified[hold] += 2 * rng.normal(size=modified[hold].shape)
    np.testing.assert_array_equal(
        model["wavelets"][hold], run(modified)["wavelets"][hold]
    )
    np.testing.assert_allclose(
        [r["lag_s"] for r in model["stations"]], prior, atol=0.01
    )
    tail = (t >= 15) & (t < 24)
    assert np.linalg.norm(
        model["wavelets"][:, tail] - data[:, tail]
    ) < 0.1 * np.linalg.norm(data[:, tail])
    assert np.all(run(data, False)["wavelets"][:, tail] == 0.0)


@pytest.mark.parametrize("method", ["ns_gid", "group_sparse"])
def test_native_solver_uses_predicted_source(method):
    gather = SeismogramEnsemble()
    rng = np.random.default_rng(334)
    dt = 0.05
    times = -200 + np.arange(6401) * dt
    for i in range(8):
        row = Seismogram(len(times))
        row.t0, row.dt, row.tref = times[0], dt, TimeReferenceType.Relative
        row["source_id"], row["net"], row["sta"] = "event", "XX", f"S{i}"
        row["rf_xy_km"] = [10.0 * i, 0.0]
        arrival = 0.01 * i
        data = np.asarray(row.data)
        data[:] = rng.normal(0.0, 0.001, data.shape)
        data[1] += -0.35 * pulse(times - 25.0 - arrival, 0.8)
        data[2] += pulse(times - arrival, 0.8)
        row.set_live()
        gather.member.append(row)
    gather.set_live()
    samples = np.asarray(gather.member[0].data).copy()
    # A few native steps are enough to establish source wiring and the signed lag.
    limit = (
        {"ns_gid_max_spikes": 3}
        if method == "ns_gid"
        else {"group_sparse_max_iterations": 12}
    )
    result = RFdecon_event(
        gather,
        method=method,
        min_p_snr=3.0,
        source="incident",
        gid_options={"gid_parameters": limit},
    )
    assert result["status"] == "ok"
    assert len(result["indices"]) == len(gather.member)
    for rf in result["ensemble"].member:
        assert rf["RF_incident"]["applied"]
        radial = np.asarray(rf.data)[1]
        assert rf.t0 + rf.dt * radial.argmin() == pytest.approx(25.0, abs=1.0)
    np.testing.assert_array_equal(np.asarray(gather.member[0].data), samples)


def test_array_entry_uses_three_dimensional_comparison_times():
    gather = SeismogramEnsemble()
    rng = np.random.default_rng(335)
    dt = 0.1
    times = -45 + np.arange(901) * dt
    origin = -4.0
    n_grid = 121
    for i in range(12):
        row = Seismogram(len(times))
        row.t0, row.dt, row.tref = times[0], dt, TimeReferenceType.Relative
        row["source_id"], row["net"], row["sta"] = "ev", "XX", f"R{i}"
        if i != 2:
            row["rf_xy_km"] = [12.0 * i, 0.0]
        delay = i * 0.11
        t = origin + 0.3 * np.arange(n_grid) + delay
        row["ray_times"] = t.tolist()
        data = np.asarray(row.data)
        data[:] = rng.normal(0, 0.003, data.shape)
        data[2] += pulse(times) + 0.15 * pulse(times - 8.0)
        data[1] += 0.4 * pulse(times - t[60]) + 0.06 * pulse(times - t[60] - 8.0)
        row.set_live()
        gather.member.append(row)
    gather.set_live()
    result = RFdecon_event(
        gather,
        method="array",
        min_p_snr=3.0,
        source="incident",
        data_window=(-5.0, 25.0),
        wavelet_window=(-5.0, 14.0),
        noise_window=(-45.0, -15.0),
        comparison_times_key="ray_times",
        wavelet_options={"p_window": (-2.0, 4.0), "coda_end": 12.0},
        group_penalty=0.02,
    )
    keep = [i for i in range(12) if i != 2]
    assert result["indices"].tolist() == keep
    diagnostic = result["diagnostics"]
    assert diagnostic["prepared_indices"].tolist() == list(range(12))
    assert diagnostic["array_indices"].tolist() == keep
    assert diagnostic["array"]["reflectivity"].shape[0] == len(keep)
    assert result["rejected"] == [{"index": 2, "reason": "missing_incident_geometry"}]
    for j, row in zip(result["indices"], result["ensemble"].member, strict=True):
        assert row["RF_incident"]["applied"]
        waveform = np.asarray(row.data)
        peak = row.t0 + row.dt * waveform.argmax()
        assert peak == pytest.approx(origin + 0.3 * 60 + 0.11 * j, abs=0.4)


def test_invalid_clock_options_and_missing_direct_p_do_not_produce_sources():
    coords = np.zeros((6, 2))
    dt = 0.1
    t = -10.0 + dt * np.arange(500)
    wavelet = np.zeros((6, len(t)))
    wavelet[:, 250:255] = 1.0
    noise = np.broadcast_to(np.sin(t), wavelet.shape)
    args = [wavelet, noise, dt, np.full(6, t[0]), coords, np.arange(6) % 3]
    result = predict_incident_wavefield(*args)
    assert not np.any(result["wavelets"])
    assert all(
        row["status"] == "insufficient_incident_support" for row in result["stations"]
    )
    with pytest.raises(ValueError, match="Invalid incident"):
        predict_incident_wavefield(*args, max_shift=np.inf)
    args[-1] = np.full(6, np.nan)
    with pytest.raises(ValueError, match="folds must contain integer"):
        predict_incident_wavefield(*args)


def test_held_gain_rejects_weak_and_near_orthogonal_direct_p():
    dt = 0.1
    time = -12.0 + dt * np.arange(501)
    donor = pulse(time) + 0.2 * pulse(time - 17.0)
    wavelets = np.tile(donor, (6, 1))
    wavelets[4] = time * pulse(time) + 0.001 * donor
    wavelets[5] *= 0.05
    noise = np.tile(0.1 * np.sin(time), (6, 1))
    args = (
        wavelets,
        noise,
        dt,
        np.full(6, time[0]),
        np.zeros((6, 2)),
        np.array([1, 1, 1, 1, 0, 0]),
    )
    calibrated = predict_incident_wavefield(*args)
    r, weak = calibrated["stations"][4:]
    assert r["status"] == "incident_low_direct_correlation"
    assert r["applied_gain"] is None
    assert 0 < abs(r["fitted_gain"]) < 0.1 * abs(r["predicted_gain"])
    assert abs(r["gain_fit_correlation"]) < 0.5
    assert r["blind_direct_correlation"] is not None
    assert weak["status"] == "incident_low_direct_snr"
    assert weak["fitted_direct_to_noise_rms"] < 1.0
    assert not np.any(calibrated["wavelets"][4:])
    accepted = predict_incident_wavefield(
        *args, min_direct_correlation=0, min_direct_snr=0
    )
    assert all(s["status"] == "ok" for s in accepted["stations"][4:])
    blind = predict_incident_wavefield(*args, calibrate_gain=False)
    assert all(s["status"] == "ok" for s in blind["stations"][4:])
    assert np.any(blind["wavelets"][4:])
