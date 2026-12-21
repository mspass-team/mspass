"""Native elastic receiver-function and distributed profiling regressions."""

from dataclasses import replace
import os
import pickle

from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeReferenceType
import numpy as np
import pytest

from mspasspy.algorithms.rf_coherent import (
    _fir_prediction,
    eliminate,
    fit_dask,
    fit_serial,
    noise_weights,
    observe,
    phases,
    prepare,
    prepare_bag,
    prepare_kernel,
    pre_event_weights,
    profiled_cost,
    receiver_functions,
    station_subset,
    update,
)


MODES = [(410, 0, 0), (660, 1, 0)]
TRUTH = np.array([0.6, -0.45])


def synthetic(event="event-a"):
    """One P and two signed Ps arrivals on an east-going planar wave."""
    ensemble = SeismogramEnsemble()
    ensemble["source_id"] = event
    nstation, nsample, dt = 3, 184, 0.8
    times = np.arange(nsample) * dt
    arrivals = np.array([28.0, 29.6, 31.2])
    p = np.array([0.067 if event == "event-a" else 0.077, 0.0])
    theta = 2 * np.arcsin(p[0] * 4.65)
    # Construct UEN fields from the analytic longitudinal/SV basis.
    longitudinal = np.array([np.cos(theta), np.sin(theta), 0.0])
    sv = np.array([-np.sin(theta), np.cos(theta), 0.0])

    def pulse(center):
        arg = np.pi * 0.030 * (times[None] - center[:, None])
        return (1.0 - 2.0 * arg**2) * np.exp(-(arg**2))

    amplitude = np.array([1.0, 0.81, 1.2])
    direct = amplitude[:, None] * pulse(arrivals)
    reference = np.einsum("st,c->sct", direct, longitudinal)
    derivatives = np.stack(
        [
            np.einsum("st,c->sct", amplitude[:, None] * pulse(arrivals + lag), sv)
            for lag in (45.6, 69.6)
        ]
    )
    observation = reference + np.einsum("m,msct->sct", TRUTH, derivatives)
    ids = tuple(f"{event}/TA/M{i}" for i in range(nstation))
    for i in reversed(range(nstation)):  # Input member order differs from kernel order.
        trace = Seismogram(nsample)
        trace.tref = TimeReferenceType.Relative
        trace.t0 = 0.0
        trace.dt = dt
        trace["source_id"] = event
        trace["record_id"] = ids[i]
        trace["net"] = "TA"
        trace["sta"] = f"M{i}"
        np.asarray(trace.data)[:] = observation[i, [1, 2, 0]]
        trace.set_live()
        ensemble.member.append(trace)
    ensemble.set_live()
    return ensemble, reference, derivatives, ids, p, arrivals


def test_schur_and_backsolve_against_explicit_augmented_least_squares():
    e = prepare(*synthetic(), nfft=192)
    # Nonzero current nuisance state verifies both the data cross-terms and prior RHS.
    rng = np.random.default_rng(716)
    e = replace(
        e,
        delays=rng.uniform(-0.5, 0.5, size=e.delays.shape),
        transfer=1 + rng.normal(0, 0.08, len(e.bins)) + 0.1j,
        weight=rng.uniform(0.7, 1.2, size=e.weight.shape),
    )
    h = np.array([0.19, -0.1])
    ns, nc, nf = e.observed.shape
    m = len(h)
    omega = e.omega
    direct = np.exp(-1j * e.delays[:, 0, None, None] * omega)
    coda = np.exp(-1j * e.delays[:, 1, None, None] * omega)
    factor = direct * e.transfer
    scale = e.weight * e.decon * factor.conj() / (abs(factor) ** 2 + 0.02)
    physical = e.early + coda[..., None] * e.late
    pred = physical @ np.r_[1, h]
    data = (e.observed - factor * pred) * scale
    jac = np.zeros((ns, nc, nf, m + 2 * ns + 2 * nf), dtype=complex)
    jac[..., :m] = (factor * scale)[..., None] * physical[..., 1:]
    for s in range(ns):
        jac[s, ..., m + 2 * s] = -1j * omega * factor[s] * scale[s] * pred[s]
        jac[s, ..., m + 2 * s + 1] = (
            -1j * omega * factor[s] * scale[s] * coda[s] * (e.late[s] @ np.r_[1, h])
        )
    for k in range(nf):
        jac[:, :, k, m + 2 * ns + k] = (direct * scale * pred)[:, :, k]
        jac[:, :, k, m + 2 * ns + nf + k] = 1j * jac[:, :, k, m + 2 * ns + k]

    clock_strength = np.sum(np.abs(jac[..., m : m + 2 * ns : 2]) ** 2) / ns
    source_strength = np.sum(np.abs(jac[..., -nf:]) ** 2) / nf
    prior_scale = np.sqrt(
        np.r_[
            np.tile(clock_strength * np.array([0.002, 0.004]), ns),
            np.full(2 * nf, source_strength * 0.001),
        ]
    )
    prior_jac = np.column_stack([np.zeros((2 * ns + 2 * nf, m)), np.diag(prior_scale)])
    prior_target = (
        -prior_scale
        * np.r_[
            e.delays.ravel(),
            e.transfer.real - 1,
            e.transfer.imag,
        ]
    )
    columns = jac.reshape(-1, jac.shape[-1])
    design = np.vstack([columns.real, columns.imag, prior_jac])
    target = np.r_[data.real.ravel(), data.imag.ravel(), prior_target]

    nuisance = design[:, m:]
    model_and_data = np.column_stack([design[:, :m], target])
    projected = (
        model_and_data
        - nuisance @ np.linalg.lstsq(nuisance, model_and_data, rcond=None)[0]
    )
    expected = projected.T @ projected
    (normal, rhs, energy), back = eliminate(e, h)
    got = np.block([[normal, rhs[:, None]], [rhs[None, :], np.array([[energy]])]])
    np.testing.assert_allclose(got, expected, atol=2e-13, rtol=2e-11)

    dense = np.linalg.lstsq(design, target, rcond=None)[0]
    step = np.linalg.solve(normal, rhs)
    inferred = update(e, back, step)
    np.testing.assert_allclose(step, dense[:m], atol=2e-11, rtol=2e-10)
    assert np.max(np.abs(inferred.delays)) < 3  # Compare before clipping can intervene.
    ds = inferred.transfer - e.transfer
    np.testing.assert_allclose(
        np.r_[(inferred.delays - e.delays).ravel(), ds.real, ds.imag],
        dense[m:],
        atol=2e-11,
        rtol=2e-10,
    )


def test_native_rf_clock_polarity_and_metadata():
    e = prepare(*synthetic(), nfft=192)
    nuisance = np.array([[0.12, -0.14], [0.3, 0.2], [-0.2, 0.1]])
    result = receiver_functions(replace(e, delays=nuisance))
    assert result.live and result["source_id"] == e.source
    assert len(result.member) == len(e.ids)
    for record, f, clocks in zip(e.ids, result.member, nuisance):
        samples = np.asarray(f.data)
        t = f.t0 + f.dt * np.arange(f.npts)
        assert f.live and f.tref == TimeReferenceType.Relative
        assert f.npts == e.nfft and f.dt == pytest.approx(e.dt)
        assert f.t0 == pytest.approx(-40.0) and np.any(t == 0.0)
        assert f["record_id"] == record and f["source_id"] == e.source
        assert f["direct_shift_s"] == clocks[0] and f["coda_shift_s"] == clocks[1]
        index_410 = np.argmin(np.abs(t - 45.6))
        index_660 = np.argmin(np.abs(t - 69.6))
        assert samples[index_410] > 0.03
        assert samples[index_660] < -0.02
        assert abs(samples[np.argmin(abs(t))]) < 0.01
        assert abs(t[np.argmax(samples)] - 45.6) <= 2 * f.dt
        # Low-frequency side lobes of these nearby phases shift extrema.
        assert abs(t[np.argmin(samples)] - 69.6) <= 3 * f.dt


def prepare_in_worker(args, driver_pid, source_lags):
    assert os.getpid() != driver_pid
    return prepare_kernel(*args[1:], nfft=192, source_lags=source_lags)


@pytest.mark.parametrize("source_lags", [None, (-4, 0, 4)])
def test_prepare_bag_and_fit_dask_match_serial(source_lags):
    bag = pytest.importorskip("dask.bag")
    distributed = pytest.importorskip("distributed")
    # Exercise a partial reduction batch and more than one tree level.
    inputs = [synthetic(f"event-{i}") for i in reversed(range(11))]
    kernels = {args[0]["source_id"]: args for args in inputs}
    events = [prepare(*args, nfft=192, source_lags=source_lags) for args in inputs]
    expected, oracle_events, expected_history = fit_serial(events, MODES, iterations=3)
    driver = os.getpid()

    def worker_kernel(ensemble):
        return prepare_in_worker(kernels[ensemble["source_id"]], driver, source_lags)

    with (
        distributed.LocalCluster(
            n_workers=2,
            threads_per_worker=1,
            processes=True,
            dashboard_address=None,
        ) as cluster,
        distributed.Client(cluster, timeout=20) as client,
    ):
        # Multiple events per partition, an empty one, and native ensembles as
        # would be produced by a MsPASS read-distributed query.
        import dask

        source = bag.from_delayed(
            [
                dask.delayed(list)([args[0] for args in inputs[:5]]),
                dask.delayed(list)([args[0] for args in inputs[5:]]),
                dask.delayed(list)([]),
            ]
        )
        prepared = prepare_bag(client, source, load_kernel=worker_kernel)
        assert all(isinstance(future, distributed.Future) for future in prepared)
        actual, fitted, history = fit_dask(client, prepared, MODES, iterations=3)
        fitted = client.gather(fitted)
        with pytest.raises(ValueError, match="no events"):
            fit_dask(client, [], MODES)
        with pytest.raises(ValueError, match="duplicate event"):
            fit_dask(client, [prepared[0]] * 2, MODES)
    np.testing.assert_allclose(actual, expected, atol=1e-13, rtol=1e-12)
    np.testing.assert_allclose(actual, TRUTH, atol=0.015, rtol=0)
    np.testing.assert_allclose(history, expected_history, atol=1e-13, rtol=1e-12)
    for oracle, result in zip(oracle_events, fitted):
        assert result.ids == oracle.ids
        np.testing.assert_allclose(result.delays, oracle.delays, atol=1e-12)
        np.testing.assert_allclose(result.transfer, oracle.transfer, atol=1e-12)
        if source_lags is not None:
            np.testing.assert_allclose(
                result.source_taps, oracle.source_taps, atol=1e-12
            )


def test_invalid_native_ensemble_and_forward_inputs():
    en, ref, deriv, ids, p, arrivals = synthetic()
    with pytest.raises(ValueError, match="forward clock or dimensions mismatch"):
        prepare(en, ref, deriv, ids[:-1], p, arrivals)
    with pytest.raises(ValueError, match="forward clock or dimensions mismatch"):
        prepare(en, ref, deriv[..., :-1], ids, p, arrivals)
    with pytest.raises(ValueError, match="reference must contain finite real values"):
        prepare(en, ref * np.nan, deriv, ids, p, arrivals)
    with pytest.raises(ValueError, match="invalid slowness"):
        prepare(en, ref, deriv, ids, [0.0, 0.0], arrivals)
    with pytest.raises(ValueError, match="empty reference incident band"):
        prepare(en, np.zeros_like(ref), deriv, ids, p, arrivals)
    en.member[0].t0 = 0.8
    with pytest.raises(ValueError, match="relative kernel clock"):
        prepare(en, ref, deriv, ids, p, arrivals)


def test_reuse_kernel_station_holdout_and_native_object_ids():
    from bson import ObjectId

    en, ref, deriv, ids, p, arrivals = synthetic()
    source_id = ObjectId()
    en["source_id"] = source_id
    relative_start = -33.2
    stations = {}
    for station in en.member:
        station["source_id"] = source_id
        site = ObjectId()
        station["site_id"] = site
        stations[station["record_id"]] = site
        station.t0 = relative_start
    kernel = prepare_kernel(
        ref, deriv, ids, p, arrivals + relative_start, nfft=195, t0=relative_start
    )
    event = observe(kernel, en)
    np.testing.assert_allclose(
        event.observed,
        prepare(*synthetic(), nfft=195).observed,
        atol=1e-13,
    )
    same = observe(event, en)
    assert same.kernel is kernel
    subset = station_subset(same, [2, 0])
    rfs = receiver_functions(subset)
    assert rfs["source_id"] == source_id
    assert tuple(member["record_id"] for member in rfs.member) == (ids[2], ids[0])
    for trace in rfs.member:
        assert trace["source_id"] == source_id
        assert trace["site_id"] == stations[trace["record_id"]]
        assert trace["rf_component"] == "SV"
        assert trace.npts == 195
    with pytest.raises(ValueError, match="unique"):
        station_subset(event, [1, 1])
    with pytest.raises(ValueError, match="slowness differ"):
        observe(kernel, en, p=[0.079, 0])
    en.member[0]["record_id"] = en.member[1]["record_id"]
    with pytest.raises(ValueError, match="duplicate record"):
        observe(kernel, en)


def test_coherent_structure_with_independent_heteroscedastic_noise():
    rng = np.random.default_rng(179194)
    observed = []
    weighted = []
    for i in range(16):
        args = synthetic(f"event-{i:02}")
        en = args[0]
        kernel = prepare_kernel(*args[1:], nfft=192)
        clean = observe(kernel, en)
        t = np.arange(en.member[0].npts) * clean.dt
        for trace in en.member:
            # Independent white plus narrowband coherent-in-time contamination.
            # The noisy station differs across events, removing any fixed
            # station preference from the source/geometry model.
            station = clean.ids.index(trace["record_id"])
            sigma = (0.16, 0.16, 2.4)[(station + i) % 3]
            harmonic = np.cos(2 * np.pi * 0.032 * t + rng.uniform(0, 2 * np.pi))
            samples = np.asarray(trace.data)
            samples[:] += sigma * (0.35 * rng.normal(size=samples.shape) + harmonic)
        noisy = observe(kernel, en)
        station_std = np.roll(np.array([0.16, 0.16, 2.4]), -i)
        psd = np.broadcast_to(
            station_std[:, None, None] ** 2, noisy.observed.shape
        ).copy()
        observed.append(noisy)
        weighted.append(noise_weights(noisy, psd))
    unweighted = fit_serial(observed, MODES, iterations=3)[0]
    coherent = fit_serial(weighted, MODES, iterations=3)[0]
    assert np.linalg.norm(coherent - TRUTH) < np.linalg.norm(unweighted - TRUTH)
    assert np.linalg.norm(coherent - TRUTH) < 0.25
    assert np.sign(coherent).tolist() == [1, -1]
    holdout = prepare(*synthetic("holdout"), nfft=192)
    assert profiled_cost(holdout, coherent) < profiled_cost(
        holdout, np.zeros_like(coherent)
    )
    with pytest.raises(ValueError, match="must be finite"):
        noise_weights(holdout, np.ones_like(holdout.observed.real), level=np.nan)


def test_pre_event_weights_fft_and_shrinkage():
    from scipy.ndimage import gaussian_filter1d
    from scipy.signal.windows import tukey

    rng = np.random.default_rng(63)
    event = prepare(*synthetic(), nfft=192)
    noise = rng.normal(size=(3, 3, 131)) * np.array([1.0, 2.0, 4.0])[:, None, None]
    noise += np.array([90.0, -30.0, 12.0])[None, :, None]
    original = noise.copy()
    rotation = event.kernel.rotation
    signal = rotation @ noise[:, [2, 0, 1]]
    signal -= signal.mean(-1, keepdims=True)
    local = abs(np.fft.rfft(signal * tukey(131, 0.10), 192)[..., event.bins]) ** 2
    sigma = 0.004 * 192 * event.dt
    background = rng.uniform(1, 50, local.shape)
    expected = gaussian_filter1d(0.75 * local + 0.25 * background, sigma, axis=-1)
    gt = noise_weights(event, expected).weight
    actual = pre_event_weights(event, noise, background=background, smoothing_hz=0.004)
    np.testing.assert_allclose(actual.weight, gt, rtol=3e-13)
    pooled = 0.75 * local + 0.25 * np.median(local, axis=0)
    np.testing.assert_allclose(
        pre_event_weights(event, noise, smoothing_hz=0).weight,
        noise_weights(event, pooled).weight,
        rtol=3e-13,
    )
    np.testing.assert_array_equal(noise, original)
    with pytest.raises(ValueError, match="samples must contain finite"):
        pre_event_weights(event, noise * np.nan)
    with pytest.raises(ValueError, match="noise must have shape"):
        pre_event_weights(event, noise[..., :3])
    with pytest.raises(ValueError, match="background power"):
        pre_event_weights(event, noise, background=-background)
    with pytest.raises(ValueError, match="shrinkage"):
        pre_event_weights(event, noise, shrinkage=1.01)


def test_fir_schur_against_dense_finite_difference_design():
    event = prepare(*synthetic(), nfft=192, source_lags=(-4, 0, 4))
    rng = np.random.default_rng(256)
    taps = np.array([-0.08, 0.91, 0.14])
    bank = event.kernel.source_operator
    event = replace(
        event,
        source_taps=taps,
        transfer=bank.response @ taps,
        delays=rng.uniform(-0.5, 0.5, event.delays.shape),
        weight=rng.uniform(0.7, 1.2, event.weight.shape),
    )
    count = len(event.ids)
    h = np.array([0.17, -0.08])
    m = len(h)
    factor = phases(event)[:, :1] * event.transfer
    scale = event.decon * event.weight * factor.conj() / (abs(factor) ** 2 + 0.02)

    def predict(parameters):
        clocks = parameters[m : m + 2 * count].reshape(count, 2)
        coefficients = parameters[m + 2 * count :]
        state = replace(
            event,
            delays=clocks,
            source_taps=coefficients,
            transfer=bank.response @ coefficients,
        )
        return _fir_prediction(state, parameters[:m], phases(state))[0]

    parameters = np.r_[h, event.delays.ravel(), taps]
    eps = 1e-5
    columns = [
        (
            (predict(parameters + d) - predict(parameters - d)) * scale / (2 * eps)
        ).ravel()
        for d in np.eye(len(parameters)) * eps
    ]
    jac = np.column_stack(columns)
    target = ((event.observed - predict(parameters)) * scale).ravel()
    clock_power = np.sum(abs(jac[:, m : m + 2 * count : 2]) ** 2) / count
    tap_power = np.mean(np.sum(abs(jac[:, -len(taps) :]) ** 2, axis=0))
    prior = np.sqrt(
        np.r_[
            np.tile(clock_power * np.array([0.002, 0.004]), count),
            np.full(len(taps), 0.0001 * tap_power),
        ]
    )
    design = np.vstack(
        (jac.real, jac.imag, np.c_[np.zeros((len(prior), m)), np.diag(prior)])
    )
    target = np.r_[
        target.real, target.imag, -prior * np.r_[event.delays.ravel(), taps - [0, 1, 0]]
    ]
    nuisance = design[:, m:]
    model_and_data = np.c_[design[:, :m], target]
    projected = (
        model_and_data
        - nuisance @ np.linalg.lstsq(nuisance, model_and_data, rcond=None)[0]
    )
    (normal, rhs, energy), back = eliminate(event, h)
    actual = np.block([[normal, rhs[:, None]], [rhs[None, :], np.array([[energy]])]])
    np.testing.assert_allclose(actual, projected.T @ projected, atol=5e-10, rtol=3e-8)
    step = np.linalg.solve(normal, rhs)
    inferred = update(event, back, step)
    dense = np.linalg.lstsq(design, target, rcond=None)[0]
    source_step, clock_step = back
    tap_increment = source_step @ np.r_[-step, 1.0]
    clock_increment = clock_step @ np.r_[-step, 1.0, -tap_increment]
    np.testing.assert_allclose(
        np.r_[step, clock_increment.ravel(), inferred.source_taps - taps],
        dense,
        atol=5e-9,
        rtol=2e-7,
    )
    np.testing.assert_array_equal(
        inferred.delays, np.clip(event.delays + clock_increment, -3, 3)
    )
    np.testing.assert_allclose(inferred.transfer, bank.response @ inferred.source_taps)
    subset = station_subset(inferred, [2, 0])
    weighted = noise_weights(subset, np.ones_like(subset.observed.real))
    np.testing.assert_array_equal(weighted.source_taps, inferred.source_taps)
    np.testing.assert_array_equal(weighted.transfer, inferred.transfer)
    assert weighted.kernel.source_operator.response is bank.response
    np.testing.assert_allclose(
        weighted.kernel.source_operator.windowed, bank.windowed[[2, 0]]
    )
    original_rf = receiver_functions(inferred)
    held_rf = pickle.loads(pickle.dumps(receiver_functions(weighted)))
    assert held_rf["source_lags"] == [-4, 0, 4]
    np.testing.assert_array_equal(held_rf["source_taps"], inferred.source_taps)
    for i, j in enumerate((2, 0)):
        np.testing.assert_array_equal(
            held_rf.member[i].data, original_rf.member[j].data
        )


def test_fir_profiles_zero_padded_clock_mismatch_without_structure():
    ensemble, reference, derivative, ids, p, arrivals = synthetic()
    # Generate the observed flat model in time without using the inverse
    # or any structural coefficients. Each station has a different clock.
    shifts = np.array([1, -1, 2])
    for station in ensemble.member:
        i = ids.index(station["record_id"])
        shift = shifts[i]
        displaced = np.roll(reference[i], shift, axis=-1)
        if shift > 0:
            displaced[..., :shift] = 0
        else:
            displaced[..., shift:] = 0
        np.asarray(station.data)[:] = displaced[[1, 2, 0]]
    event = prepare(
        ensemble,
        reference,
        derivative,
        ids,
        p,
        arrivals,
        nfft=192,
        source_lags=(-4, 0, 4),
    )
    flat = np.zeros(len(MODES))
    assert profiled_cost(event, flat, nsteps=4) < 0.002 * profiled_cost(
        event, flat, nsteps=0
    )
    recovered, (state,), _ = fit_serial([event], MODES, iterations=5)
    np.testing.assert_allclose(recovered, flat, atol=2e-7)
    np.testing.assert_allclose(
        np.diff(state.delays[:, 0]), np.diff(shifts) * event.dt, atol=0.06
    )
    assert observe(event.kernel, ensemble).kernel is event.kernel
    ensemble.member[0].t0 += event.dt
    with pytest.raises(ValueError, match="relative kernel clock"):
        observe(event.kernel, ensemble)


@pytest.mark.parametrize(
    "source_lags", [[], (2, 4), (0, 0), (0, -1), (0.0, 1.0), (-184, 0), (0, 184)]
)
def test_fir_invalid_source_lags(source_lags):
    with pytest.raises(ValueError, match="source_lags"):
        prepare(*synthetic(), nfft=192, source_lags=source_lags)


def test_directional_illumination():
    from mspasspy.algorithms.rf_coherent import illumination, reference_information

    e = prepare(*synthetic(), nfft=192, source_lags=[-2, 0, 3])
    matrix = reference_information(e)
    np.testing.assert_allclose(
        reference_information(replace(e, observed=-e.observed)), matrix
    )
    b = np.vstack([np.eye(2), [1.0, -1.0]])
    sectors = np.array([np.diag([2.0, 0.0]), np.diag([2.0, 6.0])])
    out = illumination(TRUTH, MODES, b, sectors, penalty=[1.0, 2.0])
    variance = np.diag(b @ np.diag([1 / 5.0, 1 / 8.0]) @ b.T)
    np.testing.assert_allclose(out["estimate"], b @ TRUTH)
    np.testing.assert_allclose(out["score"], (b @ TRUTH) / np.sqrt(variance))
    np.testing.assert_allclose(out["information_fraction"][:2], [0.8, 0.75])
    np.testing.assert_allclose(out["effective_sectors"][:2], [2.0, 1.0])
    weak = illumination(TRUTH, MODES, np.eye(2), sectors[:1], penalty=[1.0, 2.0])
    assert weak["information_fraction"][1] < 1e-12
    assert weak["effective_sectors"][1] == 0
    for bad in (-sectors, sectors[:, ::-1], sectors[0]):
        with pytest.raises(ValueError):
            illumination(TRUTH, MODES, b, bad)
