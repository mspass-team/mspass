"""Verify how direct P detection gates native event deconvolution."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_event import RFdecon_event, prepare_rf_event
from mspasspy.algorithms.rf_p_detection import PDetectionConfig
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeReferenceType
from mspasspy.ccore.utility import dmatrix


@pytest.fixture
def event():
    dt = 0.05
    t0 = -200.0
    time = t0 + dt * np.arange(7201)
    envelope = np.exp(-0.5 * ((time - 1.0) / 1.3) ** 2)
    target = np.sin(2 * np.pi * 0.30 * (time - 1.0)) * envelope
    timing = np.sin(2 * np.pi * 1.50 * (time - 1.0)) * envelope
    ensemble = SeismogramEnsemble()
    for i in range(5):
        rng = np.random.default_rng(i)
        x = 0.05 * rng.standard_normal((3, len(time)))
        if i in (0, 2, 4):
            x[2] += target + timing
        if i == 1:
            x[2] += timing
        x[1] += 0.3 * np.roll(target, 80)
        trace = Seismogram(len(time))
        trace.dt = dt
        trace.t0 = t0
        trace.tref = TimeReferenceType.Relative
        trace.data = dmatrix(x)
        trace["source_id"] = "event"
        trace["net"] = "XX"
        trace["sta"] = f"N{i}"
        trace.set_live()
        ensemble.member.append(trace)
    ensemble.set_live()
    return ensemble


def config(**kwargs):
    return PDetectionConfig(target_band=(0.15, 0.45), **kwargs)


def test_preparation_reports_review_and_reject_without_mutating_inputs(event):
    before = [np.asarray(m.data).copy() for m in event.member]
    result = prepare_rf_event(
        event, preprocessing="legacy", p_detection=config(), detrend="linear"
    )
    assert result["status"] == "ok"
    assert result["indices"].tolist() == [0, 2, 4]
    assert [row["reason"] for row in result["rejected"]] == [
        "p_detection_review",
        "p_detection_reject",
    ]
    report = result["p_detection"]
    assert list(report) == list(range(5))
    assert report[0]["target_band"] == [0.15, 0.45]
    assert report[0]["timing_band"] == [0.5, 3.0]
    assert report[0]["min_ratio"] == 2.0
    assert report[0]["detrend"] == "linear"
    assert report[0]["noise_window"] == [-195.0, -65.0]
    assert report[0]["p_window"] == [-2.0, 6.0]
    assert [d["decision"] for d in report.values()] == [
        "accept",
        "review",
        "accept",
        "reject",
        "accept",
    ]
    for retained, index in zip(result["ensemble"].member, result["indices"]):
        assert retained["RF_p_detection"] == report[index]
    for original, values in zip(event.member, before):
        assert not original.is_defined("RF_p_detection")
        np.testing.assert_array_equal(np.asarray(original.data), values)

    with_review = prepare_rf_event(
        event, preprocessing="legacy", p_detection=config(include_review=True)
    )
    assert with_review["indices"].tolist() == [0, 1, 2, 4]
    assert with_review["ensemble"].member[1]["RF_p_detection"]["decision"] == "review"


def test_matched_detection_noise_threshold_is_independent_of_p(event):
    weak = Seismogram(event.member[0])
    strong = Seismogram(weak)
    strong["sta"] = "strong"
    for trace in (weak, strong):
        # A background burst keeps the measured threshold above the policy floor.
        np.asarray(trace.data)[2, 600:740] *= 30.0
    time = strong.t0 + strong.dt * np.arange(strong.npts)
    arrival = (time >= -2) & (time <= 6)
    envelope = np.exp(-0.5 * ((time[arrival] - 1) / 1.3) ** 2)
    np.asarray(strong.data)[2, arrival] += (
        100
        * envelope
        * (
            np.sin(2 * np.pi * 0.3 * time[arrival])
            + np.sin(2 * np.pi * 1.5 * time[arrival])
        )
    )
    pair = SeismogramEnsemble()
    pair.member.extend([weak, strong])
    pair.set_live()
    result = prepare_rf_event(
        pair,
        preprocessing="matched",
        p_detection=config(),
        detrend="linear",
        min_stations=1,
    )
    first, second = result["p_detection"].values()
    for band in ("target", "timing"):
        assert first[band]["threshold"] == second[band]["threshold"]
        assert first[band]["threshold"] > config().min_ratio
        assert first[band]["ratio"] < second[band]["ratio"]


def test_detection_precedes_solver_bandpass_and_preserves_legacy_option(event):
    base = prepare_rf_event(event, preprocessing="legacy", p_detection=config())
    filtered = prepare_rf_event(
        event, preprocessing="legacy", p_detection=config(), bandpass=(0.15, 0.45)
    )
    assert base["p_detection"] == filtered["p_detection"]
    np.testing.assert_array_equal(base["indices"], filtered["indices"])
    assert not np.allclose(base["wavelets"], filtered["wavelets"])
    legacy = prepare_rf_event(event, preprocessing="legacy", min_p_snr=0.0)
    assert len(legacy["indices"]) == 5
    assert legacy["p_detection"] == {}

    with pytest.raises(ValueError, match="exactly one"):
        prepare_rf_event(event)
    with pytest.raises(ValueError, match="exactly one"):
        prepare_rf_event(
            event, preprocessing="legacy", min_p_snr=2.0, p_detection=config()
        )


def test_robust_source_excludes_review_records(event):
    result = RFdecon_event(
        event, preprocessing="legacy", p_detection=config(), source="robust"
    )
    assert result["status"] == "ok"
    assert result["indices"].tolist() == [0, 2, 4]
    diagnostics = result["diagnostics"]
    assert diagnostics["p_detection"][1]["decision"] == "review"
    assert diagnostics["p_detection"][3]["decision"] == "reject"
    assert diagnostics["prepared_indices"].tolist() == [0, 2, 4]
    assert diagnostics["wavelet"]["robust"].shape[0] == 3
    for trace in result["ensemble"].member:
        assert trace["RF_p_detection"]["decision"] == "accept"
        assert trace["RFdecon_properties"]["gid_external_wavelet_used"]


def test_dual_band_screen_requires_disjoint_windows_and_nonflat_raw_noise(event):
    with pytest.raises(ValueError, match="noise window ending before the P window"):
        prepare_rf_event(
            event,
            preprocessing="legacy",
            p_detection=config(),
            noise_window=(-132.0, -2.0),
        )

    l_axis = 2
    t0 = event.member[0].t0
    dt = event.member[0].dt
    first, last = (round((t - t0) / dt) for t in (-195.0, -65.0))
    values = np.array(event.member[0].data)
    values[l_axis, first : last + 1] = 0.2
    event.member[0].data = dmatrix(values)
    result = prepare_rf_event(
        event, preprocessing="legacy", p_detection=config(), detrend="linear"
    )
    assert result["rejected"][0] == {"index": 0, "reason": "zero_l_noise"}
    assert 0 not in result["p_detection"]
