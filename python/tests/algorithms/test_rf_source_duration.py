"""Common source duration on clean native-grid event waveforms."""

import numpy as np
import pytest

from mspasspy.algorithms.rf_event import (
    RFdecon_event,
    _early_energy_fraction,
    estimate_rf_source_duration,
)
from mspasspy.algorithms.rf_p_detection import PDetectionConfig
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeReferenceType
from mspasspy.ccore.utility import dmatrix


def _station(
    name,
    *,
    bins=(),
    late=1.0,
    dt=0.5,
    start=-195.0,
    stop=120.0,
    scale=1.0,
    arrival=None,
    axes=(0, 1, 2),
):
    times = np.arange(start, stop, dt)
    noise = (-1.0) ** np.arange(times.size)
    longitudinal = noise.copy()
    for lower, amplitude in bins:
        longitudinal[(times >= lower) & (times < lower + 5.0)] *= amplitude
    longitudinal[times >= 100] *= late
    samples = np.empty((3, times.size))
    samples[list(axes)] = [noise * 0.2, noise * 0.5, longitudinal]
    datum = Seismogram(times.size)
    datum.dt = dt
    datum.tref = (
        TimeReferenceType.Relative if arrival is None else TimeReferenceType.UTC
    )
    datum.t0 = start if arrival is None else arrival + start
    datum.data = dmatrix(scale * samples)
    datum["source_id"] = "event0"
    datum["net"] = "XX"
    datum["sta"] = name
    if arrival is not None:
        datum["pick"] = arrival
    datum.set_live()
    return datum


def _ensemble(*members):
    ensemble = SeismogramEnsemble()
    ensemble.member.extend(members)
    ensemble.set_live()
    return ensemble


def test_upper_median_guard_nominal_window_and_original_order():
    members = [
        _station(str(i), bins=((0, 2), (start, 7)))
        for i, start in enumerate((20, 40, 60, 80))
    ]
    for order in ([0, 1, 2, 3], [3, 1, 2, 0]):
        result = estimate_rf_source_duration(
            _ensemble(*(members[i] for i in order)), min_p_snr=0.0
        )
        assert result["status"] == "ok"
        assert result["window"] == (-5.0, 70.0)
        assert result["unclipped_end_s"] == 70.0
        assert result["clipped"] is False
        assert result["indices"].tolist() == [0, 1, 2, 3]
        assert result["rejected"] == []
        for i, source in enumerate(order):
            station = result["stations"][i]
            assert station["end_s"] == 25.0 + 20.0 * source
            assert station["scaled_noise_floor"] == pytest.approx(1 / 49)
            assert station["scaled_excess_power"] == pytest.approx(51 / 49)


@pytest.mark.parametrize(
    "first,last,chosen,unclipped",
    [(0, False, 20.0, 10.0), (90, False, 100.0, 100.0), (95, True, 100.0, 105.0)],
)
def test_window_clips_only_when_needed_and_flags_last_bin(
    first, last, chosen, unclipped
):
    ensemble = _ensemble(_station("A", bins=((first, 4.0),)))
    result = estimate_rf_source_duration(ensemble, min_p_snr=0.0, min_stations=1)
    assert result["window"] == (-5.0, chosen)
    assert result["unclipped_end_s"] == unclipped
    assert result["clipped"] is (chosen != unclipped)
    assert result["stations"][0]["last_bin"] is last
    if chosen == 20.0:
        assert result["stations"][0]["early_energy_fraction"] == 1.0
        assert result["median_early_energy_fraction"] == 1.0


def test_late_noise_floor_can_remove_excess_and_insufficient_is_explicit():
    ensemble = _ensemble(
        _station("normal", bins=((0, 4), (35, 5))),
        _station("noise", bins=((0, 4), (35, 5)), late=5),
    )
    result = estimate_rf_source_duration(ensemble, min_p_snr=0.0)
    assert result["status"] == "insufficient_stations"
    assert result["window"] is result["unclipped_end_s"] is result["clipped"] is None
    assert result["indices"].tolist() == [0]
    assert result["rejected"] == [{"index": 1, "reason": "zero_duration_excess"}]
    assert result["stations"][0]["end_s"] == 40.0
    assert result["stations"][1]["scaled_excess_power"] == 0.0
    assert result["stations"][1]["end_s"] is None
    assert result["median_early_energy_fraction"] is None
    assert result["stations"][0]["early_energy_fraction"] is None
    assert "early_energy_fraction" not in result["stations"][1]


@pytest.mark.parametrize("dt", [0.05, 0.125, 0.25, 0.5])
def test_fractional_grid_utc_and_scale_extremes(dt):
    axes = (1, 2, 0)
    epoch = 1_700_000_000.0
    start = -196.0 + dt / 2
    bins = ((0.0, 2.0), (55.0, 7.0))
    ensemble = _ensemble(
        _station("A", dt=dt, start=start, axes=axes, bins=bins),
        _station("B", dt=dt, start=start, axes=axes, bins=bins, scale=1.0e-307),
        _station(
            "C", dt=dt, start=start, axes=axes, bins=bins, scale=1.0e307, arrival=epoch
        ),
    )
    originals = [
        (member.t0, member.time_is_UTC(), dict(member), np.array(member.data))
        for member in ensemble.member
    ]
    result = estimate_rf_source_duration(
        ensemble, min_p_snr=0.0, arrival_key="pick", components=axes
    )
    assert result["window"] == (-5.0, 65.0)
    for i, (member, original) in enumerate(zip(ensemble.member, originals)):
        t0, absolute, md, array = original
        assert (member.t0, member.time_is_UTC(), dict(member)) == (t0, absolute, md)
        np.testing.assert_array_equal(member.data, array)
        station = result["stations"][i]
        assert station["end_s"] == 60.0
        assert station["first_post_p_sample_s"] == pytest.approx(dt / 2, abs=1.0e-7)
        assert station["scaled_noise_floor"] == pytest.approx(1 / 49)
        assert station["scaled_excess_power"] == pytest.approx(51 / 49)
        time = (t0 - epoch if absolute else t0) + dt * np.arange(array.shape[-1])
        longitudinal = array[axes[2]] / np.max(np.abs(array[axes[2]]))
        centered = longitudinal - np.median(longitudinal[(time >= -195) & (time < -15)])
        early = centered[(time >= -5) & (time <= 20)]
        chosen = centered[(time >= -5) & (time <= 65)]
        assert station["early_energy_fraction"] == pytest.approx(
            np.dot(early, early) / np.dot(chosen, chosen)
        )
    assert result["median_early_energy_fraction"] == pytest.approx(
        result["stations"][0]["early_energy_fraction"]
    )


def test_reports_original_indices_for_screening_and_duration_rejections():
    bad_gap = _station("gapped")
    bad_gap["gaps"] = [(105.0, 108.0)]
    dead = _station("dead")
    dead.kill()
    zero_filled = _station("zeros")
    np.asarray(zero_filled.data)[:, -10:-4] = 0
    ensemble = _ensemble(
        _station("good", bins=((30.0, 5),)),
        bad_gap,
        dead,
        _station("short_end", stop=119.5),
        _station("short_start", start=-194.5),
        _station("bad_dt", dt=0.3),
        _station("no_excess"),
        zero_filled,
    )
    result = estimate_rf_source_duration(ensemble, min_p_snr=0.0, min_stations=1)
    assert result["window"] == (-5.0, 40.0)
    assert result["indices"].tolist() == [0]
    assert result["rejected"] == [
        {"index": 1, "reason": "gapped"},
        {"index": 2, "reason": "dead"},
        {"index": 3, "reason": "missing_duration_coverage"},
        {"index": 4, "reason": "invalid_window_grid_or_coverage"},
        {"index": 5, "reason": "invalid_window_grid_or_coverage"},
        {"index": 6, "reason": "zero_duration_excess"},
        {"index": 7, "reason": "interior_zero_fill"},
    ]
    assert set(result["stations"]) == {0, 6}


def test_rejects_mixed_events_and_requires_screening():
    one, two = _station("A"), _station("B")
    two["source_id"] = "other"
    ensemble = _ensemble(one, two)
    with pytest.raises(ValueError, match="exactly one"):
        estimate_rf_source_duration(ensemble)
    with pytest.raises(ValueError, match="more than one event"):
        estimate_rf_source_duration(ensemble, min_p_snr=0.0)
    ensemble.kill()
    result = estimate_rf_source_duration(ensemble, min_p_snr=0.0)
    assert result["status"] == "insufficient_stations"
    assert result["rejected"] == [
        {"index": 0, "reason": "dead_ensemble"},
        {"index": 1, "reason": "dead_ensemble"},
    ]


def test_energy_between_noise_and_p_is_excluded():
    member = _station("A", bins=((-10.0, 1.0e200), (30.0, 7.0)))
    result = estimate_rf_source_duration(
        _ensemble(member), min_p_snr=0.0, min_stations=1
    )
    assert result["window"] == (-5.0, 40.0)
    assert result["stations"][0]["amplitude_scale"] == 7.0


def test_two_band_p_screen_reports_rejected_station():
    member = _station("A", dt=0.5, bins=((0.0, 4.0),))
    config = PDetectionConfig(target_band=(0.1, 0.4))
    result = estimate_rf_source_duration(_ensemble(member), p_detection=config)
    assert result["status"] == "insufficient_stations"
    assert result["p_detection"][0]["reason"] == "unsupported_bandpass"
    assert result["rejected"] == [{"index": 0, "reason": "p_detection_reject"}]


def test_wavelet_window_can_be_used_with_native_event_solver():
    ensemble = _ensemble(
        *[
            _station(str(i), bins=((0, 2), (30, 7)), dt=0.05, start=-205.0, stop=130.0)
            for i in range(3)
        ]
    )
    selection = estimate_rf_source_duration(ensemble, min_p_snr=0.0)
    window = selection["window"]
    assert window == (-5.0, 40.0)
    result = RFdecon_event(
        ensemble,
        preprocessing="legacy",
        method="ns_gid",
        min_p_snr=0.0,
        wavelet_window=window,
        gid_options={"gid_parameters": {"wavelet_window_end": window[1]}},
    )
    assert result["status"] == "ok"
    assert len(result["indices"]) == 3


def test_estimated_source_window_with_matched_group_sparse():
    ensemble = _ensemble(
        *[
            _station(str(i), bins=((0, 2), (30, 7)), dt=0.05, start=-205.0, stop=130.0)
            for i in range(3)
        ]
    )
    start, end = estimate_rf_source_duration(ensemble, min_p_snr=0.0)["window"]
    assert (start, end) == (-5.0, 40.0)
    result = RFdecon_event(
        ensemble,
        method="group_sparse",
        source="local",
        min_p_snr=0.0,
        gid_options={
            "gid_parameters": {
                "wavelet_window_start": start,
                "wavelet_window_end": end,
                "group_sparse_max_iterations": 2,
            }
        },
    )
    assert result["status"] == "ok"
    assert len(result["indices"]) == 3
    for rf in result["ensemble"].member:
        qc = rf["RFdecon_properties"]
        assert qc["gid_wavelet_t0"] == pytest.approx(start)
        assert qc["gid_wavelet_samples"] == round((end - start) / rf.dt) + 1


def test_early_fraction_uses_closed_event_window_and_ordinary_median():
    members = []
    for i, amplitude in enumerate((2, 3, 4, 5)):
        member = _station(str(i), bins=((0.0, amplitude), (40.0, 7)))
        # A nonzero pre-P baseline must also be removed from the two energies.
        np.asarray(member.data)[2] += 3
        members.append(member)
    skipped = _station("dead")
    skipped.kill()
    result = estimate_rf_source_duration(
        _ensemble(members[0], skipped, *members[1:]), min_p_snr=0.0
    )
    assert result["window"] == (-5.0, 50.0)
    assert result["indices"].tolist() == [0, 2, 3, 4]
    assert set(result["stations"]) == {0, 2, 3, 4}
    expected = []
    for index, amplitude in zip(result["indices"], (2, 3, 4, 5), strict=True):
        # dt=0.5, so closed [-5,20] and [-5,50] have 51 and 111 samples.
        early_extra = 10 * (amplitude**2 - 1)
        fraction = (51 + early_extra) / (111 + early_extra + 10 * (7**2 - 1))
        expected.append(fraction)
        assert result["stations"][index]["early_energy_fraction"] == pytest.approx(
            fraction
        )
    assert result["median_early_energy_fraction"] == pytest.approx(np.median(expected))


def test_early_fraction_is_undefined_with_zero_centered_energy():
    member = _station("A", bins=((40.0, 7),))
    time = member.t0 + member.dt * np.arange(member.npts)
    np.asarray(member.data)[2, (time >= -5) & (time <= 20)] = 0
    assert _early_energy_fraction(member, 2, 20.0) is None
