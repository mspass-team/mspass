"""Exercise the event RF API through the real MsPASS MongoDB/GridFS adapter."""

import os
import uuid

import numpy as np
import pytest
from bson import ObjectId
from pymongo.errors import ServerSelectionTimeoutError

from mspasspy.ccore.seismic import (
    Seismogram,
    SeismogramEnsemble,
    TimeReferenceType,
    TimeSeriesEnsemble,
)
from mspasspy.db.client import DBClient
from mspasspy.db.database import Database


@pytest.fixture
def mongo_database():
    uri = os.environ.get("MSPASS_TEST_MONGODB_URI", "mongodb://127.0.0.1:27017")
    client = DBClient(uri, serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except ServerSelectionTimeoutError as error:
        client.close()
        pytest.skip(f"MongoDB unavailable: {error}")
    name = f"test_rf_event_{uuid.uuid4().hex}"
    try:
        yield Database(client, name)
    finally:
        client.drop_database(name)
        client.close()


def fst_record(source_id, station, index=0, *, valid_pick=True, signal=True):
    dt, pick = 0.05, 1_450_000_001.013 + index / 7
    data = Seismogram(7001)
    data.dt = dt
    clock_offset = 0.013 if index % 2 == 0 else -0.011
    data.t0 = pick - 200.0 + clock_offset
    data.tref = TimeReferenceType.UTC
    data["source_id"] = source_id
    data["net"] = "XX"
    data["sta"] = station
    data["ps_moveout"] = [3.0, 5.0, 7.0, 10.0, 12.0, 15.0]
    if valid_pick:
        data["Ptime"] = pick
    time = dt * np.arange(data.npts) + (data.t0 - pick)
    rng = np.random.default_rng(98 + index)

    def pulse(center, width):
        scaled = (time - center) / width
        return (1 - 2 * scaled**2) * np.exp(-(scaled**2))

    samples = rng.normal(scale=0.002, size=(3, data.npts))
    samples[0] += 0.03 * pulse(4.0, 0.45)
    samples[1] += 0.2 * pulse(5.0, 0.45) - 0.09 * pulse(12, 0.6)
    if signal:
        samples[2] += pulse(0.0, 0.45)
    np.asarray(data.data)[:] = samples
    data.set_live()
    return data


def select(db, source_id, data_tag="fst"):
    cursor = db.wf_Seismogram.find({"source_id": source_id, "data_tag": data_tag}).sort(
        "sta", 1
    )
    return db.read_data(cursor, collection="wf_Seismogram")


def store(db, record, tag):
    db.save_data(
        record, collection="wf_Seismogram", storage_mode="gridfs", data_tag=tag
    )


@pytest.fixture
def event_files(mongo_database):
    db = mongo_database
    first, second = ObjectId(), ObjectId()
    original = {
        "A01": fst_record(first, "A01", 0),
        "A02": fst_record(first, "A02", 1),
        "A03": fst_record(first, "A03", 2, valid_pick=False),
        "A04": fst_record(first, "A04", 3, signal=False),
    }
    for record in original.values():
        store(db, record, "fst")
    # Same station code at another earthquake must never enter the solve.
    store(db, fst_record(second, "A01", 4), "fst")
    return db, first, second, original


def test_raw_gridfs_separates_source_ids(event_files):
    db, first, second, original = event_files
    data = select(db, first)
    assert isinstance(data, SeismogramEnsemble)
    assert data.live
    assert [m["sta"] for m in data.member] == list(original)
    assert {m["source_id"] for m in data.member} == {first}
    other = select(db, second)
    assert [m["source_id"] for m in other.member] == [second]
    for member in data.member:
        expected = original[member["sta"]]
        assert member.live and member.tref == TimeReferenceType.UTC
        assert member.t0 == expected.t0
        assert member.dt == expected.dt
        if member["sta"] != "A03":
            assert member["Ptime"] == expected["Ptime"]
        np.testing.assert_array_equal(
            np.asarray(member.data), np.asarray(expected.data)
        )


@pytest.mark.parametrize(
    "method,retry",
    [
        ("ns_gid", False),
        ("group_sparse", False),
        ("array", False),
        ("ns_gid", True),
        ("group_sparse", True),
    ],
)
def test_rf_event_database_round_trip(event_files, method, retry):
    from mspasspy.algorithms.rf_event import RFdecon_event

    db, first, second, _ = event_files
    ensemble = select(db, first)
    saved_input = [np.array(member.data, copy=True) for member in ensemble.member]
    original_ids = {member["_id"] for member in ensemble.member}
    is_array = method == "array"
    options = dict(comparison_times_key="ps_moveout") if is_array else {}
    if method == "group_sparse":
        options["source"] = "robust"
    if retry:
        key = (
            "maximum_iterations"
            if method == "ns_gid"
            else "group_sparse_max_iterations"
        )
        options.update(
            gid_options={"gid_parameters": {key: 1}}, retry_max_iterations=20
        )
    result = RFdecon_event(
        ensemble,
        min_p_snr=3.0,
        method=method,
        arrival_key="Ptime",
        min_stations=2,
        **options,
    )
    assert result["diagnostics"]["status"] == "ok"
    assert result["diagnostics"]["method"] == method
    if retry:
        np.testing.assert_array_equal(result["diagnostics"]["retried_indices"], [0, 1])
        for row in result["diagnostics"]["stations"]:
            assert row["initial_qc"]["gid_maximum_iterations"] == 1
            assert row["qc"]["gid_maximum_iterations"] == 20
    if method == "group_sparse":
        assert result["diagnostics"]["wavelet"]["robust"].shape[0] == 2
    assert np.all(result["diagnostics"]["snr"] > 3)
    if not is_array:
        assert [row["status"] for row in result["diagnostics"]["stations"]] == [
            "ok",
            "ok",
        ]
    assert tuple(result["indices"]) == (0, 1)
    assert {item["index"]: item["reason"] for item in result["rejected"]} == {
        2: "missing_or_invalid_arrival",
        3: "low_p_snr",
    }
    rf = result["ensemble"]
    result_kind = TimeSeriesEnsemble if is_array else SeismogramEnsemble
    collection = "wf_TimeSeries" if is_array else "wf_Seismogram"
    tag = f"rf_{method}"
    assert isinstance(rf, result_kind) and rf.live
    expected = {}
    processing_qc = {}
    for member in rf.member:
        assert member.live and member.tref == TimeReferenceType.Relative
        assert member["source_id"] == first
        assert member["net"] == "XX"
        assert member["sta"] in {"A01", "A02"}
        assert member.dt == 0.05
        offset = 0.013 if member["sta"] == "A01" else -0.011
        assert member.t0 == pytest.approx(-10.0 + offset, abs=2e-7)
        wave = np.array(member.data, copy=True)
        assert wave.shape == ((member.npts,) if is_array else (3, member.npts))
        assert np.all(np.isfinite(wave)) and np.any(
            (wave if is_array else wave[1]) != 0
        )
        expected[member["sta"]] = (wave, member.t0, member.dt, member["Ptime"])
        processing_qc[member["sta"]] = member["RFdecon_properties"]
        if is_array:
            assert processing_qc[member["sta"]]["converged"]
        else:
            assert processing_qc[member["sta"]]["algorithm"] == "FrequencyDomainGID"
    assert set(expected) == {"A01", "A02"}
    for member, before in zip(ensemble.member, saved_input):
        assert member.live and member.tref == TimeReferenceType.UTC
        np.testing.assert_array_equal(np.asarray(member.data), before)

    db.save_data(rf, collection=collection, storage_mode="gridfs", data_tag=tag)
    restored = db.read_data(
        db[collection].find({"source_id": first, "data_tag": tag}).sort("sta", 1),
        collection=collection,
    )
    assert [m["sta"] for m in restored.member] == sorted(expected)
    for member in restored.member:
        assert member.live and member.tref == TimeReferenceType.Relative
        assert member["source_id"] == first and member["net"] == "XX"
        assert member["_id"] not in original_ids
        assert member["RFdecon_properties"] == processing_qc[member["sta"]]
        wave, t0, dt, pick = expected[member["sta"]]
        assert (member.t0, member.dt, member["Ptime"]) == (t0, dt, pick)
        np.testing.assert_array_equal(np.asarray(member.data), wave)
    assert (
        db.wf_Seismogram.count_documents({"source_id": first, "data_tag": "fst"}) == 4
    )
    assert db[collection].count_documents({"source_id": second, "data_tag": tag}) == 0


def test_rf_event_rejects_mixed_source_cursor(event_files):
    from mspasspy.algorithms.rf_event import RFdecon_event

    db, _, _, _ = event_files
    mixed = db.read_data(
        db.wf_Seismogram.find({"data_tag": "fst"}), collection="wf_Seismogram"
    )
    with pytest.raises(ValueError, match="mixed|event"):
        RFdecon_event(mixed, min_p_snr=3.0, method="ns_gid", arrival_key="Ptime")


def test_two_band_screen_survives_gridfs(event_files):
    from mspasspy.algorithms.rf_event import RFdecon_event
    from mspasspy.algorithms.rf_p_detection import PDetectionConfig

    db, first, _, _ = event_files
    event = select(db, first)
    result = RFdecon_event(
        event,
        p_detection=PDetectionConfig(target_band=(0.05, 0.25)),
        arrival_key="Ptime",
        detrend="linear",
        min_stations=2,
    )
    assert result["indices"].tolist() == [0, 1]
    assert result["diagnostics"]["p_detection"][3]["decision"] != "accept"
    expected = [m["RF_p_detection"] for m in result["ensemble"].member]
    store(db, result["ensemble"], "two_band")
    restored = select(db, first, "two_band")
    assert [m["RF_p_detection"] for m in restored.member] == expected
    assert all(row["decision"] == "accept" for row in expected)


@pytest.mark.parametrize("method", ["ns_gid", "group_sparse"])
def test_duration_from_gridfs_event_controls_native_window(mongo_database, method):
    from mspasspy.algorithms.rf_array_weights import (
        RFArrayWeightConfig,
        rf_array_weights,
    )
    from mspasspy.algorithms.rf_event import RFdecon_event, estimate_rf_source_duration

    source_id = ObjectId()
    for i in range(4):
        record = fst_record(source_id, f"S{i}", i, valid_pick=i != 1)
        if i != 1:
            lag = record.t0 - record["Ptime"] + record.dt * np.arange(record.npts)
            np.asarray(record.data)[2] += 2 * np.exp(-(((lag - 32) / 0.5) ** 2))
        if i == 2:
            record["ps_moveout"] = [3.0, 5.0, 7.0, 10.0, 12.0, 90.0]
        store(mongo_database, record, "fst")
    event = select(mongo_database, source_id)
    options = dict(min_p_snr=3.0, arrival_key="Ptime")
    estimate = estimate_rf_source_duration(event, **options)
    assert estimate["status"] == "ok"
    assert estimate["window"] == (-5.0, 40.0)
    np.testing.assert_array_equal(estimate["indices"], [0, 2, 3])
    assert estimate["rejected"][0]["index"] == 1
    fractions = []
    for i in estimate["indices"]:
        member = event.member[i]
        longitudinal = np.asarray(member.data)[2]
        lag = member.t0 - member["Ptime"] + member.dt * np.arange(member.npts)
        centered = longitudinal - np.median(longitudinal[(lag >= -195) & (lag < -15)])
        early = centered[(lag >= -5) & (lag <= 20)]
        selected = centered[(lag >= -5) & (lag <= 40)]
        expected = np.dot(early, early) / np.dot(selected, selected)
        assert estimate["stations"][i]["early_energy_fraction"] == pytest.approx(
            expected
        )
        fractions.append(expected)
    assert 1 not in estimate["stations"]
    assert estimate["median_early_energy_fraction"] == pytest.approx(
        np.median(fractions)
    )
    result = RFdecon_event(
        event,
        method=method,
        wavelet_window=estimate["window"],
        gid_options={"gid_parameters": {"wavelet_window_end": estimate["window"][1]}},
        **options,
    )
    assert result["status"] == "ok"
    np.testing.assert_array_equal(result["indices"], estimate["indices"])
    station_diagnostics = {
        row["index"]: row for row in result["diagnostics"]["stations"]
    }
    assert set(station_diagnostics) == {0, 2, 3}
    for row in station_diagnostics.values():
        assert row["qc"]["gid_wavelet_samples"] == 901
        assert row["full_source_lag_range_s"] == pytest.approx((-5.0, 80.0))
    assert all(m.tref == TimeReferenceType.UTC for m in event.member)

    indices = result["indices"]
    members = result["ensemble"].member
    rows = [event.member[i] for i in indices]
    assert [row["sta"] for row in rows] == [member["sta"] for member in members]
    sv = np.stack([np.asarray(member.data)[1] for member in members])
    ranges = [station_diagnostics[i]["full_source_lag_range_s"] for i in indices]
    illumination = np.array([1.0, 50.0, 2.0, 3.0])[indices]
    dt, t0 = [m.dt for m in members], [m.t0 for m in members]
    for times, supported in (
        (None, [False, False, False]),
        ([row["ps_moveout"] for row in rows], [True, False, True]),
    ):
        kwargs = dict(
            illumination=illumination,
            config=RFArrayWeightConfig(window=(4.0, 90.0)),
            comparison_times=times,
        )
        baseline = rf_array_weights(sv, dt, t0, [0.0] * 3, [0.0] * 3, **kwargs)
        weights = rf_array_weights(
            sv, dt, t0, [0.0] * 3, [0.0] * 3, full_source_lag_ranges=ranges, **kwargs
        )
        assert baseline["coda_valid"].all()
        np.testing.assert_array_equal(weights["full_source_supported"], supported)
        np.testing.assert_array_equal(weights["coda_valid"], supported)
        np.testing.assert_array_equal(weights["effective_neighbors"], supported)
        for key in ("coverage", "illumination", "illumination_factor"):
            np.testing.assert_array_equal(weights[key], baseline[key])


def test_audit_rf_input_on_raw_gridfs_event(mongo_database):
    from mspasspy.algorithms.rf_event import audit_rf_input

    db = mongo_database
    source_id = ObjectId()
    original = {}
    for i in (3, 0, 2, 1, 4):
        station = f"S{i}"
        datum = Seismogram(400)
        datum.dt = 0.025
        datum.t0 = 1_450_000_001.013
        datum.tref = TimeReferenceType.UTC
        datum["source_id"] = source_id
        datum["net"] = "XX"
        datum["sta"] = station
        x = np.asarray(datum.data)
        x[:] = np.random.default_rng(i).integers(-1000, 1001, size=x.shape)
        if i == 1:
            x[0, 190:230] = 0
        elif i == 2:
            datum["has_gap"] = True
        elif i == 3:
            x[2, 35:39] = 4095
        datum.set_live()
        original[station] = audit_rf_input(datum)
        store(db, datum, "raw")

    raw = select(db, source_id, "raw")
    assert [d["sta"] for d in raw.member] == sorted(original)
    reports = [audit_rf_input(d) for d in raw.member]
    assert reports == [original[key] for key in sorted(original)]
    assert [r["decision"] for r in reports] == [
        "accept",
        "review",
        "reject",
        "review",
        "accept",
    ]
    assert reports[1]["runs"][0] == dict(
        component=0, reason="possible_zero_fill", start=190, stop=230, value=0.0
    )
    assert reports[2]["reasons"] == ["gapped"]
    assert reports[3]["runs"][0]["reason"] == "extreme_plateau"
    usable = [i for i, r in enumerate(reports) if r["decision"] == "accept"]
    assert [raw.member[i]["sta"] for i in usable] == ["S0", "S4"]
    assert all(d.live for d in raw.member)
