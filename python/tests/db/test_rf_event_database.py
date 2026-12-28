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


@pytest.fixture(scope="module")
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


@pytest.fixture(scope="module")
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


@pytest.mark.parametrize("method", ["ns_gid", "array"])
def test_rf_event_gridfs_round_trip(event_files, method):
    from mspasspy.algorithms.rf_event import RFdecon_event
    from mspasspy.algorithms.rf_p_detection import PDetectionConfig

    db, first, second, original = event_files
    ensemble = select(db, first)
    assert ensemble.live and [m["sta"] for m in ensemble.member] == list(original)
    assert [m["source_id"] for m in select(db, second).member] == [second]
    input_ids = {m["_id"] for m in ensemble.member}
    if method == "array":
        options = dict(
            p_detection=PDetectionConfig(target_band=(0.05, 0.25)),
            comparison_times_key="ps_moveout",
            detrend="linear",
        )
        kind, collection = TimeSeriesEnsemble, "wf_TimeSeries"
    else:
        options = dict(
            min_p_snr=3.0,
            gid_options={"gid_parameters": {"maximum_iterations": 1}},
            retry_max_iterations=20,
        )
        kind, collection = SeismogramEnsemble, "wf_Seismogram"
        mixed = db.read_data(
            db.wf_Seismogram.find({"data_tag": "fst"}), collection="wf_Seismogram"
        )
        with pytest.raises(ValueError, match="mixed|event"):
            RFdecon_event(
                mixed,
                preprocessing="legacy",
                min_p_snr=3.0,
                method=method,
                arrival_key="Ptime",
            )

    result = RFdecon_event(
        ensemble,
        preprocessing="legacy",
        method=method,
        arrival_key="Ptime",
        min_stations=2,
        **options,
    )
    assert result["status"] == "ok"
    assert result["indices"].tolist() == [0, 1]
    assert [item["index"] for item in result["rejected"]] == [2, 3]
    diagnostics = result["diagnostics"]
    if method == "array":
        assert diagnostics["p_detection"][3]["decision"] != "accept"
    else:
        assert diagnostics["retried_indices"].tolist() == [0, 1]
        for row in diagnostics["stations"]:
            assert row["initial_qc"]["gid_maximum_iterations"] == 1
            assert row["qc"]["gid_maximum_iterations"] == 20

    # Database conversion and event work both preserve the original UTC trace.
    for actual in ensemble.member:
        expected = original[actual["sta"]]
        assert actual["source_id"] == first and actual.tref == TimeReferenceType.UTC
        assert (actual.t0, actual.dt) == (expected.t0, expected.dt)
        np.testing.assert_array_equal(actual.data, expected.data)

    rf = result["ensemble"]
    assert isinstance(rf, kind) and rf.live
    tag = f"rf_{method}"
    assert [member["sta"] for member in rf.member] == ["A01", "A02"]
    db.save_data(rf, collection=collection, storage_mode="gridfs", data_tag=tag)
    restored = db.read_data(
        db[collection].find({"source_id": first, "data_tag": tag}).sort("sta", 1),
        collection=collection,
    )
    assert [m["sta"] for m in restored.member] == ["A01", "A02"]
    for member, expected, offset in zip(
        restored.member, rf.member, (0.013, -0.011), strict=True
    ):
        assert member.live and member.tref == TimeReferenceType.Relative
        assert member["source_id"] == first and member["net"] == "XX"
        assert member["_id"] not in input_ids
        assert member.t0 == pytest.approx(-10.0 + offset, abs=2e-7)
        assert (member.t0, member.dt, member["Ptime"]) == (
            expected.t0,
            0.05,
            original[member["sta"]]["Ptime"],
        )
        assert member["RFdecon_properties"] == expected["RFdecon_properties"]
        if method == "array":
            assert member["RF_p_detection"] == expected["RF_p_detection"]
            assert member["RF_p_detection"]["decision"] == "accept"
        np.testing.assert_array_equal(member.data, expected.data)
        assert np.any(np.asarray(member.data))
    assert db[collection].count_documents({"source_id": second, "data_tag": tag}) == 0
    assert (
        db.wf_Seismogram.count_documents({"source_id": first, "data_tag": "fst"}) == 4
    )


def test_gridfs_estimated_duration_selects_native_wavelet_window(mongo_database):
    from mspasspy.algorithms.rf_event import RFdecon_event, estimate_rf_source_duration

    event_id = ObjectId()
    for i in range(4):
        datum = fst_record(event_id, f"long{i}", i, valid_pick=i != 1)
        if i != 1:
            t = datum.t0 - datum["Ptime"] + datum.dt * np.arange(datum.npts)
            np.asarray(datum.data)[2] += 2 * np.exp(-(((t - 32) / 0.5) ** 2))
        store(mongo_database, datum, "long")
    event = select(mongo_database, event_id, "long")
    options = dict(min_p_snr=3.0, arrival_key="Ptime")
    duration = estimate_rf_source_duration(event, **options)
    assert duration["status"] == "ok" and duration["window"] == (-5.0, 40.0)
    assert duration["indices"].tolist() == [0, 2, 3]
    result = RFdecon_event(
        event,
        preprocessing="legacy",
        method="group_sparse",
        wavelet_window=duration["window"],
        gid_options={"gid_parameters": {"wavelet_window_end": duration["window"][1]}},
        **options,
    )
    assert result["status"] == "ok"
    np.testing.assert_array_equal(result["indices"], duration["indices"])
    for station in result["diagnostics"]["stations"]:
        assert station["qc"]["gid_wavelet_samples"] == 901
        assert station["full_source_lag_range_s"] == pytest.approx((-5.0, 80.0))


def test_gridfs_raw_sample_order_and_gap_metadata(mongo_database):
    from mspasspy.algorithms.rf_event import audit_rf_input

    event = ObjectId()
    wave = fst_record(event, "A")
    np.asarray(wave.data)[0, 190:250] = 0
    expected = audit_rf_input(wave)
    assert expected["runs"][0] == dict(
        reason="possible_zero_fill", component=0, start=190, stop=250, value=0.0
    )
    store(mongo_database, wave, "raw")
    gap = fst_record(event, "B")
    gap["has_gap"] = True
    store(mongo_database, gap, "raw")
    raw = select(mongo_database, event, "raw")
    assert [m["sta"] for m in raw.member] == ["A", "B"]
    assert audit_rf_input(raw.member[0]) == expected
    assert audit_rf_input(raw.member[1])["reasons"] == ["gapped"]
    assert all(m.live for m in raw.member)
