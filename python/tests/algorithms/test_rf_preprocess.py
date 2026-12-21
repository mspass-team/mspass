"""Response, physical orientation, and native sample clock regressions."""

from copy import deepcopy

import numpy as np
import pytest
from obspy import UTCDateTime
from obspy.core.inventory import Channel, Inventory, Network, Station
from obspy.core.inventory.response import Response
from scipy.signal import firwin, upfirdn

from mspasspy.algorithms.rf_preprocess import preprocess_rf_event
from mspasspy.ccore.seismic import Seismogram, SeismogramEnsemble, TimeReferenceType


DT = 0.05
EPOCH = 1_600_000_000.0


def raw_fixture():
    azimuths = [23.0, 0.0, 121.0]
    dips = [-6.0, -90.0, 4.0]
    a, d = np.deg2rad([azimuths, dips])
    axes = np.column_stack([np.cos(d) * np.sin(a), np.cos(d) * np.cos(a), -np.sin(d)])
    n = 4000
    time = np.arange(n) * DT
    enz = np.array(
        [
            np.cos(2 * np.pi * 0.18 * time),
            np.sin(2 * np.pi * 0.37 * time),
            np.cos(2 * np.pi * 0.79 * time),
        ]
    )
    datum = Seismogram(n)
    datum.tref = TimeReferenceType.UTC
    datum.t0, datum.dt = EPOCH - 100.013, DT
    datum.set_live()
    datum.tmatrix = axes
    datum["net"], datum["sta"], datum["loc"], datum["chan"] = "TA", "TEST", "", "BH2"
    datum["back_azimuth"], datum["p_s_km"], datum["p_epoch"] = 41.0, 0.065, EPOCH

    counts = np.asarray(datum.data)
    frequencies = np.fft.rfftfreq(n, DT)
    channels = []
    for i, code in enumerate(("BH1", "BHZ", "BH2")):
        response = Response.from_paz(
            [0j],
            [-2 * np.pi * (0.08 + 0.16 * i), -2 * np.pi * (2.4 - 0.5 * i)],
            10 ** (i + 2),
            1.0,
            output_units="COUNTS",
        )
        response.recalculate_overall_sensitivity()
        channels.append(
            Channel(
                code,
                "",
                0,
                0,
                0,
                0,
                azimuth=azimuths[i],
                dip=dips[i],
                sample_rate=1 / DT,
                response=response,
                start_date=UTCDateTime(EPOCH - 200),
                end_date=UTCDateTime(EPOCH + 200),
            )
        )
        transfer = response.get_evalresp_response_for_frequencies(
            frequencies, output="VEL"
        )
        counts[i] = np.fft.irfft(np.fft.rfft(axes[i] @ enz) * transfer, n)
    inventory = Inventory(
        [Network("TA", stations=[Station("TEST", 0, 0, 0, channels=channels)])],
        "synthetic",
    )
    ensemble = SeismogramEnsemble()
    ensemble.member.append(datum)
    ensemble.set_live()
    return ensemble, inventory, enz


def test_full_complex_response_then_signed_fst_preserves_relative_grid_and_inputs():
    original, inventory, enz = raw_fixture()
    raw = original.member[0]
    raw.ator(EPOCH)
    before = np.array(raw.data)
    matrix = raw.tmatrix.copy()
    corrected = preprocess_rf_event(original, inventory, arrival_key="p_epoch")
    result = corrected.member[0]
    assert result.live, [err.message for err in result.elog.get_error_log()]
    assert result.time_is_relative() and result.shifted()
    assert (result.t0, result.dt, result.npts) == (raw.t0, raw.dt, raw.npts)
    assert result.get_t0shift() == EPOCH
    assert result["units"] == "m/s"
    report = result["RF_preprocessing"]
    assert report["basis"] == "SH/SV/L"
    assert report["channels"] == ["BH1", "BHZ", "BH2"]

    # Independent free-surface system in outgoing transverse/radial axes.
    angle = np.deg2rad(221.0)
    p, vp, vs = 0.065, 6.0, 3.5
    east, north, up = enz
    radial = np.sin(angle) * east + np.cos(angle) * north
    transverse = np.cos(angle) * east - np.sin(angle) * north
    common = 1 - 2 * (p * vs) ** 2
    expected = np.array(
        [
            0.5 * transverse,
            common * radial / (2 * np.sqrt(1 - (p * vs) ** 2)) - p * vs * up,
            p * vs**2 / vp * radial + common * up / (2 * np.sqrt(1 - (p * vp) ** 2)),
        ]
    )
    interior = slice(1000, -1000)
    np.testing.assert_allclose(
        np.asarray(result.data)[:, interior], expected[:, interior], atol=8e-3
    )
    np.testing.assert_array_equal(raw.data, before)
    np.testing.assert_array_equal(raw.tmatrix, matrix)
    twice = preprocess_rf_event(corrected, inventory).member[0]
    np.testing.assert_array_equal(twice.data, result.data)
    np.testing.assert_array_equal(twice.tmatrix, result.tmatrix)


def test_archived_40_to_20_hz_fir_retains_fractional_clock_and_full_support():
    gather, inventory, _ = raw_fixture()
    datum = gather.member[0]
    datum.dt = 0.025
    datum.ator(EPOCH)
    # Make the archive fixture a native 40 Hz source with 40 Hz responses.
    for channel in inventory[0][0]:
        channel.sample_rate = 40.0
    full = preprocess_rf_event(gather, inventory).member[0]
    reduced = preprocess_rf_event(gather, inventory, output_dt=0.05).member[0]
    assert full.live and reduced.live
    assert reduced.dt == 0.05 and reduced.t0 == datum.t0 + 1.0
    assert reduced.t0 % 0.05 == pytest.approx(datum.t0 % 0.05)
    assert reduced.time_is_relative() and reduced.get_t0shift() == EPOCH
    taper = firwin(81, 0.5, window=("kaiser", 5.0))
    historical = upfirdn(taper, np.asarray(full.data), down=2, axis=-1)[:, 40:]
    assert reduced.npts == 1960
    np.testing.assert_array_equal(reduced.data, historical[:, : reduced.npts])
    assert reduced.endtime() <= full.endtime() - 1.0
    assert preprocess_rf_event(gather, inventory, output_dt=0.01).member[0].dead()


def test_unsafe_inputs_are_rejected_before_response_removal():
    original, inventory, _ = raw_fixture()
    gather = SeismogramEnsemble()
    template = original.member[0]
    variants = [
        ("channels", ["BH2", "BHZ", "BH1"], "stored waveform orientation"),
        ("calib", 0.0001, "prior gain"),
        ("units", "nm/s", "raw counts"),
        ("gaps", True, "gapped"),
        ("p_s_km", 0.2, "subcritical"),
        ("sta", "MISSING", "unique ordered SEED"),
    ]
    for key, value, _ in variants:
        item = Seismogram(template)
        item[key] = value
        gather.member.append(item)
    gather.set_live()
    processed = preprocess_rf_event(gather, inventory)
    assert len(processed.member) == len(gather.member)
    for old, new, (_, _, message) in zip(
        gather.member, processed.member, variants, strict=True
    ):
        assert old.live and new.dead()
        assert message in new["RF_preprocessing"]["reason"]
        assert message in new.elog.get_error_log()[-1].message
        np.testing.assert_array_equal(old.data, new.data)


def test_epoch_must_cover_all_samples_and_response_must_have_stages():
    original, inventory, _ = raw_fixture()
    expired = deepcopy(inventory)
    expired[0][0][0].end_date = UTCDateTime(EPOCH + 20)
    no_stages = deepcopy(inventory)
    no_stages[0][0][1].response.response_stages = []
    for test_inventory, expected in (
        (expired, "entire record"),
        (no_stages, "full instrument response"),
    ):
        rejected = preprocess_rf_event(original, test_inventory).member[0]
        assert rejected.dead()
        assert expected in rejected["RF_preprocessing"]["reason"]

    source = original.member[0]
    source.tref = TimeReferenceType.Relative
    source.t0 = -100.013
    assert preprocess_rf_event(original, inventory).member[0].dead()
    recovered = preprocess_rf_event(original, inventory, arrival_key="p_epoch").member[
        0
    ]
    assert recovered.live
    assert recovered.t0 == source.t0 and recovered.time_is_relative()


@pytest.mark.parametrize(
    "options", [{"pre_filt": (1, 0, 4, 6)}, {"vp": 2.0}, {"water_level": -1}]
)
def test_invalid_batch_configuration_raises(options):
    with pytest.raises(ValueError):
        preprocess_rf_event(SeismogramEnsemble(), Inventory(), **options)
