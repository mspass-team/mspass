from mspasspy.ccore.seismic import TimeSeries, TimeReferenceType, DoubleVector
from mspasspy.ccore.utility import MsPASSError
from mspasspy.ccore.algorithms.basic import TimeWindow
from mspasspy.algorithms.snr import (
    snr,
    FD_snr_estimator,
    arrival_snr,
    broadband_snr_QC,
    save_snr_arrival,
    visualize_qcdata,
)
from mspasspy.db.client import DBClient
from mspasspy.db.database import Database
from bson import json_util
import numpy as np
import pickle
import pytest

######################################################################
# This block of code was used to create the test file for this
# test code.   It creates a file in the tests/data directory called
# snrtestdata with pickle.   That provides a stable set of random
# numbers for noise.  If that file is lost or this algorithm is
# isclose numbers in the tests below will all need to be changed.
######################################################################
# def build_signal(
#     T, dt=0.01, shift_factor=0.75, npoles=3, corners=[0.1, 5.0], nscale=0.001
# ):
#     ts = TimeSeries()
#     N = int(T / dt)
#     ts.set_npts(N)
#     ts.dt = dt
#     ts.t0 = 0.0
#     ts.set_live()
#     # Create a spike 75% of the way through the window and set that
#     # point as t0.  then we filter
#     ispike = int(N * shift_factor)
#     t0_shift = ispike * dt
#     ts.data[ispike] = 1.0
#     ts.t0 = -t0_shift
#     sos = signal.butter(npoles, corners, btype="bandpass", output="sos", fs=1.0 / dt)
#     y = signal.sosfilt(sos, ts.data)
#     # rescale so peak has amplitude of 1
#     dmax = np.max(y)
#     y /= dmax
#     for i in range(ts.npts):
#         ts.data[i] = y[i] + nscale * np.random.normal()
#     return ts
# ts = build_signal(300)
# with open("../data/snrtestdata", 'wb') as pickle_file:
#     pickle.dump(ts, pickle_file)
######################################################################


def verify_snr_outputs_match(so1, so2):
    """
    Runs through a set of comptuted snr metric keys comparing
    values in so1 and so2.  This function is used to compare
    several calls to variations of SD_snr_estimator with different parameters
    that should all yield the same answer.
    """
    keylist = [
        "low_f_band_edge",
        "high_f_band_edge",
        "low_f_band_edge_snr",
        "high_f_band_edge_snr",
        "spectrum_frequency_range",
        "bandwidth_fraction",
        "bandwidth",
        "mean_snr",
        "maximum_snr",
        "median_snr",
        "minimum_snr",
        "q3_4_snr",
        "q1_4_snr",
        "snr_filtered_envelope_peak",
        "snr_filtered_rms",
        "snr_filtered_peak",
        "snr_perc",
        "snr_filtered_mad",
    ]
    for k in keylist:
        assert np.isclose(so1[k], so2[k])


def test_snr_functions():
    """
    The snr module has a set of simple snr metrics tested by
    this function.
    """
    with open("python/tests/data/snrtestdata", "rb") as pickle_file:
        ts0 = pickle.load(pickle_file)
    ts = TimeSeries(ts0)
    nwin = TimeWindow(-200.0, -50.0)
    # appropriate for perc and peak
    swin = TimeWindow(-10.0, 50.0)
    # used for rms and mad for this test
    swin2 = TimeWindow(-0.5, 10.0)
    snrrms = snr(
        ts,
        noise_window=nwin,
        signal_window=swin2,
        noise_metric="rms",
        signal_metric="rms",
    )
    print("snr_rms=", snrrms)
    snrpeak_rms = snr(
        ts,
        noise_window=nwin,
        signal_window=swin,
        noise_metric="rms",
        signal_metric="peak",
    )
    print("snr_peak-l2=", snrpeak_rms)
    tscpy = TimeSeries(ts)
    snrmad_rms = snr(
        tscpy,
        noise_window=nwin,
        signal_window=swin2,
        noise_metric="rms",
        signal_metric="mad",
    )
    print("snr_mad-L2=", snrmad_rms)
    snrperc_rms = snr(
        ts,
        noise_window=nwin,
        signal_window=swin,
        noise_metric="rms",
        signal_metric="perc",
        perc=0.95,
    )
    print("snr_perc95-L2=", snrperc_rms)

    assert np.isclose(snrrms, 82.27890178499015)
    assert np.isclose(snrpeak_rms, 993.279787031015)
    assert np.isclose(snrmad_rms, 6.278840062165531)
    assert np.isclose(snrperc_rms, 11.237789966979753)


def test_FD_snr_estimator():
    """
    Test function for snr module.   This function is currently incomplete as it
    needs to test a new implemenation of the EstimateBandwidth function
    independent from the higher level functions tested here.   Most of that
    function is tested by this one since some of the higher level functions use
    the EstimateBandwidth function.
    """
    with open("python/tests/data/snrtestdata", "rb") as pickle_file:
        ts0 = pickle.load(pickle_file)
        ts = TimeSeries(ts0)  # use this as working copy
    nwin = TimeWindow(-200.0, -50.0)
    # appropriate for perc and peak
    swin = TimeWindow(-10.0, 50.0)
    # used for rms and mad for this test
    swin2 = TimeWindow(-0.5, 10.0)

    print("Output of FD_snr_estimator with default parameters")
    fd_snr_output = FD_snr_estimator(
        ts,
        noise_window=nwin,
        signal_window=swin,
        f0=1.0,
        band_cutoff_snr=2.0,
    )
    # print(json_util.dumps(fd_snr_output[0], indent=2))

    elog = fd_snr_output[1]
    assert elog.size() == 0
    tval = fd_snr_output[0]["low_f_band_edge"]
    assert np.isclose(tval, 0.0)
    tval = fd_snr_output[0]["high_f_band_edge"]
    assert np.isclose(tval, 15.414097650391602)
    tval = fd_snr_output[0]["low_f_band_edge_snr"]
    assert np.isclose(tval, 10.208843934129755)
    tval = fd_snr_output[0]["high_f_band_edge_snr"]
    assert np.isclose(tval, 1.8193522428502547)
    tval = fd_snr_output[0]["bandwidth_fraction"]
    assert np.isclose(tval, 0.308281953007832)
    tval = fd_snr_output[0]["bandwidth"]
    assert np.isclose(tval, 65.34343456806027)
    tval = fd_snr_output[0]["spectrum_frequency_range"]
    assert np.isclose(tval, 50.0)

    print("Repeat computing optional metrics and fixed high band edge")
    fd_snr_output = FD_snr_estimator(
        ts,
        noise_window=nwin,
        signal_window=swin,
        band_cutoff_snr=2.0,
        optional_metrics=[
            "snr_stats",
            "filtered_envelope",
            "filtered_L2",
            "filtered_Linf",
            "filtered_MAD",
            "filtered_perc",
        ],
    )
    print(json_util.dumps(fd_snr_output[0], indent=2))
    elog = fd_snr_output[1]
    assert elog.size() == 0
    # these values should be the same as avove
    tval = fd_snr_output[0]["low_f_band_edge"]
    assert np.isclose(tval, 0.0)
    tval = fd_snr_output[0]["high_f_band_edge"]
    assert np.isclose(tval, 15.414097650391602)
    tval = fd_snr_output[0]["low_f_band_edge_snr"]
    assert np.isclose(tval, 10.208843934129755)
    tval = fd_snr_output[0]["high_f_band_edge_snr"]
    assert np.isclose(tval, 1.8193522428502547)
    tval = fd_snr_output[0]["bandwidth_fraction"]
    assert np.isclose(tval, 0.308281953007832)
    tval = fd_snr_output[0]["bandwidth"]
    assert np.isclose(tval, 65.34343456806027)
    tval = fd_snr_output[0]["spectrum_frequency_range"]
    assert np.isclose(tval, 50.0)

    # optional metric validation
    tval = fd_snr_output[0]["mean_snr"]
    assert np.isclose(tval, 48.28786223975323)
    tval = fd_snr_output[0]["maximum_snr"]
    assert np.isclose(tval, 290.44701315453074)
    tval = fd_snr_output[0]["median_snr"]
    assert np.isclose(tval, 27.63357033915945)
    tval = fd_snr_output[0]["minimum_snr"]
    assert np.isclose(tval, 2.1259834074864954)
    tval = fd_snr_output[0]["q3_4_snr"]
    assert np.isclose(tval, 90.01896267763411)
    tval = fd_snr_output[0]["q1_4_snr"]
    assert np.isclose(tval, 7.526743833125472)
    tval = fd_snr_output[0]["stats_are_valid"]
    assert tval
    tval = fd_snr_output[0]["snr_filtered_envelope_peak"]
    assert np.isclose(tval, 1512.1869755188213)
    tval = fd_snr_output[0]["snr_filtered_rms"]
    assert np.isclose(tval, 60.4056741781613)
    tval = fd_snr_output[0]["snr_filtered_peak"]
    assert np.isclose(tval, 900.8762847533065)
    tval = fd_snr_output[0]["snr_perc"]
    assert np.isclose(tval, 95.0)
    tval = fd_snr_output[0]["snr_filtered_perc"]
    assert np.isclose(tval, 29.33004726565234)
    tval = fd_snr_output[0]["snr_filtered_mad"]
    assert np.isclose(tval, 1.3168996833029947)

    print("Repeat testing save_spectrum option")
    ts = TimeSeries(ts0)
    # This one is for interactive testing - do no include in pytest
    fd_snr_output = FD_snr_estimator(
        ts, noise_window=nwin, signal_window=swin, save_spectra=True
    )
    o = fd_snr_output[0]
    pd = o["signal_spectrum"]
    sigspec = pickle.loads(pd)
    pd = o["noise_spectrum"]
    nspec = pickle.loads(pd)
    # We just validate these are intact.   If this method succeeds assume
    # that worked
    assert sigspec.nf() == 6002
    assert nspec.nf() == 15002

    # Spectra are diagnostic output and should remain available even when
    # the estimated bandwidth is below the requested detection threshold.
    low_bandwidth_output = FD_snr_estimator(
        TimeSeries(ts0),
        noise_window=nwin,
        signal_window=swin,
        signal_detection_minimum_bandwidth=1000.0,
        save_spectra=True,
    )
    assert low_bandwidth_output[1].size() == 1
    assert pickle.loads(low_bandwidth_output[0]["signal_spectrum"]).nf() == 6002
    assert pickle.loads(low_bandwidth_output[0]["noise_spectrum"]).nf() == 15002


def test_FD_snr_estimator_error_handlers():
    """
    As the name implies this tests error handling features of FD_snr_estimator.
    """
    with open("python/tests/data/snrtestdata", "rb") as pickle_file:
        ts0 = pickle.load(pickle_file)
        ts = TimeSeries(ts0)  # use this as working copy
    # test handling of a vector of all zero - earlier versions caused an NaN
    # in this situation
    d0 = np.zeros(ts.npts)
    ts.data = DoubleVector(d0)
    nwin = TimeWindow(-200.0, -50.0)
    swin = TimeWindow(-10.0, 50.0)
    fd_snr_output = FD_snr_estimator(
        ts,
        noise_window=nwin,
        signal_window=swin,
        f0=1.0,
        band_cutoff_snr=2.0,
    )
    # should return an empty dict in 0 for this condition
    # with a posted error message in 1
    assert len(fd_snr_output[0]) == 0
    assert fd_snr_output[1].size() > 0

    # test a handlers that throw exceptions

    with pytest.raises(MsPASSError, match="Received invalid data object"):
        fd_snr_output = FD_snr_estimator(
            "badarg0",
            noise_window=nwin,
            signal_window=swin,
            f0=1.0,
            band_cutoff_snr=2.0,
        )
    # tests a rare user error entering an invalid number of tapes
    ts = TimeSeries(ts0)
    with pytest.raises(MsPASSError, match="ntapers="):
        fd_snr_output = FD_snr_estimator(
            ts,
            ntapers=50,
            noise_window=nwin,
            signal_window=swin,
            f0=1.0,
            band_cutoff_snr=2.0,
        )
    # Test handling of dead datum
    ts = TimeSeries(ts0)
    ts.kill()
    fd_snr_output = FD_snr_estimator(
        ts,
        noise_window=nwin,
        signal_window=swin,
        f0=1.0,
        band_cutoff_snr=2.0,
    )
    assert len(fd_snr_output[0]) == 0
    assert fd_snr_output[1].size() > 0


@pytest.mark.parametrize("kill_null_signals", [True, False])
@pytest.mark.parametrize("save_spectra", [True, False])
def test_broadband_snr_rejection_does_not_publish_valid_qc(
    kill_null_signals, save_spectra
):
    with open("python/tests/data/snrtestdata", "rb") as fp:
        ts = pickle.load(fp)
    ts["Ptime"] = 0.0
    # A fresh failed measurement must not leave an earlier success in place.
    ts["Parrival"] = {"bandwidth": 42.0}
    result = broadband_snr_QC(
        ts,
        noise_window=TimeWindow(-200.0, -50.0),
        signal_window=TimeWindow(-10.0, 50.0),
        signal_detection_minimum_bandwidth=1000.0,
        save_spectra=save_spectra,
        kill_null_signals=kill_null_signals,
    )
    assert result.dead() == kill_null_signals
    assert not result.is_defined("Parrival")
    assert result.is_defined("Parrival_diagnostics") == save_spectra
    if save_spectra:
        diagnostic = result["Parrival_diagnostics"]
        assert {"signal_spectrum", "noise_spectrum"} <= diagnostic.keys()
        assert "bandwidth" not in diagnostic
        assert "low_f_band_edge" not in diagnostic
        assert "high_f_band_edge" not in diagnostic


def test_broadband_snr_success_keeps_metrics_and_clears_old_diagnostics():
    with open("python/tests/data/snrtestdata", "rb") as fp:
        ts = pickle.load(fp)
    ts["Ptime"] = 0.0
    ts["PQC_diagnostics"] = {"phase": "P"}
    result = broadband_snr_QC(
        ts,
        noise_window=TimeWindow(-200.0, -50.0),
        signal_window=TimeWindow(-10.0, 50.0),
        metadata_output_key="PQC",
        save_spectra=True,
    )
    assert result.live
    assert not result.is_defined("PQC_diagnostics")
    assert {
        "bandwidth",
        "low_f_band_edge",
        "high_f_band_edge",
        "signal_spectrum",
        "noise_spectrum",
    } <= result["PQC"].keys()


@pytest.mark.parametrize("legacy_key", [False, True])
def test_visualize_rejected_broadband_snr_spectra(monkeypatch, legacy_key):
    import matplotlib.pyplot as plt

    with open("python/tests/data/snrtestdata", "rb") as fp:
        ts = pickle.load(fp)
    ts["Ptime"] = 0.0
    result = broadband_snr_QC(
        ts,
        noise_window=TimeWindow(-200.0, -50.0),
        signal_window=TimeWindow(-10.0, 50.0),
        signal_detection_minimum_bandwidth=1000.0,
        save_spectra=True,
    )
    if legacy_key and result.is_defined("Parrival_diagnostics"):
        # Read a record saved before diagnostic and valid results were split.
        result["Parrival"] = result["Parrival_diagnostics"]
        result.erase("Parrival_diagnostics")
    monkeypatch.setattr(plt, "show", lambda: None)
    try:
        visualize_qcdata(result)
        fig = plt.gcf()
        # Signal and noise curves only: no inferred band around a rejection.
        assert len(fig.axes[0].lines) == 2
    finally:
        plt.close(plt.gcf())


def test_arrival_functions():
    """
    This function tests the arrival_snr function and broadband_snr_QC
    functions that are higher level functions using the other functions
    in this module to compute a user selected set of metrics.  We do
    them together to validate outputs against a master run using
    FD_snr_estimator.
    """
    with open("python/tests/data/snrtestdata", "rb") as pickle_file:
        ts0 = pickle.load(pickle_file)
        ts = TimeSeries(ts0)  # use this as working copy

    # this reruns FD_estimator as above to create the master
    # pattern of snr metrics validated
    nwin = TimeWindow(-200.0, -50.0)
    swin = TimeWindow(-10.0, 50.0)
    fd_snr_output = FD_snr_estimator(
        ts,
        noise_window=nwin,
        signal_window=swin,
        band_cutoff_snr=2.0,
        optional_metrics=[
            "snr_stats",
            "filtered_envelope",
            "filtered_L2",
            "filtered_Linf",
            "filtered_MAD",
            "filtered_perc",
        ],
    )
    master = fd_snr_output[0]

    print("Testing arrival_snr function with autoshift")
    # Now test arrival_snr.  That function is mainly a front end to
    # FD_snr_estimator to handle time shifting for an arrival window.
    # Test is then just equality with the previous output
    # We just change t0 but don't mess with time reference as it isn't
    # required here.  Beware that could change down the road and
    # break this test as that is an implementation detail
    ts2 = TimeSeries(ts0)
    ts2.t0 = 100000.0 + ts.t0
    ts2["Ptime"] = 100000.0
    ts2.tref = TimeReferenceType.UTC
    # Test auto shift of window when data are utc
    asnr_out = arrival_snr(ts2, noise_window=nwin, signal_window=swin)
    print(json_util.dumps(asnr_out["Parrival"], indent=2))
    verify_snr_outputs_match(master, asnr_out["Parrival"])

    print("Testing same with window shift applied before calling")
    nwin2 = nwin.shift(100000.0)
    swin2 = swin.shift(100000.0)
    asnr_out2 = arrival_snr(ts2, noise_window=nwin2, signal_window=swin2)
    print(json_util.dumps(asnr_out2["Parrival"], indent=2))
    verify_snr_outputs_match(asnr_out["Parrival"], asnr_out2["Parrival"])

    print("Testing broadband_snr_QC variant")
    asnr_out3 = broadband_snr_QC(
        ts2, noise_window=nwin, signal_window=swin, use_measured_arrival_time=True
    )
    print(json_util.dumps(asnr_out3["Parrival"], indent=2))
    verify_snr_outputs_match(asnr_out["Parrival"], asnr_out3["Parrival"])
    # Finally test the database function to save results of previous
    # function to an arrival collection.
    dbclient = DBClient("localhost")
    dbclient.drop_database("test_snrQC")
    db = dbclient.get_database("test_snrQC")
    doc_to_save = asnr_out3["Parrival"]
    # Fake the id as if these data had been read from db.  The
    # id is required to create a cross-reference to the wf collection
    # when saving arrival document.  We actually save the test data
    # and read it back to get that id.  We need that to test the
    # validate_wfid option that is orthogonal to the rest of the
    # save_snr_arrival function
    db.save_data(ts, collection="wf_TimeSeries")
    wfdoc = db.wf_TimeSeries.find_one()
    wfid = wfdoc["_id"]
    idout = save_snr_arrival(
        db, doc_to_save, wfid, wf_collection="wf_TimeSeries", validate_wfid=True
    )
    print("Saved snr data to arrival with id=", idout)
    arrival_doc = db.arrival.find_one()
    verify_snr_outputs_match(doc_to_save, arrival_doc)
    # This tests update mode on arrival collection
    print("Testing update mode to arrival")
    idout2 = save_snr_arrival(
        db,
        doc_to_save,
        wfid,
        wf_collection="wf_TimeSeries",
        use_update=True,
        update_id=idout,
    )
    assert idout2 == idout


# test_snr_functions()
# test_FD_snr_estimator()
# test_arrival_functions()
# test_FD_snr_estimator_error_handlers()
