mspasspy.algorithms
===================

CNRDecon
---------------------

.. automodule:: mspasspy.algorithms.CNRDecon
    :members:
    :undoc-members:
    :show-inheritance:

MCXcorStacking
---------------------

.. automodule:: mspasspy.algorithms.MCXcorStacking
    :members:
    :undoc-members:
    :show-inheritance:

MTPowerSpectrumEngine
---------------------

.. automodule:: mspasspy.algorithms.MTPowerSpectrumEngine
    :members:
    :undoc-members:
    :show-inheritance:

RFdeconProcessor
----------------

.. automodule:: mspasspy.algorithms.RFdeconProcessor
    :members:
    :undoc-members:
    :show-inheritance:

FrequencyDomainGIDDecon
-----------------------

.. automodule:: mspasspy.algorithms.FrequencyDomainGIDDecon
    :members:
    :undoc-members:
    :show-inheritance:

TimeDomainGIDDecon
------------------

.. automodule:: mspasspy.algorithms.TimeDomainGIDDecon
    :members:
    :undoc-members:
    :show-inheritance:

basic
-------

.. automodule:: mspasspy.algorithms.basic
    :members:
    :undoc-members:
    :show-inheritance:

bundle
-------

.. automodule:: mspasspy.algorithms.bundle
    :members:
    :undoc-members:
    :show-inheritance:

calib
-------

.. automodule:: mspasspy.algorithms.calib
    :members:
    :undoc-members:
    :show-inheritance:

edit
-------

.. automodule:: mspasspy.algorithms.edit
    :members:
    :undoc-members:
    :show-inheritance:

ml
--

.. automodule:: mspasspy.algorithms.ml.arrival
    :members:
    :undoc-members:
    :show-inheritance:

resample
--------

.. automodule:: mspasspy.algorithms.resample
    :members:
    :undoc-members:
    :show-inheritance:

rf_spikes
---------

.. automodule:: mspasspy.algorithms.rf_spikes
   :members: RFdecon_spikes, spike_band_rf

rf_spike_power
--------------

.. automodule:: mspasspy.algorithms.rf_spike_power
   :members: spike_power, fit_spike_power

rf_preprocess
-------------

For calibration, rotation and the matched MTZ event workflow, see
:ref:`rf-event-workflow`.

.. automodule:: mspasspy.algorithms.rf_preprocess
   :members: preprocess_rf_event

rf_event
--------

Start with :ref:`rf-event-workflow` for an example using a calibrated
event ensemble and the Group Sparse preset.

.. automodule:: mspasspy.algorithms.rf_event
   :members: audit_rf_input, prepare_rf_event, RFdecon_event, estimate_rf_source_duration, rf_event_precision

rf_incident
-----------

.. automodule:: mspasspy.algorithms.rf_incident
   :members: predict_incident_wavefield

rf_ray3d
--------

.. automodule:: mspasspy.algorithms.rf_ray3d
   :members: SphericalPerturbationGrid, trace_ps_legs

rf_ps
-----

.. automodule:: mspasspy.algorithms.rf_ps
   :members: PsRayTable

rf_bandwidth
------------

.. automodule:: mspasspy.algorithms.rf_bandwidth
   :members:
   :undoc-members:
   :show-inheritance:

rf_fresnel_event
----------------

See :ref:`rf-event-advanced` for native-lag weighting, multi-event
inputs, Dask batching and signed support.

.. automodule:: mspasspy.algorithms.rf_fresnel_event
   :members: RFdecon_fresnel_events, RFdecon_group_sparse_events, RFdecon_ns_gid_events, shape_spikes

rf_joint_fit
------------

.. automodule:: mspasspy.algorithms.rf_joint_fit
   :members: fit_event_wavefield

rf_kernel_measurement
---------------------

.. automodule:: mspasspy.algorithms.rf_kernel_measurement
   :members: RFKernelMeasurement

rf_dgrtm
--------

.. automodule:: mspasspy.algorithms.rf_dgrtm
   :members: DGRtmRFMeasurement, DGRtmRelativePDelay

rf_sensitivity
--------------

.. automodule:: mspasspy.algorithms.rf_sensitivity
   :members: SensitivityKernelTile, HeldOutRFModel

rf_fresnel
----------

.. automodule:: mspasspy.algorithms.rf_fresnel
   :members: fresnel_deconvolve

rf_p_detection
--------------

.. automodule:: mspasspy.algorithms.rf_p_detection
   :members: PDetectionConfig

rf_array_wavelet
----------------

.. automodule:: mspasspy.algorithms.rf_array_wavelet
   :members: estimate_array_wavelets, estimate_array_wavelet_consensus


rf_array_weights
----------------

.. automodule:: mspasspy.algorithms.rf_array_weights
    :members:

rf_quality
----------

.. automodule:: mspasspy.algorithms.rf_quality
    :members:

rf_array_decon
--------------

.. automodule:: mspasspy.algorithms.rf_array_decon
   :members: RFArrayOperator, array_deconvolution, estimate_array_penalties
   :show-inheritance:

rf_array_spectral
-----------------

.. automodule:: mspasspy.algorithms.rf_array_spectral
   :members: array_spectral_deconvolution, predict_array_waveforms, fit_array_prediction_weights


rf_array_subspace
-----------------

.. automodule:: mspasspy.algorithms.rf_array_subspace
   :members: array_subspace_deconvolution

signals
-------

.. automodule:: mspasspy.algorithms.signals
    :members:
    :undoc-members:
    :show-inheritance:

snr
-------

.. automodule:: mspasspy.algorithms.snr
    :members:
    :undoc-members:
    :show-inheritance:

window
------

.. automodule:: mspasspy.algorithms.window
    :members:
    :undoc-members:
    :show-inheritance:
