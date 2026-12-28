Deconvolution Operators
=======================

This page describes the receiver-function deconvolution operators available in
MsPASS.  Deconvolution estimates an Earth response from an observed component
and an estimated source wavelet.  In simplified form,

.. math::

   d(t) = s(t) * m(t) + n(t),

where ``d`` is the observed target component, ``s`` is the source or reference
wavelet, ``m`` is the receiver-function estimate, and ``n`` is noise.  Real
source spectra contain notches and real data contain noise, so MsPASS uses
regularized inverse filters or sparse iterative methods rather than direct
spectral division.

For a practical mantle-transition-zone example, start with
`From a database event to receiver functions`_.
For operator details and other uses, read this page in four passes:

1. Skim `Essential terms`_ so the method descriptions use familiar words.
2. Read `Wrappers and engines`_, `Common conventions`_, and
   `Choosing an operator`_ to understand the processing workflow.
3. Read the method section for the operator you plan to use.
4. Use `Validation and QC workflow`_ to inspect plots and saved metadata.

Essential terms
---------------

``target component`` or ``target trace``
    The observed component being deconvolved.

``source wavelet`` or ``reference wavelet``
    The estimated source pulse used to build an inverse operator.  In many
    receiver-function workflows this is the vertical component, the P component
    aligned with the incoming P-wave direction, or an externally prepared stack.

``signal_window``
    The target interval to analyze and usually return.

``noise_window``
    A time interval used to estimate noise for inverse stabilization or
    iterative stopping.

``TimeSeries`` and ``PowerSpectrum``
    MsPASS data objects used by some deconvolution APIs.  A ``TimeSeries``
    stores a sampled time-domain signal.  A ``PowerSpectrum`` stores a
    frequency-domain power estimate, commonly used as a reusable noise
    spectrum.

``deconvolution window`` or ``receiver-function lag window``
    The output lag interval configured by parameters such as
    ``deconvolution_data_window_start`` and
    ``deconvolution_data_window_end``.  For the GID wrappers, the
    ``signal_window`` must contain this lag window.

``receiver function``
    The estimated Earth response.  Scalar inverse operators return a
    regularized receiver-function trace directly.  GID operators first estimate
    a sparse impulse response and then shape it into a receiver-function trace.

``inverse operator``
    The regularized operator applied to data or residuals.  In GID it is used
    to form a detection function for choosing candidate spikes.  It is not the
    output shaping wavelet.

``generalized iterative deconvolution`` or ``GID``
    A three-component sparse deconvolution family based on Wang and Pavlis
    (2016).  This page uses ``greedy GID`` for the classic one-spike-at-a-time
    iteration and ``group_sparse`` for the regularized solver that estimates
    all lags together.

``NS-GID``
    Noise-stable GID.  It is selected with ``deconvolution_type ns_gid`` and
    changes the inverse operator used inside GID.

``sparse impulse response``
    The finite spike series selected by GID.  In code this is returned by
    ``sparse_output``.

``shaped receiver function``
    The sparse impulse response convolved with the output shaping wavelet.  This
    is the finite-bandwidth receiver function returned by ``getresult`` for GID.

``output shaping wavelet``
    The wavelet convolved with the sparse impulse response to form the shaped
    receiver function.  In code the preferred method name is
    ``output_shaping_wavelet``.  The older name ``ideal_output`` is retained
    only as a legacy alias.

``actual output`` or ``resolution kernel``
    The inverse operator applied to the estimated source wavelet.  It describes
    the resolution of the inverse filter and is returned by ``actual_output``
    or ``resolution_kernel``.

``inverse_wavelet``
    A processor-specific diagnostic representation of the inverse filter.  For
    the frequency-domain ``ns_gid`` and ``group_sparse`` modes, this is the
    time-domain NoiseStableDecon inverse kernel with no output shaping applied.
    It is unnormalized and returned in FFT/circular order, with zero lag at
    sample index 0.  It is distinct from the source-wavelet resolution kernel
    and from the final receiver function.  Other processor types have their
    own ``inverse_wavelet`` behavior.

``sparse support``
    The lag samples retained as nonzero arrivals in the sparse impulse
    response.  A ``lag group`` is the three-component coefficient vector at one
    lag sample.

``support threshold``
    A cutoff used after a sparse solve to decide which lag groups are retained
    in ``sparse_output`` and in the final refit model.

``lag-weight penalty``
    A greedy-GID mechanism that downweights candidate lags after a spike has
    already been accepted.  It changes future candidate selection; it is not an
    amplitude shrinkage penalty.

``group-sparse regularization``
    A separate GID mode selected with ``deconvolution_type group_sparse``.  It
    estimates the full sparse impulse response with a grouped sparsity penalty
    instead of using the greedy GID spike picker.

``QC metadata``
    Quality-control metadata stored by wrappers and engines.  These scalar
    fields record processing status, convergence, residual norms, penalty
    settings, support thresholds, and inverse-stability diagnostics.

``CNR``
    Colored-noise-ratio deconvolution.

``SNR``
    Signal-to-noise ratio.

Wrappers and engines
--------------------

MsPASS separates data handling from numerical deconvolution.

``RFdecon_event``
    Event-level preparation, deconvolution and QC for a native
    ``SeismogramEnsemble``. Use this entry point for the matched MTZ
    presets and Dask batches; see `From a database event to receiver
    functions`_.

``RFdeconProcessor`` and ``RFdecon``
    General receiver-function wrappers.  They operate on MsPASS data objects,
    read parameter files, extract wavelet, data, and noise windows, call the
    selected engine, and save QC metadata in a subdocument.  Conventional scalar
    methods are applied component by component.  Generalized iterative
    deconvolution methods operate on the full three-component seismogram because
    their spike selection is vector-valued.  If a required window is absent, the
    wrapper returns a killed datum and does not attach the QC subdocument.

``CNRRFDecon`` and ``CNRArrayDecon``
    Wrappers for colored-noise-ratio deconvolution.  A caller must provide both
    ``signal_window`` and ``noise_window`` or provide a precomputed
    ``PowerSpectrum`` noise estimate.  If an external wavelet is supplied, it
    is used for all components; otherwise the configured component of the
    signal window is used as the source wavelet.

``TimeDomainGIDRFDecon`` and ``FrequencyDomainGIDRFDecon``
    Direct wrappers around the GID engines.  If ``signal_window`` is omitted,
    the full input time range is used to satisfy loading, while the configured
    ``full_data_window`` remains the returned output interval.  If
    ``noise_window`` is omitted, the engine's parameter-file noise window is
    used.  The analysis interval must contain the configured receiver-function
    lag window.

GID receiver-function windows
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

GID uses four independent time windows.  ``wavelet_window_start`` and
``wavelet_window_end`` select the waveform used as the effective source.  ``deconvolution_data_window_start`` and
``deconvolution_data_window_end`` define the receiver-function analysis and
sparse-search lags; this window must include any late P-to-S conversions of
interest, such as P410s and P660s.  ``full_data_window_*`` defines the returned
window and must contain the analysis window.  ``noise_window_*`` is an
independent pre-event interval and can be longer than either signal window.

For matched MTZ receiver functions, use the event preset below, which
uses a longer local source window than the short GID example. When
configuring an individual engine, configure each selected leaf inverse
operator with the same analysis window, ``target_sample_interval``, and
``shaping_wavelet_dt`` as the enclosing GID branch.  Older parameter files
that omit the wavelet-window keys retain their historical behavior: the
analysis window is also used for source-wavelet extraction.

Group-sparse support is deliberately narrower than the requested analysis
interval when a resolution-kernel column would cross either record edge.  The
solver requires the complete normalized resolution kernel for every retained
lag: partial columns have variable energy and poor refit conditioning, and are
therefore rejected rather than interpreted as zero-valued observations.  QC
records the resulting ``group_sparse_valid_lag_*`` interval and the
``centered_full_fir_support`` boundary policy.  Support is measured on both
sides of the resolution kernel's physical zero-lag sample, so it rejects a
tail-only column without discarding a legal near-edge arrival whose full
centered kernel is present.  Include guard data beyond a late
arrival and crop to the desired output window when an arrival near an edge must
be resolved.  Shortening the analysis interval cannot recover an unsupported
edge lag; declare that arrival unsupported when guard data are unavailable.

Group-sparse amplitudes are first obtained from the regularized group-lasso
solve and are then optionally de-biased on the selected support.  Selected
lags can be nearly collinear, so the shared refit measures the Gram condition
number with a LAPACK symmetric eigensolve (cubic in support size).  Above ``1e5`` it raises the *relative*, diagonal-scaled ridge to at
least ``1e-2``; this is a numerical condition guard, not a change to the
group-lasso penalty or its default threshold.  QC records
``group_sparse_refit_gram_condition_number``,
``group_sparse_refit_relative_ridge_beta``, pre/post residual L2, pre/post
maximum amplitudes, and whether the guard or a pre-debias fallback was used.
The fallback is used only for a nonfinite or residual-increasing refit.

Inspecting frequency-domain GID inverse diagnostics
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For frequency-domain ``ns_gid`` and ``group_sparse``,
``RFdeconProcessor.inverse_filter()`` returns the configured
NoiseStableDecon leaf inverse kernel in its time-domain FFT/circular order.
The kernel has zero lag at sample index 0 and retains its inverse-domain
amplitude. It contains no output shaping. The engine derives this kernel from
the selected source wavelet and noise regularization. GID applies the shared
leaf inverse to the three input components before selecting sparse lag groups.
The kernel alone is therefore not the L/L trace and does not represent the
full receiver function.

The two related engine diagnostics have different scaling and time layouts.
``actual_output()`` applies the inverse to the selected source wavelet,
centers zero lag at the middle sample, and scales the response to unit
L2 norm. The
configured ``output_shaping_wavelet()`` is the wavelet convolved with sparse
lag groups to form the final receiver function. In ``group_sparse`` mode, the
group solver uses the same leaf inverse, then estimates the grouped sparse
response. Before sparse fitting, GID scales the inverse-filtered data by the reciprocal
of the absolute raw zero-lag source response. The QC fields
``gid_leaf_raw_zero_lag_gain`` and ``gid_inverse_domain_amplitude_scale``
record these two quantities. This scaling is separate from the unit L2
normalization of the returned resolution kernel.

With ``return_wavelet=True``, ``FrequencyDomainGIDRFDecon`` returns the
receiver function, ``actual_output()``, and the configured output shaping
wavelet. The Python convenience return does not include the sparse impulse
response. The bound C++ engine exposes ``sparse_output()`` for low-level
diagnostics after processing. Other processor types have their own
``inverse_filter()`` behavior.

Choosing the resolution kernel length
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A narrow input band can produce a long response when the inverse filter
acts on the source. The compact kernel used in a sparse fit can then omit
appreciable energy. Check ``gid_resolution_energy_achieved`` in
``RFdecon_properties`` before changing the output Ricker frequency.
The fraction measures the squared norm retained from the full, unshaped
``actual_output()``. It describes the dictionary used to select spikes.
The Ricker pulse shapes the output after selection.

For frequency-domain ``group_sparse`` and ``ns_gid``, the default
``gid_resolution_energy=0`` keeps the original support rule. That rule
normally crops a long response to ±2 s. A positive value up to 1 requests
the shortest symmetric kernel around zero lag that retains the specified
fraction. For example, to compare a 95% target with the default on the
same calibrated, P-relative 20 Hz event, use

.. code-block:: python

   from mspasspy.algorithms.rf_event import RFdecon_event

   for target in (0.0, 0.95):
       result = RFdecon_event(
           event, method="group_sparse", source="local", min_p_snr=3.0,
           gid_options={"gid_parameters": {"gid_resolution_energy": target}},
       )
       for rf in result["ensemble"].member:
           qc = rf["RFdecon_properties"]
           print(rf["sta"], qc["gid_resolution_energy_achieved"],
                 qc["gid_resolution_support_capped"],
                 qc["gid_resolution_valid_lag_start_time"],
                 qc["gid_resolution_valid_lag_end_time"])

The kernel must fit at zero lag. A true ``gid_resolution_support_capped``
flag means the available samples limit the requested support. Each
candidate needs a complete kernel, so a longer kernel narrows the usable
lag interval even though the returned RF keeps its original clock.
For example, a symmetric ±30 s kernel on a −30 to +120 s record permits
spikes from 0 to 90 s. Compare the same stations over their common
valid lags. Allow additional guard samples for beam moveout before
migration. A longer kernel can increase runtime, alter the NS-GID
candidate ranking and slow group-sparse convergence. Check the stopping
diagnostics alongside a flat-interface or independent-direction control.

Supplying an external noise spectrum
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Frequency-domain ``ns_gid`` and ``group_sparse`` also accept a
``PowerSpectrum`` as ``noisedata``. To reproduce the internal noise-vector
calculation, use the unnormalized power of the discrete Fourier transform.
For an even operator FFT length ``nfft`` at least as long as the noise vector,
construct
the nonnegative-frequency spectrum with ``abs(rfft(noise, n=nfft))**2``.
Leave the positive-frequency bins undoubled. The inverse operator queries
the folded spectrum from DC through Nyquist. Set ``df = 1 / (nfft * dt)`` and
``f0 = 0``. The last bin must reach the target Nyquist frequency
``1 / (2 * dt)``. ``PowerSpectrum.power(f)`` interpolates linearly between
bins and returns zero outside the stored frequency range. The GID loader
checks that the spectrum covers DC, but does not check Nyquist coverage, so
an undersized spectrum can silently supply zero noise power at high
frequencies.

For an equivalence check, use the configured noise component and the actual
inverse FFT length reported by ``gid_inverse_operator_nfft``. Runtime padding
can increase the configured length. Keep the three-component residual noise
window available even when supplying an independent spectrum. GID applies
the regularized inverse to those noise samples, so changing the spectrum
can also change the spike threshold and the automatic ``group_sparse``
regularization parameter.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.RFdeconProcessor import RFdecon
   from mspasspy.ccore.seismic import DoubleVector, PowerSpectrum
   from mspasspy.ccore.utility import Metadata

   # `noise` is the one-dimensional vector from the configured noise window.
   # Example sampling and runtime FFT length for the noise vector.
   dt = 0.05
   nfft = 8192
   if len(noise) > nfft:
       raise ValueError("Noise vector exceeds the inverse FFT length")
   transform = np.fft.rfft(noise, n=nfft)
   noise_spectrum = PowerSpectrum(
       Metadata(),
       DoubleVector(np.abs(transform) ** 2),
       1.0 / (nfft * dt),
       "raw_fft_noise_power",
       0.0,
       dt,
       len(noise),
   )
   assert noise_spectrum.frequency(noise_spectrum.nf() - 1) >= 1.0 / (2.0 * dt)

   receiver_function = RFdecon(
       seismogram,
       alg="FrequencyDomainGID",
       gid_mode="group_sparse",
       noisedata=noise_spectrum,
   )

The lower-level C++ engines do the numerical work.  They are useful for tests,
diagnostics, and specialized processing tools, but they expect the caller to
load the correct data, wavelet, and noise estimates.

Common conventions
------------------

MsPASS treats receiver-function deconvolution as a linear convolution problem.
FFT-based operators use zero padding internally, but the returned receiver
function is the requested linear lag window, not a wrapped circular-convolution
result.  For a requested scalar FFT output window of ``N`` samples, the working
FFT length is at least ``2*N - 1`` samples, rounded up to the next power of two.

The receiver-function output window is normally configured with
``deconvolution_data_window_start`` and ``deconvolution_data_window_end``.  Zero
lag is the sample whose time is 0.0 relative to the source-wavelet reference
time.  Diagnostic objects can describe the full padded inverse-operator
response: ``actual_output`` or ``resolution_kernel`` is the inverse operator
applied to the source wavelet, while ``inverse_wavelet`` is the inverse filter
itself.  The returned receiver function is the cropped seismic result.

Objective-specific receiver-function presets
--------------------------------------------

``RFdeconProcessor`` and ``RFdecon`` select ``mtz_plane_wave_lowfreq`` when
called without a parameter file.  This is an objective-specific reference
preset, not a claim that one parameter set is scientifically optimal for every
acquisition or imaging method.  It uses a ``(-10, 120)`` s analysis/output
window, a ``(-5, 20)`` s source-wavelet window, and a 0.125 Hz zero-phase
Ricker output wavelet.  That Ricker bandwidth is a target-specific reference
for low-frequency MTZ plane-wave/Kirchhoff imaging, not a generally optimal
choice for crustal, high-resolution, or other RF workflows.  Its primary
standalone reference operators are
``WaterLevelDecon`` (water level 0.1) and ``LeastSquareDecon`` (damping 1.0).

The installed scalar presets are selected with the ``preset`` keyword:

.. list-table::
   :header-rows: 1

   * - Preset
     - Intended use
     - Output shaping
   * - ``mtz_plane_wave_lowfreq``
     - Reference product for MTZ plane-wave/Kirchhoff imaging (selected by default)
     - Ricker 0.125 Hz
   * - ``mtz_plane_wave_highres``
     - MTZ resolution sensitivity product
     - Ricker 0.25 Hz
   * - ``crustal_plane_wave``
     - Short-window crustal reference product
     - Ricker 0.5 Hz
   * - ``raw_decon_diagnostic``
     - Inverse/operator diagnostics only, not direct migration input
     - none

For example::

   from mspasspy.algorithms.RFdeconProcessor import RFdeconProcessor

   default = RFdeconProcessor(alg="WaterLevel")
   highres = RFdeconProcessor(
       alg="LeastSquares", preset="mtz_plane_wave_highres"
   )
   historical = RFdeconProcessor(alg="LeastSquares", pf="RFdeconProcessor.pf")

Each preset writes ``rf_preset`` into the RF QC metadata.  The historical
``RFdeconProcessor.pf`` remains selectable for reproducibility, but is a
legacy scalar test/example configuration rather than the public scientific
default.  No-argument GID construction uses the matching long-window/Ricker
profile and records ``gid_workflow=experimental_sensitivity``.  GID products
remain useful sensitivity comparisons; they are not the primary MTZ default.

The shipped time- and frequency-domain GID templates default to a
0.125 Hz Ricker for RF output. The nested inverse operators retain their
shaping settings. The short analysis and noise windows remain available
for native single-record use. Explicit shaping settings in a user
parameter file take precedence. Native ``sparse_output()`` returns raw
lag coefficients. Selecting ``lag_weight_penalty_function="shaping_wavelet"``
also uses the configured wavelet in the lag penalty. The event API defaults
to the matched
−30 to +120 s windows with the processing and input requirements
described below. It can apply the full StationXML response and the
free-surface transformation before conditioning those windows.

Two opt-in presets for ``FrequencyDomainGID`` use measured settings for
USArray mantle transition zone imaging. Supply response-corrected 20 Hz
three-component data with P-relative time and valid samples over the analysis
and noise intervals. Both presets use an analysis window of −10 to +190 s,
a noise window of −200 to −10 s and a 0.125 Hz Ricker output wavelet.

.. list-table::
   :header-rows: 1

   * - Preset
     - Source window
     - Solver settings
   * - ``mtz_ns_gid_80s``
     - −5 to +80 s
     - First-decreasing candidate policy, 0.995 empirical peak quantile,
       fractional improvement floor 1e-4 and 800 iterations maximum
   * - ``mtz_group_sparse_65s``
     - −5 to +65 s
     - Penalized output, automatic lambda with scale 1, tolerance 1e-4
       and 800 iterations maximum

For example::

   ns = RFdecon(data, alg="FrequencyDomainGID", preset="mtz_ns_gid_80s")
   gs = RFdecon(data, alg="FrequencyDomainGID", preset="mtz_group_sparse_65s")

The shipped configurations have fixed solver modes. Other GID keyword
overrides can be used for sensitivity checks. QC records the starting preset
name and the resulting settings. The 80 s NS-GID window improved d410
contrast on the matched array and gave lower d660 contrast than the historical
window. The 65 s group-sparse window improved weak signed pulse recovery on
the held-out events. Use the presets as starting points for comparable data.

All image comparisons should hold the output Ricker wavelet fixed.  The
negative side lobes of a symmetric Ricker wavelet are part of the point-spread
function for plane-wave and likely Kirchhoff-style migration; they should not
be replaced by an unmatched Butterworth merely because an individual RF looks
smoother.

Windows and noise
-----------------

Three window concepts appear throughout the deconvolution APIs:

``signal_window``
    The target time interval to analyze and normally the output interval to
    return.

``wavelet`` or ``wavelet window``
    The source estimate used to build the inverse operator.  In receiver
    function workflows this is commonly the vertical or P component, or an
    external stacked source estimate.

For scalar ``RFdeconProcessor`` methods, ``wavelet_window_start`` and
``wavelet_window_end`` can be distinct from the analysis window.  A
``TimeSeries`` source wavelet is embedded at its actual time origin on the
analysis grid before it is passed to the vector-only scalar engine.  Thus a
short ``(-5,20)`` P pulse paired with an analysis window beginning at -10 s
does not acquire a spurious five-second lag shift.  A raw numeric vector has
no intrinsic time base: pass ``wavelet_t0`` to ``RFdecon`` or
``RFdeconProcessor.loadwavelet`` to locate its first sample on the physical
time axis, or use a ``TimeSeries``.  Omitting ``wavelet_t0`` retains the legacy
interpretation that vector sample zero is the analysis-window start and emits
a warning.  The same rule applies to bare ``external_wavelet`` vectors passed
to the time- and frequency-domain GID wrappers.  A TimeSeries wavelet always
keeps its own ``t0`` and sample interval.

The GID receiver-function wrappers and engines interpret their configured
windows, sample shifts, and output times as P-relative lag coordinates.  They
therefore reject a UTC analysis datum before loading an external source into a
reused engine.  Convert event data with ``ator(P-arrival epoch)`` before GID RF
processing.  This is a contract of the GID RF workflow, not a general
restriction on ``TimeSeries`` or on the datum-independent low-level
``loadwavelet`` method.

``noise_window``
    A time interval or spectrum used to stabilize the inverse or to decide when
    an iterative method should stop.

The word "noise" has several meanings:

``source/wavelet noise``
    Noise used to stabilize the inverse operator denominator.  Multitaper,
    CNR, and NS-GID use this information to avoid excessive inverse gain in
    weak or noisy source-wavelet bands.

``target/data noise``
    Noise already present in the component being deconvolved.  Stable inverse
    operators reduce amplification of this noise indirectly by regularizing the
    source-wavelet inverse.

``residual-domain noise``
    Noise used by iterative methods to decide whether another sparse spike is
    significant and when iteration should stop.

For ``ns_gid`` and ``group_sparse``, an external ``TimeSeries`` noise estimate
can be used for inverse-operator regularization and, when loaded as residual
noise, residual-domain stopping or support decisions.  An external
``PowerSpectrum`` can regularize only the NS-GID inverse operator; a
residual-domain noise window or time-domain noise estimate is still needed for
sparse iteration stopping or group-sparse support decisions.

Choosing an operator
--------------------

No deconvolution operator is best for every receiver-function problem.  Start
with the failure mode you need to control:

.. list-table::
   :header-rows: 1

   * - Goal or data condition
     - Recommended starting point
   * - Simple scalar receiver functions with moderate noise
     - ``LeastSquareDecon`` or ``WaterLevelDecon`` through ``RFdecon``
   * - Source spectrum is noisy or has strong notches
     - ``NoiseStableDecon`` for scalar tests, or ``ns_gid`` for GID
   * - Need colored-noise regularization on three components
     - ``CNRDeconEngine`` through ``CNRRFDecon`` or ``CNRArrayDecon``
   * - Need sparse three-component arrivals and per-spike diagnostics
     - ``TimeDomainGIDDecon`` or ``FrequencyDomainGIDDecon``
   * - Noisy GID repeatedly picks the same strong arrival
     - ``deconvolution_type ns_gid`` with ``adaptive_memory`` lag penalty
   * - Want shared sparse support across components
     - ``deconvolution_type group_sparse``

The distributed GID parameter files use ``deconvolution_type ns_gid`` with the
``adaptive_memory`` lag penalty.  Validation sweeps selected that combination
because it is more resistant to noise-driven false picks than the legacy
``least_square`` inverse.  Use ``group_sparse`` when a shared-support sparse
prior matches the problem, and reserve ``least_square`` for explicit legacy
comparisons or diagnostics.

Switching GID methods safely
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The shipped GID defaults changed from ``deconvolution_type least_square`` to
``deconvolution_type ns_gid`` with ``lag_weight_penalty_function
adaptive_memory``.  New code should switch GID modes through the public Python
API instead of editing the installed parameter files.  The examples below assume
normal parameter-file lookup, meaning ``PFPATH`` includes the shipped MsPASS
``pf`` directory.

For one-off receiver-function calls, pass the GID options directly to
``RFdecon``:

.. code-block:: python

   from mspasspy.algorithms.RFdeconProcessor import RFdecon

   # Current shipped default: noise-stable GID plus adaptive-memory lag weights.
   rf_default = RFdecon(seis, alg="TimeDomainGID")

   # Explicit legacy comparison.  Keep this as a diagnostic, not the default.
   rf_legacy = RFdecon(
       seis,
       alg="TimeDomainGID",
       deconvolution_type="least_square",
   )

   # Group-sparse GID: one regularized solve with shared lag support.
   rf_group_sparse = RFdecon(
       seis,
       alg="TimeDomainGID",
       deconvolution_type="group_sparse",
   )

   # Make the greedy lag-weight penalty stronger or weaker.
   rf_weaker_penalty = RFdecon(
       seis,
       alg="TimeDomainGID",
       deconvolution_type="ns_gid",
       lag_weight_penalty_function="adaptive_memory",
       gid_parameters={"lag_weight_penalty_scale_factor": 0.2},
   )

For repeated processing, build a configured processor once and reuse it:

.. code-block:: python

   from mspasspy.algorithms.RFdeconProcessor import RFdecon, RFdeconProcessor

   processor = RFdeconProcessor(
       alg="TimeDomainGID",
       deconvolution_type="group_sparse",
       gid_parameters={"group_sparse_active_threshold": 0.03},
   )

   rf = RFdecon(seis, alg="TimeDomainGID", engine=processor)

For lower-level workflows that use the GID engines directly, use
``make_gid_engine`` or the corresponding parameter helpers:

.. code-block:: python

   from mspasspy.algorithms.RFdeconProcessor import (
       make_gid_engine,
       make_gid_pf,
       make_gid_pf_text,
   )

   engine = make_gid_engine(
       alg="FrequencyDomainGID",
       gid_mode="ns_gid",
       gid_penalty_function="adaptive_memory",
   )

   pf = make_gid_pf(
       alg="TimeDomainGID",
       deconvolution_type="group_sparse",
       gid_parameters={"group_sparse_active_threshold": 0.03},
   )
   pf_text = make_gid_pf_text(
       alg="TimeDomainGID",
       deconvolution_type="least_square",
   )

``make_gid_engine`` returns the lower-level C++ GID engine object.  Pass that
object to ``TimeDomainGIDRFDecon`` or ``FrequencyDomainGIDRFDecon``; pass an
``RFdeconProcessor`` object to the high-level ``RFdecon(..., engine=...)``
interface.

These settings are separate layers.  The ``deconvolution_type`` method layer and
its alias ``gid_mode`` choose the GID inverse or solver mode, such as ``ns_gid``,
``least_square``, or ``group_sparse``.  ``lag_weight_penalty_function`` and its
alias ``gid_penalty_function`` change only the greedy GID lag-selection penalty;
they do not enable grouped sparsity.  The group-sparse support threshold keys,
such as ``group_sparse_active_threshold``,
``group_sparse_active_threshold_scale``, and
``group_sparse_active_threshold_quantile``, are applied after the group-sparse
solve to decide which lag groups remain in the sparse output.

The modes above are the recommended user-facing choices.  Legacy and advanced
inverse modes are still accepted where supported, including ``water_level``,
``multi_taper``, ``cnr``/``cnr3c``, the ``noise_stable`` alias for ``ns_gid``,
and the ``group_lasso``/``sparse_group_lasso`` aliases for ``group_sparse``.

Scalar inverse operators
------------------------

Scalar operators load one source wavelet and one target trace.  They return a
regularized inverse-filter receiver function, not a sparse impulse response.
The objective-specific scalar presets apply the same Ricker output shaping
wavelet to all scalar branches.  Older parameter files can still select
``shaping_wavelet_type none`` for diagnostic/raw output, but raw and shaped
results should not be compared as equivalent migration inputs.

``LeastSquareDecon``
    Frequency-domain damped least-squares deconvolution.  The inverse operator
    has the form

    .. math::

       S_g^{-1}(\omega) =
       \frac{\overline{S(\omega)}}{|S(\omega)|^2 + \mu},

    where ``mu`` is the damping term.  Smaller damping improves resolution for
    clean data but amplifies noise and spectral notches.  Larger damping
    produces a smoother, more stable estimate.

``WaterLevelDecon``
    Frequency-domain deconvolution with a water-level floor on the source
    spectrum.  Raising the water level improves stability but reduces
    resolution.

``MultiTaperPowerXcor`` and ``MultiTaperPowerSpecDiv``
    Multitaper frequency-domain operators that use discrete prolate spheroidal
    sequence (DPSS) tapers to stabilize source-power estimates.  The final
    receiver-function estimate is formed with the untapered data window so
    delayed converted phases are not weighted by the taper value at their
    arrival time.  In receiver-function workflows, the noise vector should
    normally describe the source/wavelet component, not the radial or
    transverse target component.

    These MsPASS operators are not paper-faithful Park and Levin (2000)
    multitaper correlation estimators.  They use DPSS spectra to stabilize the
    source-power denominator, but apply the final inverse operator to the
    untapered wavelet phase and untapered data spectrum.

``NoiseStableDecon``
    Noise-aware scalar inverse used by ``ns_gid`` and exposed as a standalone
    validation operator.  It applies gain limits and frequency-dependent
    regularization from the source/noise estimate:

    .. math::

       G(f)=B(f)\frac{\overline{S(f)}}{|S(f)|^2+\mu(f)}.

    The operator does not pick sparse spikes and does not apply the GID output
    shaping wavelet.

``TimeDomainLeastSquareDecon``
    Time-domain least-squares deconvolution.  This operator builds a linear
    convolution system for the requested lag window and solves the regularized
    normal equations.  It does not build a circular convolution matrix.

Three-component CNR operators
-----------------------------

``CNRDeconEngine`` and ``CNR3CDecon`` implement colored-noise-ratio
receiver-function deconvolution.  They estimate or load a noise spectrum and
regularize the source spectrum as a function of colored noise level and SNR.
``colored_noise_damping`` adds a frequency-dependent damping term to the
normal-equation denominator.  ``generalized_water_level`` raises low-SNR source
amplitudes before division.

``CNRDeconEngine`` is the current engine used by the Python wrappers and by the
CNR inverse mode inside GID.  ``CNR3CDecon`` is the older three-component
prototype kept for compatibility.

The legacy ``CNRDeconEngine.process(d, noise_spectrum, fl, fh)`` entry point
continues to derive an output shaper from ``fl`` and ``fh``.  GID instead uses
the configured-shaping path, so its inverse-band choices no longer overwrite a
configured Ricker frequency.  This keeps CNR output shaping independent from
the colored-noise inverse regularization band and makes its 0.125/0.25 Hz
products comparable with the other deconvolution methods.

Generalized iterative deconvolution (GID)
-----------------------------------------

``TimeDomainGIDDecon`` and ``FrequencyDomainGIDDecon`` estimate a sparse
three-component impulse response.  Accepted spikes are convolved with the
configured output shaping wavelet to produce the shaped receiver function
returned by ``getresult``.  The raw sparse impulse response is available
through ``sparse_output`` for diagnostics and validation.

Greedy GID workflow
~~~~~~~~~~~~~~~~~~~

Greedy GID is the classic one-spike-at-a-time sparse method.  At each
iteration the engine applies a configured inverse operator to the current
residual to form a detection function,

.. math::

   a(t) = g(t) * r(t),

where ``r`` is the current residual and ``g`` is the configured inverse
operator for the selected GID mode.  The largest acceptable three-component
detection-function peak becomes a candidate spike.  The engine subtracts that
candidate's predicted contribution from the data-domain residual and keeps the
spike only if the residual decreases.

The legacy greedy modes apply the Wang & Pavlis (2016) Eq. (15) test
after accepting a residual-decreasing candidate. NS-GID checks noise
significance and fractional improvement before acceptance. The matched
frequency-domain preset, ``mtz_ns_gid_matched``, continues down the ranked
list when a significant trial falls short of the improvement floor.
The ``first_decreasing`` policy stops at that trial. See
`Convergence and stopping`_ for the final scan and refit diagnostics.

The inverse operator is therefore used to choose candidate spike locations and
amplitudes.  It is not the final receiver-function representation.  The
reported GID receiver function is the sparse impulse response convolved with
the output shaping wavelet.

Time-domain and frequency-domain engines
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The two GID engines implement the same sparse model with different internal
machinery.  The time-domain engine performs the iterative residual update in
the time domain.  The frequency-domain engine builds inverse and resolution
quantities with frequency-domain operations.  Both engines update residuals
with a compact, peak-normalized residual-update kernel derived from the inverse
operator's actual output.  The public ``actual_output()`` method returns the
full inverse-operator resolution diagnostic, not the compact residual-update
kernel.

Because scalar leaves intentionally normalize their public resolution
diagnostic, GID measures the corresponding unnormalized source-through-inverse
zero-lag gain and applies its reciprocal to the inverse-domain data and noise
quantities before sparse selection.  This keeps the data, residual, candidate
threshold, and zero-lag-normalized update kernel in one amplitude domain.  It is
especially important for heavily damped least-squares leaves; public
``actual_output()`` behavior is unchanged.

The ``multi_taper`` inverse mode is still a frequency-domain inverse operator,
even when selected inside ``TimeDomainGIDDecon``.  In that case "time domain"
describes the sparse iteration and residual update, not the spectral method
used by the inverse operator.

``NS-GID`` inverse mode
~~~~~~~~~~~~~~~~~~~~~~~

``NS-GID`` is selected with ``deconvolution_type ns_gid`` in either GID engine.
It is a noise-stable inverse mode used inside the GID iteration, not a separate
preprocessing workflow.  The inverse operator is

.. math::

   G(f) = B(f)\frac{\overline{S(f)}}{|S(f)|^2 + \mu(f)},

where ``S`` is the source wavelet spectrum, ``B`` is the optional band-limiting
or reliability taper, and ``mu(f)`` is a frequency-dependent damping term.  The
damping combines a relative spectral floor, noise-spectrum information, and an
explicit maximum-gain constraint controlled by ``ns_gid_gain_max``.

Use ``ns_gid`` when noisy or spectrally weak source wavelets make greedy GID
with a less noise-stable inverse pick noise-generated spikes.  External
wavelets can be supplied through the GID ``loadwavelet`` APIs or wrapper
``external_wavelet`` argument.  External ``TimeSeries`` noise can support both
inverse regularization and residual-domain stopping when loaded as residual
noise.  External ``PowerSpectrum`` noise only regularizes the inverse operator;
a residual-domain noise window is still needed for spike significance and
stopping.  In ``group_sparse`` mode, that inverse regularization can also
change the automatically selected ``group_sparse_lambda`` because the automatic
lambda uses the NS-GID inverse-filtered noise threshold when it is available.

Convergence and stopping
~~~~~~~~~~~~~~~~~~~~~~~~

GID stops when the configured iteration limit is reached or when a stopping
test says another spike is not useful.  Common stopping tests include small
fractional residual improvement, residual energy reaching a noise floor, no
acceptable candidate lag, a lag-weight penalty exhausting valid candidates, and,
when ``ns_gid`` is selected, optional ``ns_gid_max_spikes`` and
noise-significance thresholds.

Time-domain and frequency-domain GID use the same iteration-cap behavior.
Reaching ``maximum_iterations`` stops the iteration, returns the best accepted
sparse model after final amplitude refit, and records
``gid_stop_reason="max_iterations"`` with ``gid_converged=false``.  Stops caused
by residual or lag-weight floors are reported as converged because the engine
found a configured reason not to add more spikes.

QC metadata
~~~~~~~~~~~

``QCMetrics`` records both processing status and diagnostic context.  Useful
first-pass GID fields include ``decon_operator``, ``decon_processed``,
``gid_converged``, ``gid_stop_reason``, ``gid_iterations``,
``gid_number_spikes``, ``residual_rms_final_fraction``, and
``residual_rms_reduction_fraction``.  ``residual_L2_initial`` and
``residual_L2_final`` are retained for compatibility, but are unnormalised
Euclidean norms and must not be compared across records or analysis-window
lengths.  ``residual_rms_initial`` and ``residual_rms_final`` remove only the
analysis-window-length factor; use the fractional fields for comparisons across
records with different amplitudes.  ``residual_energy_final_fraction`` and
``residual_energy_reduction_fraction`` are the corresponding squared-norm
fractions, useful when the QC policy is expressed in explained residual energy.
``residual_3c_rms_initial`` and ``residual_3c_rms_final`` are component RMS
values computed with denominator ``sqrt(3*npts)`` and remove only record
length and component-count dependence; they remain amplitude-, bandwidth-, and
leaf-dependent and are not cross-record quality measures by themselves.  Use
the dimensionless residual fractions or the noise-normalized NS-GID fields for
cross-record QC.  The explicit ``residual_L2_metric`` label identifies these
as legacy unnormalized Euclidean norms in the new gain-normalized inverse
domain; it is not a raw-input-amplitude metric.  GID also records
``gid_leaf_raw_zero_lag_gain``, ``gid_inverse_domain_amplitude_scale``, and
``gid_inverse_domain_scaling_policy``.  Legacy Eq. (15) audits are available as
``gid_legacy_eq15_candidates_tested``,
``gid_legacy_eq15_candidates_rejected``, and
``gid_legacy_eq15_rejected_lag_seconds``.  These legacy names are compatibility
pre-trial scan counters, not Eq. (15) state-test counts; the identical,
explicit ``gid_legacy_eq15_pretrial_scan_*`` fields make that scope clear.
Use ``gid_legacy_eq15_post_acceptance_state_tests`` and
``gid_legacy_eq15_post_acceptance_floor_stops`` for post-acceptance Eq. (15)
QC.  Legacy leaf modes preserve their
historical greedy rule: the highest-ranked candidate is accepted whenever it
reduces the residual, then Eq. (15) tests the resulting state improvement.
It is not a candidate-level gate and the engine never scans lower-ranked
candidates to bypass a sub-floor best candidate.  The legacy audit fields are
therefore diagnostic only; a post-acceptance floor stop is recorded as
``gid_stop_reason="fractional_improvement_floor"`` and
``gid_legacy_eq15_stop_detail="post_acceptance_fractional_improvement_floor"``.
For ``ns_gid`` the same fractional floor is evaluated before committing each
noise-significant candidate. A decreasing but sub-floor trial is recorded as
``fractional_improvement_floor_rejected``. The historical
``first_decreasing`` policy terminates that epoch. Frequency-domain NS-GID
also supports ``ns_gid_candidate_scan_policy all_significant``, which tries
the next eligible off-support lag in the same weighted order. Peak rank
does not generally order residual reductions from subtracting shifted FIR
responses. The first eligible trial that clears the configured floor can
be committed. If every eligible trial fails, the solver checks again after
any pending support refit. The noise significance threshold, fractional
floor, and initial residual normalization are identical under both
policies. The selected policy is recorded in QC.

.. code-block:: python

   RFdecon(
       datum,
       alg="FrequencyDomainGID",
       gid_parameters={"ns_gid_candidate_scan_policy": "all_significant"},
   )

After a terminal NS-GID refit, ``ns_gid_final_scan_best_trial_*`` reports the
best trial across the complete read-only candidate audit, while
``ns_gid_final_scan_acceptable_candidate_remaining`` and
``ns_gid_final_scan_global_acceptable_candidate_count`` report whether any
audited candidate clears the floor. The ``ns_gid_final_scan_decision_candidate_*``
and ``ns_gid_final_scan_decision`` fields report the trial that controls
whether to resume. Under ``first_decreasing``, that is the first decreasing
trial in weighted order. Under ``all_significant``, it is the first trial
that clears the floor. If none qualifies, the audit retains the first
decreasing trial for inspection, separately from the best trial.

For compatibility, the frequency-domain legacy Eq. (15) floor stops at
``improvement <= floor``; the time-domain legacy implementation retains its
historical strict ``improvement < floor`` comparison.  New configurations
should not depend on an exact floating-point equality at this boundary.

Greedy lag-weight penalty runs also record ``gid_penalty_function``,
``gid_penalty_scale_factor``, ``gid_penalty_width``,
``gid_penalty_effective_width``, ``lag_weight_Linf_final``, and
``lag_weight_L2_final``.  Adaptive-memory runs add fields such as
``gid_adaptive_penalty_enabled``, ``gid_penalty_noise_amplitude``,
``gid_penalty_last_confidence``, ``gid_penalty_last_decay_factor``,
``gid_penalty_memory_Linf_final``, and ``gid_penalty_memory_L2_final``.

``gid_noise_samples_loaded`` and ``gid_noise_samples_used`` always describe
the GID residual/stopping noise record, regardless of the selected inverse
mode.  Leaf regularization inputs are reported separately as
``gid_leaf_noise_samples_loaded``, ``gid_leaf_noise_samples_used``, and
``gid_leaf_noise_truncated``.  ``gid_residual_external_noise_used`` indicates
that an externally loaded ``TimeSeries`` supplied the GID residual/stopping
record, while ``gid_leaf_external_noise_used`` indicates that it was consumed
by the leaf inverse operator.  The legacy-compatible
``gid_external_noise_used`` is true if either role used external noise.

When ``deconvolution_type ns_gid`` is active, additional ``ns_gid_*`` fields
record inverse stability and stopping diagnostics, including
``ns_gid_stop_reason``, ``ns_gid_converged``, ``ns_gid_peak_threshold``,
``ns_gid_noise_amplitude_rms``, ``ns_gid_noise_component_sigma_rms``,
``ns_gid_gain_max_actual``, and
``ns_gid_effective_bandwidth_fraction``.  The Python wrappers store these QC
values in receiver-function metadata subdocuments, so they are saved with
normal database records.

For NS-GID, ``ns_gid_peak_threshold`` is an amplitude threshold on the
three-component vector norm at one candidate lag.  With the shipped
configuration it is the larger of the configured empirical quantile
(``ns_gid_peak_threshold_empirical``) and ``ns_gid_peak_sigma_threshold``
times ``ns_gid_noise_component_sigma_rms``
(``ns_gid_peak_threshold_sigma``).  The requested robust reference,
``ns_gid_noise_component_sigma_rms_robust``, is the RMS of three
median-centered, signed-component MAD sigma estimates.  It is an explicitly
defined scalar-component noise sigma, not a statistic of nonnegative vector
amplitudes.  The shipped multiplier of 3.0 consequently means three
scalar-component sigma for this robust reference.
``ns_gid_empirical_peak_threshold`` and ``ns_gid_sigma_peak_threshold`` are
literal compatibility aliases for ``ns_gid_peak_threshold_empirical`` and
``ns_gid_peak_threshold_sigma``, respectively.

Sparse or quantized nonzero noise can have a zero (or roundoff-level) MAD.
When that occurs, the engine uses the ordinary signed-component RMS aggregate
``ns_gid_noise_component_rms_aggregate`` instead and records both the used
scale in ``ns_gid_noise_component_sigma_rms`` and
``ns_gid_noise_component_sigma_rms_fallback_used=true``.  If neither the
robust scale nor that ordinary scalar-component RMS reference is finite and
positive, processing fails rather than emitting a zero sigma threshold.  Thus
disabling the empirical guard cannot silently bypass NS-GID filtering.

``ns_gid_noise_amplitude_rms`` remains the ordinary inverse-filtered 3C
vector-amplitude RMS, and ``ns_gid_noise_amplitude_robust`` remains the
quadrature combination of the same three MAD sigma estimates.  They are
retained as vector-noise diagnostics but do not define the sigma multiplier.
``ns_gid_component_noise_rms_0`` through ``_2`` continue to expose ordinary
component RMS contributions.  The empirical threshold is still a quantile of
the 3C vector-amplitude distribution, and the max policy between it and the
sigma threshold is unchanged.

``group_sparse`` uses the same inverse-filtered noise-threshold computation
for its automatic ``group_sparse_lambda`` (when that parameter is zero), so
the scalar-component MAD policy also defines its automatic lambda reference.
Its QC records ``group_sparse_noise_threshold``,
``group_sparse_peak_threshold_empirical``,
``group_sparse_peak_threshold_sigma``,
``group_sparse_use_empirical_noise_threshold``, and
``group_sparse_peak_threshold_controlling_term``.  The latter has the same
meaning as the NS-GID controlling term: ``empirical``, ``sigma``, or ``tie``
when the empirical guard is enabled, and ``sigma_empirical_disabled`` when it
is disabled.  QC also records the corresponding
``group_sparse_noise_component_*`` requested/used-scale fields.  Set an
explicit positive ``group_sparse_lambda`` to make the regularization strength
independent of this noise-scale policy.

Historical real-data diagnostic and scope
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

An earlier diagnostic screen used 332 real RF
records from 10 station folds (31--39 records per fold), using analysis,
wavelet, and noise windows of ``(-10, 160)``, ``(-5, 20)``, and ``(-200, -10)``
seconds at ``dt=0.05``.  It was run with the then-current implementation on
Vista ARM64; it is not an execution of the corrected current engine.  Each
parameter sweep reused these same 332 records; the resulting TD/FD sweep rows
are repeated measurements, **not** thousands of independent observations.

This historical screen must **not** be used to validate or retain shipped
defaults: it included the now-corrected frequency-domain threshold-domain
error and showed low iteration/high residual-energy symptoms.  It is retained
only as a diagnostic record.  Default selection remains provisional pending a
common-event EarthScope benchmark, comparison with other MsPASS deconvolution
methods, and waveform/stack QC.

.. list-table:: Active NS-GID controls and historical diagnostic notes
   :widths: 27 13 60
   :header-rows: 1

   * - Control
     - Shipped value
     - Historical note; not a default-validation decision
   * - ``maximum_iterations``
     - 100
     - 200/400 reduced cap exits, but increased negative-time energy, IQR, and
       incoherent content.  Historical observation only; no current default
       decision follows.
   * - ``residual_fractional_improvement_floor``
     - ``1e-4``
     - This is the 0.01% criterion of Wang and Pavlis equation 15.  ``1e-5``
       produced no waveform-quality gain in that screen; no current default
       decision follows.
   * - ``ns_gid_refit_interval``
     - 5
     - Intervals 1, 5, and 20 were stable in the screen.  Historical
       observation only.
   * - ``ns_gid_residual_noise_ratio_floor``
     - 1.0
     - 1.2 produced about 21% one-spike solutions, consistent with underfit;
       0.8 produced no coherent gain in that screen.  Historical observation
       only.
   * - ``ns_gid_peak_sigma_threshold``
     - 3.0
     - This remains exactly three robust scalar-component MAD sigmas (with the
       documented fallback), not three vector-amplitude sigmas.  This defines
       the parameter but does not recommend a current value.
   * - empirical threshold
     - ``q=.995``, on
     - Lowering to .9925 reduced the under-5-spike fraction from 18% to 12%
       and raised median iterations from 19/20 to 23.5/24.5 (TD/FD), without
       increasing moveout-corrected P410/P660 coherence; negative-time/IQR
       spread broadened.  .990/.975 and empirical-off showed stronger
       noise-overfit signatures.  This pre-fix observation is not a
       recommendation for .995.
   * - ``ns_gid_max_spikes``
     - 0 (unlimited)
     - A hard cap of 50 degraded waveform consistency in that screen.
       Historical observation only.
   * - ``ns_gid_ridge_beta``
     - ``1e-10``
     - ``1e-8`` degraded waveform consistency and ``1e-6`` had no stable
       advantage in that screen.  Historical observation only.
   * - FD ``residual_ratio_floor``
     - 0.01
     - This is active in frequency-domain NS-GID, but was not reached before
       NS criteria in this sample.  Historical observation only.
   * - TD lag/residual-probability controls
     - as shipped
     - The TD lag-weight and residual-probability controls are not NS-GID stop
       criteria (though penalty configuration can still affect candidate
       scoring).  They were not retuned as NS stopping defaults.

The final operational peak threshold is the maximum of the scalar-sigma and
empirical vector-amplitude thresholds, so it need not equal exactly the stated
number of scalar sigmas when the empirical guard dominates.
``ns_gid_peak_threshold_controlling_term`` records ``empirical``, ``sigma``,
or ``tie`` for that max operation.  When
``ns_gid_use_empirical_noise_threshold`` is false, the operational threshold
is exactly the sigma threshold and the controlling term is explicitly
``sigma_empirical_disabled``; that boolean is also published in QC.
``ns_gid_peak_threshold_scope`` is always ``pointwise_candidate_lag``.  Thus
``ns_gid_peak_probability_threshold`` is a
single-lag 3C-amplitude quantile, not a global false-alarm probability over a
receiver-function search.  The three-component norm has a Maxwell, rather
than scalar-Gaussian, tail, so a multiplier of three component sigmas is not a
conventional one-component ``3 sigma`` exceedance rule.  The initial
``ns_gid_initial_stationary_null_expected_noise_exceedances`` QC field makes
the resulting multiple-lag exposure explicit; it is a diagnostic estimate,
not a calibrated family-wise-error guarantee.

``ns_gid_residual_noise_rms_ratio`` is the canonical, dimensionless stopping
ratio: final ordinary three-component residual-amplitude RMS divided by the
ordinary inverse-filtered three-component noise-amplitude RMS.  It is the
ratio used for the NS-GID residual-noise stop and is independent of
noise-window length.  ``ns_gid_residual_rms_ratio`` is a compatibility alias
with the identical value.  ``ns_gid_residual_rms`` aliases
``ns_gid_residual_rms_final`` (RMS amplitude units), while
``ns_gid_noise_rms`` aliases ``ns_gid_noise_amplitude_rms`` (the same units).
``ns_gid_residual_noise_ratio`` and
``ns_gid_residual_l2_ratio_legacy`` retain the earlier raw-L2 ratio for
backward-compatible QC interpretation, but no longer drive stopping.

For NS-GID, ``residual_fractional_improvement_floor`` is evaluated from the
raw-L2 reduction caused by the accepted candidate *before* a periodic ridge
amplitude refit.  A ridge refit is retained as the next iteration state, but
its residual adjustment cannot by itself cause candidate-fractional
convergence.  ``ns_gid_fractional_improvement_final`` therefore means the
final accepted candidate increment; the separately reported
``ns_gid_fractional_improvement_state_final`` describes the corresponding
post-refit state change. When candidate logging is enabled, each
``ns_gid_iteration_N`` trace also records
``residual_l2_before_candidate``, ``residual_l2_trial_pre_refit``,
``residual_l2_post_refit``, candidate and state fractional improvements, and
``periodic_refit_applied``/``final_refit_applied`` flags.  Candidate rows are
historical records: a later terminal refit never rewrites their local stop
condition.  Final-refit audit fields are published separately in the global
``ns_gid_final_scan_*`` metadata.
``trial_evaluated`` and ``metric_available`` distinguish a residual trial from
an early significance or spike-cap exit.  Every row reports the measured
``residual_l2_before_candidate``.  Trial, post-refit, and improvement fields
are present only when a residual trial was actually evaluated; a rejected
trial reports its restored pre-candidate L2 state and zero state improvement.

GID constructs a union preprocessing grid spanning the full source and
analysis intervals, then maps the leaf response back onto the unchanged
analysis grid; it does not relabel the output after vector-only leaf
deconvolution.  The QC
keys ``gid_analysis_t0``, ``gid_wavelet_t0``, ``gid_analysis_samples``,
``gid_wavelet_samples``, and ``gid_wavelet_alignment_offset_samples`` record
that mapping.  For NS-GID, ``ns_gid_iteration_N_candidate_lag_samples``,
``_candidate_lag_time``, ``_candidate_amplitude``, ``_threshold``,
``_significance``, and ``_accepted``
make each candidate decision inspectable.  The matching
``_post_residual_rms_ratio`` is the residual/noise RMS ratio after a candidate
is accepted, and ``_stop_condition`` is initially ``continue`` or the local
rejection reason.  After final ridge refitting, the final trace row is updated
with the final residual ratio for QC, but its recorded stop condition remains
the decision made at that iteration.  A dirty support is amplitude-refit once;
the refit then scans only *off-support* positive-weight lags.  A raw-significant
lag resumes NS-GID only if its trial residual is strictly decreasing and clears
``residual_fractional_improvement_floor``.  Hard iteration/spike caps still
terminate.  ``ns_gid_refit_epochs`` and ``ns_gid_refit_resume_count`` record
these transitions.

The repository includes deterministic synthetic checks of the shipped 3.0/
0.995 profile.  The historical screen above does not provide workflow evidence
for retaining it, and no current real-data result establishes a calibration.
Fixed-lag stacks and IASP91 ray-parameter/moveout checks in that screen had
coherence near a random ``1/N`` baseline.  They do not constitute P410s/P660s
detection or depth inference, and the waveform set is not a representative
mantle-conversion benchmark.

.. warning::

   ``ScalarDecon`` public virtual diagnostics now return ``TimeSeries`` rather
   than ``CoreTimeSeries``.  Downstream custom overrides/callers and prebuilt
   extensions must update to that signature and be rebuilt.  This is an
   intentional API migration so diagnostic waveforms retain metadata.

For bounded synthetic controls only, a conservative profile is
``ns_gid_peak_sigma_threshold 4.0`` and
``ns_gid_peak_probability_threshold 0.999`` (with the empirical threshold
enabled).  Its 4.0 multiplier is applied to the robust scalar-component sigma
defined above, while the 0.999 empirical vector-amplitude quantile remains the
guard for non-Gaussian noise.  This profile retained false-positive control in
the bounded short-window synthetic regression after the
scalar-component-sigma change (signal ``(-8, 22)``, noise ``(-35, -8)``, with
synthetic arrivals at 0, 3, 8, and 18 seconds);
it is not a shipped default, a real-data recommendation, or evidence for
overriding any pending EarthScope/cross-method calibration.

In a Figure-8-style downstream QC pass, inspect ``gid_number_spikes``, the
stop reason, and event-stack consistency together.  Very-low-spike solutions
are candidates for editing or exclusion after waveform review; the engine does
not auto-kill them.

For a beginner-oriented guide to reading these fields after a plot run or
database save, see `Validation and QC workflow`_.

Lag-weight penalty framework
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Lag-weight penalties apply only to greedy GID.  They modify the score used to
choose the next candidate lag after a spike has
already been accepted.  They do not shrink accepted amplitudes, and they are
separate from the grouped-sparsity solve used by ``deconvolution_type
group_sparse`` (see `Group-sparse regularized GID`_).  In all greedy modes the
data-domain residual decrease test remains the final acceptance rule.

Recommended use
^^^^^^^^^^^^^^^

The easiest way to choose a penalty is by failure mode:

.. list-table::
   :header-rows: 1

   * - Situation
     - Suggested setting
   * - Noisy receiver functions repeatedly pick one strong arrival
     - ``deconvolution_type ns_gid`` with
       ``lag_weight_penalty_function adaptive_memory``
   * - Closely spaced true arrivals are the scientific target
     - ``lag_weight_penalty_function none``
   * - Visual diagnostics
     - compare ``none`` and the active penalty
   * - Fixed-width controlled tests
     - ``cosine_taper`` or ``boxcar``
   * - Resolution-footprint studies
     - ``resolution_kernel`` or ``shaping_wavelet``

The shipped GID parameter files set ``deconvolution_type ns_gid``,
``lag_weight_penalty_function adaptive_memory``, and
``lag_weight_penalty_scale_factor=0.35``.  Validation sweeps across moderate and
large noise levels selected this as the default because the legacy
``least_square`` inverse can generate noise-driven false picks even with the
same lag penalty.  Treat it as a robust starting point, not a universal optimum.

How the greedy penalty enters GID
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

At iteration :math:`k`, let :math:`\mathbf{a}^{(k)}_j` be the
three-component detection-function vector at lag sample :math:`j`, and let
:math:`\ell^{(k)}_j \in [0, 1]` be the accumulated lag weight.  For NS-GID,
the raw-amplitude threshold :math:`T` is a *per-valid-lag* test, not a
full-search false-alarm probability.  The picker first restricts its eligible
set, then applies the lag penalty:

.. math::

   \mathcal{E}^{(k)} = \{j:\ell^{(k)}_j > 0,
       \left\|\mathbf{a}^{(k)}_j\right\|_2 \ge T\},
   \qquad
   j_* = \operatorname*{arg\,max}_{j\in\mathcal{E}^{(k)}}
       \ell^{(k)}_j\left\|\mathbf{a}^{(k)}_j\right\|_2 .

If :math:`\mathcal{E}^{(k)}` is empty, NS-GID reports
``candidate_not_significant`` (subject to the final-refit audit below).
Other greedy GID modes retain their legacy unconstrained weighted-energy
selection.

After accepting a spike at :math:`j_*`, the engine multiplies nearby lag
weights by a compact penalty kernel :math:`p_m`:

.. math::

   \ell^{(k+1)}_j =
      \operatorname{clip}\left(\ell^{(k)}_j p_{j-j_*}, 0, 1\right).

Outside the penalty support, :math:`p_m=1`.  Repeated hits near the same
arrival multiply down the same neighborhood, making the penalty a soft
anti-cycling cost.  The penalty changes which lag is tried next; the
data-domain residual decrease test still decides whether the candidate is
accepted.

Current lag-weight penalty methods
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``none``
    Leaves the greedy selector unchanged.  It is the safest support-recovery
    choice when real arrivals may be tightly clustered.

``boxcar``
    Applies fixed-width hard local suppression.  It is easy to interpret but
    can move false picks to the first unpenalized sample outside the window.

``cosine_taper``
    Applies fixed-width smooth compact suppression.  The accepted sample
    receives the strongest penalty and nearby samples are downweighted
    gradually.

``shaping_wavelet``
    Derives the applied penalty footprint from the requested output shaping
    wavelet.  This is useful for controlled comparisons where the requested
    output pulse is the desired resolution reference.

``resolution_kernel``
    Derives the footprint from the compact actual residual-update kernel.  This
    reflects inverse-operator regularization, trimming, and peak normalization.

``adaptive_memory``
    Derives the footprint from the resolution kernel and changes memory
    strength and retention from event to event.  Strong, well-localized
    arrivals create stronger local memory.  Broad or low-confidence arrivals
    create weaker memory that decays quickly.

Adaptive memory theory
^^^^^^^^^^^^^^^^^^^^^^

``adaptive_memory`` implements a finite-memory local penalty.  After each
accepted spike it asks three questions:

1. Which lags are in the same ambiguous state as the accepted spike?
2. How reliable is the accepted spike as an explanation of the residual?
3. How long should that local penalty persist?

Let :math:`M^{(k)}_j=-\log \ell^{(k)}_j` be the local penalty cost.  The picker
can be written as

.. math::

   q^{(k)}_j =
      \exp\left[-2M^{(k)}_j\right]
      \left\|\mathbf{a}^{(k)}_j\right\|_2^2 .

An accepted spike adds local memory shaped by the resolution-kernel coherence,
scaled by a noise-normalized confidence, and retained according to the
specificity of the footprint.  In the practical extremes, high-SNR sharp
arrivals create durable local memory, high-SNR broad arrivals create strong
but quickly forgotten memory, low-SNR sharp arrivals create cautious memory,
and low-SNR broad arrivals create little durable memory.  This discourages
immediate cycling without permanently forbidding nearby lags.

The algorithm estimates confidence from a search-adjusted three-component
detection statistic.  If :math:`\Sigma_s` is the local
detection-function noise covariance at the accepted sample :math:`s`, a natural
single-lag statistic is

.. math::

   Z_s^2 = \mathbf{a}_s^T \Sigma_s^{-1}\mathbf{a}_s .

Because GID picks the maximum over all currently valid lags, a pure-noise
maximum also grows with search size.  With :math:`N_\mathrm{valid}` valid lag
samples, the helper normalizes by a three-component upper-tail bound,

.. math::

   E_\mathrm{search} =
      1 + 2\sqrt{\frac{2\log N_\mathrm{valid}}{3}}
        + \frac{4\log N_\mathrm{valid}}{3},

using :math:`E_\mathrm{search}=1` when there is only one valid lag.  The
bounded confidence is then

.. math::

   B_s =
      \begin{cases}
        0, & Z_{*,s} \le 1, \\
        1 - Z_{*,s}^{-2}, & Z_{*,s} > 1 ,
      \end{cases}
   \qquad
   Z_{*,s}^2 = Z_s^2/E_\mathrm{search}.

The ambiguity footprint comes from the coherence of shifted resolution-kernel
atoms.  A broad footprint has low information concentration and should be
forgotten faster than a sharp footprint.  The implemented specificity is

.. math::

   S_s =
      1 - \frac{\log N_{\mathrm{eff},s}}
               {\log N_\mathrm{valid}},
   \qquad
   N_{\mathrm{eff},s} =
      \frac{\left(\sum_j A_s(j)\right)^2}{\sum_j A_s(j)^2},

where :math:`A_s(j)` is the applied footprint weight.  The retention strength
is :math:`\gamma_s=B_sS_s`.  Conceptually, the memory update is

.. math::

   M^{(k+1)}_j =
      R^{(k)}_j M^{(k)}_j
      - \log\left[1-\alpha B_s A_s(j)\right],

where :math:`\alpha` is ``lag_weight_penalty_scale_factor`` and
:math:`R^{(k)}_j` is the retention already stored at lag :math:`j`.  This is a
temporary local penalty, not a permanent exclusion rule.

Benchmark interpretation
^^^^^^^^^^^^^^^^^^^^^^^^

The validation results should be read as evidence for guarded anti-cycling
behavior, not as proof that ``adaptive_memory`` is universally best.  In the
moderate-noise synthetic sweep, ``adaptive_memory`` reduced some repeated-pick
failures and false positives.  In dense close-arrival cases, ``none`` can
remain better because any local anti-cycling memory can suppress the next true
arrival.
In high-noise sweeps, search-adjusted confidence can make ``adaptive_memory``
collapse toward ``none`` once selected peaks are no longer strong relative to
the full lag search.

Use the penalty plots and QC fields to decide whether the penalty helped the
specific data and noise setting being processed.

Serialization and distributed use
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Direct ``TimeDomainGIDDecon`` and ``FrequencyDomainGIDDecon`` engine objects
are pickleable for distributed wrapper use.  Their pickle state preserves the
parameter-file configuration, successful ``changeparameter()`` updates to the
underlying inverse operator, and any externally loaded wavelet, ``TimeSeries``
noise, or ``PowerSpectrum`` noise.  It does not preserve loaded seismograms,
processed receiver functions, residuals, sparse spike trains, or runtime QC
state.

For Dask or Spark jobs, build and configure the reusable deconvolution
processor on the driver, then scatter or close over that configured object.
Avoid loading per-datum scalar data into an ``RFdeconProcessor`` before
scattering it, because scalar compatibility mode intentionally preserves cached
input vectors for post-processing diagnostics.

Group-sparse regularized GID
----------------------------

``group_sparse`` is a separate GID mode from the greedy lag-weight penalties
described above.  Lag-weight penalties modify which candidate lag the greedy
iteration tries next.  ``group_sparse`` instead solves one regularized model
for the full sparse impulse response, the lag-indexed spike train returned by
``sparse_output``.  Its group-lasso penalty favors shared support, meaning the
same nonzero lag samples, across the three components while still allowing
different component amplitudes.

Relation to classic greedy GID
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``group_sparse`` estimates the full sparse impulse response by solving an
explicit regularized objective instead of selecting one spike per iteration.
This makes it a different estimator, not a strict upgrade.  Classic greedy GID
remains useful for diagnostics, direct per-spike stopping behavior, and cases
where close arrivals need to remain separate.

Both time-domain and frequency-domain engines still build a GID inverse
operator and compact actual-output/resolution kernel.  In the current
implementation ``deconvolution_type group_sparse`` uses the ``ns_gid`` inverse
branch internally, so the inverse-filtered data and resolution kernel inherit
NS-GID's gain cap, noise-spectrum damping, and optional reliability taper.
After those quantities are built, the two engines use the same group-sparse
objective.

Model and solver
~~~~~~~~~~~~~~~~

Let :math:`\mathbf{y}_c` be component :math:`c` of the inverse-filtered data,
and let :math:`R` be the compact, peak-normalized resolution-kernel convolution
operator used by GID residual updates.  The unknown sparse impulse response is
a matrix :math:`H`, where each lag sample :math:`j` has a three-component group
and each :math:`\mathbf{h}_c` denotes the lag series for component
:math:`c`.

.. math::

   \mathbf{h}_j = \left(h_{E,j}, h_{N,j}, h_{Z,j}\right)^T .

The implemented model is

.. math::

   \hat{H}
   = \operatorname*{arg\,min}_{H}
     \frac{1}{2}\sum_{c \in \{E,N,Z\}}
       \left\|R \mathbf{h}_c - \mathbf{y}_c\right\|_2^2
     + \lambda \sum_j \left\|\mathbf{h}_j\right\|_2 .

The first term asks the sparse impulse response, convolved with the actual GID
resolution kernel, to explain the inverse-filtered data.  The second term is an
:math:`\ell_{2,1}` group-lasso penalty.  It shrinks all three component
amplitudes at a lag as one group, favoring shared arrival support.

The solver uses proximal gradient iterations.  Each iteration takes a gradient
step on the data-misfit term and then applies group soft thresholding,

.. math::

   \mathbf{h}^{(k+1)}_j =
   \max\left(0, 1 - \frac{\tau \lambda}{\|\mathbf{z}_j\|_2}\right)
   \mathbf{z}_j .

The multiplier is interpreted as zero when
:math:`\|\mathbf{z}_j\|_2 = 0`.

Both time- and frequency-domain GID use a step bound derived from the
finite impulse response (FIR) resolution kernel. The default solver is
iterative shrinkage and thresholding (ISTA). It compares the absolute
objective change with ``group_sparse_tolerance`` times the previous
objective. Scaling the inverse-domain data and the penalty by the same
positive factor leaves this stopping rule unchanged. For a previous
objective of zero, the next objective must also be zero.

Frequency-domain GID also offers accelerated proximal steps (FISTA).
To request a bound on the optimization error of the penalized fit, use

.. code-block:: python

   from mspasspy.algorithms.rf_event import RFdecon_event

   result = RFdecon_event(
       event, method="group_sparse", source="local", min_p_snr=3.0,
       gid_options={"gid_parameters": {
           "group_sparse_solver": "fista",
           "group_sparse_output_mode": "penalized",
           "group_sparse_tolerance": 1.0e-4,
           "group_sparse_max_iterations": 800,
       }},
   )

FISTA restarts without momentum if an extrapolated step raises the
objective. With a positive effective penalty, it stops when the relative
duality gap reaches the tolerance. With a zero effective penalty, it uses
the maximum gradient norm among valid lag groups relative to its initial
value. A zero gradient satisfies the test immediately. The regularization
parameter ``group_sparse_lambda=0`` normally requests automatic scaling, so
inspect ``group_sparse_lambda_used`` to see which test applies.

Both solvers honor ``group_sparse_max_iterations``. The event can return
a live RF at the iteration limit. Inspect ``group_sparse_converged``
and ``gid_stop_reason`` before interpreting it. Choose the solver
independently of the output mode. Thresholding and amplitude refitting
take place after the proximal solve when requested. A bound on the
penalized objective does not transfer to the refitted coefficients.

At convergence, the group-lasso Karush-Kuhn-Tucker conditions clarify the role
of ``group_sparse_lambda``.  For inactive lags,

.. math::

   \left\|R_j^T \mathbf{r}\right\|_2 \le \lambda ,

where :math:`\mathbf{r}=R\hat{H}-\mathbf{y}` stacks the residuals for all three
components and :math:`R_j` denotes the resolution-kernel operator block
associated with lag :math:`j`.  For active lags,

.. math::

   R_j^T \mathbf{r}
      = -\lambda
        \frac{\hat{\mathbf{h}}_j}
             {\left\|\hat{\mathbf{h}}_j\right\|_2}.

Thus ``group_sparse_lambda`` is the evidence threshold inside the regularized
objective.  It is not, by itself, the threshold used to decide which nonzero
coefficients are exported as sparse arrivals.

Regularization and support reporting
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``group_sparse_lambda`` controls shrinkage inside the objective.  A positive
value is used directly.  The default value ``0.0`` selects an automatic
noise-scaled value.  Let :math:`\lambda_{\mathrm{scale}}` denote
``group_sparse_lambda_scale`` and let :math:`\eta` denote the automatic noise
reference.  Then

.. math::

   \lambda =
   \lambda_{\mathrm{scale}}\eta,
   \qquad
   \eta =
   \begin{cases}
      \eta_{\mathrm{noise}}, & \mathrm{available}, \\
      0.02\,\|\mathbf{y}\|_\infty,
         & \mathrm{otherwise}.
   \end{cases}

Here :math:`\eta_{\mathrm{noise}}` is the NS-GID inverse-filtered noise
threshold when that estimate is available.  It is the same final threshold
reported as ``group_sparse_noise_threshold``: empirical vector quantile when
enabled, guarded by the scalar-component sigma threshold described above.

Since the zero-lag normalization policy ``raw_zero_lag_normalized_v2``, both an
explicit ``group_sparse_lambda`` and a fixed
``group_sparse_active_threshold`` are interpreted in this normalized inverse
domain.  They are not numerically interchangeable with values calibrated
against pre-normalization leaf output.  Automatic lambda and quantile-based
support thresholds migrate with the noise/coefficient scale; users carrying a
fixed legacy value should retune it and retain the reported ``*_used`` QC
fields with the result.

The default exported support has a second adaptive decision rule.  The
regularized coefficient field can contain tiny numerical coefficients or small
clustered sidelobe coefficients.  Let :math:`a_0` denote
``group_sparse_active_threshold``, :math:`s_a` denote
``group_sparse_active_threshold_scale``, and :math:`q` denote
``group_sparse_active_threshold_quantile``.  The default support threshold is

.. math::

   \tau_{\mathrm{support}}
      =
      \max\left(
        a_0,
        s_a Q_q\left(\left\{\|\hat{\mathbf{h}}_j\|_2\right\}\right)
      \right),

with distributed defaults ``group_sparse_active_threshold=0.02``,
``group_sparse_active_threshold_scale=1.0``, and
``group_sparse_active_threshold_quantile=0.90``.

This threshold is the group-sparse analogue of the adaptive part of
``adaptive_memory``.  The adaptation is global and distributional rather than a
per-spike memory update, but it lets the support decision follow the solved
coefficient field instead of a hand-picked constant.  ``group_sparse_lambda``
is therefore the objective shrinkage strength, while
``group_sparse_active_threshold_used`` is the actual cutoff applied to
``sparse_output`` and the final refit model.

If the proximal solve is already sparse, most lag groups are zero and the
absolute floor controls the exported support.  If coherent leakage fills many
lag groups, the upper-tail quantile rises and prunes the leaked coefficient
field.  Benchmark threshold sweeps are therefore important: disabling the
adaptive upper-tail cutoff can leave many retained coefficients, while an
overly large fixed floor can remove weak converted phases.

Choosing the frequency-domain group-sparse output
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Older parameter files without an explicit output mode use
``group_sparse_output_mode refit``: the solver refits amplitudes on
the selected lags and prunes the refitted groups at the same threshold.
The matched MTZ group-sparse preset instead returns the penalized
solution.

To inspect the regularized solution before those steps, use
``group_sparse_output_mode penalized`` in the frequency-domain GID branch.
For example, with a P-relative event of calibrated SH, SV and L data:

.. code-block:: python

   from mspasspy.algorithms.rf_event import RFdecon_event

   result = RFdecon_event(
       event, method="group_sparse", min_p_snr=3.0,
       gid_options={"gid_parameters": {"group_sparse_output_mode": "penalized"}},
   )

This option keeps every nonzero group on the valid lag grid. It uses
the same proximal iterations, noise estimate, regularization and output
shaping. The configured support thresholds remain visible in QC.
``group_sparse_active_threshold_used`` is zero and
``group_sparse_refit_attempted`` is false. Setting the two threshold
parameters to zero in the default mode would still request a refit.

An output with many retained groups may preserve weak arrivals and
also pass more noise. Inspect signed perturbations, pre-P leakage, and
independent image repeatability. A smaller residual alone can result
from fitting more of the observed noise. Compare processed RFs at the
same bandwidth and check the stop reason in both modes.


Comparing a radial RF with a free-surface RF
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Check both the output component and the source component before using
a published radial RF as a reference. For example, an RF estimated from
radial motion with a vertical source (R/Z) can contain a strong direct P
arrival. Free-surface separation puts most of that arrival on the
longitudinal component L. Comparing the SV output from an L-source solve
directly with R/Z can therefore penalize successful P removal.

To isolate the output convention, form the radial projection of the
three-component RF using the inverse of the **same station transform**
applied to its input, followed by the rotation from geographic to radial
coordinates. This projection still uses the L source. To test R/Z, run
the solver again on transverse, radial and vertical inputs with the
vertical component as the source. The noise estimate and the selection of
active lags can change in this second solve. In particular, a rotation
of the final samples cannot reproduce a new nonlinear solve in general.

Keep the P reference, radial polarity, band and shaping conventions
explicit. Report signed agreement separately for the direct P window and
the later coda on common time support. A strong match at zero lag alone
cannot establish how well weak conversions were recovered. Preserve the
component convention expected by the migration operator.


Matching Gaussian and Ricker output wavelets
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Receiver-function lag zero describes the response to the source pulse.
Two archives can have different absolute P picks while placing the
direct response at the same lag. Read the lag origin and sample interval
from each processing convention. Check signed direct arrivals before
comparing the coda. Shifting each trace to maximize its correlation can
hide timing and polarity errors.

For a reference RF with Gaussian transfer
:math:`G(f)=\exp[-(\pi f/a)^2]`, the comparison target may be a
zero-phase Ricker pulse with peak frequency :math:`f_0`. In this
convention :math:`f` is in Hz and :math:`a` is the Gaussian width
parameter in inverse seconds. Applying another Ricker directly leaves
the Gaussian factor in the reference. To replace it, combine the inverse
and the target shaping in one frequency-domain operation. Up to a
constant for the chosen wavelet normalization, the multiplier is

.. math::

   H(f)=(f/f_0)^2\exp\left[-(f/f_0)^2+(\pi f/a)^2\right].

Use this expression only for a narrower target with
:math:`f_0 < a/\pi` and reliable input bandwidth. Set DC to zero,
preserve phase, pad the record and check the supported lag interval.
Verify that a Gaussian test pulse maps to the intended Ricker pulse
at zero lag. Never invert vanishing Gaussian samples in a separate
unbounded step. As a check, smooth the local Ricker RF with the
Gaussian and the reference RF with the Ricker. Both then have the
same combined response. This check does not require inverse filtering.


The following example takes one real RF with sample interval ``dt`` in
seconds. It assumes the reference Gaussian has unit DC gain and scales
the target Ricker to unit discrete energy. Use the archived width
convention and a well sampled target. Check edge effects by increasing
the padding and exclude unsupported lags. The output keeps the input
sample times, including any fractional offset from zero.

.. code-block:: python

   import numpy as np
   from scipy.fft import irfft, rfft, rfftfreq

   def gaussian_to_ricker(samples, dt, a, f0):
       x = np.asarray(samples, dtype=float)
       if x.ndim != 1 or x.size < 2 or not np.isfinite(x).all():
           raise ValueError("Expected a finite RF vector")
       if not np.isfinite([dt, a, f0]).all() or dt <= 0:
           raise ValueError("Check sampling interval and frequencies")
       if not 0 < f0 < min(a / np.pi, 0.5 / dt):
           raise ValueError("Choose a narrower, sub-Nyquist Ricker")
       n = 2 * x.size
       f = rfftfreq(n, dt)
       u = (f / f0) ** 2
       scale = np.linalg.norm(irfft(u * np.exp(-u), n))
       if not np.isfinite(scale) or scale == 0:
           raise ValueError("Target wavelet is unresolved")
       h = u * np.exp(-u * (1 - (np.pi * f0 / a) ** 2))
       return irfft(rfft(x, n) * (h / scale), n)[:x.size]

For a zero-lag diagnostic, plot R/Z and Z/Z in station order beside the
reshaped radial reference. Use a common lag grid without moving peaks.
Normalize each trace over a fixed long interval for display only. A
short source window can leave a later, stronger pulse in Z/Z and make
the direct peak look small. Report how many traces lack a measurable
positive peak and keep them in waveform comparisons where defined.


Checking weak arrivals before changing weights
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A converged solve can still omit weak arrivals. To isolate support
selection, compare the same record with the same regularization and
iteration limit, changing only ``group_sparse_active_threshold`` to zero.
This removes the absolute floor. The scaled quantile still applies.
Inspect ``group_sparse_active_threshold_quantile_value``,
``group_sparse_active_threshold_used`` and the final number of active
groups. The floor and the injected amplitude are in different domains.
Equal numerical values do not imply a detection boundary.

A paired test can measure transfer through the complete processing chain.
Add and subtract the same small, delayed copy of the local P wavelet on
SV outside the source and noise windows. Preserve fractional delays and
the original sample clock. For injected coefficient :math:`a>0`, compare
the signed response :math:`(R_+ - R_-)/(2a)` with the expected shaped
pulse. Also inspect :math:`(R_+ + R_-)/2 - R_0`, where :math:`R_0` is the
unperturbed RF. A large even response indicates that a single linear
gain does not describe the perturbation well.

Use the solver's ``output_shaping_wavelet()`` for the reference. The native
frequency-domain GID impulse response uses a unit L2 norm. If a synthetic
reference has unit peak instead, correct the gain for that scale before
interpreting amplitude loss. Keep station and event weights fixed from
the original data and propagate the ideal pulse through the same geometry.

For three live P-relative MsPASS RFs on the same grid, use
``rf_probe_response`` to measure a single delay. The inputs can be three
``Seismogram`` objects in SH/SV/L order or three SV ``TimeSeries`` objects.
The reference is a ``TimeSeries`` with the **unit-coefficient** shaped
pulse at the modeled lag, sampled on that same grid. Do not multiply
the reference by the injected coefficient. The example assumes the
positive and negative inputs used coefficients +0.02 and −0.02.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_probe_response

   result = rf_probe_response(
       original_rf, positive_rf, negative_rf, reference_pulse,
       amplitude=0.02, window=(delay - 8.0, delay + 8.0),
   )

The closed window is in seconds. No shift or polarity is fitted. For
reference samples :math:`h` and odd response :math:`D=(R_+-R_-)/(2a)`,
``gain`` is the signed projection :math:`D^T h/(h^T h)` and
``relative_error`` is :math:`\|D-h\|_2/\|h\|_2`. The even component
``relative_even`` reports
:math:`\|R_+ + R_- - 2R_0\|_2/(2a\|h\|_2)`.
``npts`` counts the samples used. A gain near one can coexist with
large waveform error. Check residual energy outside the window
separately. Repeat with different incident pulse durations. An accurate
longitudinal self response or agreement with a radial reference does
not guarantee recovery on SV.

For a nonlinear solver, pass ``one_sided=True`` to also measure the
projection of each signed change relative to the unperturbed result.
``positive_gain`` uses :math:`(R_+ - R_0)/a` and ``negative_gain`` uses
:math:`(R_0 - R_-)/a`. Their mean is ``gain``. Both should be one for
exact recovery. For example, gains of three and minus one also average
to one, although the response to the negative injection has the wrong
sign. Inspect both gains and the even waveform error. A small signed
projection can hide energy orthogonal to the pulse, which can still
contribute after migration. Propagate the signed responses and the
reference pulse on identical paths before interpreting image gains.

To test sensitivity without choosing a conversion time, replay the
same measured pre-P noise segment with opposite signs in a broad
post-P interval. Taper the edges. Keep the original pre-P noise
estimate, source, component rotation, solver settings and sample
clock fixed. Repeat the full solve separately for each sign, including
spike selection. Reusing the original spike locations can force a
linear response and hide instability in sparse support selection.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_perturbation_symmetry

   check = rf_perturbation_symmetry(
       original_rf, plus_noise_rf, minus_noise_rf, window=(10.0, 180.0)
   )

Use three live SV TimeSeries or three SH/SV/L Seismograms on one
P-relative grid. Set the window to match the perturbation and recorded
support. The odd response is half the difference of the perturbed RFs.
The even response is their average minus the baseline. The function
returns their RMS amplitudes and the fraction of total perturbation
energy in the even response. If neither perturbation changes the
output, the fraction is undefined and returned as ``None``.

A linear solver gives a zero even response even when its output is
very noisy. Check both RMS values. A single noise realization cannot
calibrate a rejection threshold or guarantee better imaging. Test
injected amplitude recovery separately on unseen earthquakes.

A longer injected pulse can carry more energy at the same coefficient.
To check whether that changes recovery, construct both probes on the
original sample grid. Include the taper, shifts and all injected arrivals
before taking their norms over the actual analysis samples. For nonzero
short and long probes :math:`s` and :math:`l`, repeat the long injection
with coefficients :math:`\pm a c`, where
:math:`c=\|s\|_2/\|l\|_2`. Keep the deconvolution source fixed.
Pass the positive magnitude ``a * c`` as ``amplitude`` to
``rf_probe_response`` for that pair. Compare its gain to the original
long-probe gain to check amplitude dependence. Multiply that gain by
``c`` to compare the recovered projection with the short probe at equal
input energy. Also compare energy in the shaping passband. Matching total
energy leaves the spectra and the relative timing of the arrivals free
to differ.

For a time-limited source, the last sample needed to observe a full
replica is its end time plus the conversion lag. A source ending at
25 s and a conversion at 34 s therefore require data through 59 s.
An isolated coefficient may still fit inside a shorter analysis window
because the frequency-domain solver uses an effective inverse-filtered
wavelet. Its support check cannot establish that the entire physical
replica was recorded.

Hold the source, noise window, output lag grid and pre-existing data
fixed when testing a longer analysis window. Shift the source into the
full available record before cutting either window. Extending a clipped
probe with zeros can force a compensating spike where its missing echo
would have arrived. Compare the two responses on common lags. Check
``gid_analysis_samples`` and the actual last input sample because rounding
a requested end time can include one extra sample.

Finally compare unperturbed images across disjoint source families and
adjacent background bands. Better pulse recovery alone cannot establish
an improvement in the observed image.


Can one RF distinguish two models?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A common background cancels in a paired injection test. It can still
make an individual RF favor the wrong conversion time. Choose two
physical models before looking at the RF. Compute their signed
responses at the station's slowness with the same output shaping and
sample clock. Keep the window fixed across models, data and controls.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_template_scores

   # observed is an SH/SV/L Seismogram or an SV TimeSeries.
   # Both predictions are P-relative TimeSeries on the observed grid.
   bounds = (predicted_lag - 8.0, predicted_lag + 8.0)
   scores = rf_template_scores(observed, nominal, deeper, window=bounds)
   null = rf_template_scores(crust_only, nominal, deeper, window=bounds)

For observation y and template h, the signed coefficient is their
inner product divided by the energy of h. The explained fraction is
the squared cosine with negative projections set to zero. It measures
shape agreement after fitting a nonnegative amplitude. Contrast is
the second fraction minus the first. Check the coefficients too.
Weak noise can have a large cosine. A silent observation returns zero
fractions and sets ``zero_energy``. A zero template is an error.

A template cosine near +1 means amplitude fitting can make the two
models nearly indistinguishable. Report ties and weak fits separately.
Repeat the full processing on a model without the target interface,
retaining crustal reverberations and representative pre-event noise.
Include uncertainty in the reference velocity, source and pick. Test
errors on held-out events before using any decision threshold.


QC and interpretation
~~~~~~~~~~~~~~~~~~~~~

``QCMetrics`` records ``group_sparse_lambda_requested``,
``group_sparse_lambda_scale``, ``group_sparse_lambda_used``,
``group_sparse_noise_threshold``, ``group_sparse_peak_threshold_empirical``,
``group_sparse_peak_threshold_sigma``,
``group_sparse_use_empirical_noise_threshold``,
``group_sparse_peak_threshold_controlling_term``, and the
``group_sparse_noise_component_*`` requested/used-scale fields,
``group_sparse_active_threshold``, ``group_sparse_active_threshold_scale``,
``group_sparse_active_threshold_quantile``,
``group_sparse_active_threshold_quantile_value``,
``group_sparse_active_threshold_used``, and
``group_sparse_active_groups``.  It also records ``group_sparse_iterations``
and ``group_sparse_converged`` for the proximal solve, plus
``group_sparse_debiased_objective_final`` and
``group_sparse_debiased_fractional_improvement_final`` for the amplitude refit
on the selected support.  These fields let downstream QC distinguish the
regularized solve from the support-reporting and debiased-amplitude layers.

These are not optional display fields.  They are part of the QC subdocument
that should be saved with the deconvolved datum and used by downstream
screening jobs to reject unstable or poorly constrained receiver functions.
When ``deconvolution_type group_sparse`` is active, the group-sparse fields
describe the solve that produced the output.  When another GID method is
active, the ``group_sparse_*`` fields are absent.  The QC document is not a
fixed table; method-specific keys are recorded only when that method or
internal method component actually ran.

``group_sparse_active_groups`` is a count of retained coefficient groups, not a
resolved geologic arrival count.  Validation plots and tests use separate
detection metrics for arrival-level comparisons.

Because this mode uses the NS-GID inverse branch internally, it also records
group-sparse-prefixed inverse QC fields such as
``group_sparse_inverse_gain_max_actual``,
``group_sparse_inverse_noise_amplification``, and
``group_sparse_inverse_effective_bandwidth_fraction``.

The careful benchmark claim is narrow: in the supplied synthetic validation
fixtures, group-sparse solving with the adaptive support rule can improve
sparse-support recovery and false-positive control.  It should not be presented
as universally better than classic greedy GID, including ``adaptive_memory``
penalty runs.  Adaptive-memory GID may still produce a lower final residual
norm or preserve dense close arrivals better.

Validation and QC workflow
--------------------------

The validation tests can write optional figures that are useful for learning
how the deconvolution operators behave on controlled synthetic examples.  These
figures are an audit aid, not a field-data benchmark.  The pytest assertions
remain the source of pass/fail behavior.

Run the optional validation plots
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To write the default diagnostic figures, run:

.. code-block:: bash

   python -m pytest \
       python/tests/algorithms/test_decon_algorithm_validation.py \
       --decon-validation-plots \
       --decon-validation-plot-dir /tmp/mspass-decon-validation-plots

Use ``--decon-validation-noise-scale`` when you want extra stress plots at a
different synthetic noise amplitude:

.. code-block:: bash

   python -m pytest \
       python/tests/algorithms/test_decon_algorithm_validation.py \
       --decon-validation-plots \
       --decon-validation-plot-dir /tmp/mspass-decon-validation-plots-noise-003 \
       --decon-validation-noise-scale 0.03

``--decon-validation-noise-scale`` is the Gaussian noise amplitude before the
synthetic coloring filter.  It is not an SNR value and it is not a percent-noise
setting.  Changing it changes the optional figures used for visual inspection;
the core numerical checks still use fixed reproducible validation cases.

What the figures show
~~~~~~~~~~~~~~~~~~~~~

* ``complex_colored_validation_wavelet.png`` shows the notched source wavelet,
  the noisy convolved three-component data, and the known sparse impulse
  response used as synthetic truth.
* ``complex_colored_scalar_methods.png`` and
  ``scalar_noise_<scale>_stress_spike_results.png`` compare scalar and CNR
  receiver-function outputs.  These traces are shaped receiver functions, not
  sparse impulse responses.
* ``TimeDomainGIDDecon_*`` and ``FrequencyDomainGIDDecon_*`` overlays compare
  GID outputs for the time-domain and frequency-domain engines.  Files ending
  in ``_sparse_results.png`` show raw sparse impulse responses from
  ``sparse_output`` and are the most direct visual comparison to the known
  sparse truth.
* ``external_wavelet_all_methods.png`` compares methods when a prepared
  external wavelet is supplied.  The companion
  ``external_wavelet_all_methods_display_filtered.png`` applies a common
  plotting-only display filter; that filter is not part of the algorithms or
  the pass/fail assertions.

Reading noise-scale plots
~~~~~~~~~~~~~~~~~~~~~~~~~

Start with the setup figure.  The data panel is normalized for display, so use
the noise-scale label, pre-event RMS, signal RMS, and waveform shape together.
A larger noise scale should make pre-event and inter-arrival fluctuations more
visible, but it should not be read as a calibrated prediction of field-data
performance.

If a high-noise diagnostic run marks a method as failed or omits that method's
output trace, treat that as stress-run context.  It is a reason to inspect the
matching QC metadata, not by itself a benchmark result.

Reading sparse-support plots
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For GID methods, compare the raw sparse plots to the true impulse response.  The
main questions are whether expected arrivals are present near the correct lag,
whether signs are plausible, and whether the result contains many extra
isolated or clustered spikes.

For ``group_sparse`` labels, ``lam`` is the regularization value used, ``thr``
is the support threshold used after the solve, ``k`` is the number of retained
coefficient groups, one three-component lag group per lag sample, and ``it`` is
the number of proximal iterations.  ``k`` is not automatically a geologic
arrival count.

Reading penalty comparison plots
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The penalty comparison figures should be read as a three-part diagnostic:

* The shaped-result plot shows the receiver-function traces users would
  normally inspect.
* The sparse-result plot shows how each penalty changed the accepted sparse
  support.
* The lag-weight plot shows the final penalty state.  Values near 1.0 are
  effectively unpenalized; lower values mark lag neighborhoods that were
  downweighted after earlier accepted spikes.

The labels report the penalty function, scale factor, effective width, and, for
``adaptive_memory``, the last confidence and decay values.  These plots can show
whether a penalty reduced repeated picking near the same arrival, but they
should not be summarized as one penalty universally beating another.  Prefer
wording such as "in this synthetic stress case" or "for this configured noise
level."

Inspecting QC metadata after deconvolution
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

After running deconvolution, inspect the QC subdocument saved on the output
datum.  ``RFdecon`` uses ``RFdecon_properties`` by default.  The direct GID
wrappers use ``TimeDomainGIDDecon_properties`` and
``FrequencyDomainGIDDecon_properties`` by default.  If you set a custom
``QCdocument_key`` or ``QCdata_key``, inspect that key instead.

Useful first-pass fields are:

* ``decon_operator`` and ``decon_processed`` confirm which engine ran and
  whether it processed the datum.
* ``decon_window_start``, ``decon_window_end``, ``noise_window_start``, and
  ``noise_window_end`` confirm that the analysis and noise windows match the
  intended workflow.
* ``residual_rms_final_fraction`` and ``residual_rms_reduction_fraction`` are
  within-configuration fit metrics: final/initial residual RMS and its
  complement.  Compare them across records only when the method, leaf
  operator, analysis window, preprocessing, and output shaping are the same.
  Different leaf bandwidths and inverse domains make them unsuitable as a
  standalone cross-algorithm ranking.  Smaller final fraction is a larger fit
  reduction, but is not automatically better if the sparse support becomes
  physically implausible.
  Consult ``residual_rms_fraction_valid`` first: an unprocessed result or a
  zero initial residual has undefined fractional metrics (stored as NaN), not
  a perfect fit.  ``residual_rms_initial`` and ``residual_rms_final`` normalize
  only for analysis-window length and therefore retain amplitude units.
  ``residual_energy_final_fraction`` and
  ``residual_energy_reduction_fraction`` are respectively the square of the
  RMS fraction and one minus that square; use them when a policy needs energy,
  rather than amplitude, reduction.
  ``residual_L2_initial`` and ``residual_L2_final`` remain legacy raw norms for
  within-record debugging only.
* ``gid_converged``, ``gid_stop_reason``, ``gid_iterations``, and
  ``gid_number_spikes`` summarize the GID iteration outcome.
* ``gid_penalty_function``, ``gid_penalty_effective_width``,
  ``lag_weight_L2_final``, and the ``gid_penalty_*`` adaptive-memory fields
  explain how the lag-weight penalty affected candidate selection.  These
  fields are present for greedy GID modes, not for
  ``deconvolution_type group_sparse``.
* ``group_sparse_enabled``, ``group_sparse_converged``,
  ``group_sparse_iterations``, ``group_sparse_lambda_used``,
  ``group_sparse_active_threshold_used``, ``group_sparse_active_groups``,
  ``group_sparse_objective_initial``, and ``group_sparse_objective_final``
  summarize the regularized group-sparse solve and the exported sparse support
  decision.  ``group_sparse_objective_final`` is the solver's final regularized
  objective after thresholding the proximal solution.  The amplitude refit is
  reported separately as ``group_sparse_debiased_objective_final`` and
  ``group_sparse_debiased_fractional_improvement_final`` because it is the same
  regularized objective evaluated after the debiased amplitude update on the
  selected support.  These fields are present only for
  ``deconvolution_type group_sparse``.
* ``group_sparse_proximal_objective`` and ``group_sparse_relative_duality_gap``
  describe the last proximal iterate **before** support thresholding or
  amplitude refitting. Both time- and frequency-domain GID report these
  fields for group-sparse solves. Frequency-domain QC records
  ``group_sparse_solver`` and ``group_sparse_stopping_policy``.
  A small change between ISTA iterations can coincide with a large gap.

  For data :math:`y`, kernel matrix :math:`K`, and coefficient groups
  :math:`x_j`, set :math:`r=y-Kx`. The primal objective is
  :math:`P=\|r\|_2^2/2+\lambda\sum_j\|x_j\|_2`. The diagnostic maximizes
  :math:`D=y^T u-\|u\|_2^2/2` along :math:`u=c r` subject to
  :math:`\max_j\|K_j^T u\|_2\leq\lambda` on the valid lag columns.
  The reported gap :math:`(P-D)/P` bounds the possible fractional
  reduction of the objective, up to roundoff. A zero objective gives a
  zero gap. A large bound can be loose. Even a small bound cannot
  establish unique spike locations or reliable recovery of a weak
  phase. For lag weights :math:`s_j`, use :math:`\lambda s_j`
  in each group's penalty and feasibility bound. Compare the shaped
  waveforms and their independent images as well.

* ``ns_gid_gain_max_actual``, ``ns_gid_noise_amplification``, and
  ``ns_gid_effective_bandwidth_fraction`` help audit inverse-operator stability
  for ``deconvolution_type ns_gid``.
* For ``ns_gid``, ``ns_gid_last_selected_candidate_lag_samples``,
  ``ns_gid_last_selected_candidate_lag_weight``, and
  ``ns_gid_last_selected_candidate_weighted_amplitude`` describe the candidate
  selected after applying the lag penalty.  The ``ns_gid_max_raw_candidate_*``
  and ``ns_gid_last_scan_raw_significant_candidate_remaining`` fields describe
  the final iteration scan before amplitude refitting, not necessarily the
  terminal residual.  The ``ns_gid_final_scan_*`` fields distinguish the
  off-support raw maximum from the penalized ordered trial list and expose
  ``significant_candidate_count``, the best trial, and whether an off-support
  candidate clears both the significance and strict fractional-improvement
  gates.  Existing-support amplitude is reported separately, so an unstable
  ridge refit cannot be hidden by excluding that support from candidate
  insertion.  ``ns_gid_provisional_stop_reason_before_final_refit`` preserves
  the pre-refit decision; ``ns_gid_stop_reason`` is reclassified from the
  final residual or resumes the bounded iteration.  Iteration-trace stop
  conditions remain historical and are not overwritten by that audit.
  ``ns_gid_noise_samples_at_or_above_peak_threshold`` and
  ``ns_gid_initial_stationary_null_expected_noise_exceedances`` are an
  initial stationary-null plug-in estimate, not a terminal QC metric.  The
  latter is the observed noise exceedance rate multiplied by
  ``ns_gid_initial_stationary_null_search_lag_count`` (the actual initial
  positive-weight, complete-kernel search lags), not by the full analysis
  window length.  These are tuning diagnostics, not hard QC cutoffs.
* ``group_sparse_inverse_gain_max_actual``,
  ``group_sparse_inverse_noise_amplification``, and
  ``group_sparse_inverse_effective_bandwidth_fraction`` help audit the NS-GID
  inverse branch used internally by ``deconvolution_type group_sparse``.  These
  fields are absent for other GID modes.

.. _rf-event-workflow:

From a database event to receiver functions
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For a first mantle-transition-zone (MTZ) image, use frequency-domain
group-sparse GID and each station's own longitudinal waveform. Start
with the matched preset below before adding array constraints or changing
the input bandwidth. Use NS-GID on the same records, windows, and
shaping as a comparison. Group sparse estimates the three components
together at all lags; NS-GID selects significant lag groups one at a time.

Matched preprocessing for transition-zone receiver functions
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Prepare one native ``SeismogramEnsemble`` per earthquake, with a single
processing version and one member per station. The input below assumes
full instrument-response removal to velocity, SH/SV/L components in that
order, and direct P at time zero. For UTC records with a per-station P
pick stored as epoch seconds, add ``arrival_key="Ptime"`` or use your pick's
metadata key. Supply ``source_id``, ``net`` and ``sta`` metadata; use
``event_key`` and ``station_keys`` for a different schema.

.. code-block:: python

   from mspasspy.algorithms.rf_event import RFdecon_event
   from mspasspy.algorithms.rf_quality import select_receiver_functions

   result = RFdecon_event(
       event, method="group_sparse", source="local", min_p_snr=3.0,
   )
   print(result["status"], len(result["indices"]), result["rejected"])
   selected = select_receiver_functions(result["ensemble"])

With no custom processor, these settings select ``mtz_group_sparse_matched``.
Changing only ``method="ns_gid"`` selects ``mtz_ns_gid_matched``.
When ``method`` is omitted, NS-GID remains the default; a screening
option is still required.

.. list-table::
   :header-rows: 1

   * - Setting
     - Matched MTZ starting point
   * - Sampling
     - 20 Hz (0.05 s)
   * - Data and source-wavelet windows
     - P−30 to P+120 s, with a linear detrend and 5% cosine taper at each end
   * - Noise window
     - P−200 to P−30.05 s, processed separately from the signal
   * - Reference waveform
     - Each station's own L component
   * - Additional solver bandpass
     - None; keep the prefilter used for instrument-response removal
   * - Output shaping
     - 0.125 Hz peak Ricker wavelet
   * - Group-sparse solve
     - ISTA, noise-scaled regularization, penalized output

The station's L waveform is the effective incident signal at that
receiver, including its path and local response. An array stack can
suppress station-dependent phase as well as noise. Use the local
wavelet as the baseline when testing array or pseudostation estimates.
The output Ricker shapes the recovered coefficients; it does not set
the input passband. Start without another filter so the fit can use
timing information outside the final image band.

Keep samples through all three windows, with extra margin for response
removal, anti-alias filtering and off-grid P picks. ``min_p_snr=3.0`` is
a starting cutoff on the longitudinal P-to-noise **RMS amplitude
ratio**; it does not screen the strength of later SV conversions. The
event screen removes dead and duplicate records, gaps, invalid clocks,
insufficient coverage and weak P arrivals. By default fewer than three
usable stations cannot form an event result.

Result indices and QC
"""""""""""""""""""""

``RFdecon_event`` returns a dictionary. Use ``result["ensemble"]`` for
the three-component RFs, ``result["indices"]`` to map them to original
members, and ``result["rejected"]`` for rejected indices and reasons.
Retain these diagnostics even for a dead output ensemble. Inspect the
station records under ``result["diagnostics"]["stations"]`` and the
solver metadata ``RFdecon_properties`` on each live RF. The input
ensemble stays unchanged.

``select_receiver_functions`` returns annotated copies. It checks the
direct-P lag and L energy concentration, pre-P SV leakage and available
fit and convergence diagnostics. The default keeps only ``accept``.
Use ``include=("accept", "review")`` to retain records that need a
visual check. Use ``include=("accept", "review", "reject")`` to keep a
complete annotated audit of the RF ensemble. Neither setting restores
members rejected before deconvolution.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_quality

   reviews = select_receiver_functions(result["ensemble"], include=("review",))
   for rf in reviews.member:
       report = rf_quality(rf)
       print(rf["net"], rf["sta"], report["reasons"], report["metrics"])

Check ``gid_stop_reason``, and for group sparse check
``group_sparse_converged``, ``group_sparse_lambda_used`` and
``group_sparse_active_groups``. A live trace can have reached its
iteration limit; a spike count is not a count of resolved phases.
Compare P alignment, polarity and later converted arrivals on common
lag support, using the same Ricker and component convention. For
images, compare independent event families or incident directions
before choosing a processing treatment.

The low-level ``FrequencyDomainGIDRFDecon`` wrapper normally saves
``FrequencyDomainGIDDecon_properties``; pass that as
``solver_qc_key`` when screening its output. Its generic
``FrequencyDomainGIDDecon.pf`` uses a short P−5 to P+20 s source
window and is not the matched MTZ preset. Use the event API above
rather than extending one parameter of the short example.

Verify the instrument response before rotating
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For raw counts, check gaps and repeated/clipped samples with
``audit_rf_input`` before any filtering, response removal or rotation.
Preserve the input indices and check the original samples for records
flagged for review. Gain correction alone does not remove the
frequency-dependent response.

You can pass an ObsPy StationXML inventory directly to the event
workflow. Supply SEED network, station and location identifiers,
``channels`` in stored row order or a uniquely matchable native
orientation matrix, station back azimuth in degrees as
``back_azimuth``, and incident slowness in s/km as ``p_s_km``.
The matched response epoch must cover the full record. The workflow
removes the response to velocity, rotates to SH/SV/L and anti-aliases
before downsampling. Leave enough raw samples around the processing
interval for these operations. If a collection was already gain
corrected, start from the original counts to avoid applying sensitivity
twice.

.. code-block:: python

   from obspy import read_inventory

   result = RFdecon_event(
       raw_event,
       method="group_sparse",
       source="local",
       inventory=read_inventory("stations.xml"),
       arrival_key="Ptime",
       min_p_snr=3.0,
   )

Pass ``response_options`` to change the response-prefilter corners,
surface velocities or metadata keys. Leave ``inventory`` out if the
input has already been fully corrected and rotated to SH/SV/L.

Process calibrated events with Dask
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use one database query per earthquake and per processing version.
Normalize the station and event metadata before screening if your
schema stores it separately. A row lost on database read is not
represented in the event's returned indices. Preserve read and RF
diagnostics if you need to reconcile record counts.

In this example, ``mspass_client`` and ``source_ids`` are your connected
MsPASS client and a bounded batch of MongoDB event identifiers. The
records are calibrated UTC SH/SV/L traces with a station-specific
``Ptime``. For already P-relative traces, omit ``arrival_key``.

.. code-block:: python

   from distributed import wait
   from mspasspy.algorithms.rf_event import RFdecon_event
   from mspasspy.algorithms.rf_quality import select_receiver_functions
   from mspasspy.io.distributed import read_distributed_data, write_distributed_data

   def deconvolve(event):
       return RFdecon_event(
           event, method="group_sparse", source="local",
           arrival_key="Ptime", min_p_snr=3.0,
       )

   def summarize(result):
       return {
           "status": result["status"],
           "n_solved": len(result["indices"]),
           "rejected": result["rejected"],
       }

   def select(result):
       return select_receiver_functions(result["ensemble"])

   client = mspass_client.get_scheduler()
   db = mspass_client.get_database()
   events = read_distributed_data(
       [{"source_id": key, "data_tag": "fst"} for key in source_ids],
       db, collection="wf_Seismogram", scheduler="dask",
       sort_clause=[("net", 1), ("sta", 1)],
   )
   solved = client.persist(events.map(deconvolve))
   wait(solved)
   reports = client.compute(solved.map(summarize)).result()
   live_rfs = solved.map(select).filter(lambda event: event.live)
   write_distributed_data(
       live_rfs, db, collection="wf_Seismogram", data_are_atomic=False,
       storage_mode="gridfs", data_tag="rf_group_sparse_001", dask_client=client,
   )

Use a fresh output tag per processing run. Keep each batch small
enough for its solved ensembles to fit in worker memory. If you test
cross-event weighting, choose independent validation folds before
building each bounded batch of events and its ray tables.

Estimate an event source window
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Inspect the local L before shortening the source window or extending it
for a large earthquake. Later direct-P energy can be missed by the
short window; extending it may also include PP, path or receiver coda.
Keep the noise and output shaping fixed while comparing source windows.
The analysis window separately controls which conversions and shifted
source samples are recorded, so it may need to be longer than the
source window.

``estimate_rf_source_duration`` proposes a ``(-5, end)`` source window
from post-P L energy in a set of screened stations. Treat it as a
diagnostic, not a phase pick or automatic window change. To compare
the recommendation with the matched baseline while keeping the data
window fixed, set **both** wavelet endpoints in the native parameter
overrides.

.. code-block:: python

   from mspasspy.algorithms.rf_event import estimate_rf_source_duration

   estimate = estimate_rf_source_duration(event, min_p_snr=3.0)
   if estimate["status"] == "ok":
       start, end = estimate["window"]
       shorter_source = RFdecon_event(
           event, method="group_sparse", source="local", min_p_snr=3.0,
           gid_options={"gid_parameters": {
               "wavelet_window_start": start,
               "wavelet_window_end": end,
           }},
       )

For UTC input, pass the same ``arrival_key`` to both calls. If you
also provide ``wavelet_window`` or ``data_window`` to ``RFdecon_event``,
they must agree with the native GID windows. A custom engine or
parameter file uses legacy preparation by default unless it identifies
a named matched preset or you request ``preprocessing="matched"``.

For a source ending at 25 s and a conversion at +34 s, observing the
complete shifted source requires samples through +59 s. The station
diagnostic ``full_source_lag_range_s`` describes this physical coverage,
while ``gid_resolution_valid_lag_*_time`` describes where the solver's
complete effective kernel fits. These are different checks. A shaped
RF sample can exist outside either interval; keep the support
diagnostics with the results.

Effective passband for local-source GID
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Keep the matched input unfiltered for the baseline. To test input
conditioning, use a fixed zero-phase ``bandpass=(low_hz, high_hz)``
or an ``effective_band`` selected from L and pre-P noise, not both.
The latter fixes each trace's chosen band before the solver runs and
records ``RF_effective_band`` with its result. For example:

.. code-block:: python

   filtered = RFdecon_event(
       event, method="group_sparse", source="local", min_p_snr=3.0,
       effective_band=dict(
           limits_hz=(0.04, 0.30),
           signal_window=(-8.0, 24.0),
           min_power_snr=3.0,
       ),
   )

Choose the search band and signal interval for your waveform sampling
and expected pulse duration. The signal interval must include P and
fit inside the source window, with a preceding noise interval long
enough to measure power. The cutoffs condition SH, SV, L and noise
together. Matched preprocessing filters the pre-P noise on a separate
prefix to avoid including signal at P. The RF shaping wavelet remains
independent of this choice.

Checking direct P in two frequency bands
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For a separate target-band and timing-band screen, supply a
``PDetectionConfig`` **instead of** ``min_p_snr``. For example:

.. code-block:: python

   from mspasspy.algorithms.rf_p_detection import PDetectionConfig

   detector = PDetectionConfig(
       target_band=(0.05, 0.25), timing_band=(0.5, 3.0), min_ratio=2.0,
   )
   screened = RFdecon_event(
       event, method="group_sparse", source="local", p_detection=detector,
   )

Both bands passing yields ``accept``; one passing yields ``review``.
The reports by original input index are under
``screened["diagnostics"]["p_detection"]``. The example bands are not
MTZ inversion filters. Choose them for your source and acquisition,
and inspect which stations and regions the screen removes.

Retry stations that reach an iteration limit
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For frequency-domain NS-GID or group sparse, use
``retry_max_iterations`` to rerun a station once on the same input after
an iteration-limit stop. Set this larger than the configured limit.
For the matched group-sparse preset the first limit is 800. For
example, set ``retry_max_iterations=1600`` for a targeted check.
Inspect ``result["diagnostics"]["retried_indices"]`` and each retried
station's ``initial_qc`` and final QC. A second limit still calls for
review. For group sparse, use the optional gap-checked FISTA solve in
`Model and solver`_ when optimization accuracy, rather than just the
iteration budget, is the question.

Render different output pulses from one solve
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Pass ``gid_output="spikes"`` to return the signed native coefficients
instead of a shaped RF. This preserves the native P-relative lag grid,
input indices, fallback and QC metadata. Use it to compare display or
migration wavelets without solving again:

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_fresnel_event import shape_spikes

   spikes = RFdecon_event(
       event, method="group_sparse", source="local", min_p_snr=3.0,
       gid_output="spikes",
   )
   for trace in spikes["ensemble"].member:
       t = trace.t0 + trace.dt * np.arange(trace.npts)
       sv = np.asarray(trace.data)[1]
       variants = {
           f: shape_spikes(sv, t, trace.dt, trace.t0, trace.npts, frequency=f)
           for f in (0.09, 0.125, 0.18)
       }

A sharper Ricker is a different rendering of the same fitted
coefficients. Compare lag support and repeatability rather than using
output width alone as a resolution measure. To compare two archives,
match the clocks, polarities, input component and shaping conventions
as described in `Comparing a radial RF with a free-surface RF`_ and
`Matching Gaussian and Ricker output wavelets`_.

Automatic screening of receiver functions
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use the event QC above before stacking or migration. For custom
thresholds or a standalone trace, see
:class:`~mspasspy.algorithms.rf_quality.RFQualityConfig` and
:func:`~mspasspy.algorithms.rf_quality.rf_quality`. For a NumPy array
with a known P-relative origin and sample interval, use
:func:`~mspasspy.algorithms.rf_quality.score_rf`. If you need to compare
the effects of solver settings, use the same station set and the same
analysis and shaping parameters. The post-deconvolution checks are for
three-component SH/SV/L RFs, not a scalar SV array result.

For pre-migration spot checks, inspect both the P-window peak and the
largest L sample over the whole RF. A strong later packet outside the
source window can produce high L amplitude after P. If using groups
of events to assess depth, keep entire source families together and
compare signed phases without fitting per-trace time shifts.

Optional stability check with repeated solves
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Repeat a borderline solve with disjoint noise segments, keeping the
same input waveform, source, RF clock and solver settings. Pair the
verified same-grid SV samples with
:func:`~mspasspy.algorithms.rf_quality.rf_stability` or pass
``replicates=(sv_a, sv_b)`` to ``rf_quality``. A large normalized
difference marks the trace for review even when each solve is live.

Testing crustal phase predictions across events
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For crustal H–κ checks, use a radial ``TimeSeries`` or a T/R/Z
``Seismogram`` and receiver P slowness in seconds per kilometer.
:func:`~mspasspy.algorithms.rf_quality.rf_hk_phase_scores` evaluates
Ps and the crustal multiples. Use
:func:`~mspasspy.algorithms.rf_quality.rf_hk_station_stack` to
average multiple observations within each independent family before
stacking, and test a separate family with ``exclude_family``. SV/L RFs
use a different polarization convention. Keep this crustal check
separate from selection for MTZ imaging.

Comparing receiver functions with an external reference
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Compare signed samples on the same P-relative lag grid and common
supported window. The UTC picks alone do not determine an alignment
shift between archived RFs. Match the source and target component
conventions and effective shaping before comparing later arrivals.
Inspect zero padding near the ends before filtering a record.

Interpreting overlapping conversions
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Two band-limited arrivals can interfere and shift a peak even when
both travel times are correct. Use the unshaped GID coefficients for
comparison at a common output pulse. For an archived spectral RF with
a *known* transfer function, another option is to fit a signed
impulse train convolved with its original resolution pulse. Supply
that pulse on the original lag grid to
:func:`~mspasspy.algorithms.rf_array_decon.array_deconvolution`.
Include the original stabilization, filtering and phase conventions
in the forward operator. Check the signed residual and test
resolution with a matched flat-layer reference rather than shifting
the observed peak.

.. _rf-event-advanced:

Optional array and cross-event workflows
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Apply these options only after the local RFs and their image support
have passed QC. Compare one change at a time against the local
baseline on identical stations, time support and migration geometry.
For paired decisions, keep future validation events independent
of both the source estimation and the parameter selection.

Estimating a P source wavelet from an array
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use ``source="robust"`` or ``source="consensus"`` in ``RFdecon_event``
to test cross-fitted L predictions built from other station groups.
Consensus requires five occupied station folds. For a stand-alone
source comparison, use
:func:`~mspasspy.algorithms.rf_array_wavelet.estimate_array_wavelets`
to compare local, arithmetic-mean, shared-template and robust
predictions. Keep physical station identities together in fold
assignments; keep the original P-relative sample phase when returning
a prediction as a ``TimeSeries``. Exclude local fallbacks from measures
of held-out source prediction.

Checking the beam with disjoint station groups
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

:func:`~mspasspy.algorithms.rf_array_wavelet.estimate_array_wavelet_consensus`
compares held-station predictions from pairs of the remaining
station groups. Keep all records from a station in one fold. The
held station's early P sets gain and timing, so inspect later
waveform agreement independently from the aligned direct pulse.

Cross-fitted incident waves and three-dimensional moveout
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use ``source="incident"`` to predict direct P and early coda from other
stations using their locations. Supply east/north coordinates in km
in ``rf_xy_km`` metadata or set
``wavelet_options["coordinates_key"]``. For an independent direct-P
prediction supply P-relative times through
``wavelet_options["travel_time_key"]``. Check
``result["diagnostics"]["wavelet"]`` for support and estimated lags.
An unsupported station is rejected unless
``wavelet_options={"unsupported": "local"}`` requests fallback. Do
not apply the estimated incident lag a second time to the output RF.

Joint array deconvolution for a single event
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For a different scientific question, ``method="array"`` jointly fits
the event's SV waveforms at shared conversion coordinates. Supply a
per-station strictly increasing vector of P-relative Ps delays on
the same trial-depth grid. Give its metadata name or a station-keyed
:class:`~mspasspy.algorithms.rf_ps.PsRayTable` as
``comparison_times_key``. The ray table is callable and can be built
from a layered or supported 3-D model. For example:

.. code-block:: python

   joint = RFdecon_event(
       event, method="array", source="local",
       comparison_times_key="Ps_times", min_p_snr=3.0,
   )

This returns unshaped **scalar SV** in a ``TimeSeriesEnsemble``. Its
three-component counterpart is the station-wise GID call. Inspect
``joint["diagnostics"]["array_indices"]`` before pairing results with
the starting geometry. GID settings do not apply to ``method="array"``.
Alternatives for one event
^^^^^^^^^^^^^^^^^^^^^^^^^^

Use :func:`~mspasspy.algorithms.rf_array_subspace.array_subspace_deconvolution`
for a smooth comparison with an independently chosen station-by-mode
basis, or
:func:`~mspasspy.algorithms.rf_array_spectral.array_spectral_deconvolution`
to fit in a common modeled lag coordinate. For a station holdout,
predict its SV using other stations' SV and the target's direct
wavelet, withholding the target SV and noise from the fit.

Selecting spikes across earthquakes with local L wavelets
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

:func:`~mspasspy.algorithms.rf_fresnel_event.RFdecon_fresnel_events`
uses one ray table per preprocessed event to estimate signed
conversion support on its trial grid. Each receiver keeps its own L.
Choose common increasing trial depths and compare with the local
solution. This grid solve omits arrivals outside the trial interval,
including direct P if the grid starts at mantle depths. Use the next
workflow to keep all native lags instead.

Spatial regularization on the native lag grid
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use ``RFdecon_group_sparse_events`` to compare the local group-sparse
fit with a weighted fit on the same three-component dictionary. Give
the function one station-keyed ``PsRayTable`` per event, on the same
depth axis and in the same event order. Local L and the original
clocks are retained. Dask tasks can process bounded batches of events
and tables.

.. code-block:: python

   from mspasspy.algorithms.rf_fresnel_event import RFdecon_group_sparse_events

   def solve_tile(batch):
       events, tables, directions, families, splits = zip(*batch)
       return RFdecon_group_sparse_events(
           events, tables, min_p_snr=3.0,
           spatial_options={
               "directions": directions,
               "source_families": families,
               "splits": splits,
               "bands": ((0.064, 0.085), (0.085, 0.12)),
               "min_events": 2,
               "coherence_strength": 0.5,
           },
       )

   fits = batches.map(solve_tile)  # One bounded batch per Dask bag element.

A donor must be in the same split and a different source family and
direction when those labels are supplied. Support is signed,
frequency-dependent and limited to each station's valid lags. Set
``coherence_strength=0`` for the local control. Compare each result's ``ensembles`` and ``local_ensembles`` on the original
``indices``. Inspect ``RF_spatial_group_sparse`` for native status and
fallback. For a resampled reflectivity solve on a trial grid rather
than on the native lag grid, see
:func:`~mspasspy.algorithms.rf_fresnel_event.RFdecon_fresnel_events`.

Enable joint pre-P SH/SV noise weighting, locally or within a spatial
comparison, with
``gid_options={"gid_parameters": {"group_sparse_noise_covariance": True}}``.
It requires frequency-domain penalized group-sparse output, as used in
the matched preset. The same covariance is used for the local control
and weighted fit. Inspect ``group_sparse_noise_covariance_applied``
and ``group_sparse_noise_covariance_segments`` before comparing.

Separating P-synchronous energy from receiver conversions
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use ``coda_options`` instead of ``spatial_options`` in
``RFdecon_group_sparse_events`` to combine cross-event conversion
evidence with distant same-event witnesses. Supply ``directions``,
``source_families`` and ``splits`` in ensemble order. The method uses
each witness's local L; overlapping predicted Ps and synchronous
arrivals cannot separate the two effects. Use
``coda_options["return_spike_bands"]=True`` with ``gid_output="spikes"``
to inspect the observed votes and support at fitted lags.

Within-event wavefield refinement for group sparse
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To test a moving contribution in SV, pass ``joint_options={}`` to
``RFdecon_group_sparse_events``. For the within-event fit alone, a ray
table is not needed:

.. code-block:: python

   candidate = RFdecon_group_sparse_events(
       [event], joint_options={}, gid_output="spikes", min_p_snr=3.0,
   )
   wavefield = candidate["diagnostics"]["wavefield"][0]

Supply station ``site_lat`` and ``site_lon`` (or ``lat`` and ``lon``),
or pass an east/north km array per original ensemble in
``joint_options["coordinates_km"]``. The fit updates only SV, keeping
local SH and L. Stations or events without usable geometry or moveout
keep the preceding RF. Read the fit status, original indices and
spectral slopes in ``wavefield``. Apparent moveout can come from a
dipping receiver interface as well as a path contribution.

Signed spatial support for native NS-GID
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``RFdecon_ns_gid_events`` supplies signed candidate lags to the native
NS-GID search without replacing the receiver's L waveform. Provide
one event, ray table, direction, source family, image split and donor
map per item. Construct donor maps from independent local
group-sparse unshaped results:

.. code-block:: python

   from mspasspy.algorithms.rf_fresnel_event import RFdecon_ns_gid_events

   donor_spikes = []
   for event in events:
       fit = RFdecon_event(
           event, method="group_sparse", source="local",
           gid_output="spikes", min_p_snr=3.0,
       )
       donor_spikes.append(dict(zip(fit["indices"], fit["ensemble"].member)))

   candidate = RFdecon_ns_gid_events(
       events, tables, directions=directions, source_families=families,
       splits=splits, donor_spikes=donor_spikes, min_p_snr=3.0,
   )

Use the same 20 Hz sampling and P-relative windows for the donor and
target fits. For UTC data supply the same ``arrival_key`` here and in
the donor call. Candidates must pass signed SV and measured residual
checks. Compare ``ensembles`` with ``local_ensembles`` on the reported
``indices``. Use ``RF_spatial_ns_gid`` and the native QC to identify
admitted spikes and fallbacks.

Signed sensitivity kernels
^^^^^^^^^^^^^^^^^^^^^^^^^^

``RFdecon_group_sparse_events`` can use physical derivatives as
``spatial_options["sensitivity_kernel"]`` or independently modeled
predictions as ``spatial_options["model_prediction"]``, but not both.
Use :class:`~mspasspy.algorithms.rf_sensitivity.SensitivityKernelTile`
for signed innovations and measurement Jacobians or
:class:`~mspasspy.algorithms.rf_sensitivity.HeldOutRFModel` for
predictions whose training events exclude every target event. Match
the original trace order and the ray-table depths, bands, units and
P-relative timing. These inputs adjust penalties; they do not replace
observed traces. The model or kernel reference should be fixed
independently of the observations being assessed.

:class:`~mspasspy.algorithms.rf_kernel_measurement.RFKernelMeasurement`
maps two-component wavefields to RF measurements with a fixed
stabilization level. Use the same measurement for the reference,
observations and tangents before comparing innovations. For native
regional DGRtm velocity in ``(time, station, up/east/north)`` order, use
:class:`~mspasspy.algorithms.rf_dgrtm.DGRtmRFMeasurement` for the
RF objective and receiver transpose. Keep the exact deck station
order and clock. If the input was rotated or resampled before the
measurement, reverse that map with its transpose before sending the
dual to the native solver. Use
:class:`~mspasspy.algorithms.rf_dgrtm.DGRtmRelativePDelay` for a separate
direct-P relative timing term, with the full centering set in one
event partition.

Array weights for a single-event receiver-function gather
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``rf_array_weights`` is an optional **post-deconvolution** weight
calculation; it does not estimate a source wavelet or change RF
samples. Start with a screened single-event gather on a common
component, sample interval, shaping and polarity. The example assumes
at least one retained station and equal sample counts. Pass full SV
traces with station location and the recorded P-relative starts:

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import rf_array_weights

   rows = list(selected.member)
   weights = rf_array_weights(
       np.stack([np.asarray(row.data)[1] for row in rows]),
       [row.dt for row in rows], [row.t0 for row in rows],
       [row["site_lat"] for row in rows], [row["site_lon"] for row in rows],
   )

The default coherence window is +30 to +100 s. Use
``RFArrayWeightConfig(window=(start, end))`` to change it or pass
``comparison_times`` in matching station and depth order for moveout-aware
support. Check ``coda_valid`` as well as ``valid``, station leverage,
coverage and effective fold. A station with incomplete coda receives
a neutral coherence factor. Use
:func:`~mspasspy.algorithms.rf_array_weights.combine_aperture_weights`
to normalize the weighted and unweighted migration controls. Apply
the same retained-station mask to both before normalizing.

Testing a stack against noise
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Select weights on independent events or station groups to avoid
amplifying chance agreement with the same samples that go into the
stack. Include a uniform-weight comparison on the common supported
footprint and replay independent pre-P noise with the same migration
operator. Useful diagnostics include
:func:`~mspasspy.algorithms.rf_event.rf_event_precision` for
transverse-power based event precision,
:func:`~mspasspy.algorithms.rf_array_weights.rf_moveout_resolution`
for modeled delay separation and
:func:`~mspasspy.algorithms.rf_array_weights.rf_migration_noise_weights`
for a normalized migration-noise comparison. Preserve the support
mask so missing image cells are not interpreted as zero signal.

Event spikes with frequency attributes
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

:func:`~mspasspy.algorithms.rf_spikes.RFdecon_spikes` fits common lag
support and band-dependent coefficients on a calibrated P-relative
event. Use ``return_spectra=True`` for the fitted spectral attributes
and :func:`~mspasspy.algorithms.rf_spikes.spike_band_rf` to render a
band on the common output clock. This is a separate optional solver;
the shaped local GID result above is the default workflow. Compare it
with that result using the same stations and output shaping before
using band attributes in migration.

For a station-pair power analysis, use
:func:`~mspasspy.algorithms.rf_spike_power.spike_power` and
:func:`~mspasspy.algorithms.rf_spike_power.fit_spike_power` with
independently predicted lags and conversion-point coordinates
in original member order. Keep propagation and noise references
independent of the target observations when comparing fitted widths.


Implementation and compatibility notes
--------------------------------------

The C++/pybind multitaper classes are still registered as
``MultiTaperXcorDecon`` and ``MultiTaperSpecDivDecon`` for ABI and pickle
compatibility.  ``MultiTaperPowerXcorDecon`` and
``MultiTaperPowerSpecDivDecon`` are Python-level class aliases to those
classes, not distinct runtime types.  The old RF processor algorithm names
``MultiTaperXcor`` and ``MultiTaperSpecDiv`` remain available as deprecated
compatibility aliases for the power-stabilized operators.

``MultiTaperSpecDivDecon`` still exposes legacy ``all_inverse_wavelets``,
``all_rfestimates``, and ``all_actual_outputs`` methods.  In the current
implementation those compatibility methods normally contain one combined
multitaper estimate rather than one independent product per taper.

Parameter files tuned against older tapered-numerator multitaper behavior
should be retuned and revalidated.  ``damping_factor`` is now interpreted in
the power-domain denominator, so values should not be assumed numerically
equivalent to historical Park-Levin-style implementations.
