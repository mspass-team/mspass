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

Most users should read this page in four passes:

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
``wavelet_window_end`` isolate the short direct-P source pulse used to build an
internal source wavelet.  ``deconvolution_data_window_start`` and
``deconvolution_data_window_end`` define the receiver-function analysis and
sparse-search lags; this window must include any late P-to-S conversions of
interest, such as P410s and P660s.  ``full_data_window_*`` defines the returned
window and must contain the analysis window.  ``noise_window_*`` is an
independent pre-event interval and can be longer than either signal window.

For example, a mantle-transition-zone RF commonly uses ``dt=0.05``, a source
wavelet window of ``(-5, 20)``, and analysis/output windows of ``(-10, 160)``
with pre-event noise ``(-200, -10)``.  Configure each selected leaf inverse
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

For legacy greedy modes, ``residual_fractional_improvement_floor`` implements
the Wang & Pavlis (2016) Eq. (15) post-acceptance state test.  The
highest-ranked candidate is accepted whenever it decreases the residual; the
updated residual state then stops the iteration when its fractional L2
improvement reaches the configured floor.  It is not a candidate-level
rejection or a lower-ranked-candidate scan.  ``ns_gid`` instead applies its
noise-significance and fractional-improvement gate before committing the
highest-ranked candidate.  A residual-decreasing NS-GID candidate that is at
or below that floor terminates the epoch without accepting a lower-ranked
candidate.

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
post-refit state change.  Each ``ns_gid_iteration_N`` trace also records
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

The implementation uses a conservative step bound derived from the finite
impulse response (FIR) resolution kernel and stops when the objective's
relative change is below ``group_sparse_tolerance`` or when
``group_sparse_max_iterations`` is reached.
After support is selected, the engine runs the same final amplitude refit used
by classic greedy GID and recomputes the reported residual metrics.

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

The default ``group_sparse_output_mode refit`` uses the support rule above,
refits amplitudes on the selected lags and prunes refitted groups at the
same threshold. Older parameter files without this key retain that behavior.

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
  fields for group-sparse solves. The existing convergence flag tests
  the change in objective between iterations. A small change can occur
  while the iterate still has room to improve.

  For data :math:`y`, kernel matrix :math:`K`, and coefficient groups
  :math:`x_j`, set :math:`r=y-Kx`. The primal objective is
  :math:`P=\|r\|_2^2/2+\lambda\sum_j\|x_j\|_2`. The diagnostic maximizes
  :math:`D=y^T u-\|u\|_2^2/2` along :math:`u=c r` subject to
  :math:`\max_j\|K_j^T u\|_2\leq\lambda` on the valid lag columns.
  The reported gap :math:`(P-D)/P` bounds the possible fractional
  reduction of the objective, up to roundoff. A zero objective gives a
  zero gap. A large bound can be loose. Even a small bound cannot
  establish unique spike locations or reliable recovery of a weak
  phase. Compare shaped waveforms and signed probes as well. This
  diagnostic does not change the stopping rule.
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

From a database event to receiver functions
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Start with one processing version of a single earthquake. Use the event
identifier as stored in MongoDB (often a BSON ObjectId). Read three-component
records with the station codes and picks on each member. If these fields
live in normalized collections, join them with the appropriate MsPASS
normalizers on read or populate them before screening. Inspect read errors
and compare the returned count with the query count. Indices in the report
refer to the input ensemble, not to documents discarded during database I/O.

Check raw samples before response removal, detrending, resampling or
rotation. Any of these steps can obscure a zero-filled gap or a clipped
peak. Apply ``audit_rf_input`` to each raw ``TimeSeries`` before bundling,
or to an unfiltered ``Seismogram`` if its rows still represent the
original channels. Supply a segment covering the processing windows and
filter margins. Inspect the whole segment, including padded edges.

.. code-block:: python

   from mspasspy.algorithms.rf_event import audit_rf_input

   query = {"source_id": source_id, "data_tag": "raw"}
   cursor = db.wf_Seismogram.find(query).sort([("net", 1), ("sta", 1)])
   raw = db.read_data(cursor, collection="wf_Seismogram")
   reports = [audit_rf_input(d) for d in raw.member]
   usable = [i for i, r in enumerate(reports) if r["decision"] == "accept"]
   for i, report in enumerate(reports):
       if report["decision"] != "accept":
           print(i, report["decision"], report["reasons"], report["runs"])

The function leaves data and metadata unchanged. Select the usable
indices before estimating an event wavelet or applying neighborhood
weights. Keep the other reports for review. For single-channel inputs,
require all three channels to pass or resolve their flags before
bundling. Record the original station and event identifiers with the
reports when changing member order.

Dead records, known gaps, invalid clocks or samples and entire flat
components are rejected. The default review flags identify at least one
second of identical samples on any channel, or at least four consecutive
equal samples at a channel minimum or maximum. The longest run per
component and flag uses a zero-based start and an exclusive stop.
Adjust ``flat_seconds`` and ``extreme_samples`` for the acquisition system.
Quantization can produce repeated values. Inspect the original counts
and gap metadata before attributing a plateau to saturation. Filtered
data can pass this check even when the original counts contained a gap.

The extrema are relative to the supplied record. A larger excursion
elsewhere can hide a short plateau near P. When checking the direct
arrival, also audit a separate raw segment around the pick. Compare
its indices to the start of that segment. This supplemental check
does not replace the full-record audit. Preserve gap metadata through
preprocessing. Both this check and ``prepare_rf_event`` recognize
``has_gap``, ``has_gaps`` and the configured gap key (default ``gaps``).

This example assumes instrument-corrected, consistently band-limited
seismograms in transverse, SV, longitudinal order. For unrotated data,
check channel orientation, gains, timing and gaps first. Apply anti-alias
filtering before downsampling. For a free-surface transformation, use
``mspasspy.algorithms.basic.free_surface_transformation`` with east and north
incident slowness components in s/km and local surface P and S speeds in
km/s for each receiver. Verify the component order and P polarity.
The event routine cannot infer physical orientation, station response
or the validity of a pick from three sample rows.

.. code-block:: python

   from mspasspy.algorithms.rf_event import prepare_rf_event, RFdecon_event
   from mspasspy.algorithms.rf_quality import select_receiver_functions

   query = {"source_id": source_id, "data_tag": "fst"}
   cursor = db.wf_Seismogram.find(query).sort([("net", 1), ("sta", 1)])
   event = db.read_data(cursor, collection="wf_Seismogram")
   options = dict(arrival_key="Ptime", min_p_snr=3.0, detrend="linear")
   audit = prepare_rf_event(event, **options)
   print(audit["status"], audit["indices"], audit["snr"], audit["rejected"])

   # RFdecon_event repeats the screen and checks the GID parameter file.
   result = RFdecon_event(event, method="ns_gid", source="robust", **options)
   if result["ensemble"].live:
       selected = select_receiver_functions(result["ensemble"])
       if selected.live:
           db.save_data(selected, collection="wf_Seismogram",
                        storage_mode="gridfs", data_tag="rf_ns_gid")

For UTC data, ``Ptime`` is the station arrival epoch in seconds. Relative
clocks must already place P at zero. The routine works on copies. Optional
detrending applies to each complete component before window extraction.
For optional zero-phase filtering, pass
``bandpass=(low_hz, high_hz)``. With a scalar threshold this affects both
screening and inversion. For two-band detection it only filters the solver
input.
The example uses a **linear amplitude ratio** of 3 for demonstration.
Choose the cutoff with independently reviewed events for the applicable
passband. Compare retained counts and geographic coverage by event as well
as the rejection reasons. A high longitudinal P-to-noise ratio alone does
not establish a detectable SV conversion. Assess the resulting RFs separately.

With the default settings, compare demeaned longitudinal RMS in −2 to +6 s
with that in −195 to −65 s. Preserve enough data for all solver windows
as well. The shipped long-window GID preset uses 0.05 s sampling and noise
starting at −200 s. Supply a margin for off-grid picks. Pass the same configured GID ``engine`` to both functions
for identical sample interval and window checks during the audit. Resolve duplicates
before calling if multiple versions exist for one station. The screen
excludes duplicate station identities and records with unusable samples,
missing coverage or insufficient P signal before any shared wavelet fit.
An event with fewer than three survivors by default returns a dead ensemble.
Keep the report even for these events.

Use ``method="group_sparse"`` for the other station-wise GID solver. Both
GID modes can share information through the incident wavelet estimate.
For a joint inversion of SV over the surviving array, provide a modeled
delay vector for each receiver. For example, store P-relative delay times
in seconds in the member field ``Ps_times``, evaluated on the same increasing
depth grid with the appropriate station ray geometry.

.. code-block:: python

   joint = RFdecon_event(event, method="array", comparison_times_key="Ps_times",
                         **options)
   print(joint["status"], joint["rejected"])
   if joint["status"] == "ok" and joint["ensemble"].live:
       db.save_data(joint["ensemble"], collection="wf_TimeSeries",
                    storage_mode="gridfs", data_tag="rf_joint_sv")

This path returns scalar SV receiver functions in a ``TimeSeriesEnsemble``.
It uses pre-P SV noise for automatic penalty estimation when no group
penalty is supplied. Use equal-length noise and SV windows for that option.
Check ``review_nonconvergence`` results before use. The three-component
RF selector below needs the longitudinal component and
cannot be applied directly to these scalar outputs.

Estimate an event source window
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When a later source pulse is stronger than the first P arrival, a short
source window can leave that pulse in the RF. Inspect the incident
longitudinal component across stations before changing the window.
The optional estimator below proposes a common end time for one event.
Each station still supplies its own source samples in local mode.

.. code-block:: python

   from mspasspy.algorithms.rf_event import RFdecon_event, estimate_rf_source_duration

   screen = dict(min_p_snr=3.0, arrival_key="Ptime")
   estimate = estimate_rf_source_duration(event, **screen)
   if estimate["status"] == "ok":
       window = estimate["window"]
       result = RFdecon_event(
           event, method="ns_gid", source="local",
           wavelet_window=window,
           gid_options={"gid_parameters": {"wavelet_window_end": window[1]}},
           **screen,
       )

Use the same screening and arrival metadata when processing a
``SeismogramEnsemble`` read from a database. For P-relative data omit
``arrival_key``. The window must match both the event preparation and
the native GID configuration. The estimate describes which stations
contributed to the duration. The solver screens the original ensemble
again and reports its own input indices and rejections.

The estimator measures longitudinal power in five-second intervals.
It subtracts the pre-P median from the samples, then estimates background
power from the larger of the median bin powers over −195 to −15 s and
100 to 120 s. The first bin end containing 90 percent of cumulative
positive excess energy from 0 to 100 s gives a station duration.
The event end is the upper median duration plus five seconds, limited
to 20 through 100 s. The start remains at −5 s.

For a successful NS-GID or group sparse solve, check whether a
conversion of interest could contain the complete source waveform.
Use its modeled delay at each input station, in seconds relative to P.
The example keeps the original ensemble indices, including when
preparation rejected some stations.

.. code-block:: python

   if estimate["status"] == "ok":
       for row in result["diagnostics"].get("stations", []):
           if row["status"] != "ok":
               continue
           i = row["index"]
           limits = row["full_source_lag_range_s"]
           delay = modeled_delays[i]
           covered = limits is not None and limits[0] <= delay <= limits[1]
           print(i, limits, covered)

Here ``modeled_delays`` contains one predicted delay per original member.
The lower bound is the analysis start minus the wavelet start. The upper
bound is the difference of their last sample times. Both use the actual
sample grids of the final solve, including a retry. A single possible
delay has equal bounds. Missing or invalid timing information or a
source longer than the analysis interval yields ``None``. The diagnostic
does not reject the station. Partial coverage may still include most of
the source energy, and full coverage alone cannot establish RF quality.

Inspect ``estimate["median_early_energy_fraction"]`` before comparing
source windows. For each contributing station, the estimator subtracts
the same pre-P longitudinal median and divides energy from −5 to 20 s
by energy from −5 s to the proposed event end. These are sums of
squared samples on closed intervals, without subtracting a noise floor.
The station value is ``estimate["stations"][index]["early_energy_fraction"]``,
where ``index`` refers to the original ensemble. The event summary is the
ordinary median of defined station values. A zero denominator leaves the
station fraction undefined. Without a usable event window or any defined
fractions the summary is ``None``.

A low fraction means that an early-only copy of the incident pulse
omits much of the energy in the proposed window. Compare transfer of
both short and extended pulses with the same station coverage and
record the energy retained after shifting each probe. A fraction of one
is automatic when the proposed end is 20 s. The fraction neither assigns
a phase to late energy nor measures conversion quality. It does not
change the source window or reject stations.

A window reaching the upper limit can contain PP or other phases.
A long window can also suppress shorter conversions. Compare matched
short and long controls, inspect the full longitudinal peak, and test
weak-signal recovery independently of zero-lag agreement. This estimate
does not pick seismic phases or change the default source window.


Retry stations that reach an iteration limit
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A station flagged for nonconvergence may need a longer solve. With
frequency-domain NS-GID or group sparse, set ``retry_max_iterations``
to an integer greater than the configured limit. The example uses the
same event and screening options as above. The limits are illustrative.

.. code-block:: python

   result = RFdecon_event(
       event, method="ns_gid", source="robust", **options,
       gid_options={"gid_parameters": {"maximum_iterations": 200}},
       retry_max_iterations=800,
   )
   diagnostics = result["diagnostics"]
   print(diagnostics["retried_indices"])
   for row in diagnostics.get("stations", []):
       if "initial_qc" in row:
           print(row["index"], row["initial_qc"]["gid_stop_reason"],
                 row["status"], row.get("qc", {}).get("gid_stop_reason"))
   if result["ensemble"].live:
       selected = select_receiver_functions(result["ensemble"])

For group sparse, set ``method="group_sparse"`` and use
``group_sparse_max_iterations`` in the parameter dictionary. A retry
starts over once from the same prepared station data and source wavelet.
The event screen and shared wavelet fit run only once. The supplied
processor keeps its original iteration limit. By default no retry occurs.

Only the native iteration-limit stop triggers a retry. Other stops,
including a spike limit, do not. The indices refer to the original
ensemble. Use the final solver diagnostics and waveform for selection.
A second limit still calls for review. Check ``result["rejected"]``
for failures. An increase in accepted stations can restore coverage
without improving the image.


Verify the instrument response before rotating
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A stored channel response or a nonunit ``calib`` value alone does not
establish that a record has been deconvolved. Check the processing history
of each input component before bundling. In particular,
``ApplyCalibEngine.apply_calib`` scales samples by the inverse instrument
sensitivity with a unit conversion. Frequency-dependent amplitude and
phase can remain in those samples.

For each original component, check the network, station, location and
channel codes, sample rate, orientation and validity interval against
the actual response payload as well as the database index. An epoch
must cover the entire window being corrected. If location or sample rate
disagrees, set the trace aside until the channel can be identified.
Retain the three source channel IDs and response epochs when saving the
processed seismogram. A single gain on the bundled record cannot describe
three different instruments.

When full response removal is needed, start from the original counts and
apply each channel's response with consistent physical output units,
tapering and a suitable frequency prefilter before rotating to geographic
components. For samples already scaled by inverse sensitivity, account
for that scaling exactly once. Applying the full inverse directly to
gain-corrected samples can apply sensitivity twice. A response common to
all three axes commutes with rotation, but equality of nominal gains
alone does not establish equality of complex responses.

For a paired comparison, fix the station set, time grid, detrending,
taper, frequency prefilter, target units, rotation and RF solver settings.
Apply the same prefilter to the gain-only reference. Record convergence
and compare waveforms and RF coda separately. Reconstruct geographic
components for migration with the inverse of the transform actually used
to generate each RF.

Checking direct P in two frequency bands
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A large short-period arrival can coexist with poor signal in the band
used for the RF. To check both, replace the scalar threshold with a
``PDetectionConfig``. The following example assumes an already calibrated,
anti-aliased and free-surface transformed event. The frequency bands are
illustrative. Choose them for the source, instrument and desired RF.

.. code-block:: python

   from mspasspy.algorithms.rf_p_detection import PDetectionConfig

   detector = PDetectionConfig(target_band=(0.05, 0.25),
                               timing_band=(0.5, 3.0), min_ratio=2.0)
   settings = dict(arrival_key="Ptime", detrend="linear", p_detection=detector)
   audit = prepare_rf_event(event, **settings)
   for i, report in audit["p_detection"].items():
       print(i, report["decision"], report.get("reason"),
             report.get("target"), report.get("timing"))
   result = RFdecon_event(event, method="group_sparse", source="robust",
                          **settings)

For archives that store UTC picks under ``arrival_time``, select P records
with ``iphase="P"`` and set ``arrival_key="arrival_time"``. Query the actual
processing tag if present. Check that the input is already in SH, SV, P
order. For cardinal ENZ inputs, apply the current native free-surface
transformation using the local propagation direction away from the source.
Convert back azimuth in degrees to radians before evaluating trigonometric
functions. Historical transforms can have different P/SV coupling.
Compare direct P leakage using the same independently selected stations
before trusting a previously transformed collection.

The detector works on temporary copies of the longitudinal trace after
optional detrending and before any solver filter. It applies a third-order
Butterworth bandpass forward and backward to the full record for each band.
Leave margins around the measurement windows. Zero-phase filtering can
spread energy before the arrival, especially at low frequencies. Keep the
noise window well separated from P and inspect matched pre-P control windows.

Within each band, the detector compares demeaned P RMS to the median
demeaned RMS of contiguous nonoverlapping noise blocks of equal sample
count. It uses all complete blocks starting at the noise window's first
sample, discards the remainder and requires at least six blocks. P RMS must
exceed both the largest background RMS and ``min_ratio`` times the median.
A long or transient-contaminated noise window can make the test stricter.

Both bands passing gives ``accept``. One passing gives ``review``, excluded
from the beam and inversion unless ``include_review=True``. Neither passing
or an unmeasurable band gives ``reject``. Inspect ``rejected`` for structural
failures before detection. The indexed reports are also available under
``result["diagnostics"]["p_detection"]`` and on retained members in
``RF_p_detection``. A subsequent solver failure can still remove a member.
The two bands can be correlated. These decisions neither estimate a false
alarm probability nor establish SV quality or migration resolution.

Automatic screening of receiver functions
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Run receiver-function screening after deconvolution and before stacking or
migration. The screen expects a P-relative three-component receiver function
with transverse, SV, and longitudinal (P) components in that order. Use the
same preprocessing, sampling, and output shaping across records intended for
the same image.

Inspect a single ``Seismogram`` using ``rf_quality`` and select from a
``SeismogramEnsemble`` using ``select_receiver_functions``. The ensemble
selector preserves the input order and returns copies of the selected members.
Use ``include=("accept", "review")`` to keep borderline members for inspection,
or ``include=("accept", "review", "reject")`` to retain a complete annotated
audit. The result is marked dead if the input ensemble is dead or if no live
member remains. Selection preserves member live states.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import (
       rf_quality,
       select_receiver_functions,
   )

   # rf is one deconvolved Seismogram. rf_ensemble contains deconvolved members.
   assessment = rf_quality(rf)
   print(assessment["decision"], assessment["reasons"])
   selected = select_receiver_functions(rf_ensemble)
   review_set = select_receiver_functions(rf_ensemble, include=("review",))
   for member in selected.member:
       print(member["RF_quality"]["score"])

Available solver diagnostics are read from ``RFdecon_properties``. Pass
``solver_qc_key="FrequencyDomainGIDDecon_properties"`` when using the direct
frequency-domain GID wrapper with its default metadata key. Specify the custom
solver key if the deconvolution used one. The waveform checks also work
without solver metadata. Use ``score_rf`` to assess a three-by-N NumPy array
with a known P-relative time origin and sample interval.

The report contains a schema version, decision, a score between zero and one,
reason codes, measured diagnostics, and the configuration used. Keep the
metrics and reasons with the score when auditing selections. The score is the
mean of three terms. With absolute P lag :math:`a`, lag limit including the
half-sample tolerance :math:`a_0`, longitudinal energy concentration
:math:`c`, pre-event SV leakage :math:`r`, and leakage limit :math:`r_0`, the
terms are :math:`1/(1 + a/a_0)`, :math:`c`, and :math:`1/(1 + r/r_0)`.
The score ranks these waveform diagnostics. Decisions come from individual
checks, and solver flags can send a record to review at any score.

The default checks use these measurements.

* The direct-P lag is the time of the largest absolute longitudinal sample
  within ±2 s of zero. A lag more than 0.75 s from zero, with a half-sample
  tolerance, calls for review.
* The longitudinal energy concentration is the energy within ±0.80 s of zero
  divided by the energy within the ±2 s search window. An energy fraction
  below 0.55 calls for review.
* The pre-event SV leakage is the RMS amplitude from −8 to −2.5 s divided by
  the absolute longitudinal peak in the P search window. A ratio above 1.0
  calls for review. The report also gives the pre-zero fraction of total SV
  energy for inspection.
* Solver metadata, when available, adds fit and convergence diagnostics.
  Residual energy above 0.90 of the starting energy or a solver that stops
  at its iteration limit calls for review. Reported nonconvergence also
  calls for review. A supplied residual fraction that is nonfinite, negative,
  or otherwise invalid also calls for review when the residual check is
  enabled. An absent optional residual field leaves the waveform checks
  active. Set ``max_residual_energy_fraction=None`` in ``RFQualityConfig`` to
  disable residual flags. Fit fractions depend on the operator and its
  windows, so compare them within a common setup.
* Three consecutive identical samples with the largest absolute amplitude in the
  direct-P search can indicate clipping.
  Inspect the traces flagged by this check, particularly when acquisition or
  export quantizes amplitudes.
* ``possible_zero_fill`` calls for review when all three components are
  exactly zero for at least one second in the interior of the record, with
  abrupt edges on both sides in at least two of the same components.
  Each edge sample next to the zero run must reach 30% of the peak amplitude
  in its local context and exceed six times that context's median absolute
  first difference. Each context spans about half a second and uses at least
  three samples. The flag leaves the waveform score unchanged. Edge padding,
  tapered gaps, and gaps with residual values can escape detection.
  A valid sparse result can also meet the rule. Consult source gap
  information before discarding a flagged trace.

Inspect the source response over the full RF as well as near P. For
example, a strong later packet outside the source window can dominate
the longitudinal RF even if the local P-window peak is well centered.
For a P-relative three-component RF, inspect these diagnostics before
choosing a different source interval:

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_quality

   report = rf_quality(rf)
   metrics = report["metrics"]
   print(metrics["longitudinal_global_peak_lag_s"],
         metrics["longitudinal_global_peak_sign"],
         metrics["longitudinal_p_to_global_peak"])

The first two values locate the largest absolute longitudinal sample
in the entire supplied RF and report its sign. Ties favor the sample
nearest zero. The third value divides the absolute peak in the P search
window by the global absolute peak. It ranges from zero to one when
both windows are measurable and the global peak is nonzero. An
unavailable value is returned as ``None``. These diagnostics leave the
score and decision unchanged. Compare identical output windows and
sample rates.

For an L/L self-response check, compare ``score_rf(samples, dt, t0)``
on the full solve with ``score_rf(samples[:, first:stop], dt, t0 + first*dt)``
on the exact samples sent to migration. The third row must contain the
longitudinal L/L response. The P-relative start time is unchanged when
``first == 0``. A dominant packet that falls outside the migration
window warrants inspection of the source estimate before excluding the RF.

A longer source estimate can include the same late
energy as the data, producing a strong zero-lag response through
self-correlation. Check the raw source component, independent weak
perturbations and the migrated images before adopting a new window.

The direct-P measurement uses absolute amplitude and supports either
longitudinal polarity. The screen requires usable longitudinal and SV data
on a valid time grid with enough samples for both windows. If output windows
or shaping change, check the effect of window sizes and thresholds on real
and controlled test data. Use an ``RFQualityConfig`` instance to customize the
configuration and record those settings with the selection.

* ``accept`` indicates that the available checks passed.
* ``review`` flags measurements that warrant inspection before deciding how to
  use the record.
* ``reject`` marks unusable input, such as a dead or nonfinite waveform, a
  NumPy array with masked samples, too little time support, or missing
  longitudinal P or SV signal. Rejected traces receive a score of zero.
  Check gap and padding information upstream. A zero-filled gap in a
  ``Seismogram`` can resemble valid sparse output.

Optional stability check with repeated solves
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To test sensitivity to noise selection, solve a candidate record twice using
disjoint noise segments for inverse estimation. Keep the same station, event,
input waveform, source wavelet, solver settings, and stopping noise wherever
the workflow permits. Retain the P reference, sample grid, gain convention,
and polarity. Pair results by validated record identity, and verify the
start time, sample interval, and sample count before comparing. Waveform
array order by itself conveys no identity or timing.

Pass the two one-dimensional SV output arrays as ``replicates`` to
``rf_quality`` or ``score_rf``. For standalone comparison, call
``rf_stability`` with those arrays.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_quality, rf_stability

   # sv_a and sv_b are verified same-grid outputs from the same record.
   stability = rf_stability(sv_a, sv_b)
   assessment = rf_quality(rf, replicates=(sv_a, sv_b))
   print(stability["decision"], assessment["reasons"])

The comparison uses the L2 norm of the difference divided by the root mean
square of the two L2 norms. It ranges from zero for identical nonzero
waveforms to two for equal and opposite waveforms. The calculation uses
the supplied samples without time shifts, gain adjustment, or polarity
flips.

The default maximum distance is 1.0. Use ``max_distance`` in ``rf_stability``
or ``max_stability_distance`` in the single-record QC call to change it.
The nested ``stability`` result records the distance, the threshold used,
and, when applicable, a reason for review. Preserve it with the report
version for an auditable decision. A distance above the threshold
or an unusable pair calls for review of an otherwise accepted record.
The waveform score and any rejection are preserved. Review reasons for
unusable pairs include invalid shape, masked or nonfinite samples,
zero output, and differing lengths.

Repeats require extra solves. Apply them where the added cost is warranted,
such as borderline records or a validation sample. The ensemble selector
uses the single-record waveform screen. Compute and store repeated-solve
diagnostics separately when assembling an ensemble audit. Agreement measures
sensitivity to the tested perturbation. Systematic errors or coherent
multiples can persist in both repeats.

Verify the selection at the scale of the downstream analysis. Track the
events, stations, back azimuths, and ray parameters retained by the filter
and inspect groups with substantial losses. Compare against a baseline
selection using the same preprocessing. Tightening thresholds can reduce
spatial or directional coverage.

For a crustal check, form H–κ stacks by station with documented P velocity,
phase weights, and polarity. Check stability across independent events and
compare the combined Ps and multiples stack with a Ps-only result. A sharp
H–κ maximum can reflect strong reverberations or assumptions of the crustal
model. Use H–κ as a station-level diagnostic. For d410 and d660, compare
independent migrated images and nearby background windows under comparable
coverage. An individual positive-lag pulse cannot establish a mantle
conversion.

Testing crustal phase predictions across events
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For a P-relative radial receiver function, ``rf_hk_phase_scores`` samples
Ps, PpPs and the combined PpSs/PsPs arrival at the delays predicted by
a flat crust. Supply an outward radial ``TimeSeries`` or a T/R/Z
``Seismogram`` containing the radial RF on component 1. The sampler
does not verify orientation metadata or rotate the data. An SV/L receiver
function has a different polarization convention. Supply the horizontal
P slowness at the receiver in seconds per kilometer. A travel-time
prediction in seconds per degree or per radian requires conversion first.

The following example assumes that ``training`` contains independent
earthquakes recorded at one station. Each item pairs a radial RF with
its own slowness. Keep a separate earthquake for validation.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_quality import rf_hk_phase_scores

   h = np.arange(20.0, 61.0)[:, None]
   kappa = np.arange(155, 206)[None, :] / 100.0
   stack = np.mean(
       [
           rf_hk_phase_scores(rf, p, h, kappa, vp_km_s=6.3)["score"]
           for rf, p in training
       ],
       axis=0,
   )
   i, j = np.unravel_index(np.argmax(stack), stack.shape)
   prediction = rf_hk_phase_scores(
       held_out_rf, held_out_p, h[i, 0], kappa[0, j], vp_km_s=6.3
   )

Use a common shaping wavelet and normalization window. Average repeated
observations from the same earthquake family before combining families.
Inspect the separate signed phase contributions and flag maxima on the
search boundary. To test station specificity, rescore the held-out RF with
models from nearby stations while keeping its own slowness fixed. Compare
the differences by earthquake. Success on this test alone does not justify
giving a trace more weight in mantle migration.

For a single-station gather read from a database, pass a radial
TimeSeriesEnsemble or a T/R/Z SeismogramEnsemble directly. First attach
the same physical station identifier, the appropriate earthquake family
identifier and the local ray parameter in seconds per kilometer to each
live member. The field names in this example are user-selected. Use
source_id as a family key only if each source represents an independent
earthquake family.

.. code-block:: python

   from mspasspy.algorithms.rf_quality import rf_hk_station_stack

   trial = rf_hk_station_stack(
       gather, h.ravel(), kappa.ravel(),
       station_key="site_id", family_key="family_id",
       ray_parameter_key="p_s_km", exclude_family=held_out_family,
   )
   for index in trial["excluded_indices"]:
       test = gather.member[index]
       result = rf_hk_phase_scores(
           test, test["p_s_km"], trial["thickness_km"], trial["vp_vs"]
       )

Repeated records of one family contribute one family mean. A live
gather must contain at least two retained families. Check the dead and
excluded member indices. An explicit exclusion must match a live member.
The first maximum is returned for ties. Inspect the
boundary and tied flags before interpreting the model. To compare two
stations, use matching training families at both and score both models
on the same held-out waveform. An advantage over a neighboring station
can reflect repeatable receiver effects even when H and Vp/Vs are poorly
resolved. Do not use this score alone to remove late energy or weight
mantle images.


Comparing receiver functions with an external reference
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Before comparing an archived receiver function with a new solve, verify that
both represent the same component and polarity convention. Match their
effective shaping wavelets, gain convention, sample interval, and P-relative
lag grid. If both shaping filters are known, cross-convolve each RF with the
other record's shaping wavelet. A common target wavelet is another option
when the transfer to that target is stable over the retained frequency band.
Do not align RF peaks by shifting traces.

UTC identifies when a waveform was recorded. An RF lag is time relative to
the direct-P reference used by its solve. A difference between UTC picks and
an RF lag therefore does not, by itself, specify a shift to apply to the RF.
Compare measured arrivals on a common P-relative grid and record how the
direct-P reference was selected.

Equal sample counts do not guarantee equal usable support. Check the time
coordinates, finite or masked samples, gaps, and any zero padding or tapering
in the original records. Inspect padding before applying a shaping filter,
since filtering across a padded edge can alter nearby samples. Choose the
common comparison window from the support available in all records before
scoring them, and repeat the comparison with an earlier end time. Report how
the result changes with that cutoff. Quiet coda alone is not evidence that a
record is unusable.

Array weights for a single-event receiver-function gather
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use ``rf_array_weights`` to compute optional station weights for one event
after screening the individual receiver functions. The input is an array of
SV waveforms, with one row per retained station. Nearby stations contribute
to each row's measurement of signed waveform coherence in the coda. A
station's own waveform is excluded from its neighborhood average. The
calculation interpolates recorded P-relative times onto a common grid.
Rows without usable support across the configured coda receive a neutral
coherence factor. They can still receive an illumination adjustment. Use
a common sample interval, output shaping, gain convention, and SV polarity.
The sampling intervals of usable rows must agree to within one part per
million relative to the largest interval.

For example, start with a ``SeismogramEnsemble`` of receiver functions queried
for one ``source_id``. Resolve station coordinates with MsPASS site
normalization. Resolve any duplicate station records before the weighting
step. The example keeps usable records awaiting review to preserve coverage.
If you keep only records that pass QC, check how the smaller aperture affects
coverage and effective fold. The retained records here have equal sample
counts, and component 1 is SV.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import (
       combine_aperture_weights,
       rf_array_weights,
   )
   from mspasspy.algorithms.rf_quality import select_receiver_functions

   gather = select_receiver_functions(rf_ensemble, include=("accept", "review"))
   rows = list(gather.member)
   if not rows:
       raise ValueError("The single-event gather has no accepted or review records")
   if len({row["source_id"] for row in rows}) != 1:
       raise ValueError("Use one event per gather")
   estimate = rf_array_weights(
       np.stack([np.asarray(row.data)[1] for row in rows]),
       [row.dt for row in rows],
       [row.t0 for row in rows],
       [row["site_lat"] for row in rows],
       [row["site_lon"] for row in rows],
   )

The default coda window runs from +30 to +100 s. Each supported coda has
its mean removed and its L2 norm set to one. Neighbor weights taper as a
Gaussian of station distance, with a 105 km bandwidth and a cutoff at 205 km.
The resulting signed coherence is shrunk toward zero by the factor
:math:`n_{\rm eff}/(n_{\rm eff} + 3)`, where :math:`n_{\rm eff}` is the
effective number of contributing neighbors. The coherence factor is the
exponential of three times this shrunk coherence. Sparse neighborhoods have
less influence on the weight. Inspect the effective neighbor count and
coherence before interpreting the feature. An isolated station has no
measured neighborhood agreement.

Before normalization, the demeaned coda RMS must reach
``min_coda_relative_rms`` times a robust amplitude of the full SV trace.
The default relative floor is 1e-8. The reference is the nearest-rank
95th percentile of absolute amplitudes, capped at the second-largest
value. A zero reference falls back to the second-largest value, then
to the largest value for a trace with a single nonzero sample. This
prevents numerical tails from generating apparent coherence. Such
traces have ``coda_valid=False`` with a neutral coherence factor and
remain eligible for illumination weighting. Set the floor to zero to
disable this relative amplitude check.

Pass complete SV traces to ``rf_array_weights`` and select the comparison
window with ``RFArrayWeightConfig(window=(30.0, 70.0))`` or
``comparison_times``. Cropping first lets a numerical tail set its own
amplitude reference. It can then pass the relative floor and affect
neighboring stations' weights. Check ``coda_valid`` to identify the
traces contributing to coherence. The ``valid`` flag alone checks the
input samples, timing and geometry before applying the station mask.

For an optional moveout-aware comparison, supply ``comparison_times``
with one row per SV trace and at least three columns. Each column is the
modeled P-relative Ps delay in seconds at the same depth for every row, in
increasing depth order. A broad 300–750 km grid can use delays predicted
from the P incidence and S conversion path for each station and event.
The following example assumes ``modeled_ps_delays_seconds`` contains
these predictions in the order of ``rows``, with unavailable delays
masked or filled with NaN.

.. code-block:: python

   estimate = rf_array_weights(
       np.stack([np.asarray(row.data)[1] for row in rows]),
       [row.dt for row in rows],
       [row.t0 for row in rows],
       [row["site_lat"] for row in rows],
       [row["site_lon"] for row in rows],
       comparison_times=modeled_ps_delays_seconds,
   )

Similarity uses the supplied depths in place of the configured coda
time window. Delays must be nonnegative and strictly increasing within
each complete row. ``comparison_time_valid`` marks rows with complete
predictions. ``coda_valid`` additionally requires full waveform support
and sufficient signal amplitude. An incomplete row or one extending
outside the recorded time span has neutral coherence, contributes no
neighbor comparisons, and remains eligible for illumination weighting.
The report identifies the modeled grid source and sample count. Migrate
the original SV records with the returned weights and the migration
operator's own travel times. Interpret any apparent improvement using
target and nearby background in the migrated image.

An RF can extend beyond the delays for which the original analysis
window contained the entire shifted source. To require that extra
condition for spatial comparison, pass one inclusive pair of lag
bounds per trace in ``full_source_lag_ranges``. The following example
uses the native ``RFdecon_event`` result before further selection or
reordering. Supply the station coordinates on the input members.
The output index list maps each surviving RF to its original member.
These bounds are P-relative lag limits measured from the solve's source
and analysis-window metadata. They describe modeled full-source support,
not a check that every original input sample was observed. For older RF
archives without those diagnostics, the source-support condition cannot be
verified by ``rf_array_weights``. Omit ``full_source_lag_ranges``. Check the
original input and its validity metadata separately. Cropped RF endpoints do
not establish whether the input had complete source support.

.. code-block:: python

   by_input = {
       item["index"]: item["full_source_lag_range_s"]
       for item in result["diagnostics"]["stations"]
       if item["status"] == "ok"
   }
   members = list(result["ensemble"].member)
   if not members:
       raise ValueError("No receiver functions to compare")
   limits = [by_input[i] for i in result["indices"]]
   estimate = rf_array_weights(
       np.stack([np.asarray(m.data)[1] for m in members]),
       [m.dt for m in members],
       [m.t0 for m in members],
       [m["site_lat"] for m in members],
       [m["site_lon"] for m in members],
       full_source_lag_ranges=limits,
   )

To keep the original row order while applying a QC or operator selection,
pass ``station_mask=accepted`` to ``rf_array_weights``. Construct
``accepted`` as a Boolean vector with one entry per output member. If
the mask was built on the input ensemble before deconvolution, index it
with ``result["indices"]`` before passing it here. Align illumination,
modeled delays, source lag limits and the migration aperture with these
same output members. False rows have zero weight and take no part in
sample-interval matching, neighbor comparisons, proxy station density
or estimation of the median predicted illumination. The returned
``station_mask`` records this selection independently of input
``valid``. Apply the mask during estimation to keep rejected waveforms
from influencing their neighbors.

Check ``full_source_supported`` alongside ``coda_valid``. A missing
range or a comparison grid extending outside the range gives neutral
coherence and excludes that station from comparisons by its neighbors.
The same rule applies to a modeled delay grid. The waveform remains
eligible for illumination weighting. If all stations share a long
source window, the entire event may lose its coherence adjustment.
Partial source coverage can still capture most of the energy. Omit
the optional argument to leave this check disabled.

An optional ``illumination`` vector supplies nonnegative relative coverage
predicted for the same event, station order, and configuration by the
imaging operator. Supply it only if it measures the sampling or sensitivity
you intend to balance, on a comparable scale across the gather. The
illumination factor uses the square root of the ratio of median positive
illumination to a station's illumination, bounded to [0.5, 2.0] by default.
An explicit zero or an invalid value gives zero migration weight. A
station with usable coda samples can still contribute to its neighbors’
coherence even when it has no illumination. With no supplied vector,
illumination is approximated as one plus the sum of Gaussian
neighbor weights from structurally valid traces. The fraction of this density
supplied by the neighbors controls how much of the adjustment away from one
is applied. An isolated station's factor is one. The proxy describes
geographic clustering, independent of ray paths, the subsurface velocity
model, or target depth. The report identifies the source of the values, coda
validity, and coverage. The returned station factors combine the coherence
and illumination terms. Structurally invalid records get zero weight.

Apply the factors within each actual aperture used by the imaging operator.
Keep the native taper, masks, and record order for each bin or time sample.
For example, if ``native_aperture`` has stations on its last axis in the
same order as ``rows``, combine the weights as follows.

.. code-block:: python

   adjusted = combine_aperture_weights(native_aperture, estimate["weights"])
   aperture_weights = adjusted["weights"]
   effective_fold = adjusted["effective_fold"]

The multiplication preserves the total native weight within each aperture
when the product has positive support. Zero weight outside the native
aperture stays zero. If the combined support vanishes, the returned weights,
sum, and fold are zero. Check for such bins before migration. Effective fold
is :math:`(\sum_i w_i)^2 / \sum_i w_i^2` and falls when a small subset carries
most of the weight. The diagnostics include the native sum and effective fold
for comparison.

Matching the output rays alone can leave a different set of stations
inside each stack. To isolate weighting from station selection, apply
the same Boolean acceptance mask to the native taper before normalizing
either arm. With the last axis of ``native_aperture`` following the
order of the rows used to compute ``estimate``, use

.. code-block:: python

   import numpy as np

   factors = np.asarray(estimate["weights"])
   keep = estimate["station_mask"] & (factors > 0)
   common = np.where(keep, native_aperture, 0.0)
   control = combine_aperture_weights(common, np.ones_like(factors))
   candidate = combine_aperture_weights(common, factors)

Check the minimum station count in each masked aperture and use only
rays supported by both stacks. The control retains the native taper on
the common stations. Zeroing rejected quality factors alone preserves
the original aperture sum whenever any positive product remains. It can
therefore change the normalization relative to a stack formed from
accepted stations alone. To measure the effect of restoring rejected
stations, run a separate full-aperture comparison on the same rays.

A common positive multiplier on all station factors for an event cancels
during aperture normalization. To weight entire events, first form the
individual normalized event images. At each image sample, average only
the events that illuminate it, dividing by the sum of their event weights.
Mark samples with zero total weight as unsupported. Recompute this sum
after each event deletion or split. Compare effective fold at both the
station and event levels.

Recheck spatial and directional coverage, station leverage, and effective
fold along with the image. A change in weights can concentrate estimated
sensitivity in part of the aperture. Nearby records may share coherent noise,
source errors, or strong crustal multiples. A high coherence weight can
therefore agree with an artifact. Calibrate the neighborhood scales and
compare to the native aperture on independent events before using propagated
weights in production. Compare target and nearby background in the migrated
image under comparable fold and coverage.


Checking for bias from reusing the coda
"""""""""""""""""""""""""""""""""""""""

When the samples used to estimate coherence also enter the stack,
chance agreement can increase the stacked power. This can happen even
when the station set, illumination and distribution of effective fold
are identical. The following example enumerates all eight assignments
of independent random polarities to three stations with a common pulse.
The expected signed stack is zero by symmetry.

.. code-block:: python

   from itertools import product
   import numpy as np
   from mspasspy.algorithms.rf_array_weights import rf_array_weights

   # Each row is a possible assignment of independent station polarities.
   signs = np.array(list(product([-1.0, 1.0], repeat=3)))
   time = np.arange(0.0, 120.0, 0.1)
   pulse = np.exp(-((time - 55.0) / 2.0) ** 2)
   shares = []
   for sign in signs:
       estimate = rf_array_weights(
           sign[:, None] * pulse,
           0.1, 0.0, [0.0, 0.0, 0.0], [-0.5, 0.0, 0.5],
           illumination=np.ones(3),
       )
       weights = estimate["weights"]
       shares.append(weights / weights.sum())

   # Rows choose the data to stack. Columns choose the weight estimate.
   amplitudes = signs @ np.asarray(shares).T
   reuse_power = np.mean(np.diag(amplitudes) ** 2)
   independent_power = np.mean(amplitudes ** 2)
   np.testing.assert_allclose(
       independent_power, np.mean(np.sum(np.square(shares), axis=1))
   )
   assert reuse_power > independent_power

The diagonal pairs each stack with its own coherence weights. Averaging
over the entire matrix instead pairs every stack with every possible
weight vector, so the weights and polarities are independent. Both
comparisons use each weight vector equally often. With the default
configuration the mean squared amplitude is about 0.65 on the diagonal
and 0.38 over the entire matrix.

For a migration check, draw two independent sets of station polarities
per event. Migrate the first signed gather twice, once with weights
estimated on that gather and once with weights estimated on the other
signed gather. Hold the station mask, ray geometry, aperture and
illumination fixed. Repeat the draws and compare the resulting image
power on common support. Random signs disrupt coherent noise as well
as conversions, so this diagnostic cannot supply a correction factor
for observed amplitudes. Check repeatability on independent events
before interpreting larger amplitudes as better recovery.


Comparing precision across events
"""""""""""""""""""""""""""""""""

Use the experimental ``rf_event_precision`` on one event at a time
after deconvolution. Supply a database gather of P-relative SH/SV/L
receiver functions or an ensemble of their SH components. Preserve a
common shaping wavelet, amplitude convention, sampling and processing
window across events. Store each station's nonnegative full-depth
migration leverage on the matching member, joining by record ID.
Use the same membership and geometry for the event image. Station
identifiers must distinguish physical sites. For example:

.. code-block:: python

   from mspasspy.algorithms.rf_event import rf_event_precision

   estimates = rf_event_precision(
       gather, event_key="source_id", station_key="site_id",
       leverage_key="native_illumination", window=(30.0, 98.0),
   )
   candidate_precision = estimates["joint"]

The function interpolates transverse RFs on a common time grid and
removes their individual means. If :math:`C` is the resulting population
covariance across stations and :math:`a` is the vector of leverage
shares, ``joint`` returns :math:`1/(a^T C a)`. Compare with ``diagonal``
(independent stations), ``uniform`` (equal illuminated station shares),
and ``effective_stations`` (unit independent variance). Check the indices
of dead and zero-leverage records. At least two illuminated stations
are required. A vanishing stack power does not establish a noiseless
image. Inspect low powers, sign conventions and station coverage before
combining events.

Use these factors across normalized event images, masking unsupported
samples before normalizing the event shares. Recompute the same
weighted stack for synthetic calibration pulses. This scalar proxy
omits ray-dependent time shifts and differences in local aperture
coverage. Transverse energy may contain anisotropic or dipping
conversions. Compare against equal event shares on independent
earthquakes and check the effective event fold within every image.
A quiet transverse stack can coincide with an SV image that agrees
with a reference at one depth and has the opposite polarity at another.
Check the signed response and adjacent backgrounds separately at each
depth. Avoid adopting a single event factor across the volume from
transverse power alone. Do not use this estimate to reject a trace
automatically.


Limiting concentration within an aperture or an event stack
"""""""""""""""""""""""""""""""""""""""""""""""""""""""""""

The same stations can contribute to an aperture even when a few of them
carry most of its weight. To bound this effect, compare the proposed
weights to the original positive weights on the same support.
``limit_weight_concentration`` returns normalized shares.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import limit_weight_concentration

   # Three supported receivers and one outside the aperture.
   native = np.array([1., 1., 1., 0.])
   proposed = np.array([8., 1., 1., 0.])
   result = limit_weight_concentration(native, proposed,
                                       min_effective_fraction=0.8)
   adjusted = result["shares"] * native.sum()
   assert result["effective_fold"] >= 0.8 * 3 - 1.e-12
   assert adjusted[-1] == 0.0

The function mixes the two normalized distributions and retains as much
of the proposal as the requested fold allows. For normalized shares
:math:`s_i`, effective fold is :math:`1/\sum_i s_i^2`. The example uses
80 percent of the original effective fold, an illustrative choice.
A weight of zero in only one input is a support change. Resolve exclusions
before applying this bound.

When related earthquakes should count as one source family, sum the
event weights within each family before calling the function. Pass
arrays shaped as families by image points, with zero mass for absent
families. Use the returned ``mixing_fraction`` to combine the original
and proposed event stacks at each point, after normalizing each stack
by its own weight sum. For example, if two events belong to the first
family and one to the second, the family masses are the sums of weights
for those two groups. Averaging the event amplitudes within each group
first would define a different estimator. Recompute the bound on each
subset in a split or deletion test. The bound controls concentration
only. Inspect illumination, directional coverage and image repeatability
separately.


Checking noise after a change in event weights
""""""""""""""""""""""""""""""""""""""""""""""""""""""""""""""

Preserving effective fold can still give a noisy event more influence.
For independent errors of equal variance, the variance of a weighted
mean scales as the reciprocal of effective fold. Unequal noise levels
or correlated errors change that relationship.

Check the proposed shares on an independent noise probe migrated with
the same operator. For each event multiply its signed probe image by
its normalized share. Squaring each contribution before summing gives
the energy from individual events. Squaring the sum also includes
cross terms between events. Positive cross terms indicate reinforcement
in aggregate, while negative values indicate cancellation.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import limit_weight_concentration

   # Rows are events, columns are the same supported image points.
   probe = np.array([[3., -3.], [1., 1.], [-1., -1.]])
   reference = np.ones_like(probe)
   proposed = np.array([[8., 8.], [1., 1.], [1., 1.]])
   limited = limit_weight_concentration(
       reference, proposed, min_effective_fraction=0.8, axis=0
   )

   def probe_energy(shares):
       terms = shares * probe
       by_event = np.sum(terms**2, axis=1)
       total = np.sum(terms.sum(axis=0)**2)
       return total, by_event, total - by_event.sum()

   before = probe_energy(reference / reference.sum(axis=0))
   after = probe_energy(limited["shares"])
   assert np.all(limited["effective_fold"] >= 2.4 - 1.e-12)
   assert after[0] > before[0]
   assert after[1][0] > before[1][0]
   assert after[2] < 0

Here the first event contributes more noise even though the other two
cancel. Compare the per-event changes on identical support and repeat
the check on separate probes. In a volume, sum over all spatial and
depth axes for each event. Exclude unsupported points before computing
energies and report the coverage loss separately. A transverse component
can contain real scattered or converted energy, so its response alone
cannot establish that a weight improves the image.


Estimating how RF noise propagates into an image
""""""""""""""""""""""""""""""""""""""""""""""""

A station can contribute to many image points. The same noise can
cancel at one point and add coherently at another. To examine this,
carry a perturbation of a whole event through the same RF solver and
migration operator as the observations. ``rf_migration_noise_weights``
takes the resulting **normalized noise images for one event**. Its
weights act across events at each image point, after the station
weights and the imaging geometry have been fixed.

For example, select disjoint pre-P intervals with comparable noise
levels, preserving timing across receivers and components within each
interval. For each interval add and subtract the same perturbation in
the analysis window. Keep the source, solver configuration, station
selection and migration weights fixed. Take half the difference of
the two RF solutions and migrate that signed response with the same
geometry and normalization as the original RF. For a nonlinear imaging
operator, take half the difference after migrating the two solutions.
This odd response omits even nonlinear effects. Do not use the target
image itself as a noise probe.

At a supported cell let :math:`v` be the mean squared response over
probes and eligible samples in a centered depth window. The precision
factor is :math:`P=1/(1+v/s^2)` for a positive RMS floor :math:`s` in
the same units. A zero response can indicate a dead solution, so the
function flags it and uses a factor of one half. The illumination factor
is :math:`q=\sqrt{2d/(d+m)}`, where :math:`d` is the migration
denominator and :math:`m` its median over this event's supported cells.
The product :math:`qP` gives less influence to a poorly illuminated
image point. This differs from compensating for dense station sampling
inside an aperture.

The example uses two events with the same grid and two probes per
event. The last axis is uniformly spaced depth. A half width of one
includes the current sample and at most one neighbor on either side.
Gaps contribute no samples or power.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import rf_migration_noise_weights

   illumination = np.array([[1., 2., 1.], [0., 2., 1.]])
   noise = np.array([[[1., 2., 1.], [1., 1., 1.]],
                     [[0., 1., 0.], [2., 1., 2.]]])
   records = [
       rf_migration_noise_weights(
           probes, d, d > 0, rms_floor=1.0, half_width_samples=1
       )
       for probes, d in zip(noise, illumination)
   ]
   assert records[1]["depth_count"].tolist() == [0, 2, 2]
   weights = np.stack([r["weights"] for r in records])
   images = np.array([[2., 1., 0.], [0., 3., 1.]])
   total = weights.sum(axis=0)
   stack = np.divide(
       (images * weights).sum(axis=0), total,
       out=np.zeros_like(total), where=total > 0,
   )
   assert stack[0] == 2.0

Choose a shared floor from separate calibration data and a window
consistent with the pulse width and depth sampling. Keep a separate
mask for points where ``total`` is zero. Check effective fold and test
one probe on another before interpreting a smaller noise response.
Different noise intervals can share a source of interference. A weak
response can also mean the solver has lost sensitivity to conversions.
Changing the event mix can change the lateral resolution even when
the average amplitude of a known input is preserved. Before adopting
the weights, migrate a laterally varying test signal through both the
original and weighted apertures. Compare the recovered spatial pattern
as well as the amplitude. Check the repeatability of observed images
on independent events and adjacent depth intervals. This optional
diagnostic does not change station selection or the default stack.


One way to set a common scale is to compute the median power within
each training event's supported volume, take its square root, and then
take the median across training events. This gives each event one
vote regardless of footprint size. Use the same solver, shaping and
amplitude convention throughout. The result is a reference scale for
the weights, not a calibrated noise standard deviation.

.. code-block:: python

   import numpy as np

   def training_floor(events):
       scales = []
       for probe, support in events:
           # One normalized, signed probe volume per training event.
           data = np.asarray(probe, dtype=float)
           mask = np.asarray(support)
           if mask.dtype != bool or mask.shape != data.shape:
               raise ValueError("Expected a matching boolean mask")
           values = data[mask]
           if values.size == 0 or not np.isfinite(values).all():
               raise ValueError("Missing or invalid training support")
           scales.append(np.sqrt(np.median(values**2)))
       if not scales or not np.isfinite(scales).all() or min(scales) <= 0:
           raise ValueError("Inspect empty or degenerate probe images")
       return float(np.median(scales))

   events = [(np.array([1., 1., 0.]), np.array([True, True, False])),
             (np.array([3.]), np.array([True]))]
   assert training_floor(events) == 2.0

Keep this floor fixed on the test events. Re-estimating it separately
for each test event would cancel any common amplitude multiplier on
that event's probe. Recompute the floor when deleting a training event.

Use a transverse RF passed through the SV imaging operator as a diagnostic
probe. Keep its original sample times and
station order. Check a control with the depth order of the supported
probe samples reversed in each column. Compare the illumination factor
alone and the precision factor alone against the product. A gain in the
regional mean need not imply better lateral resolution.


Calibrating depth-band repeatability
""""""""""""""""""""""""""""""""""""

Migrate isolated synthetic arrivals with the same geometry, grid and
shaping used for observed RFs. Fix the target depth band and the two
neighboring background bands before inspecting the images. Compare the
same lateral nodes with adequate illumination in both split images and
all three bands. Report the target and background scores without searching
for a peak.

A cosine calculated separately in each band can be large for matching
sidelobes even when their amplitudes are small. A complementary check uses
the signed cross-power between the split images in each band. Divide
twice each cross-product by the total energy of both images across the
three bands. Subtract the average of the background scores from the target
score. Calculate this diagnostic on the signed fields and, separately,
after subtracting the lateral mean at each depth. A planar synthetic
conversion can have little lateral variation, so its score after lateral
demeaning may be small even when its depth and amplitude are recovered.

The arrays in this example contain only the fixed common support. The
first axis identifies target, shallower background and deeper background.
The second and third axes are the common lateral nodes and depth samples.
A zero total energy leaves the score undefined.

.. code-block:: python

   import numpy as np

   def split_cross_power(left, right):
       energy = np.sum(left**2 + right**2)
       if energy == 0:
           return np.full(3, np.nan), np.nan
       bands = 2 * np.sum(left * right, axis=(1, 2)) / energy
       return bands, bands[0] - bands[1:].mean()

   pulse = np.array([[1.0, -1.0], [2.0, -2.0]])
   left = np.stack([pulse, 0.1 * pulse, 0.1 * pulse])
   bands, contrast = split_cross_power(left, left)
   np.testing.assert_allclose(bands, np.array([1.0, 0.01, 0.01]) / 1.02)
   np.testing.assert_allclose(contrast, 0.99 / 1.02)
   assert np.isnan(split_cross_power(left * 0, left * 0)[1])

Use this supplemental diagnostic alongside the separate band scores and
inspect pulse recovery at the prescribed depths. Validation still requires
repeatable target structure relative to both background bands on independent
observed events under comparable illumination.


Predicting a conversion on held-out events
""""""""""""""""""""""""""""""""""""""""""

A horizontal layer with constant conversion amplitude can produce lateral
structure through the aperture and ray geometry alone. For each event
group, forward model a unit conversion at each of the three band centers.
Use the appropriate incident slowness, conversion path, sample clock and
shaping wavelet for each station. Migrate each synthetic layer separately
on that group's actual rays. Translating a target image in depth gives
the wrong moveout and illumination for the neighboring layers.

For the same array layout as above, put each unit response in its own
band of ``train_kernel`` or ``test_kernel``. Fit one signed amplitude per
band in the training group and predict the held-out group with its own
kernels. The score measures the reduction in squared prediction error
relative to predicting zero, divided by the observed energy over all
three test bands. A negative value means the prediction increased error.

.. code-block:: python

   import numpy as np

   def conversion_prediction(train, train_kernel, test, test_kernel, lateral=False):
       axes = (1, 2)
       power = np.sum(train_kernel**2, axis=axes, keepdims=True)
       if np.any(power == 0):
           return np.full(3, np.nan)
       scale = np.sum(train * train_kernel, axis=axes, keepdims=True) / power
       prediction = scale * test_kernel
       if lateral:
           test = test - test.mean(axis=1, keepdims=True)
           prediction = prediction - prediction.mean(axis=1, keepdims=True)
       energy = np.sum(test**2)
       if energy == 0:
           return np.full(3, np.nan)
       return np.sum(test**2 - (test - prediction)**2, axis=axes) / energy

   train_kernel = np.ones((3, 2, 2))
   test_kernel = train_kernel * np.array([1.0, 2.0])[None, :, None]
   train = train_kernel * np.array([0.5, 0.0, 0.0])[:, None, None]
   test = 0.5 * test_kernel
   scores = conversion_prediction(train, train_kernel, test, test_kernel)
   np.testing.assert_allclose(scores, [1 / 3, 0, 0])

Swap the groups and report both directions. Refit the training scales
when omitting a source family for uncertainty estimates. Compare the
target with both flanks before and after lateral demeaning. A strong
regional prediction alone cannot establish lateral resolution. Keep
the test images out of weight selection and depth calibration.


Checking whether the aperture resolves moveout
""""""""""""""""""""""""""""""""""""""""""""""

A conversion with very little differential moveout can resemble a
reverberation at constant delay from the direct P. Subtracting a common
trace then removes energy from both. Use ``rf_moveout_resolution`` to
assess this ambiguity before applying a common-trace subtraction.

For one position, let each station see an identical pulse shifted by
its modeled delay. After removing the weighted mean trace, the fraction
of weighted pulse energy left is one minus the weighted average of the
pulse autocorrelation over all station pairs. The calculation uses
zero padding and approximates fractional lags by linear interpolation
of the autocorrelation. Supply the actual RF shaping pulse and the
station weights of each aperture you want to compare. Exclude a station
by giving it zero weight. Pass finite differential times in seconds
with the same station order as the columns of the weight matrix.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import rf_moveout_resolution

   # Two stations and two trial positions. The first has no moveout.
   delays = np.array([[40.0, 60.0], [40.0, 61.0]])
   pulse = np.array([0.0, 1.0, 0.0])
   apertures = np.array([[1.0, 1.0], [1.0, 0.0]])
   fraction = rf_moveout_resolution(delays, pulse, 0.05, apertures)
   np.testing.assert_allclose(fraction, [[0.0, 0.5], [0.0, 0.0]])

The first aperture can distinguish the separated impulses at the second
position. The single-station aperture loses the entire pulse at both
positions. A wider pulse can change this result. Real receivers can
differ in amplitude, waveform and path. This calculation predicts a
geometric limitation under the common-pulse model. It does not measure
the presence of a conversion, set an acceptance threshold, or change
the RF weights. Dividing amplitudes by a small returned fraction can
severely amplify noise.


At a single station, the rows can instead represent independent
earthquake families. Use one delay per family and trial depth, measured
relative to that family's direct P. This tests whether subtracting a
station waveform at fixed lag would also remove a predicted conversion.
For example, compare two sets of events with the same count and a
different spread of predicted delays.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_weights import rf_moveout_resolution

   time = np.arange(-240, 241) * 0.05
   u = (np.pi * 0.125 * time) ** 2
   pulse = (1 - 2 * u) * np.exp(-u)
   delays = np.array([44.0, 44.1, 44.2, 42.0, 45.0, 48.0])[:, None]
   groups = np.array([[1, 1, 1, 0, 0, 0], [0, 0, 0, 1, 1, 1]])
   fraction = rf_moveout_resolution(delays, pulse, 0.05, groups)[:, 0]
   assert fraction[0] < fraction[1]

With independent equal-variance white noise, equal weights and a
known common pulse amplitude pattern, removing the mean also projects
the signal template. For equal amplitudes the standard error of a
fitted common amplitude increases by a factor of :math:`1/\sqrt{R}`
relative to a known, removable station contribution. At zero resolution
the two terms cannot be separated this way. This calculation uses the
mean of all records. Subtracting the mean of the *other* records from
each of :math:`n` records scales the residual by :math:`n/(n-1)`.
Neither prediction is a migrated image gain.

A reverberation correction that stretches time by ray parameter
changes pulse widths as well as delays. In that case, transform the
full synthetic traces through the proposed correction and migration
before using it on observed data. Check amplitude retention and
adjacent depth bands on the same paths. A repeatable early H–κ stack
alone cannot establish late signal preservation.

For a plane wave, use the dot product of each station's horizontal
offset in km and the trial slowness offset in s/km as its delay. Both
vectors must use the same coordinate axes. As a check, a continuous
Gaussian aperture of standard deviation :math:`\sigma` along the
slowness offset and a Ricker pulse of peak frequency :math:`f_0`
give the following fraction of energy in the weighted mean trace:

.. math::

   1 - R = \left[1 + 2(\pi f_0 \sigma |\Delta u|)^2\right]^{-5/2}.

Here :math:`R` is the residual energy fraction returned by
``rf_moveout_resolution``. The expression follows by averaging the
squared Gaussian aperture response over the Ricker power spectrum.
A finite, irregular array can give different results in different
directions. Use the actual receiver offsets and weights to evaluate
that case. This energy fraction does not describe the time at which
a migration operator samples each slowness branch.


Estimating a P source wavelet from an array
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The experimental ``estimate_array_wavelets`` function constructs an
incident P wavelet for each receiver in one earthquake gather. It can
supply external wavelets to NS-GID and group-sparse GID. For a single
common inverse, ``CNRArrayDecon`` accepts a beam from the caller.
``MCXcorStacking.align_and_stack`` supports alignment and robust stacking.
Here the shared estimate excludes a group of receivers at a time and
each receiver gets its own residual timing, signed amplitude and
frequency-dependent mixture of local and shared waveforms.

Correct instrument response, align on P and check the component convention
before calling this function. For particle motion with appreciable
inclination, an observed vertical trace can contain both P and SV.
Where a free-surface transform is appropriate, use each station's
backazimuth, incident slowness and near-surface velocities to obtain
longitudinal L first. An aligned vertical trace is another possible input
when it is a suitable proxy for the source. Use consistent units, sample
rates, filtering and polarity conventions across the array. Keep the
noise segment in the same component and units as the direct wavelet.

Let the incident signal at receiver i be a signed, delayed and scaled
version of a common pulse plus receiver-specific structure and noise.
For each held group, the other stations supply a robust template. The
algorithm starts from the most representative trace by absolute waveform
correlation, then alternates between bounded sub-sample alignment, gain
fitting and residual-based reweighting. The held receiver's early P
window sets the lag and signed gain used to map the template back to
that receiver's original grid. A positive lag means a later arrival.
The sign is relative to the training beam, whose orientation can vary
between folds. A reversal warrants a check of geometry and polarity.

Scale and center the held receiver's early samples independently
of its complete wavelet. In a long source window the end taper can
overlap the fit interval. Centering the whole record before applying
that taper would allow a late pulse to affect the early gain and lag.
The held fit therefore uses untapered early samples. The training
beam and local wavelet keep their original taper.

For a simple control use ``mean``, the arithmetic average of the
normalized training traces on their common P grid. It uses neither
a fitted residual shift nor a polarity correction at the held station.
Its scale matches the centered RMS of the held early samples on the
overlap with the training grid. Samples outside the fit interval
cannot set the amplitude of this control. A flat early target, a
constant training mean in the overlap or insufficient overlap gives
a zero control. Exclude such rows when computing normalized similarity.

To test a forecast on later samples, use ``shared`` and exclude rows
marked ``fallback``. A fallback copies the local waveform and would
give spurious agreement. The blended ``robust`` output uses later
samples from the receiver by design. Choose a prediction interval
outside the alignment window and inside the flat part of the taper.
Report support and check how the result changes when nearby stations
are also excluded from training. Coherent later arrivals can include
energy unrelated to the earthquake source.

The blended output moves the local spectrum toward the template most
where early alignment is reliable and the spectral difference can be
explained by pre-event noise. A strong local difference relative to
noise reduces that contribution. This is a noise model for estimating
an incident wavelet. Shared depth phases and coherent noise can also
enter the template. The lag bound should reflect the uncertainty after
initial alignment. A wide search can align a different cycle.

The example uses short synthetic direct P records. Keep all channels
for a given station in the same fold and keep row order consistent.
Supply actual first-sample times relative to the picks, including any
fractional offset. The estimator does not shift the seismograms.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_wavelet import estimate_array_wavelets
   from mspasspy.ccore.seismic import TimeReferenceType, TimeSeries

   dt = 0.05
   rng = np.random.default_rng(103)
   n = 12
   starts = -5.0 + rng.uniform(-0.02, 0.02, n)
   time = starts[:, None] + dt * np.arange(501)
   shift = rng.uniform(-0.25, 0.25, (n, 1))
   pulse = (time - shift) / 0.45
   direct = pulse * np.exp(-0.5 * pulse**2) + rng.normal(0, 0.03, time.shape)
   noise = rng.normal(0, 0.03, (n, 2000))
   groups = np.arange(n) % 3
   estimate = estimate_array_wavelets(direct, noise, dt, starts, groups)
   assert estimate["robust"].shape == direct.shape

   def external_source(i):
       samples = estimate["robust"][i]
       source = TimeSeries(len(samples))
       source.set_dt(dt)
       source.set_t0(float(starts[i]))
       source.tref = TimeReferenceType.Relative
       source.set_live()
       for j, value in enumerate(samples):
           source.data[j] = float(value)
       return source

   assert external_source(0).t0 == starts[0]

For a real gather, replace the synthetic inputs with the corresponding
station windows. With the matching P-relative three-component record
``seis``, use the returned ``TimeSeries`` as follows.

.. code-block:: python

   from mspasspy.algorithms.RFdeconProcessor import RFdecon
   from mspasspy.ccore.seismic import Seismogram

   def receiver_function(seis, i, mode="ns_gid"):
       return RFdecon(
           Seismogram(seis), alg="FrequencyDomainGID",
           deconvolution_type=mode, wavelet=external_source(i),
       )

Select ``mode="group_sparse"`` to use the alternative solver. Configure
the GID sample interval and windows for the actual data. Inspect the
returned object's live state and error log. The external wavelet and
record must lie on the same physical sample grid. A requested analysis
window can start between samples. The validator uses the nearest datum
sample as the native analysis origin. A fractional mismatch between
the external wavelet and that grid requires explicit resampling.

Compare ``robust`` against ``local`` (preprocessed single station),
``mean`` (normalized arithmetic stack) and ``shared`` (fitted template).
Inspect ``fallback``, ``training_ess``, ``correlation`` and
``shared_fraction``. A local fallback cannot count as a successful
independent prediction. Check waveform stability with noise
perturbations and compare migration on the same geometric support
before changing production settings.


Checking the beam with disjoint station groups
""""""""""""""""""""""""""""""""""""""""""""""

Use the experimental ``estimate_array_wavelet_consensus`` when you want to
check how much the fitted P waveform depends on the choice of training
stations. It takes the same inputs as ``estimate_array_wavelets`` and
requires exactly five populated station groups. Keep repeated records
from the same station together. Distribute the aperture across the groups
if you want to compare estimates with similar illumination.

For each held group, divide the other four groups into two pairs in all
three possible ways. Each pair supplies a separate prediction of the
incident P wave at the receiver. A signed, energy-normalized inner product
penalizes differences in waveform, polarity and amplitude. A failed
prediction or a fit at a positive search limit gives that comparison
zero weight. Both predictions use the held receiver's early P to fit
gain and lag. They can also share source-side coda or coherent noise.

The median of the three nonnegative scores controls how much of the
array correction to apply. An unusable fit from the full set of training
stations sets this median to zero. The returned ``consensus`` wavelet
equals the **original input** plus ``agreement`` times the difference
between ``robust`` and ``local``. At zero agreement the input is preserved,
including its original mean and ends. At unit agreement the correction
still retains the difference between the original and tapered inputs.

.. code-block:: python

   from mspasspy.algorithms.rf_array_wavelet import estimate_array_wavelet_consensus

   # Reuse the synthetic records above, with one record per station.
   five_groups = np.arange(n) % 5
   checked = estimate_array_wavelet_consensus(direct, noise, dt, starts, five_groups)
   assert checked["pair_agreement"].shape == (n, 3)
   keep = checked["agreement"] == 0
   np.testing.assert_array_equal(checked["consensus"][keep], direct[keep])

To use this result with either GID solver, set ``samples`` in
``external_source`` above to ``checked["consensus"][i]``. This check
calls the beam estimator eleven times per event. Use ``agreement`` to
inspect the stability of the fitted predictions. It is neither a
probability of a correct source estimate nor a reason to reject a trace
by itself. A stable source estimate can still yield a poor RF. Check
solver convergence, zero outputs and independent image repeatability.

**Predicting a later part of the incident P wave**

Two beams can agree on the direct pulse and still predict the coda
poorly. To check how much of a later segment transfers across receivers,
set an optional P-relative ``prediction_window`` after the fit window.
Choose the interval before inspecting the results. It must cover at
least four native samples per station. Both windows must avoid the
tapered ends of the input. Keep the prediction interval within the
incident-wavelet window. This example
reuses the synthetic inputs above.

.. code-block:: python

   trial = estimate_array_wavelet_consensus(
       direct, noise, dt, starts, five_groups, prediction_window=(10.0, 18.0)
   )
   scale = trial["prediction_scale"]
   count = trial["prediction_count"]
   assert np.all((0 <= scale) & (scale <= 1))
   np.testing.assert_array_equal(trial["consensus"], checked["consensus"])

For each held group the other four groups supply all calibration data.
Across the three possible splits, one pair predicts the other pair and
then the roles reverse. For each usable forecast :math:`x` of observed
samples :math:`y`, divide both vectors by the norm of :math:`y`. Fit
one slope through the origin to the pooled vectors and clip it to
[0, 1]. This limits the shared contribution when early alignment alone
would overpredict the later waveform. Predictions with failed alignment,
a lag at a positive search boundary or zero energy in either vector
do not enter the fit.

``prediction_count`` counts usable forecasts, including repeated
predictions of the same station. A count of zero produces a scale of
zero and indicates missing support. A zero scale with positive support
means the training data did not favor a positive slope. The same
scale and count apply to all receivers in the held group. Compare the
scaled and unscaled shared predictions against held observations in
the specified interval, excluding unsupported fits consistently.
The two-group calibration may transfer poorly to a four-group beam.

For a prepared event gather, request the same diagnostic through
``RFdecon_event``. The prediction interval is inside the configured source
window. The source window supplies the samples for the source estimate.
The prediction interval supplies the samples for evaluating the late
forecast.

.. code-block:: python

   from mspasspy.algorithms.rf_event import RFdecon_event

   solved = RFdecon_event(
       ensemble,
       method="group_sparse",
       source="consensus",
       min_p_snr=2.0,
       wavelet_window=(-5.0, 20.0),
       wavelet_options={"prediction_window": (10.0, 18.0)},
   )
   diagnostics = solved["diagnostics"]
   if "wavelet" in diagnostics:
       row_by_input = {
           index: row for row, index in enumerate(diagnostics["prepared_indices"])
       }
       fit = diagnostics["wavelet"]
       for rf, index in zip(solved["ensemble"].member, solved["indices"], strict=True):
           row = row_by_input[index]
           group = diagnostics["folds"][row]
           scale = fit["prediction_scale"][row]
           count = fit["prediction_count"][row]
           print(rf["sta"], group, scale, count)

The fold and prediction arrays follow the order in
``diagnostics["prepared_indices"]``, which excludes stations rejected during
preparation. The output ensemble follows ``solved["indices"]``, which also
excludes stations whose solve failed. Both index arrays refer to the input
ensemble. Use those indices to associate diagnostic rows with the surviving
RFs. Station wavelets are evaluated on their native P-relative clocks,
including fractional sample offsets.

The diagnostic leaves all wavelet estimates unchanged. Applying a
constant factor to the entire source would also rescale the direct P
pulse. Check the effect of any waveform changes on RF amplitudes and
on independent events before using them for imaging. For an additional
check, hold out spatially contiguous groups of stations along and across
the incident direction. Nearby sites can share coherent noise and
propagation effects even across group boundaries.


Joint array deconvolution for a single event
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The experimental ``array_deconvolution`` function fits the observed SV
waveforms of an entire event jointly. A penalty on the vector of
coefficients at each shared conversion coordinate favors support that
recurs across the array. A separate L1 penalty can suppress individual
station coefficients within that coordinate. Amplitude and polarity are
free at each station.

Before inversion, select one event, resolve duplicate stations, and align
the SV, L, coordinates, and modeled delay rows in the same order. Use
consistent rotation, filtering, gain and polarity. Resample to one sample
interval with antialias filtering as needed. Screen out records with
structural gaps or masked samples. Supply the paired SV and L waveforms
from before deconvolution, including the SV coda to be fitted. The method
models that SV as convolution of the station's L source wavelet with its
SV reflectivity.

For the sparse and subspace inverses, inspect the direct L source window for a
constant offset. As a preprocessing comparison, remove the mean of each
station's L source window, SV window, and independent pre-P noise
segment separately before fitting and calibrating on the comparably
processed data. Both solvers use the supplied samples directly.
Window-specific demeaning changes the wavelet and fitted data, so compare
the resulting fits and injection recovery under the same window choices.

The input SV and source wavelets may have different sample counts but use
the same sample interval ``dt``. Supply one P-relative SV start time per
station, or a scalar for a shared start time. Cut the source wavelets so
``wavelet_zero`` is the same integer index of time zero in all rows.
Station-specific time origins and any source timing corrections should be
accounted for consistently in the modeled delays. Each column of
``comparison_times`` contains one P-relative delay in seconds per station
at the same conversion coordinate, such as an ordered depth in an
external velocity model. Times in every row must be finite and strictly
increasing. The same externally supplied coordinates define the full
comparison domain throughout inversion.

At station :math:`i`, the linear operator :math:`A_i` scatters each
coefficient :math:`X_{ik}` to the two adjacent native samples at
:math:`(\tau_{ik}-t_{0,i})/\Delta t` with linear weights. It applies
linear convolution with the station's L wavelet divided by its L2 norm.
The result is cropped to the native SV sample range using
``wavelet_zero``. The observed SV :math:`d_i` is divided by the same
wavelet norm to form :math:`\tilde d_i`. Unsupported coefficients are
fixed at zero. The minimized objective is

.. math::

   \frac{1}{2}\sum_i q_i\,\lVert A_i X_i-\tilde d_i\rVert_2^2
   + \frac{\gamma}{2}\sum_k X_{:k}^{\mathsf T} L_k X_{:k}
   + \lambda_{\mathrm{group}}\sum_k\lVert X_{:k}\rVert_2
   + \lambda_{\mathrm{L1}}\sum_{i,k}|X_{ik}|.

The optional positive weights :math:`q_i` are normalized to mean one and
are one by default. The graph at coordinate :math:`k` includes only
edges between stations that support that coordinate. Its Laplacian
:math:`L_k` is normalized by the maximum degree in the original
adjacency matrix. Supply symmetric nonnegative adjacency with zeros on
the diagonal when using a positive spatial penalty :math:`\gamma`.
Choose edges based on the spatial scale and geometry over which amplitudes
can reasonably be smoothed. An isolated station still participates in
the group penalty at each supported coordinate.

Pass ``group_penalty``, ``sparsity_penalty``, and ``spatial_penalty``
as objective coefficients. The solver does not estimate them implicitly.
The optional ``estimate_array_penalties`` helper uses an independent
pre-P noise segment for each station with the same processing, sample
interval, and sample count as the target SV. Supply noise in original SV
units. The helper projects normalized noise into the modeled coordinate
grid using the weighted adjoint. Only columns whose wavelet-convolved
atoms fit fully in every station's recording contribute to its estimates.
The helper returns an empirical group penalty, an L1 penalty for the
joint solver, and a scalar-only L1 penalty for a comparison. It raises
``ValueError`` if there are no complete calibration columns or no
nonzero projected noise scale. Inspect the inputs before choosing
alternative calibration data or passing explicit penalties. A station
with strong projected pre-P noise can dominate the group calibration.
Inspect ``station_projected_noise_share``, the fraction of squared
weighted noise projection on the complete columns for each station.
The group threshold can produce a converged all-zero fit for an entire
event and suppress weak conversions. Before applying these penalties to
field data, test recovery with independent events and signed waveform
injections through the expected conversion paths, using the same
pre-event noise calibration. Compare injected-signal recovery against
background and examine the fraction of all-zero events.

The example below creates a small synthetic event from a prescribed
reflectivity, including a local conversion and one unsupported station at
the last coordinate. It uses a graph edge between the first two stations
and noise separate from the synthesized observations.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_decon import (
       RFArrayOperator,
       array_deconvolution,
       estimate_array_penalties,
   )

   dt, sample_count, wavelet_zero = 0.25, 200, 4
   starts = np.array([-5.0, -4.9, -5.1])
   pulse_time = dt * (np.arange(9) - wavelet_zero)
   pulse = np.exp(-(pulse_time / 0.3) ** 2)
   wavelets = np.array([1.0, 0.95, 1.12])[:, None] * pulse
   delays = np.array([
       [8.0, 16.0, 24.0, 32.0, 40.0],
       [8.2, 16.3, 24.5, 32.6, 40.8],
       [8.4, 16.5, 25.0, 33.0, 46.0],
   ])
   adjacency = np.array([[0.0, 1.0, 0.0], [1.0, 0.0, 0.0], [0.0, 0.0, 0.0]])
   operator = RFArrayOperator(
       wavelets, dt, starts, wavelet_zero, delays, sample_count
   )
   injected = np.zeros_like(delays)
   injected[:, 1] = [1.0, 0.9, 0.8]
   injected[2, 2] = -0.7
   rng = np.random.default_rng(8124)
   pre_p = rng.normal(0.0, 0.01, operator.data_shape)
   sv = operator.forward(injected) * operator.wavelet_norms[:, None]
   sv += rng.normal(0.0, 0.01, sv.shape)
   penalties = estimate_array_penalties(
       pre_p, wavelets, dt, starts, wavelet_zero, delays
   )
   result = array_deconvolution(
       sv, wavelets, dt, starts, wavelet_zero, delays,
       group_penalty=penalties["group_penalty"],
       sparsity_penalty=penalties["sparsity_penalty"],
       spatial_penalty=0.1, adjacency=adjacency,
   )
   rf = result["receiver_functions"]
   assert result["converged"]
   assert result["available_support"][-1] == 2
   assert result["reflectivity"][2, 2] < -0.5

The ``reflectivity`` matrix has station rows and model-coordinate
columns. The ``receiver_functions`` array places these unshaped signed
estimates on the original per-station time grids. Predicted SV and
residual are returned in the original SV units. Review ``iterations``,
``converged``, ``optimality`` and ``objective_history`` before using
a fit. The per-column ``support`` counts nonzero coefficients,
``available_support`` counts eligible stations, and ``coherence``
measures polarity agreement among nonzero amplitudes. These are fit
diagnostics. When ``zero_model`` is true, the fitted RFs are all zero.
This can be a converged solution when the data do not overcome the
penalty threshold. Compare model assumptions, signal and pre-P noise
scales, and native support before changing penalties. Validate inferred
structure on held-out events with the applicable forward imaging
geometry, including nearby background, coverage, and independent
waveform or imaging baselines.


Unthresholded array inversion in a station subspace
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The experimental ``array_subspace_deconvolution`` provides a smooth,
unthresholded comparison for ``array_deconvolution``. Supply an
orthonormal station-by-mode basis :math:`U` in the same station order as
the waveform rows. For each shared conversion coordinate, the solver fits
signed mode amplitudes :math:`Z`. The station reflectivity is
:math:`X=M\odot(UZ)`, where :math:`M` combines native temporal support
with an optional Boolean physical mask. As in the sparse array inverse,
the fit uses the station source wavelets and P-relative delays, with each
station's source and observations normalized by its source wavelet L2
norm. The objective is the weighted data misfit plus
:math:`\text{ridge}\,\lVert Z\rVert_F^2/2`. Specify a positive
``ridge`` coefficient explicitly. The function uses LSMR, a matrix-free
least-squares method, and returns the unshaped original-grid RF,
original-unit SV prediction and residual, signed station reflectivity,
and latent mode coefficients.

For example, a graph Laplacian on station coordinates can supply the
basis. Choose the graph and rank before inspecting the desired arrivals.
The following example uses synthetic coordinates in a planar local
kilometer system. The eigenvalue cutoff keeps whole tied eigenspaces.
An orthogonal change of basis in the retained subspace leaves the
modeled waveforms invariant up to numerical tolerance.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_subspace import array_subspace_deconvolution

   # Same row order for coordinates, SV, L wavelets, and modeled delays.
   xy_km = np.array([[0.0, 0.0], [25.0, 0.0], [50.0, 0.0], [75.0, 0.0]])
   distance = np.linalg.norm(xy_km[:, None] - xy_km[None, :], axis=-1)
   adjacency = np.exp(-0.5 * (distance / 35.0) ** 2)
   adjacency[distance > 70.0] = 0.0
   np.fill_diagonal(adjacency, 0.0)
   laplacian = np.diag(adjacency.sum(axis=1)) - adjacency
   values, vectors = np.linalg.eigh(laplacian)
   rank = 2
   tie_tolerance = 1e-12 * max(1.0, np.max(np.abs(values)))
   basis = vectors[:, values <= values[rank - 1] + tie_tolerance]

   dt, t0 = 0.25, -5.0
   delays = np.tile([10.0, 12.0, 15.0], (4, 1))
   wavelets = np.ones((4, 1))  # Unit impulse sources for this synthetic case.
   sv = np.zeros((4, 121))
   sv[:, 60] = 0.15
   sv[0, 80] = -0.55
   result = array_subspace_deconvolution(
       sv, wavelets, dt, t0, 0, delays, basis, ridge=0.1
   )
   assert result["converged"]

Use a distance measure appropriate to the array footprint. Station
geometry controls the retained modes. Graph disconnection and tied or
near-tied eigenvalues can make an exact-rank truncation sensitive to
station order or numerical perturbations. Include the full tied
eigenspace, and keep all row indices aligned if stations are reordered.
A low-rank basis may attenuate or spread laterally rough or local
conversions. Independent events and waveform injections at different
spatial scales can test that limitation.

Inspect ``converged``, ``stop_reason``, and ``optimality`` together.
``optimality`` is the relative normal-equation residual, while the
``tolerance`` input controls the solver's residual stopping criteria.
An iteration or conditioning limit needs a convergence check before the
fit is interpreted. Compare the solution and objective under a tighter
tolerance, especially when weakly constrained coefficients affect a
downstream image. Dense nonzero coefficients occur with this objective,
so nonzero support describes the solution numerically. It does not
identify the presence of a conversion.


Array spectral deconvolution with station holdout
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use the experimental ``rf_array_spectral`` module to ask how much of a
station's SV waveform can be predicted from the rest of the same event.
The predictor needs the station's own direct L wavelet and modeled
delays. It has no access to that station's SV or noise samples. A second
step uses the station's actual SV to estimate its receiver function.

Supply a single event on a uniform time grid in seconds, with rows
aligned by station. ``lag0`` is the lag of the first SV sample relative
to the source wavelet's zero sample. Account for fractional offsets
between that sample and the measured P pick when mapping the RF back to
the archive. Every column of ``comparison_times`` must represent the same
conversion coordinate across stations. Use station-specific slowness
and a consistent velocity model. Supply a dense delay grid over the
usable lag interval, including any nuisance intervals needed at the
ends. Samples outside a station's RF window contribute zero mass.
Restrict interpretation to the common interior.

For each station the solver removes the mean of the SV, direct L and
pre-event SV windows separately and applies a Tukey taper with shape
parameter 0.1. It divides the cross-spectrum by the source power plus
a stabilizer. The stabilizer adds one percent of peak source power to
pre-event noise power smoothed over approximately 0.04 Hz and scaled
by the source-to-noise window length ratio. Equal-length SV and noise
windows must have comparable gains. This model assumes stationary noise.

The solver low-pass filters the individual RFs before transferring
signed impulse mass to the modeled grid. Two templates predict each
station from the remaining stations. One averages across the event.
The other also weights by the supplied adjacency and falls back to the
first at isolated stations. Both use inverse pre-event RF RMS in
0.04–0.35 Hz, clipped to 0.25–4 times the training median, multiplied
by optional positive ``quality_weights``. These can encode independent
illumination information. Exclude any information from held-out SV
when computing training weights.

The following synthetic example builds out-of-fold predictions. The
station graph and delay grid are illustrative. Set them from survey
geometry before processing field data.

.. code-block:: python

   import numpy as np
   from mspasspy.algorithms.rf_array_spectral import (
       array_spectral_deconvolution,
       fit_array_prediction_weights,
       predict_array_waveforms,
   )

   rng = np.random.default_rng(731)
   n, m, dt, lag0, zero = 12, 801, 0.1, -5.0, 30
   station = np.arange(n)
   t = lag0 + dt * np.arange(m)
   u = dt * (np.arange(101) - zero)
   source = u * np.exp(-0.5 * (u / 0.7) ** 2)
   wavelets = np.tile(source, (n, 1))
   noise = rng.normal(0, 0.002, (n, m))
   sv = rng.normal(0, 0.002, (n, m))
   sv[:, 240:341] += 0.12 * wavelets
   times = np.tile(t[::2], (n, 1))
   edges = np.exp(-0.5 * ((station[:, None] - station) / 2) ** 2)
   np.fill_diagonal(edges, 0.0)

   event_prediction = np.empty_like(sv)
   local_prediction = np.empty_like(sv)
   for fold in range(3):
       held = station % 3 == fold
       train = ~held
       pred = predict_array_waveforms(
           sv[train], wavelets[train], noise[train], dt, zero, lag0,
           times[train], wavelets[held], times[held], edges[held][:, train],
       )
       event_prediction[held] = pred["global_prediction"]
       local_prediction[held] = pred["local_prediction"]

   fit = fit_array_prediction_weights(
       sv, event_prediction, local_prediction, sample_mask=(t >= 5) & (t <= 65)
   )
   result = array_spectral_deconvolution(
       sv, wavelets, noise, dt, zero, lag0, times, edges,
       global_weight=fit["global_weight"], local_weight=fit["local_weight"],
   )
   assert result["receiver_functions"].shape == sv.shape

The fitted coefficients minimize the mean of each station's squared
prediction error divided by its observed energy. They are nonnegative
and sum to at most one. A zero forecast has relative squared error one.
The fitted error is a calibration statistic. For a generalization test,
set aside an outer group of stations before the entire example, fit on
the remaining stations, and evaluate the frozen combination on that
outer group. Keep all records from a station in the same fold. Apply
any scoring filter identically to observations and both predictions.

For each station, let :math:`P` be the Fourier transform of its
combined template, :math:`Y` the SV spectrum, :math:`W` the centered
source spectrum at the correct time origin and :math:`\lambda` the
stabilizer. The updated spectrum is

.. math::

   H = \frac{\overline{W}Y + \lambda P}{|W|^2 + \lambda}.

The returned RFs are unshaped. Inspect ``prior_gain`` for frequencies
dominated by the prior. Use zero coefficients to reproduce the
individual station solution. A coherent source artifact can transfer
between stations, and a strong prior can suppress a local conversion.
Test these risks using independent events, shuffled station geometry,
signed injections and migration with identical spatial support.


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
