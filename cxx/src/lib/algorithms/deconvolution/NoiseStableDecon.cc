#include "mspass/algorithms/deconvolution/NoiseStableDecon.h"
#include "mspass/algorithms/amplitudes.h"
#include "mspass/algorithms/deconvolution/GIDDeconUtil.h"
#include "mspass/utility/MsPASSError.h"
#include <algorithm>
#include <cmath>
#include <utility>

namespace mspass::algorithms::deconvolution {
using namespace std;
using namespace mspass::seismic;
using namespace mspass::utility;
using mspass::algorithms::amplitudes::normalize;

namespace {
double get_double_default(const Metadata &md, const string &key,
                          const double default_value) {
  if (md.is_defined(key))
    return GetDoubleRequired(md, key);
  return default_value;
}
bool get_bool_default(const Metadata &md, const string &key,
                      const bool default_value) {
  if (md.is_defined(key))
    return GetBoolDefault(md, key, default_value);
  return default_value;
}
double folded_frequency(const int k, const int nfft, const double dt) {
  const int kfold = min(k, nfft - k);
  return static_cast<double>(kfold) / (static_cast<double>(nfft) * dt);
}
} // namespace

NoiseStableDecon::NoiseStableDecon()
    : FFTDeconOperator(), ScalarDecon(), mu_min(3.0e-3), alpha(1.0),
      noise_floor(1.0e-12), gain_max(1.0e3), snr_taper_low(1.0),
      snr_taper_high(3.0), use_reliability_taper(false),
      noise_vector_loaded(false), noise_spectrum_loaded(false),
      processed(false), max_gain_actual(0.0), noise_amplification(0.0),
      effective_bandwidth_fraction(0.0) {}

NoiseStableDecon::NoiseStableDecon(const Metadata &md)
    : FFTDeconOperator(md), noise_vector_loaded(false),
      noise_spectrum_loaded(false), processed(false) {
  this->read_metadata(md);
}

NoiseStableDecon::NoiseStableDecon(const Metadata &md,
                                   const std::vector<double> &wavelet,
                                   const std::vector<double> &data)
    : FFTDeconOperator(md), noise_vector_loaded(false),
      noise_spectrum_loaded(false), processed(false) {
  this->read_metadata(md);
  this->wavelet = wavelet;
  this->data = data;
}

int NoiseStableDecon::read_metadata(const Metadata &md) {
  const string base_error("NoiseStableDecon::read_metadata: ");
  int nfft_from_win = ComputeFFTLength(md);
  int new_sample_shift = ComputeDeconSampleShift(md);
  if (new_sample_shift < 0 || new_sample_shift > nfft_from_win)
    throw MsPASSError(base_error +
                          "computed sample_shift is outside fft buffer",
                      ErrorSeverity::Fatal);
  if (nfft_from_win != nfft)
    this->change_size(nfft_from_win);
  sample_shift = new_sample_shift;
  mu_min = get_double_default(md, "ns_gid_mu_min", 3.0e-3);
  alpha = get_double_default(md, "ns_gid_alpha", 1.0);
  noise_floor = get_double_default(md, "ns_gid_noise_floor", 1.0e-12);
  gain_max = get_double_default(md, "ns_gid_gain_max", 1.0e3);
  snr_taper_low = get_double_default(md, "ns_gid_snr_taper_low", 1.0);
  snr_taper_high = get_double_default(md, "ns_gid_snr_taper_high", 3.0);
  use_reliability_taper =
      get_bool_default(md, "ns_gid_use_reliability_taper", false);
  if (mu_min <= 0.0)
    throw MsPASSError(base_error + "ns_gid_mu_min must be positive",
                      ErrorSeverity::Fatal);
  if (alpha < 0.0)
    throw MsPASSError(base_error + "ns_gid_alpha cannot be negative",
                      ErrorSeverity::Fatal);
  if (noise_floor <= 0.0)
    throw MsPASSError(base_error + "ns_gid_noise_floor must be positive",
                      ErrorSeverity::Fatal);
  if (gain_max <= 0.0)
    throw MsPASSError(base_error + "ns_gid_gain_max must be positive",
                      ErrorSeverity::Fatal);
  if (snr_taper_high <= snr_taper_low)
    throw MsPASSError(base_error +
                          "ns_gid_snr_taper_high must exceed taper_low",
                      ErrorSeverity::Fatal);
  shapingwavelet = ShapingWavelet(md, nfft);
  max_gain_actual = 0.0;
  noise_amplification = 0.0;
  effective_bandwidth_fraction = 0.0;
  return 0;
}

void NoiseStableDecon::changeparameter(const Metadata &md) {
  this->read_metadata(md);
  result.clear();
  winv = ComplexArray();
  processed = false;
}

void NoiseStableDecon::loadnoise(const std::vector<double> &noise) {
  if (noise.empty())
    throw MsPASSError("NoiseStableDecon::loadnoise: noise vector cannot be "
                      "empty",
                      ErrorSeverity::Invalid);
  this->noise = noise;
  cached_noise_power.clear();
  noise_vector_loaded = true;
  noise_spectrum_loaded = false;
  result.clear();
  winv = ComplexArray();
  processed = false;
}

void NoiseStableDecon::loadnoise(const CoreTimeSeries &noise_in) {
  this->loadnoise(noise_in.s);
}

void NoiseStableDecon::loadnoise(const PowerSpectrum &noise_spectrum_in) {
  ValidatePowerSpectrumCoversDC(noise_spectrum_in,
                                "NoiseStableDecon::loadnoise");
  noise_spectrum = noise_spectrum_in;
  cached_noise_power.clear();
  noise_spectrum_loaded = true;
  noise_vector_loaded = false;
  result.clear();
  winv = ComplexArray();
  processed = false;
}

int NoiseStableDecon::load_wavelet_welch_noise(
    const vector<double> &noise_samples, const int wavelet_samples) {
  if (noise_samples.empty() || wavelet_samples <= 0 || wavelet_samples > nfft)
    throw MsPASSError("NoiseStableDecon::load_wavelet_welch_noise: invalid "
                      "noise length or wavelet aperture for the FFT grid",
                      ErrorSeverity::Invalid);
  if (!all_of(noise_samples.begin(), noise_samples.end(), [](const double value) {
        return isfinite(value);
      }))
    throw MsPASSError("NoiseStableDecon::load_wavelet_welch_noise: nonfinite "
                      "noise sample",
                      ErrorSeverity::Invalid);
  const size_t aperture =
      min(noise_samples.size(), static_cast<size_t>(wavelet_samples));
  const size_t last_start = noise_samples.size() - aperture;
  const size_t stride = max<size_t>(1, aperture / 2);
  // Equal spacing places the last segment at the end without adding a
  // nearly duplicate terminal segment. The spacing is approximately 50%.
  const size_t intervals =
      last_start > 0 ? max<size_t>(1, (last_start + stride / 2) / stride) : 0;
  const size_t segments = intervals + 1;
  const double scale = static_cast<double>(wavelet_samples) /
                       (aperture * static_cast<double>(segments));
  vector<double> power(nfft, 0.0);
  if (segments > 1 && aperture <= static_cast<size_t>(nfft) / aperture) {
    vector<double> autocorrelation(nfft, 0.0);
    // For very short apertures the FFT of the summed autocorrelations is
    // equivalent and avoids one large FFT per handful of input samples.
    for (size_t i = 0; i < segments; ++i) {
      const size_t start = i * last_start / intervals;
      for (size_t lag = 0; lag < aperture; ++lag)
        for (size_t j = 0; j < aperture - lag; ++j)
          autocorrelation[lag] +=
              noise_samples[start + j] * noise_samples[start + j + lag];
    }
    for (size_t lag = 1; lag < aperture; ++lag)
      autocorrelation[nfft - lag] = autocorrelation[lag];
    ComplexArray spectrum(nfft, autocorrelation.data());
    gsl_fft_complex_forward(spectrum.ptr(), 1, nfft, wavetable, workspace);
    for (int k = 0; k < nfft; ++k) {
      const double real = spectrum[k].real();
      power[k] = isfinite(real) ? max(0.0, real) * scale : real;
    }
  } else {
    ComplexArray spectrum(nfft);
    auto *const buffer = spectrum.ptr();
    const size_t fft_values = 2 * static_cast<size_t>(nfft);
    for (size_t i = 0; i < segments; ++i) {
      const size_t start = intervals > 0 ? i * last_start / intervals : 0;
      // The transform overwrites its input. Reload the interleaved real
      // samples and clear the imaginary and padding entries for each segment.
      for (size_t j = 0; j < aperture; ++j) {
        buffer[2 * j] = noise_samples[start + j];
        buffer[2 * j + 1] = 0.0;
      }
      fill(buffer + 2 * aperture, buffer + fft_values, 0.0);
      gsl_fft_complex_forward(buffer, 1, nfft, wavetable, workspace);
      for (int k = 0; k < nfft; ++k)
        power[k] += norm(spectrum[k]);
    }
    if (scale != 1.0)
      for (auto &value : power)
        value *= scale;
  }
  if (!all_of(power.begin(), power.end(), [](const double value) {
        return isfinite(value);
      }))
    throw MsPASSError("NoiseStableDecon::load_wavelet_welch_noise: nonfinite "
                      "noise power",
                      ErrorSeverity::Invalid);
  noise_vector_loaded = false;
  noise_spectrum_loaded = false;
  cached_noise_power = std::move(power);
  result.clear();
  winv = ComplexArray();
  processed = false;
  return static_cast<int>(segments);
}

double NoiseStableDecon::reliability_taper(const double snr) const {
  if (!use_reliability_taper)
    return 1.0;
  if (snr <= snr_taper_low)
    return 0.0;
  if (snr >= snr_taper_high)
    return 1.0;
  double x = (snr - snr_taper_low) / (snr_taper_high - snr_taper_low);
  return x * x * (3.0 - 2.0 * x);
}

vector<double> NoiseStableDecon::noise_power_spectrum(const double dt) {
  if (!cached_noise_power.empty()) {
    if (cached_noise_power.size() != static_cast<size_t>(nfft))
      throw MsPASSError("NoiseStableDecon::noise_power_spectrum: reload the "
                        "wavelet-length noise spectrum after resizing the FFT",
                        ErrorSeverity::Invalid);
    return cached_noise_power;
  }
  vector<double> pn(nfft, 0.0);
  if (noise_spectrum_loaded) {
    for (int k = 0; k < nfft; ++k) {
      double f = folded_frequency(k, nfft, dt);
      pn[k] = max(0.0, noise_spectrum.power(f));
    }
  } else if (noise_vector_loaded && !noise.empty()) {
    vector<double> noise_padded(noise);
    if (noise_padded.size() > nfft)
      noise_padded.resize(nfft);
    else if (noise_padded.size() < nfft)
      noise_padded.resize(nfft, 0.0);
    ComplexArray n_fft(nfft, &(noise_padded[0]));
    gsl_fft_complex_forward(n_fft.ptr(), 1, nfft, wavetable, workspace);
    for (int k = 0; k < nfft; ++k) {
      Complex64 z = n_fft[k];
      pn[k] = norm(z);
    }
  }
  return pn;
}

void NoiseStableDecon::process() {
  const string base_error("NoiseStableDecon::process: ");
  result.clear();
  winv = ComplexArray();
  processed = false;
  const int output_length = data.size();
  if (output_length <= 0)
    throw MsPASSError(base_error + "no data loaded", ErrorSeverity::Invalid);
  if (wavelet.empty())
    throw MsPASSError(base_error + "no wavelet loaded", ErrorSeverity::Invalid);
  if (output_length > nfft || wavelet.size() > nfft)
    throw MsPASSError(base_error + "loaded vectors exceed padded FFT length",
                      ErrorSeverity::Invalid);

  vector<double> data_padded(data);
  data_padded.resize(nfft, 0.0);
  ComplexArray d_fft(nfft, &(data_padded[0]));
  gsl_fft_complex_forward(d_fft.ptr(), 1, nfft, wavetable, workspace);

  vector<double> wavelet_padded(wavelet);
  wavelet_padded.resize(nfft, 0.0);
  ComplexArray s_fft(nfft, &(wavelet_padded[0]));
  gsl_fft_complex_forward(s_fft.ptr(), 1, nfft, wavetable, workspace);
  if (s_fft.rms() <= 0.0)
    throw MsPASSError(base_error + "wavelet vector is all zeros",
                      ErrorSeverity::Invalid);

  const double dt = shapingwavelet.sample_interval();
  vector<double> pn = this->noise_power_spectrum(dt);
  winv = ComplexArray(nfft);
  max_gain_actual = 0.0;
  noise_amplification = 0.0;
  double spectral_power_peak = 0.0;
  for (int k = 0; k < nfft; ++k)
    spectral_power_peak = max(spectral_power_peak, norm(s_fft[k]));
  const double mu_floor = mu_min * spectral_power_peak;
  int usable_bins = 0;
  for (int k = 0; k < nfft; ++k) {
    Complex64 s = s_fft[k];
    double absS2 = norm(s);
    double absS = sqrt(absS2);
    double snr = absS2 / (pn[k] + noise_floor);
    double mu_noise = alpha * absS2 / (snr + 1.0e-12);
    double mu_gain = max(0.0, absS / gain_max - absS2);
    double mu = max({mu_floor, mu_noise, mu_gain});
    double b = this->reliability_taper(snr);
    Complex64 g(0.0, 0.0);
    if ((absS2 + mu) > 0.0)
      g = b * conj(s) / (absS2 + mu);
    double gain = abs(g);
    if (gain > gain_max) {
      g *= gain_max / gain;
      gain = gain_max;
    }
    double *ptr = winv.ptr(k);
    ptr[0] = g.real();
    ptr[1] = g.imag();
    max_gain_actual = max(max_gain_actual, gain);
    noise_amplification += gain * gain * pn[k];
    if (b > 0.0 && gain > 0.0)
      ++usable_bins;
  }
  noise_amplification = sqrt(noise_amplification / static_cast<double>(nfft));
  effective_bandwidth_fraction =
      static_cast<double>(usable_bins) / static_cast<double>(nfft);

  ComplexArray rf_fft = winv * d_fft;
  gsl_fft_complex_inverse(rf_fft.ptr(), 1, nfft, wavetable, workspace);
  result = ExtractLagWindow(rf_fft, output_length, sample_shift);
  processed = true;
}

TimeSeries NoiseStableDecon::actual_output() {
  if (!processed || winv.size() <= 0)
    throw MsPASSError(
        "NoiseStableDecon::actual_output: process must be called first",
        ErrorSeverity::Invalid);
  vector<double> wavelet_padded(wavelet);
  if (wavelet_padded.size() < nfft)
    wavelet_padded.resize(nfft, 0.0);
  ComplexArray W(nfft, &(wavelet_padded[0]));
  gsl_fft_complex_forward(W.ptr(), 1, nfft, wavetable, workspace);
  ComplexArray ao_fft = winv * W;
  gsl_fft_complex_inverse(ao_fft.ptr(), 1, nfft, wavetable, workspace);
  vector<double> ao;
  ao.reserve(nfft);
  for (int k = 0; k < ao_fft.size(); ++k)
    ao.push_back(ao_fft[k].real());
  int i0 = nfft / 2;
  ao = circular_shift(ao, i0);
  CoreTimeSeries result(nfft);
  double dt = shapingwavelet.sample_interval();
  result.set_t0(-dt * static_cast<double>(i0));
  result.set_dt(dt);
  result.set_live();
  result.set_npts(nfft);
  result.set_tref(TimeReferenceType::Relative);
  for (int k = 0; k < nfft; ++k)
    result.s[k] = ao[k];
  result.s = normalize<double>(result.s);
  return result;
}

CoreTimeSeries NoiseStableDecon::inverse_wavelet(const double t0parent) {
  if (!processed || winv.size() <= 0)
    throw MsPASSError(
        "NoiseStableDecon::inverse_wavelet: process must be called first",
        ErrorSeverity::Invalid);
  double dt = shapingwavelet.sample_interval();
  ComplexArray no_shaping(nfft);
  for (int k = 0; k < nfft; ++k) {
    double *ptr = no_shaping.ptr(k);
    ptr[0] = 1.0;
    ptr[1] = 0.0;
  }
  return this->FourierInverse(winv, no_shaping, dt, t0parent);
}

CoreTimeSeries NoiseStableDecon::inverse_wavelet() {
  return this->inverse_wavelet(0.0);
}

Metadata NoiseStableDecon::QCMetrics() {
  Metadata md(this->BasicQCMetrics("NoiseStableDecon", processed));
  md.put("decon_operator_nfft", nfft);
  md.put("decon_operator_sample_shift", sample_shift);
  md.put("ns_gid_gain_max_requested", gain_max);
  md.put("ns_gid_gain_max_actual", max_gain_actual);
  md.put("ns_gid_mu_min", mu_min);
  md.put("ns_gid_alpha", alpha);
  md.put("ns_gid_noise_amplification", noise_amplification);
  md.put("ns_gid_effective_bandwidth_fraction",
         effective_bandwidth_fraction);
  md.put("ns_gid_operator_nfft", nfft);
  md.put("ns_gid_use_reliability_taper", use_reliability_taper);
  return md;
}
} // namespace mspass::algorithms::deconvolution
