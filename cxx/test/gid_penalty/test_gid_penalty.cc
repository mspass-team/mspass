#include <cassert>
#include <cmath>
#include <iostream>
#include <limits>
#include <vector>

#include "mspass/algorithms/deconvolution/GIDDeconUtil.h"
#include "mspass/seismic/BasicTimeSeries.h"

using namespace std;
using namespace mspass::algorithms::deconvolution;

int main() {
  // A single legal two-tap column [1,1] and y = [3,4]. One proximal
  // step gives x = 1.5, residual [1.5,2.5] and feasible dual r/4.
  mspass::seismic::CoreSeismogram data(2);
  data.u.zero();
  data.set_live();
  data.u(1, 0) = 3.0;
  data.u(1, 1) = 4.0;
  const auto early = SolveGroupSparseDecon(data, {1.0, 1.0}, 1, 1.0, 1,
                                           1.e-8, 50.0, 0.0, 0.5, "gap");
  assert(!early.converged);
  assert(early.active_groups == 0);
  assert(early.objective_final == 12.5);
  assert(early.proximal_objective == 5.75);
  assert(abs(early.relative_duality_gap - (1.0 - 3.359375 / 5.75)) < 1.e-13);

  // Identity kernel, norm five, unit group penalty. Exact soft threshold.
  data.u.zero();
  data.u(0, 0) = 3.0;
  data.u(2, 0) = 4.0;
  const auto exact = SolveGroupSparseDecon(data, {1.0}, 0, 1.0, 5, 1.e-8,
                                           0.0, 0.0, 0.5, "gap");
  assert(exact.converged);
  assert(abs(exact.proximal_objective - 4.5) < 1.e-13);
  assert(exact.relative_duality_gap < 1.e-13);
  const auto unit = SolveGroupSparseDecon(data, {1.0}, 0, 1.0, 5, 1.e-8,
                                          0.0, 0.0, 0.5, "gap", {1.0, 1.0});
  assert(exact.spikes.front().amp == unit.spikes.front().amp);
  assert(exact.proximal_objective == unit.proximal_objective);
  assert(exact.relative_duality_gap == unit.relative_duality_gap);
  assert(exact.iterations == unit.iterations);

  // For identity, each three-component vector soft thresholds independently.
  // A 0.5 penalty at index zero and 2 at index one shrink their norms to 4.5
  // and 1.0, respectively. The penalty and dual account for both weights.
  data.u(1, 1) = -3.;
  const vector<double> scales{0.5, 2.0};
  const auto weighted = SolveGroupSparseDecon(data, {1.0}, 0, 1.0, 10,
                                              1.e-8, 0.0, 0.0, 0.5, "gap",
                                              scales);
  assert(weighted.converged && weighted.active_groups == 2);
  assert(abs(weighted.spikes.front().amp - 4.5) < 1.e-13);
  assert(abs(weighted.spikes.back().u[1] + 1.0) < 1.e-13);
  assert(abs(weighted.proximal_objective - 6.375) < 1.e-13);
  assert(weighted.relative_duality_gap < 1.e-13);
  assert(abs(GroupSparseObjective(weighted.residual, weighted.spikes,
                                  1.0, scales) - 6.375) < 1.e-13);
  for (const auto &bad : {vector<double>{1.0}, {0.0, 1.0}, {-1.0, 1.0},
                          {numeric_limits<double>::infinity(), 1.0}}) {
    bool rejected = false;
    try {
      (void)SolveGroupSparseDecon(data, {1.0}, 0, 1.0, 10, 1.e-8, 0.0, 0.0,
                                  0.5, "gap", bad);
    } catch (const mspass::utility::MsPASSError &) {
      rejected = true;
    }
    assert(rejected);
  }

  data.u.zero();
  const auto zero = SolveGroupSparseDecon(data, {1.0}, 0, 0.0, 2, 1.e-8,
                                          0.0, 0.0, 0.5, "gap");
  assert(zero.proximal_objective == 0.0);
  assert(zero.relative_duality_gap == 0.0);
  // Skipping zero coefficients must not hide a nonfinite dictionary.
  for (const double bad : {numeric_limits<double>::quiet_NaN(),
                           numeric_limits<double>::infinity()}) {
    bool rejected = false;
    try {
      (void)SolveGroupSparseDecon(data, {bad}, 0, 0.0, 2, 1.e-8,
                                  0.0, 0.0, 0.5, "nonfinite kernel");
    } catch (const mspass::utility::MsPASSError &) {
      rejected = true;
    }
    assert(rejected);
  }

  // Two correlated legal columns. The signed optimum is [2, -1]
  // and its residual [.12, 0, -.12] satisfies the weighted KKT equations.
  for (const auto solver : {GroupSparseSolver::ISTA, GroupSparseSolver::FISTA}) {
    int iterations = 0;
    for (const double scale : {1.0, 1.0e-4}) {
      mspass::seismic::CoreSeismogram correlated(3);
      correlated.u.zero();
      correlated.set_live();
      correlated.u(1, 0) = 2.12 * scale;
      correlated.u(1, 1) = scale;
      correlated.u(1, 2) = -1.12 * scale;
      const auto fit = SolveGroupSparseDecon(
          correlated, {1.0, 1.0}, 0, 0.12 * scale, 80, 1.0e-10,
          0.0, 0.0, 0.5, "correlated scale", {}, solver);
      assert(fit.converged && fit.active_groups == 2);
      if (solver == GroupSparseSolver::FISTA)
        assert(fit.relative_duality_gap <= 1.0e-10);
      assert(abs(fit.proximal_objective / (scale * scale) - 0.3744) < 1.e-9);
      assert(abs(fit.spikes.front().u[1] / scale - 2.0) < 1.e-5);
      assert(abs(fit.spikes.back().u[1] / scale + 1.0) < 1.e-5);
      if (iterations != 0)
        assert(fit.iterations == iterations);
      iterations = fit.iterations;
    }
  }

  cout << "Testing GID adaptive-memory penalty saturation" << endl;

  vector<double> lag_weights(1, 1.0);
  vector<double> memory(1, 1000.0);
  vector<double> retention(1, nextafter(1.0, 0.0));
  const vector<double> kernel(1, 1.0);

  GIDAdaptivePenaltyMetrics metrics(ApplyGIDAdaptiveMemoryPenalty(
      lag_weights, memory, retention, kernel, 0, 0, 1.0, 1.0e6, 1.0,
      "test_gid_penalty"));

  assert(metrics.memory_linf > 900.0);
  assert(memory[0] > 900.0);
  assert(retention[0] > 0.0);
  assert(std::isfinite(lag_weights[0]));
  assert(lag_weights[0] > 0.0);
  assert(lag_weights[0] <= numeric_limits<double>::min());

  metrics = ApplyGIDAdaptiveMemoryPenalty(lag_weights, memory, retention, kernel,
                                          0, 0, 1.0, 1.0e6, 1.0,
                                          "test_gid_penalty");

  assert(metrics.memory_linf > 900.0);
  assert(memory[0] > 900.0);
  assert(retention[0] > 0.0);
  assert(std::isfinite(lag_weights[0]));
  assert(lag_weights[0] > 0.0);
  assert(lag_weights[0] <= numeric_limits<double>::min());

  /* A raw-significant candidate may be heavily downweighted by the lag
   * penalty.  The old global argmax of raw*weight would select index 1 and
   * then incorrectly reject it for raw significance.  NS-GID must first
   * restrict the candidate set by raw significance, then apply the penalty. */
  const vector<double> raw_amplitudes{0.90, 0.70};
  const vector<double> selection_weights{0.10, 1.00};
  const double threshold(0.80);
  const int old_selection = 1;
  assert(raw_amplitudes[old_selection] * selection_weights[old_selection] >
         raw_amplitudes[0] * selection_weights[0]);
  assert(raw_amplitudes[old_selection] < threshold);
  const int selected = SelectNoiseSignificantGIDCandidateIndex(
      raw_amplitudes, selection_weights, threshold);
  assert(selected == 0);
  assert(raw_amplitudes[selected] >= threshold);

  /* These capacity checks use BasicTimeSeries metadata only; no enormous
   * waveform vector is allocated.  They protect the downstream int-indexed
   * FFT and 32-bit BLAS calls before a common-grid allocation is attempted. */
  bool threw(false);
  try {
    (void)CheckedGIDLinearConvolutionNFFT(536870913, 536870913, 1, false,
                                          "test_gid_penalty");
  } catch (...) {
    threw = true;
  }
  assert(threw);
  mspass::seismic::BasicTimeSeries enormous_analysis;
  enormous_analysis.set_t0(0.0);
  enormous_analysis.set_dt(0.05);
  enormous_analysis.set_npts(715827883);
  mspass::seismic::BasicTimeSeries enormous_wavelet(enormous_analysis);
  threw = false;
  try {
    (void)BuildGIDCommonTimeGrid(enormous_analysis, enormous_wavelet,
                                 "test_gid_penalty");
  } catch (...) {
    threw = true;
  }
  assert(threw);

  cout << "GID adaptive-memory penalty saturation test passed" << endl;
  return 0;
}
