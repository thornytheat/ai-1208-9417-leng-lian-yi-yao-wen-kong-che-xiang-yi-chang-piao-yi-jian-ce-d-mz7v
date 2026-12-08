"""Unit tests for lane_empbayes Empirical Bayes shrinkage and causal EWMA smoothing."""

from __future__ import annotations

import unittest

from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.lane_empbayes import (
    CausalObservation,
    EmpBayesConfig,
    EmpBayesError,
    EmpBayesErrorCode,
    LaneEmpBayesService,
    causal_ewma_series,
)


def _baseline(version: int = 1, revision: int = 1, n0: float = 30.0) -> LaneBaseline:
    return LaneBaseline(
        lane_id="LANE-EB",
        version=version,
        revision=revision,
        zone_profile="VACCINE_2_8C",
        target_c=5.0,
        prior_mean_c=5.0,
        prior_var_c=0.5,
        prior_strength_n0=n0,
        prior_alpha0=1.0,
        prior_beta0=59.0,
    )


class TestLaneEmpBayes(unittest.TestCase):
    def test_sparse_lane_shrinks_mild_noisy_excursion_toward_prior(self) -> None:
        svc = LaneEmpBayesService(EmpBayesConfig(ewma_alpha=0.25, sparse_sample_threshold=15))
        base = _baseline(n0=30.0)
        obs = [
            CausalObservation("o1", 1000, 5.1, False, False),
            CausalObservation("o2", 2000, 8.4, True, False),
            CausalObservation("o3", 3000, 5.0, False, False),
        ]
        est = svc.estimate(obs, base)
        self.assertTrue(est.is_sparse_lane)
        self.assertAlmostEqual(est.raw_excursion_rate, 1.0 / 3.0, places=6)
        # Posterior rate is strongly shrunk below 0.05 instead of naive 33.3%.
        self.assertLess(est.posterior_excursion_rate, 0.05)
        self.assertLess(est.posterior_mean_c, est.raw_mean_c)
        self.assertGreater(est.posterior_mean_c, base.prior_mean_c)

    def test_high_volume_lane_trusts_empirical_excursion_shift(self) -> None:
        svc = LaneEmpBayesService()
        base = _baseline(n0=24.0)
        obs = [
            CausalObservation(f"h-{i}", 1000 + i * 1000, 9.2, True, False)
            for i in range(180)
        ]
        est = svc.estimate(obs, base)
        self.assertFalse(est.is_sparse_lane)
        self.assertGreater(est.shrinkage_weight, 0.85)
        self.assertGreater(est.posterior_mean_c, 8.5)
        self.assertGreater(est.posterior_excursion_rate, 0.70)

    def test_causal_ewma_has_zero_future_leakage(self) -> None:
        base_obs = [
            CausalObservation("a", 1000, 5.0, False, False),
            CausalObservation("b", 2000, 5.4, False, False),
            CausalObservation("c", 3000, 5.2, False, False),
        ]
        with_future_spike = base_obs + [
            CausalObservation("d", 4000, 22.0, True, True),
            CausalObservation("e", 5000, 25.0, True, True),
        ]
        ewma_prefix = causal_ewma_series(base_obs, initial_value=5.0, alpha=0.3, enforce_sorted=True)
        ewma_full = causal_ewma_series(with_future_spike, initial_value=5.0, alpha=0.3, enforce_sorted=True)
        self.assertEqual(ewma_prefix, ewma_full[:3])

    def test_causal_ewma_rejects_backward_timestamps_when_strict(self) -> None:
        unsorted = [
            CausalObservation("a", 2000, 5.0, False, False),
            CausalObservation("b", 1000, 5.2, False, False),
        ]
        with self.assertRaises(EmpBayesError) as ctx:
            causal_ewma_series(unsorted, initial_value=5.0, alpha=0.25, enforce_sorted=True)
        self.assertEqual(ctx.exception.code, EmpBayesErrorCode.CAUSAL_ORDER_VIOLATION)

    def test_empty_observations_return_prior_with_baseline_version(self) -> None:
        svc = LaneEmpBayesService()
        base = _baseline(version=7, revision=9)
        est = svc.estimate([], base)
        self.assertEqual(est.sample_count, 0)
        self.assertEqual(est.baseline_version, 7)
        self.assertEqual(est.baseline_revision, 9)
        self.assertEqual(est.posterior_mean_c, base.prior_mean_c)
        self.assertEqual(est.shrinkage_weight, 0.0)

    def test_prefix_series_matches_incremental_causal_snapshots(self) -> None:
        svc = LaneEmpBayesService()
        base = _baseline()
        obs = [
            CausalObservation("p3", 3000, 7.0, False, False),
            CausalObservation("p1", 1000, 5.0, False, False),
            CausalObservation("p2", 2000, 6.0, False, False),
        ]
        snaps = svc.estimate_prefix_series(obs, base)
        self.assertEqual(len(snaps), 3)
        self.assertEqual([s.sample_count for s in snaps], [1, 2, 3])
        self.assertLess(snaps[0].causal_ewma_c, snaps[1].causal_ewma_c)
        self.assertLess(snaps[1].causal_ewma_c, snaps[2].causal_ewma_c)


if __name__ == "__main__":
    unittest.main()
