"""Unit tests for stream_stats online moments, huge-offset stability, and merge invariance."""

from __future__ import annotations

import math
import random
import unittest

from coldchain_drift_guard.stream_stats import (
    RunningMoments,
    StatsError,
    StatsErrorCode,
    StreamStatsService,
    compute_moments,
    merge_moments,
    safe_zscore,
    update_moments,
)


class TestStreamStats(unittest.TestCase):
    def test_huge_baseline_offset_avoids_catastrophic_cancellation(self) -> None:
        offset = 1e9
        deltas = [-0.04, -0.02, 0.0, 0.02, 0.04]
        shifted_samples = [offset + d for d in deltas]
        moments = compute_moments(shifted_samples)
        expected_var = sum(d * d for d in deltas) / len(deltas)
        self.assertAlmostEqual(moments.mean, offset, places=6)
        self.assertAlmostEqual(moments.population_variance, expected_var, places=8)
        self.assertGreater(moments.population_variance, 0.0)

    def test_zero_variance_constant_probe_and_safe_zscore(self) -> None:
        moments = compute_moments([5.0, 5.0, 5.0, 5.0, 5.0])
        self.assertTrue(moments.is_constant)
        self.assertEqual(moments.population_variance, 0.0)
        self.assertEqual(moments.sample_variance, 0.0)

        z_match = safe_zscore(5.0, moments)
        self.assertTrue(z_match.zero_variance_fallback)
        self.assertTrue(z_match.exact_match)
        self.assertEqual(z_match.zscore, 0.0)

        z_jump = safe_zscore(8.5, moments, cap=10.0)
        self.assertTrue(z_jump.zero_variance_fallback)
        self.assertFalse(z_jump.exact_match)
        self.assertEqual(z_jump.zscore, 10.0)

        z_drop = safe_zscore(1.2, moments, cap=10.0)
        self.assertEqual(z_drop.zscore, -10.0)

    def test_permutation_and_arbitrary_chunk_merge_invariance(self) -> None:
        rng = random.Random(1024)
        base = [278.15 + rng.uniform(-3.5, 3.5) for _ in range(180)]
        reference = compute_moments(base)

        for _ in range(10):
            perm = list(base)
            rng.shuffle(perm)
            chunks = []
            idx = 0
            while idx < len(perm):
                size = rng.randint(1, 17)
                chunks.append(compute_moments(perm[idx : idx + size]))
                idx += size
            merged = RunningMoments()
            for blk in chunks:
                merged = merge_moments(merged, blk)
            self.assertEqual(merged.count, reference.count)
            self.assertAlmostEqual(merged.mean, reference.mean, places=10)
            self.assertAlmostEqual(
                merged.population_variance, reference.population_variance, places=10
            )
            self.assertEqual(merged.min_value, reference.min_value)
            self.assertEqual(merged.max_value, reference.max_value)

    def test_incremental_single_update_matches_batch_moments(self) -> None:
        values = [4.1, 4.9, 5.3, 6.0, 4.7, 5.2, 4.8]
        state = RunningMoments()
        for val in values:
            state = update_moments(state, val)
        batch = compute_moments(values)
        self.assertEqual(state.count, batch.count)
        self.assertAlmostEqual(state.mean, batch.mean, places=12)
        self.assertAlmostEqual(state.sample_variance, batch.sample_variance, places=12)

    def test_service_rebuild_removes_retracted_spike_cleanly(self) -> None:
        svc = StreamStatsService()
        svc.ingest_batch("SHP-1", [4.9, 5.0, 5.1, 24.0])
        self.assertGreater(svc.snapshot("SHP-1").mean, 9.0)

        rebuilt = svc.rebuild_stream("SHP-1", [4.9, 5.0, 5.1])
        self.assertEqual(rebuilt.count, 3)
        self.assertAlmostEqual(rebuilt.mean, 5.0, places=12)
        self.assertLess(rebuilt.population_std, 0.1)

    def test_non_finite_sample_and_empty_stream_guards(self) -> None:
        with self.assertRaises(StatsError) as ctx:
            update_moments(RunningMoments(), float("nan"))
        self.assertEqual(ctx.exception.code, StatsErrorCode.NON_FINITE_SAMPLE)

        with self.assertRaises(StatsError) as ctx2:
            compute_moments([5.0, math.inf])
        self.assertEqual(ctx2.exception.code, StatsErrorCode.NON_FINITE_SAMPLE)

        empty_z = safe_zscore(5.0, RunningMoments())
        self.assertEqual(empty_z.zscore, 0.0)
        self.assertTrue(empty_z.zero_variance_fallback)


if __name__ == "__main__":
    unittest.main()
