"""Unit tests for thermal_drift empty-bin immunity, causal prefix invariance, and CUSUM."""

from __future__ import annotations

import math
import unittest

from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.thermal_drift import (
    DriftConfig,
    DriftError,
    DriftErrorCode,
    DriftSeverity,
    ThermalDriftService,
    compute_smoothed_jsd,
    compute_smoothed_psi,
)
from coldchain_drift_guard.unit_harmonizer.contracts import HarmonizedReading, TemperatureUnit


def _baseline(version: int = 1, revision: int = 1) -> LaneBaseline:
    return LaneBaseline(
        lane_id="LANE-DRIFT",
        version=version,
        revision=revision,
        zone_profile="VACCINE_2_8C",
        target_c=5.0,
        prior_mean_c=5.0,
        prior_var_c=0.64,
        prior_strength_n0=24.0,
        prior_alpha0=1.0,
        prior_beta0=49.0,
    )


def _reading(rid: str, ts: int, temp_c: float, soft: bool = False, hard: bool = False) -> HarmonizedReading:
    return HarmonizedReading(
        reading_id=rid,
        shipment_id="S-D",
        lane_id="LANE-DRIFT",
        probe_id="p1",
        event_ts_ms=ts,
        source_unit=TemperatureUnit.CELSIUS,
        raw_value=temp_c,
        celsius_raw=temp_c,
        celsius_calibrated=temp_c,
        zone_profile="VACCINE_2_8C",
        normalized_deviation=(temp_c - 5.0) / 3.0,
        is_soft_excursion=soft,
        is_hard_excursion=hard,
        is_zero_c=(abs(temp_c) <= 1e-12),
        baseline_version=1,
        baseline_revision=1,
    )


class TestThermalDrift(unittest.TestCase):
    def test_empty_bins_and_all_normal_window_never_divide_by_zero_or_false_alert(self) -> None:
        svc = ThermalDriftService(DriftConfig())
        base = _baseline()
        # Every sample lands in the exact center bin -> 5 of 6 bins are empty!
        all_normal = [_reading(f"n-{i}", 1000 + i * 1000, 5.0) for i in range(15)]
        report = svc.detect(all_normal, base)
        self.assertGreaterEqual(report.empty_bin_count, 4)
        self.assertTrue(math.isfinite(report.psi))
        self.assertTrue(math.isfinite(report.jsd))
        self.assertEqual(report.severity, DriftSeverity.STABLE)
        self.assertFalse(report.drift_detected)

    def test_sustained_warming_drift_triggers_cusum_and_psi_alert(self) -> None:
        svc = ThermalDriftService(DriftConfig())
        base = _baseline()
        warming = [
            _reading(f"w-{i}", 1000 + i * 1000, 8.8 + 0.1 * i, soft=True, hard=(8.8 + 0.1 * i > 12.0))
            for i in range(12)
        ]
        report = svc.detect(warming, base)
        self.assertEqual(report.severity, DriftSeverity.ALERT)
        self.assertTrue(report.drift_detected)
        self.assertGreater(report.cusum_pos, svc.config.cusum_h)
        self.assertGreater(report.psi, svc.config.psi_alert)

    def test_causal_prefix_invariance_prevents_future_leakage(self) -> None:
        svc = ThermalDriftService()
        base = _baseline()
        early = [
            _reading("e1", 1000, 5.0),
            _reading("e2", 2000, 5.2),
            _reading("e3", 3000, 4.9),
            _reading("e4", 4000, 5.1),
        ]
        future_catastrophe = [
            _reading("f1", 5000, 18.0, soft=True, hard=True),
            _reading("f2", 6000, 22.0, soft=True, hard=True),
            _reading("f3", 7000, 25.0, soft=True, hard=True),
        ]
        rep_without_future = svc.evaluate_causal_prefix(early, base, cutoff_ts_ms=4000)
        rep_with_future = svc.evaluate_causal_prefix(
            early + future_catastrophe, base, cutoff_ts_ms=4000
        )
        self.assertEqual(rep_without_future.psi, rep_with_future.psi)
        self.assertEqual(rep_without_future.jsd, rep_with_future.jsd)
        self.assertEqual(rep_without_future.cusum_max, rep_with_future.cusum_max)
        self.assertEqual(rep_without_future.severity, rep_with_future.severity)

    def test_strict_causal_mode_rejects_backward_timestamps(self) -> None:
        svc = ThermalDriftService()
        base = _baseline()
        unsorted = [
            _reading("r1", 5000, 5.0),
            _reading("r2", 2000, 5.1),
        ]
        with self.assertRaises(DriftError) as ctx:
            svc.detect(unsorted, base, enforce_causal_input=True)
        self.assertEqual(ctx.exception.code, DriftErrorCode.CAUSAL_ORDER_VIOLATION)

    def test_smoothed_psi_and_jsd_handle_all_zero_counts_cleanly(self) -> None:
        expected = [0.02, 0.08, 0.40, 0.40, 0.08, 0.02]
        zeros = [0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        psi = compute_smoothed_psi(expected, zeros, smooth_eps=1e-4)
        jsd = compute_smoothed_jsd(expected, zeros, smooth_eps=1e-4)
        self.assertTrue(math.isfinite(psi) and psi >= 0.0)
        self.assertTrue(math.isfinite(jsd) and 0.0 <= jsd <= math.log(2.0) + 1e-9)

    def test_empty_window_returns_stable_report_with_baseline_metadata(self) -> None:
        svc = ThermalDriftService()
        base = _baseline(version=5, revision=8)
        report = svc.detect([], base)
        self.assertEqual(report.window_count, 0)
        self.assertEqual(report.baseline_version, 5)
        self.assertEqual(report.baseline_revision, 8)
        self.assertEqual(report.severity, DriftSeverity.STABLE)
        self.assertTrue(report.causal_verified)


if __name__ == "__main__":
    unittest.main()
