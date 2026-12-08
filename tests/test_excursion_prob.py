"""Unit tests for excursion_prob numerical stability and OOD chamber tagging."""

from __future__ import annotations

import math
import unittest

from coldchain_drift_guard.excursion_prob import (
    CalibrationConfig,
    CalibrationError,
    CalibrationErrorCode,
    ExcursionProbService,
    OodTag,
    stable_log_sigmoid,
    stable_sigmoid,
    stable_softmax,
)
from coldchain_drift_guard.unit_harmonizer.contracts import HarmonizedReading, TemperatureUnit


def _harm(
    rid: str,
    ts: int,
    temp_c: float,
    dev: float,
    hard: bool = False,
    soft: bool = False,
    probe: str = "p1",
) -> HarmonizedReading:
    return HarmonizedReading(
        reading_id=rid,
        shipment_id="S-P",
        lane_id="L-P",
        probe_id=probe,
        event_ts_ms=ts,
        source_unit=TemperatureUnit.CELSIUS,
        raw_value=temp_c,
        celsius_raw=temp_c,
        celsius_calibrated=temp_c,
        zone_profile="VACCINE_2_8C",
        normalized_deviation=dev,
        is_soft_excursion=soft,
        is_hard_excursion=hard,
        is_zero_c=(abs(temp_c) <= 1e-12),
        baseline_version=3,
        baseline_revision=4,
    )


class TestExcursionProb(unittest.TestCase):
    def test_stable_sigmoid_and_log_sigmoid_survive_extreme_logits(self) -> None:
        for z in (-1e6, -1000.0, -50.0, 0.0, 50.0, 1000.0, 1e6):
            p = stable_sigmoid(z)
            lp = stable_log_sigmoid(z)
            self.assertTrue(math.isfinite(p))
            self.assertTrue(math.isfinite(lp))
            self.assertGreaterEqual(p, 0.0)
            self.assertLessEqual(p, 1.0)
            self.assertLessEqual(lp, 0.0)

        self.assertEqual(stable_sigmoid(10_000.0), 1.0)
        self.assertEqual(stable_sigmoid(-10_000.0), 0.0)
        self.assertAlmostEqual(stable_sigmoid(0.0), 0.5, places=12)
        self.assertAlmostEqual(stable_log_sigmoid(-10_000.0), -10_000.0, places=6)

    def test_stable_softmax_handles_huge_positive_and_negative_vectors(self) -> None:
        dist_hi = stable_softmax([10000.0, 10001.0, 9999.0])
        self.assertAlmostEqual(sum(dist_hi), 1.0, places=12)
        self.assertGreater(dist_hi[1], dist_hi[0])

        dist_lo = stable_softmax([-10000.0, -9999.0, -10002.0])
        self.assertAlmostEqual(sum(dist_lo), 1.0, places=12)
        self.assertGreater(dist_lo[1], dist_lo[0])

    def test_normal_vaccine_stream_produces_low_risk_and_no_ood(self) -> None:
        svc = ExcursionProbService(CalibrationConfig())
        readings = [
            _harm("r1", 1000, 4.9, -0.03),
            _harm("r2", 61_000, 5.1, 0.03),
            _harm("r3", 121_000, 5.0, 0.0),
        ]
        cal = svc.evaluate_stream(readings, baseline_version=3, baseline_revision=4)
        self.assertFalse(cal.ood_detected)
        self.assertLess(cal.max_probability, 0.25)
        self.assertEqual(cal.baseline_version, 3)
        self.assertAlmostEqual(sum(cal.severity_distribution), 1.0, places=12)

    def test_extreme_chamber_temp_and_thermal_shock_trigger_ood_tags(self) -> None:
        svc = ExcursionProbService()
        readings = [
            _harm("r1", 1000, 5.0, 0.0),
            _harm("r2", 61_000, 82.0, 25.6, hard=True, soft=True),
        ]
        cal = svc.evaluate_stream(readings, baseline_version=3, baseline_revision=4)
        self.assertTrue(cal.ood_detected)
        self.assertIn(OodTag.EXTREME_PHYSICAL_TEMP, cal.ood_tags)
        self.assertIn(OodTag.EXTREME_ZONE_DEVIATION, cal.ood_tags)
        self.assertIn(OodTag.THERMAL_SHOCK_GRADIENT, cal.ood_tags)
        self.assertIn("r2", cal.ood_reading_ids)
        self.assertGreater(cal.max_probability, 0.99)

    def test_empty_stream_returns_safe_default_calibration(self) -> None:
        svc = ExcursionProbService()
        cal = svc.evaluate_stream([], baseline_version=2, baseline_revision=2)
        self.assertEqual(cal.sample_count, 0)
        self.assertEqual(cal.max_probability, 0.0)
        self.assertFalse(cal.ood_detected)
        self.assertEqual(cal.severity_distribution, (1.0, 0.0, 0.0))

    def test_invalid_logits_and_config_raise_typed_errors(self) -> None:
        with self.assertRaises(CalibrationError) as ctx1:
            CalibrationConfig(temperature_scale=0.0)
        self.assertEqual(ctx1.exception.code, CalibrationErrorCode.INVALID_TEMPERATURE_SCALE)

        with self.assertRaises(CalibrationError) as ctx2:
            stable_sigmoid(float("nan"))
        self.assertEqual(ctx2.exception.code, CalibrationErrorCode.NON_FINITE_LOGIT)

        with self.assertRaises(CalibrationError) as ctx3:
            stable_softmax([])
        self.assertEqual(ctx3.exception.code, CalibrationErrorCode.EMPTY_LOGITS)


if __name__ == "__main__":
    unittest.main()
