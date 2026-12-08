"""Unit tests for the receiving gate: oscillation signature, coverage gaps, intervals, state machine."""

from __future__ import annotations

import unittest

from coldchain_drift_guard.probe_intake.contracts import ProbeReading, ReadingState
from coldchain_drift_guard.receiving_gate import (
    ReceivingDisposition,
    ReceivingGateService,
    ReceivingPolicyConfig,
)
from coldchain_drift_guard.thermal_drift import DriftConfig, DriftSeverity, ThermalDriftService
from coldchain_drift_guard.unit_harmonizer.contracts import HarmonizedReading, TemperatureUnit


BASE_TS = 1_773_800_000_000


def _harm(rid: str, minute: float, temp_c: float, probe: str = "p1") -> HarmonizedReading:
    return HarmonizedReading(
        reading_id=rid,
        shipment_id="S-RCV-UNIT",
        lane_id="LANE-RCV",
        probe_id=probe,
        event_ts_ms=BASE_TS + int(minute * 60_000),
        source_unit=TemperatureUnit.CELSIUS,
        raw_value=temp_c,
        celsius_raw=temp_c,
        celsius_calibrated=temp_c,
        zone_profile="VACCINE_2_8C",
        normalized_deviation=(temp_c - 5.0) / 3.0,
        is_soft_excursion=(temp_c < 2.0 or temp_c > 8.0),
        is_hard_excursion=(temp_c < -0.5 or temp_c > 12.0),
        is_zero_c=False,
        baseline_version=1,
        baseline_revision=1,
    )


def _probe(rid: str, minute: float, state: ReadingState = ReadingState.VALID,
           value: float | None = 5.0, late: bool = False) -> ProbeReading:
    return ProbeReading(
        reading_id=rid,
        shipment_id="S-RCV-UNIT",
        lane_id="LANE-RCV",
        probe_id="p1",
        event_ts_ms=BASE_TS + int(minute * 60_000),
        ingest_ts_ms=BASE_TS + int(minute * 60_000) + 1,
        raw_value=value,
        unit="C",
        zone_profile="VACCINE_2_8C",
        state=state,
        is_late=late,
    )


class TestCompressorOscillation(unittest.TestCase):
    def test_edge_hugging_alternation_is_warning_with_oscillation_signature(self) -> None:
        # 2.4 <-> 7.6 every 5 minutes: hugging the 2/8 limits, always in-band.
        series = [
            _harm(f"osc-{i}", i * 5, 2.4 if i % 2 == 0 else 7.6, probe="p-comp")
            for i in range(24)
        ]
        report = ThermalDriftService(DriftConfig()).detect(
            series, _baseline()
        )
        self.assertTrue(report.oscillation_detected)
        self.assertGreaterEqual(report.oscillation_reversals, 4)
        self.assertGreaterEqual(report.bound_hug_count, 16)
        self.assertEqual(report.severity, DriftSeverity.WARNING)
        self.assertTrue(report.drift_detected)
        payload = report.to_dict()
        self.assertIn("oscillation_cycles", payload)

    def test_mild_normal_alternation_does_not_trigger_oscillation(self) -> None:
        series = [_harm(f"n-{i}", i * 5, 4.6 if i % 2 == 0 else 5.4) for i in range(24)]
        report = ThermalDriftService().detect(series, _baseline())
        self.assertFalse(report.oscillation_detected)
        self.assertEqual(report.severity, DriftSeverity.STABLE)

    def test_sustained_warming_alert_still_outranks_oscillation(self) -> None:
        series = [_harm(f"w-{i}", i * 60, 8.8 + 0.1 * i) for i in range(12)]
        report = ThermalDriftService().detect(series, _baseline())
        self.assertEqual(report.severity, DriftSeverity.ALERT)


class TestCoverageAndIntervals(unittest.TestCase):
    def setUp(self) -> None:
        self.gate = ReceivingGateService(ReceivingPolicyConfig())

    def test_complete_grid_has_full_coverage(self) -> None:
        readings = [_probe(f"ok-{i}", i * 5) for i in range(25)]  # 08:00-10:00
        cov = self.gate.build_coverage(readings, BASE_TS, BASE_TS + 120 * 60_000)
        self.assertAlmostEqual(cov.coverage_ratio, 1.0, places=3)
        self.assertEqual(cov.material_gap_count, 0)
        self.assertEqual(cov.cadence_ms, 300_000)

    def test_retracted_adjacent_reading_leaves_material_gap(self) -> None:
        # Pre-gap grid 0..30 min, then resume 75..100 min; the misread at 50 is
        # absent because it was retracted (not in the active list).
        readings = [_probe(f"pre-{i}", i * 5) for i in range(7)]
        readings += [_probe(f"post-{k}", 75 + k * 5) for k in range(6)]
        cov = self.gate.build_coverage(readings, BASE_TS, BASE_TS + 100 * 60_000)
        self.assertLess(cov.coverage_ratio, 0.75)
        self.assertEqual(cov.material_gap_count, 1)
        gap = cov.gaps[0]
        target = BASE_TS + 50 * 60_000
        self.assertLessEqual(gap.start_ms, target)
        self.assertGreaterEqual(gap.end_ms, target)
        self.assertGreaterEqual(gap.duration_ms, 2_000_000)

    def test_explicit_missing_markers_are_counted_but_do_not_cover(self) -> None:
        # Usable points only at 0 and 10 min; the explicit null marker at 5 min
        # is counted but contributes no coverage span.
        readings = [
            _probe("a", 0),
            _probe("m1", 5, state=ReadingState.MISSING, value=None),
            _probe("b", 10),
        ]
        cov = self.gate.build_coverage(readings, BASE_TS, BASE_TS + 10 * 60_000)
        self.assertEqual(cov.missing_marker_count, 1)
        self.assertEqual(cov.usable_point_count, 2)
        self.assertAlmostEqual(cov.coverage_ratio, 0.5, places=2)
        self.assertTrue(any(g.duration_ms >= 300_000 for g in cov.gaps))

    def test_long_excursion_interval_is_grouped_and_marked_sticky(self) -> None:
        series = [_harm(f"x-{k}", 60 + k * 5, 9.4 + 0.2 * k) for k in range(9)]
        intervals = self.gate.detect_excursion_intervals(
            series, late_reading_ids={f"x-{k}" for k in range(9)}
        )
        self.assertEqual(len(intervals), 1)
        interval = intervals[0]
        self.assertEqual(interval.start_ms, BASE_TS + 60 * 60_000)
        self.assertEqual(interval.end_ms, BASE_TS + 100 * 60_000)
        self.assertEqual(interval.duration_ms, 40 * 60_000)
        self.assertEqual(interval.severity, "SOFT")
        self.assertTrue(interval.qualifies_sticky)
        self.assertEqual(interval.confirmed_via, "LATE_RECORD")
        self.assertEqual(len(interval.late_reading_ids), 9)


class TestReceivingStateMachine(unittest.TestCase):
    def setUp(self) -> None:
        self.gate = ReceivingGateService(ReceivingPolicyConfig())
        self.window_start = BASE_TS
        self.window_end = BASE_TS + 80 * 60_000
        self.coverage_gap = self.gate.build_coverage(
            [_probe("pre-0", 0), _probe("pre-8", 40)],
            self.window_start,
            self.window_end,
        )

    def _decide(self, **overrides):
        kwargs = dict(
            shipment_id="S",
            lane_id="L",
            as_of_ms=BASE_TS + 52 * 60_000,
            opened_at_ms=BASE_TS + 50 * 60_000,
            deadline_ms=BASE_TS + 60 * 60_000,
            base_decision="RELEASE",
            base_reasons=["WITHIN_COLDCHAIN_SPECIFICATION"],
            drift_severity="STABLE",
            oscillation={"oscillation_detected": False},
            coverage=self.coverage_gap,
            intervals=(),
            sticky_evidence=(),
            active_reading_ids=["a"],
            base_verdict_id="v1",
            previous_disposition=None,
        )
        kwargs.update(overrides)
        return self.gate.decide(**kwargs)

    def test_within_wait_window_gap_returns_waiting(self) -> None:
        assessment = self._decide()
        self.assertEqual(assessment.disposition, ReceivingDisposition.WAITING_SUPPLEMENT)
        self.assertEqual(assessment.session_state.value, "OPEN")
        self.assertEqual(assessment.wait_remaining_ms, 8 * 60_000)
        self.assertIn("EVIDENCE_GAP_WAITING_SUPPLEMENT", assessment.reason_codes)

    def test_after_deadline_gap_holds(self) -> None:
        assessment = self._decide(as_of_ms=BASE_TS + 65 * 60_000,
                                  previous_disposition="WAITING_SUPPLEMENT")
        self.assertEqual(assessment.disposition, ReceivingDisposition.HOLD_OBSERVATION)
        self.assertEqual(assessment.transition, "DEADLINE_TIMEOUT_HOLD")
        self.assertIn("EVIDENCE_GAP_UNRESOLVED_AT_DEADLINE", assessment.reason_codes)

    def test_restored_coverage_resumes_signoff_with_transition(self) -> None:
        complete = self.gate.build_coverage(
            [_probe(f"g-{i}", i * 5) for i in range(17)],
            BASE_TS,
            BASE_TS + 80 * 60_000,
        )
        assessment = self._decide(
            coverage=complete,
            as_of_ms=BASE_TS + 85 * 60_000,
            previous_disposition="HOLD_OBSERVATION",
        )
        self.assertEqual(assessment.disposition, ReceivingDisposition.SIGN_OFF)
        self.assertEqual(assessment.transition, "RESUME_SIGN_OFF")
        self.assertIn("RESUME_SIGN_OFF_AFTER_EVIDENCE_RESTORED", assessment.reason_codes)

    def test_sticky_evidence_holds_even_when_base_release_and_clean_drift(self) -> None:
        from coldchain_drift_guard.fleet_ledger.contracts import (
            EvidenceStatus,
            ExcursionEvidenceRecord,
        )

        evidence = ExcursionEvidenceRecord(
            evidence_id="evd-sticky",
            shipment_id="S",
            lane_id="L",
            interval_start_ms=BASE_TS + 60 * 60_000,
            interval_end_ms=BASE_TS + 100 * 60_000,
            duration_ms=40 * 60_000,
            severity="SOFT",
            peak_temp_c=11.0,
            trough_temp_c=9.4,
            source_reading_ids=("x-0", "x-1"),
            late_reading_ids=("x-0", "x-1"),
            confirmed_via="LATE_RECORD",
            first_confirmed_at_ms=BASE_TS,
            last_reconfirmed_at_ms=BASE_TS,
            status=EvidenceStatus.ACTIVE,
        )
        complete = self.gate.build_coverage(
            [_probe(f"g-{i}", i * 5) for i in range(17)],
            BASE_TS,
            BASE_TS + 80 * 60_000,
        )
        assessment = self._decide(
            coverage=complete,
            sticky_evidence=[evidence],
            as_of_ms=BASE_TS + 260 * 60_000,
            opened_at_ms=BASE_TS + 240 * 60_000,
            deadline_ms=BASE_TS + 250 * 60_000,
        )
        self.assertEqual(assessment.disposition, ReceivingDisposition.HOLD_OBSERVATION)
        self.assertIn("STICKY_LONG_EXCURSION_EVIDENCE", assessment.reason_codes)
        self.assertEqual(assessment.base_decision, "RELEASE")

    def test_recall_precedence_over_wait_and_sticky(self) -> None:
        assessment = self._decide(base_decision="RECALL_INSPECT",
                                  base_reasons=["HARD_EXCURSION_CONFIRMED: count=1"],
                                  as_of_ms=BASE_TS + 52 * 60_000)
        self.assertEqual(assessment.disposition, ReceivingDisposition.RECALL_INSPECT)
        self.assertEqual(assessment.session_state.value, "RECALLED")

    def test_oscillation_backstop_holds_on_sparse_release(self) -> None:
        complete = self.gate.build_coverage(
            [_probe("a", 0)], BASE_TS, BASE_TS + 5 * 60_000
        )
        assessment = self._decide(
            coverage=complete,
            drift_severity="WARNING",
            oscillation={
                "oscillation_detected": True,
                "oscillation_reversals": 12,
                "oscillation_cycles": 6,
                "bound_hug_count": 20,
                "oscillation_amplitude_c": 5.2,
            },
        )
        self.assertEqual(assessment.disposition, ReceivingDisposition.HOLD_OBSERVATION)
        self.assertIn("COMPRESSOR_CYCLING_OSCILLATION_WARNING", assessment.reason_codes)


def _baseline():
    from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline

    return LaneBaseline(
        lane_id="LANE-RCV",
        version=1,
        revision=1,
        zone_profile="VACCINE_2_8C",
        target_c=5.0,
        prior_mean_c=5.0,
        prior_var_c=0.64,
        prior_strength_n0=24.0,
        prior_alpha0=1.0,
        prior_beta0=49.0,
    )


if __name__ == "__main__":
    unittest.main()
