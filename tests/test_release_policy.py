"""Unit tests for release_policy safety rules, sparse-lane smoothing, and version checks."""

from __future__ import annotations

import unittest

from coldchain_drift_guard.excursion_prob.contracts import ExcursionCalibration, OodTag
from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.lane_empbayes.contracts import LaneShrinkageEstimate
from coldchain_drift_guard.release_policy import (
    PolicyConfig,
    PolicyError,
    PolicyErrorCode,
    ReleaseDecision,
    ReleasePolicyService,
    build_verdict_idempotency_key,
)
from coldchain_drift_guard.thermal_drift.contracts import DriftSeverity, ThermalDriftReport


def _baseline(version: int = 2, revision: int = 3) -> LaneBaseline:
    return LaneBaseline(
        lane_id="LANE-POL",
        version=version,
        revision=revision,
        zone_profile="VACCINE_2_8C",
        target_c=5.0,
        prior_mean_c=5.0,
        prior_var_c=0.5,
        prior_strength_n0=24.0,
        prior_alpha0=1.0,
        prior_beta0=49.0,
    )


def _shrinkage(
    version: int = 2,
    revision: int = 3,
    n: int = 4,
    hard: int = 0,
    post_rate: float = 0.04,
) -> LaneShrinkageEstimate:
    return LaneShrinkageEstimate(
        lane_id="LANE-POL",
        baseline_version=version,
        baseline_revision=revision,
        sample_count=n,
        soft_excursion_count=1 if n > 0 else 0,
        hard_excursion_count=hard,
        is_sparse_lane=(n < 15),
        shrinkage_weight=float(n) / (float(n) + 24.0),
        raw_mean_c=5.8,
        posterior_mean_c=5.15,
        posterior_var_c=0.52,
        raw_excursion_rate=0.25 if n > 0 else 0.0,
        posterior_excursion_rate=post_rate,
        posterior_rate_upper=post_rate + 0.04,
        causal_ewma_c=5.2,
        causal_ewma_series_len=n,
        max_temp_c=8.3 if n > 0 else None,
        min_temp_c=4.9 if n > 0 else None,
    )


def _calibration(
    version: int = 2,
    revision: int = 3,
    max_p: float = 0.25,
    sustained_p: float = 0.22,
    ood: bool = False,
) -> ExcursionCalibration:
    return ExcursionCalibration(
        baseline_version=version,
        baseline_revision=revision,
        sample_count=4,
        max_probability=max_p,
        mean_probability=sustained_p,
        sustained_probability=sustained_p,
        max_raw_logit=-1.0,
        severity_distribution=(0.8, 0.15, 0.05),
        ood_detected=ood,
        ood_tags=(OodTag.EXTREME_PHYSICAL_TEMP,) if ood else (),
    )


def _drift(
    version: int = 2,
    revision: int = 3,
    severity: DriftSeverity = DriftSeverity.STABLE,
) -> ThermalDriftReport:
    return ThermalDriftReport(
        lane_id="LANE-POL",
        baseline_version=version,
        baseline_revision=revision,
        window_count=4,
        total_evaluated=4,
        latest_event_ts_ms=4000,
        psi=0.05 if severity == DriftSeverity.STABLE else 0.45,
        jsd=0.02 if severity == DriftSeverity.STABLE else 0.25,
        cusum_pos=0.5 if severity == DriftSeverity.STABLE else 5.2,
        cusum_neg=0.0,
        cusum_max=0.5 if severity == DriftSeverity.STABLE else 5.2,
        empty_bin_count=4,
        observed_bin_probs=(0.01, 0.01, 0.48, 0.48, 0.01, 0.01),
        severity=severity,
        drift_detected=(severity != DriftSeverity.STABLE),
        causal_verified=True,
    )


class TestReleasePolicy(unittest.TestCase):
    def test_sparse_lane_with_shrunk_mild_noise_releases_with_advisory(self) -> None:
        svc = ReleasePolicyService(PolicyConfig())
        verdict = svc.adjudicate(
            shipment_id="S-SPARSE",
            active_baseline=_baseline(),
            shrinkage=_shrinkage(n=4, hard=0, post_rate=0.04),
            calibration=_calibration(sustained_p=0.38),
            drift=_drift(severity=DriftSeverity.STABLE),
            active_reading_ids=["r1", "r2", "r3", "r4"],
        )
        self.assertEqual(verdict.decision, ReleaseDecision.RELEASE)
        self.assertTrue(verdict.low_sample_advisory)
        self.assertFalse(verdict.stale_version_detected)

    def test_hard_excursion_triggers_recall_even_on_sparse_lane(self) -> None:
        svc = ReleasePolicyService()
        verdict = svc.adjudicate(
            shipment_id="S-HARD",
            active_baseline=_baseline(),
            shrinkage=_shrinkage(n=2, hard=1, post_rate=0.05),
            calibration=_calibration(max_p=0.92, sustained_p=0.60),
            drift=_drift(severity=DriftSeverity.STABLE),
            active_reading_ids=["r1", "r2"],
        )
        self.assertEqual(verdict.decision, ReleaseDecision.RECALL_INSPECT)
        self.assertTrue(any("HARD_EXCURSION_CONFIRMED" in r for r in verdict.reasons))

    def test_stale_baseline_version_quarantines_or_raises_typed_error(self) -> None:
        svc = ReleasePolicyService()
        active = _baseline(version=3, revision=4)
        stale_drift = _drift(version=2, revision=3)
        verdict = svc.adjudicate(
            shipment_id="S-STALE",
            active_baseline=active,
            shrinkage=_shrinkage(version=3, revision=4),
            calibration=_calibration(version=3, revision=4),
            drift=stale_drift,
            active_reading_ids=["r1"],
            raise_on_stale=False,
        )
        self.assertEqual(verdict.decision, ReleaseDecision.QUARANTINE_HOLD)
        self.assertTrue(verdict.stale_version_detected)

        with self.assertRaises(PolicyError) as ctx:
            svc.adjudicate(
                shipment_id="S-STALE",
                active_baseline=active,
                shrinkage=_shrinkage(version=3, revision=4),
                calibration=_calibration(version=3, revision=4),
                drift=stale_drift,
                active_reading_ids=["r1"],
                raise_on_stale=True,
            )
        self.assertEqual(ctx.exception.code, PolicyErrorCode.STALE_BASELINE_VERSION)

    def test_drift_alert_and_ood_chamber_escalate_to_quarantine_or_recall(self) -> None:
        svc = ReleasePolicyService()
        hold = svc.adjudicate(
            shipment_id="S-DRIFT",
            active_baseline=_baseline(),
            shrinkage=_shrinkage(n=25, hard=0, post_rate=0.08),
            calibration=_calibration(max_p=0.45, sustained_p=0.30, ood=False),
            drift=_drift(severity=DriftSeverity.ALERT),
            active_reading_ids=[f"r{i}" for i in range(25)],
        )
        self.assertEqual(hold.decision, ReleaseDecision.QUARANTINE_HOLD)

        recall = svc.adjudicate(
            shipment_id="S-OOD",
            active_baseline=_baseline(),
            shrinkage=_shrinkage(n=5, hard=0, post_rate=0.05),
            calibration=_calibration(max_p=0.95, sustained_p=0.45, ood=True),
            drift=_drift(severity=DriftSeverity.STABLE),
            active_reading_ids=["r1", "r2"],
        )
        self.assertEqual(recall.decision, ReleaseDecision.RECALL_INSPECT)

    def test_excessive_unit_anomalies_or_dropout_holds_shipment(self) -> None:
        svc = ReleasePolicyService()
        verdict = svc.adjudicate(
            shipment_id="S-CONTAM",
            active_baseline=_baseline(),
            shrinkage=_shrinkage(n=5, hard=0, post_rate=0.02),
            calibration=_calibration(max_p=0.10, sustained_p=0.10),
            drift=_drift(severity=DriftSeverity.STABLE),
            active_reading_ids=["r1", "r2", "r3", "r4", "r5"],
            unit_anomaly_count=4,
        )
        self.assertEqual(verdict.decision, ReleaseDecision.QUARANTINE_HOLD)
        self.assertTrue(any("UNIT_CONTAMINATION_EXCESSIVE" in r for r in verdict.reasons))

    def test_idempotency_key_is_order_independent_and_version_sensitive(self) -> None:
        k1 = build_verdict_idempotency_key("S1", "L1", 1, 1, ["b", "a", "c"], retraction_count=0)
        k2 = build_verdict_idempotency_key("S1", "L1", 1, 1, ["c", "a", "b"], retraction_count=0)
        k3 = build_verdict_idempotency_key("S1", "L1", 1, 2, ["a", "b", "c"], retraction_count=0)
        k4 = build_verdict_idempotency_key("S1", "L1", 1, 1, ["a", "b", "c"], retraction_count=1)
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, k3)
        self.assertNotEqual(k1, k4)


if __name__ == "__main__":
    unittest.main()
