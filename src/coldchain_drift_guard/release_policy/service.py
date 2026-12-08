"""Cold-chain shipment release, quarantine, and recall adjudication service."""

from __future__ import annotations

import hashlib
from typing import Sequence

from coldchain_drift_guard.excursion_prob.contracts import ExcursionCalibration
from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.lane_empbayes.contracts import LaneShrinkageEstimate
from coldchain_drift_guard.thermal_drift.contracts import DriftSeverity, ThermalDriftReport

from .contracts import (
    PolicyConfig,
    PolicyError,
    PolicyErrorCode,
    ReleaseDecision,
    ReleaseVerdict,
)


def build_verdict_idempotency_key(
    shipment_id: str,
    lane_id: str,
    baseline_version: int,
    baseline_revision: int,
    active_reading_ids: Sequence[str],
    retraction_count: int = 0,
) -> str:
    """Compute a deterministic idempotency key from active readings and baseline revision."""
    canonical_ids = ",".join(sorted(active_reading_ids))
    raw = (
        f"{shipment_id}|{lane_id}|v{baseline_version}|r{baseline_revision}"
        f"|ret{retraction_count}|{canonical_ids}"
    )
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
    return f"idem-{digest}"


def _oscillation_tag(drift: ThermalDriftReport) -> str:
    """Append the compressor-cycling signature to a drift reason when present."""
    if not drift.oscillation_detected:
        return ""
    return (
        f" OSCILLATION_CYCLING: reversals={drift.oscillation_reversals}, "
        f"cycles={drift.oscillation_cycles}, bound_hugs={drift.bound_hug_count}, "
        f"amplitude_c={drift.oscillation_amplitude_c:.2f}"
    )


class ReleasePolicyService:
    """Evaluates shipment safety and enforces baseline version alignment across modules."""

    def __init__(self, config: PolicyConfig | None = None) -> None:
        self._config = config or PolicyConfig()

    @property
    def config(self) -> PolicyConfig:
        return self._config

    def _check_baseline_alignment(
        self,
        active_baseline: LaneBaseline,
        shrinkage: LaneShrinkageEstimate,
        calibration: ExcursionCalibration,
        drift: ThermalDriftReport,
    ) -> list[str]:
        mismatches: list[str] = []
        if (
            shrinkage.baseline_version != active_baseline.version
            or shrinkage.baseline_revision != active_baseline.revision
        ):
            mismatches.append(
                f"lane_empbayes(v{shrinkage.baseline_version}/r{shrinkage.baseline_revision})"
                f"!=active(v{active_baseline.version}/r{active_baseline.revision})"
            )
        if (
            calibration.baseline_version != active_baseline.version
            or calibration.baseline_revision != active_baseline.revision
        ):
            mismatches.append(
                f"excursion_prob(v{calibration.baseline_version}/r{calibration.baseline_revision})"
                f"!=active(v{active_baseline.version}/r{active_baseline.revision})"
            )
        if (
            drift.baseline_version != active_baseline.version
            or drift.baseline_revision != active_baseline.revision
        ):
            mismatches.append(
                f"thermal_drift(v{drift.baseline_version}/r{drift.baseline_revision})"
                f"!=active(v{active_baseline.version}/r{active_baseline.revision})"
            )
        return mismatches

    def adjudicate(
        self,
        shipment_id: str,
        active_baseline: LaneBaseline,
        shrinkage: LaneShrinkageEstimate,
        calibration: ExcursionCalibration,
        drift: ThermalDriftReport,
        active_reading_ids: Sequence[str],
        unit_anomaly_count: int = 0,
        missing_count: int = 0,
        fault_count: int = 0,
        retraction_count: int = 0,
        raise_on_stale: bool = False,
    ) -> ReleaseVerdict:
        """Issue RELEASE, QUARANTINE_HOLD, or RECALL_INSPECT using version-aligned inputs."""
        idem_key = build_verdict_idempotency_key(
            shipment_id=shipment_id,
            lane_id=active_baseline.lane_id,
            baseline_version=active_baseline.version,
            baseline_revision=active_baseline.revision,
            active_reading_ids=active_reading_ids,
            retraction_count=retraction_count,
        )

        mismatches = self._check_baseline_alignment(
            active_baseline=active_baseline,
            shrinkage=shrinkage,
            calibration=calibration,
            drift=drift,
        )
        if mismatches:
            detail = "; ".join(mismatches)
            if raise_on_stale:
                raise PolicyError(
                    PolicyErrorCode.STALE_BASELINE_VERSION,
                    f"Stale baseline version detected: {detail}",
                )
            return ReleaseVerdict(
                shipment_id=shipment_id,
                lane_id=active_baseline.lane_id,
                decision=ReleaseDecision.QUARANTINE_HOLD,
                baseline_version=active_baseline.version,
                baseline_revision=active_baseline.revision,
                idempotency_key=idem_key,
                reasons=(f"{PolicyErrorCode.STALE_BASELINE_VERSION.value}: {detail}",),
                low_sample_advisory=shrinkage.is_sparse_lane,
                stale_version_detected=True,
                sample_count=shrinkage.sample_count,
                posterior_mean_c=shrinkage.posterior_mean_c,
                posterior_excursion_rate=shrinkage.posterior_excursion_rate,
                sustained_probability=calibration.sustained_probability,
                drift_severity=drift.severity.value,
                ood_detected=calibration.ood_detected,
                unit_anomaly_count=unit_anomaly_count,
                retraction_count=retraction_count,
            )

        reasons: list[str] = []
        decision = ReleaseDecision.RELEASE
        is_sparse = shrinkage.sample_count < self._config.min_confident_samples

        # 1. Hard safety recall rules (always override sparse-lane smoothing).
        if shrinkage.hard_excursion_count > 0:
            decision = ReleaseDecision.RECALL_INSPECT
            reasons.append(
                f"HARD_EXCURSION_CONFIRMED: count={shrinkage.hard_excursion_count}"
            )

        if calibration.ood_detected and (
            calibration.max_probability >= self._config.recall_prob_threshold
        ):
            decision = ReleaseDecision.RECALL_INSPECT
            tag_str = ",".join(t.value for t in calibration.ood_tags)
            reasons.append(
                f"SEVERE_OOD_EXCURSION: max_prob={calibration.max_probability:.3f}, tags={tag_str}"
            )

        if calibration.sustained_probability >= self._config.recall_prob_threshold:
            decision = ReleaseDecision.RECALL_INSPECT
            reasons.append(
                f"SUSTAINED_RISK_CRITICAL: prob={calibration.sustained_probability:.3f}"
            )

        if shrinkage.posterior_excursion_rate >= self._config.recall_rate_threshold:
            decision = ReleaseDecision.RECALL_INSPECT
            reasons.append(
                f"POSTERIOR_EXCURSION_RATE_CRITICAL: rate={shrinkage.posterior_excursion_rate:.3f}"
            )

        # 2. Quarantine hold rules (only escalate when not already RECALL_INSPECT).
        if decision != ReleaseDecision.RECALL_INSPECT:
            if shrinkage.sample_count == 0:
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append("NO_USABLE_PROBE_READINGS")

            if drift.severity == DriftSeverity.ALERT:
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append(
                    f"THERMAL_DRIFT_ALERT: psi={drift.psi:.3f}, cusum={drift.cusum_max:.2f}"
                    + _oscillation_tag(drift)
                )
            elif drift.severity == DriftSeverity.WARNING and not is_sparse:
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append(
                    f"THERMAL_DRIFT_WARNING: psi={drift.psi:.3f}, cusum={drift.cusum_max:.2f}"
                    + _oscillation_tag(drift)
                )
            elif drift.oscillation_detected:
                # Even on a sparse/smoothed lane, repeated compressor cycling with
                # edge-hugging swings is a machine-health warning that must hold.
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append(
                    "COMPRESSOR_CYCLING_OSCILLATION_WARNING: "
                    f"reversals={drift.oscillation_reversals}, "
                    f"cycles={drift.oscillation_cycles}, "
                    f"bound_hugs={drift.bound_hug_count}, "
                    f"amplitude_c={drift.oscillation_amplitude_c:.2f}"
                )

            if calibration.ood_detected:
                decision = ReleaseDecision.QUARANTINE_HOLD
                tag_str = ",".join(t.value for t in calibration.ood_tags)
                reasons.append(f"OOD_CHAMBER_TAGGED: {tag_str}")

            prob_limit = (
                self._config.sparse_quarantine_prob_threshold
                if is_sparse
                else self._config.quarantine_prob_threshold
            )
            if calibration.sustained_probability >= prob_limit:
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append(
                    f"CALIBRATED_RISK_ELEVATED: sustained_prob={calibration.sustained_probability:.3f}"
                )

            if shrinkage.posterior_excursion_rate >= self._config.quarantine_rate_threshold:
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append(
                    f"POSTERIOR_EXCURSION_RATE_ELEVATED: rate={shrinkage.posterior_excursion_rate:.3f}"
                )

            if unit_anomaly_count > self._config.max_allowed_unit_anomalies:
                decision = ReleaseDecision.QUARANTINE_HOLD
                reasons.append(
                    f"UNIT_CONTAMINATION_EXCESSIVE: anomalies={unit_anomaly_count}"
                )

            total_events = shrinkage.sample_count + missing_count + fault_count
            if total_events > 0:
                non_usable_ratio = float(missing_count + fault_count) / float(total_events)
                if non_usable_ratio > self._config.max_missing_fraction_before_hold:
                    decision = ReleaseDecision.QUARANTINE_HOLD
                    reasons.append(
                        f"TELEMETRY_DROPOUT_HIGH: ratio={non_usable_ratio:.2f}"
                    )

        if not reasons:
            if is_sparse:
                reasons.append("SPARSE_LANE_SMOOTHED_RELEASE")
            else:
                reasons.append("WITHIN_COLDCHAIN_SPECIFICATION")

        return ReleaseVerdict(
            shipment_id=shipment_id,
            lane_id=active_baseline.lane_id,
            decision=decision,
            baseline_version=active_baseline.version,
            baseline_revision=active_baseline.revision,
            idempotency_key=idem_key,
            reasons=tuple(reasons),
            low_sample_advisory=is_sparse,
            stale_version_detected=False,
            sample_count=shrinkage.sample_count,
            posterior_mean_c=shrinkage.posterior_mean_c,
            posterior_excursion_rate=shrinkage.posterior_excursion_rate,
            sustained_probability=calibration.sustained_probability,
            drift_severity=drift.severity.value,
            ood_detected=calibration.ood_detected,
            unit_anomaly_count=unit_anomaly_count,
            retraction_count=retraction_count,
        )
