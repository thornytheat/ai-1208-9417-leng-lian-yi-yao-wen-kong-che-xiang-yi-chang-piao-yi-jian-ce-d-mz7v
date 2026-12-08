"""End-to-end runtime coordinator wiring all eight cold-chain monitoring modules."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
import random
import tempfile
from typing import Any, Mapping, Sequence

from coldchain_drift_guard.excursion_prob import CalibrationConfig, ExcursionProbService
from coldchain_drift_guard.fleet_ledger import (
    BenchmarkHarness,
    FleetLedgerService,
    InvariantFuzzHarness,
    LaneBaseline,
    LedgerError,
    LedgerErrorCode,
    PersistedVerdict,
)
from coldchain_drift_guard.lane_empbayes import (
    CausalObservation,
    EmpBayesConfig,
    LaneEmpBayesService,
)
from coldchain_drift_guard.probe_intake import (
    IntakeConfig,
    ProbeIntakeService,
    RawProbePayload,
    ReadingState,
)
from coldchain_drift_guard.receiving_gate import (
    ReplayEngine,
    ReceivingGateService,
    ReceivingPolicyConfig,
)
from coldchain_drift_guard.release_policy import PolicyConfig, ReleaseDecision, ReleasePolicyService
from coldchain_drift_guard.stream_stats import StreamStatsService, compute_moments, merge_moments
from coldchain_drift_guard.thermal_drift import DriftConfig, ThermalDriftService
from coldchain_drift_guard.unit_harmonizer import (
    ChamberZoneProfile,
    DEFAULT_ZONE_PROFILES,
    UnitHarmonizerService,
)


@dataclass
class TripEvaluation:
    """Result of one full version-aligned trip evaluation over active ledger readings."""

    shipment_id: str
    lane_id: str
    zone_profile: str
    baseline: LaneBaseline
    active_readings: list[Any]
    all_readings: list[Any]
    retraction_audits: list[Any]
    missing_count: int
    fault_count: int
    harmonized_batch: Any
    harmonized_readings: list[Any]
    moments: Any
    shrinkage: Any
    calibration: Any
    drift_report: Any
    verdict: Any


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_profile_config(profile_path: str | Path | None = None) -> dict[str, Any]:
    """Load default JSON configuration profile if available."""
    candidate = Path(profile_path) if profile_path is not None else (
        _repo_root() / "configs" / "profile.json"
    )
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))
    return {}


def _default_baseline(lane_id: str, zone_profile: str = "VACCINE_2_8C") -> LaneBaseline:
    zone = DEFAULT_ZONE_PROFILES.get(zone_profile, DEFAULT_ZONE_PROFILES["VACCINE_2_8C"])
    return LaneBaseline(
        lane_id=lane_id,
        version=1,
        revision=1,
        zone_profile=zone.name,
        target_c=zone.target_c,
        prior_mean_c=zone.target_c,
        prior_var_c=0.64,
        prior_strength_n0=24.0,
        prior_alpha0=1.2,
        prior_beta0=48.0,
        probe_bias_c=0.0,
        bin_edges=(-3.0, -1.5, -0.5, 0.5, 1.5, 3.0),
        bin_probs=(0.02, 0.08, 0.40, 0.40, 0.08, 0.02),
    )


class ColdChainRuntime:
    """Coordinates intake, harmonization, statistics, shrinkage, drift, policy, and ledger."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        profile_path: str | Path | None = None,
    ) -> None:
        cfg = load_profile_config(profile_path)
        intake_cfg = cfg.get("intake", {})
        shrink_cfg = cfg.get("shrinkage", {})
        drift_cfg = cfg.get("drift", {})
        policy_cfg = cfg.get("policy", {})
        receiving_cfg = cfg.get("receiving", {})
        zones_cfg = cfg.get("zones", {})

        zones: dict[str, ChamberZoneProfile] = dict(DEFAULT_ZONE_PROFILES)
        for name, zdata in zones_cfg.items():
            zones[name] = ChamberZoneProfile(
                name=name,
                target_c=float(zdata["target_c"]),
                low_c=float(zdata["low_c"]),
                high_c=float(zdata["high_c"]),
                hard_low_c=float(zdata["hard_low_c"]),
                hard_high_c=float(zdata["hard_high_c"]),
            )

        self.intake = ProbeIntakeService(
            IntakeConfig(
                max_buffer_size=int(intake_cfg.get("max_buffer_size", 4096)),
                allowed_lateness_ms=int(intake_cfg.get("allowed_lateness_ms", 600_000)),
            )
        )
        self.stats = StreamStatsService()
        self.harmonizer = UnitHarmonizerService(zones=zones)
        self.empbayes = LaneEmpBayesService(
            EmpBayesConfig(
                ewma_alpha=float(shrink_cfg.get("ewma_alpha", 0.25)),
                sparse_sample_threshold=int(policy_cfg.get("min_confident_samples", 15)),
            )
        )
        self.calibrator = ExcursionProbService(CalibrationConfig())
        self.drift = ThermalDriftService(
            DriftConfig(
                window_size=int(drift_cfg.get("window_size", 40)),
                smooth_eps=float(drift_cfg.get("smooth_eps", 1e-4)),
                psi_warn=float(drift_cfg.get("psi_warn", 0.18)),
                psi_alert=float(drift_cfg.get("psi_alert", 0.35)),
                cusum_k=float(drift_cfg.get("cusum_k", 0.35)),
                cusum_h=float(drift_cfg.get("cusum_h", 4.5)),
            )
        )
        self.policy = ReleasePolicyService(
            PolicyConfig(
                min_confident_samples=int(policy_cfg.get("min_confident_samples", 15)),
                quarantine_prob_threshold=float(
                    policy_cfg.get("quarantine_prob_threshold", 0.35)
                ),
                recall_prob_threshold=float(policy_cfg.get("recall_prob_threshold", 0.78)),
                quarantine_rate_threshold=float(
                    policy_cfg.get("quarantine_rate_threshold", 0.12)
                ),
                recall_rate_threshold=float(policy_cfg.get("recall_rate_threshold", 0.30)),
            )
        )
        self.ledger = FleetLedgerService(data_dir=data_dir)
        self.receiving_gate = ReceivingGateService(
            ReceivingPolicyConfig(
                expected_cadence_ms=int(
                    receiving_cfg.get("expected_cadence_ms", 300_000)
                ),
                gap_factor=float(receiving_cfg.get("gap_factor", 2.0)),
                min_coverage_ratio=float(
                    receiving_cfg.get("min_coverage_ratio", 0.90)
                ),
                long_excursion_min_duration_ms=int(
                    receiving_cfg.get("long_excursion_min_duration_ms", 1_800_000)
                ),
                receiving_wait_max_ms=int(
                    receiving_cfg.get("receiving_wait_max_ms", 600_000)
                ),
                replay_time_budget_multiplier=float(
                    receiving_cfg.get("replay_time_budget_multiplier", 2.0)
                ),
                replay_memory_budget_multiplier=float(
                    receiving_cfg.get("replay_memory_budget_multiplier", 2.0)
                ),
            )
        )
        self.bench_harness = BenchmarkHarness()
        self.fuzz_harness = InvariantFuzzHarness()

    def ensure_baseline(self, lane_id: str, zone_profile: str = "VACCINE_2_8C") -> LaneBaseline:
        active = self.ledger.get_active_baseline(lane_id)
        if active is not None:
            return active
        return self.ledger.publish_baseline(_default_baseline(lane_id, zone_profile))

    def publish_lane_baseline(
        self,
        payload: Mapping[str, Any],
        expected_revision: int | None = None,
    ) -> dict[str, Any]:
        lane_id = str(payload["lane_id"])
        zone_profile = str(payload.get("zone_profile", "VACCINE_2_8C")).upper()
        zone = self.harmonizer.get_zone(zone_profile)
        baseline = LaneBaseline(
            lane_id=lane_id,
            version=int(payload.get("version", 1)),
            revision=1,
            zone_profile=zone.name,
            target_c=float(payload.get("target_c", zone.target_c)),
            prior_mean_c=float(payload.get("prior_mean_c", zone.target_c)),
            prior_var_c=float(payload.get("prior_var_c", 0.64)),
            prior_strength_n0=float(payload.get("prior_strength_n0", 24.0)),
            prior_alpha0=float(payload.get("prior_alpha0", 1.2)),
            prior_beta0=float(payload.get("prior_beta0", 48.0)),
            probe_bias_c=float(payload.get("probe_bias_c", 0.0)),
            bin_edges=tuple(
                float(x) for x in payload.get("bin_edges", [-3.0, -1.5, -0.5, 0.5, 1.5, 3.0])
            ),
            bin_probs=tuple(
                float(x) for x in payload.get("bin_probs", [0.02, 0.08, 0.40, 0.40, 0.08, 0.02])
            ),
        )
        stored = self.ledger.publish_baseline(baseline, expected_revision=expected_revision)
        return {"action": "publish", "baseline": stored.to_dict()}

    def rollback_lane_baseline(
        self,
        lane_id: str,
        target_version: int,
        expected_revision: int | None = None,
    ) -> dict[str, Any]:
        rolled, invalidated_ids = self.ledger.rollback_baseline(
            lane_id=lane_id,
            target_version=target_version,
            expected_revision=expected_revision,
        )
        return {
            "action": "rollback",
            "baseline": rolled.to_dict(),
            "invalidated_verdict_ids": list(invalidated_ids),
        }

    def _compute_trip_evaluation(
        self,
        shipment_id: str,
        lane_id: str,
        zone_profile: str = "VACCINE_2_8C",
    ) -> TripEvaluation:
        """Run the full version-aligned trip evaluation over active persisted readings."""
        baseline = self.ensure_baseline(lane_id, zone_profile)
        active_readings = self.ledger.list_readings(shipment_id, include_retracted=False)
        all_readings = self.ledger.list_readings(shipment_id, include_retracted=True)
        retraction_audits = self.ledger.list_retraction_audits(shipment_id)

        missing_count = sum(1 for r in active_readings if r.state == ReadingState.MISSING)
        fault_count = sum(1 for r in active_readings if r.state == ReadingState.PROBE_FAULT)

        harmonized_batch = self.harmonizer.harmonize_stream(active_readings, baseline)
        harmonized_readings = harmonized_batch.readings

        moments = self.stats.rebuild_stream(
            shipment_id,
            (item.celsius_calibrated for item in harmonized_readings),
        )

        causal_obs = [
            CausalObservation(
                reading_id=item.reading_id,
                event_ts_ms=item.event_ts_ms,
                temp_c=item.celsius_calibrated,
                is_soft_excursion=item.is_soft_excursion,
                is_hard_excursion=item.is_hard_excursion,
            )
            for item in harmonized_readings
        ]
        shrinkage = self.empbayes.estimate(causal_obs, baseline)
        calibration = self.calibrator.evaluate_stream(
            harmonized_readings,
            baseline_version=baseline.version,
            baseline_revision=baseline.revision,
        )
        drift_report = self.drift.detect(harmonized_readings, baseline)

        verdict = self.policy.adjudicate(
            shipment_id=shipment_id,
            active_baseline=baseline,
            shrinkage=shrinkage,
            calibration=calibration,
            drift=drift_report,
            active_reading_ids=[r.reading_id for r in active_readings],
            unit_anomaly_count=len(harmonized_batch.anomalies),
            missing_count=missing_count,
            fault_count=fault_count,
            retraction_count=len(retraction_audits),
        )

        return TripEvaluation(
            shipment_id=shipment_id,
            lane_id=lane_id,
            zone_profile=zone_profile,
            baseline=baseline,
            active_readings=active_readings,
            all_readings=all_readings,
            retraction_audits=retraction_audits,
            missing_count=missing_count,
            fault_count=fault_count,
            harmonized_batch=harmonized_batch,
            harmonized_readings=list(harmonized_readings),
            moments=moments,
            shrinkage=shrinkage,
            calibration=calibration,
            drift_report=drift_report,
            verdict=verdict,
        )

    def _verdict_payload(self, ev: TripEvaluation) -> dict[str, Any]:
        return {
            "verdict": ev.verdict.to_dict(),
            "moments": ev.moments.to_snapshot(ev.shipment_id).to_dict(),
            "shrinkage": ev.shrinkage.to_dict(),
            "calibration": ev.calibration.to_dict(),
            "drift": ev.drift_report.to_dict(),
            "unit_anomalies": [a.to_dict() for a in ev.harmonized_batch.anomalies],
            "active_reading_count": len(ev.active_readings),
            "total_reading_count": len(ev.all_readings),
        }

    def _persist_trip_verdict(
        self,
        ev: TripEvaluation,
        supersedes_verdict_id: str | None = None,
    ) -> dict[str, Any]:
        """Persist the trip verdict for a computed evaluation and return the API shape."""
        verdict_payload = self._verdict_payload(ev)
        persisted, created_new = self.ledger.record_verdict(
            idempotency_key=ev.verdict.idempotency_key,
            shipment_id=ev.shipment_id,
            lane_id=ev.lane_id,
            baseline_version=ev.baseline.version,
            baseline_revision=ev.baseline.revision,
            decision=ev.verdict.decision.value,
            payload=verdict_payload,
            supersedes_verdict_id=supersedes_verdict_id,
        )
        return {
            "shipment_id": ev.shipment_id,
            "lane_id": ev.lane_id,
            "created_new_verdict": created_new,
            "persisted_verdict": persisted.to_dict(),
            "baseline": ev.baseline.to_dict(),
        }

    def evaluate_shipment(
        self,
        shipment_id: str,
        lane_id: str,
        zone_profile: str = "VACCINE_2_8C",
        supersedes_verdict_id: str | None = None,
    ) -> dict[str, Any]:
        """Run full version-aligned evaluation over active persisted shipment readings."""
        ev = self._compute_trip_evaluation(shipment_id, lane_id, zone_profile)
        return self._persist_trip_verdict(ev, supersedes_verdict_id)

    def adjudicate_receiving(
        self,
        shipment_id: str,
        lane_id: str | None = None,
        zone_profile: str = "VACCINE_2_8C",
        *,
        as_of_ms: int | None = None,
        opened_at_ms: int | None = None,
        deadline_ms: int | None = None,
        wait_max_ms: int | None = None,
        trip_start_ms: int | None = None,
        trip_end_ms: int | None = None,
        cadence_ms: int | None = None,
        min_coverage_ratio: float | None = None,
        long_excursion_min_duration_ms: int | None = None,
        persist: bool = True,
        evaluation: TripEvaluation | None = None,
        base_verdict_id: str | None = None,
    ) -> dict[str, Any]:
        """Issue the goods-receipt sign-off verdict on top of the trip evaluation.

        The gate reuses the version-aligned trip evaluation, accounts for timeline
        coverage, registers sticky long-excursion evidence, and runs the bounded
        wait -> HOLD / SIGN_OFF state machine. Returns the assessment dict (with
        ``created_new_decision`` / ``receiving_decision_id`` when persisted).
        """
        gate = self.receiving_gate.with_overrides(
            expected_cadence_ms=cadence_ms,
            min_coverage_ratio=min_coverage_ratio,
            long_excursion_min_duration_ms=long_excursion_min_duration_ms,
            receiving_wait_max_ms=wait_max_ms,
        )

        if evaluation is not None:
            ev = evaluation
        else:
            if lane_id is None:
                rows = self.ledger.list_readings(shipment_id, include_retracted=True)
                if not rows:
                    raise LedgerError(
                        LedgerErrorCode.READING_NOT_FOUND,
                        f"No readings recorded for shipment {shipment_id}",
                    )
                lane_id = rows[0].lane_id
                zone_profile = rows[0].zone_profile
            ev = self._compute_trip_evaluation(shipment_id, lane_id, zone_profile)
        lane_id = ev.lane_id

        active_ts = [int(r.event_ts_ms) for r in ev.active_readings]
        window_start = (
            int(trip_start_ms)
            if trip_start_ms is not None
            else (min(active_ts) if active_ts else 0)
        )
        window_end = (
            int(trip_end_ms)
            if trip_end_ms is not None
            else (max(active_ts) if active_ts else window_start)
        )
        opened = opened_at_ms if opened_at_ms is not None else window_end
        wait_max = (
            int(wait_max_ms)
            if wait_max_ms is not None
            else gate.config.receiving_wait_max_ms
        )
        deadline = int(deadline_ms) if deadline_ms is not None else int(opened) + wait_max
        # Default adjudication moment is the exhausted bounded-wait deadline: an
        # unresolved gap then yields HOLD rather than an indefinite wait.
        as_of = int(as_of_ms) if as_of_ms is not None else deadline

        coverage = gate.build_coverage(
            ev.active_readings,
            window_start,
            window_end,
            cadence_ms=cadence_ms,
        )
        late_ids = {r.reading_id for r in ev.active_readings if r.is_late}
        intervals = gate.detect_excursion_intervals(
            ev.harmonized_readings,
            late_reading_ids=late_ids,
            cadence_ms=cadence_ms,
        )

        # Sticky evidence register: long confirmed intervals survive later dense
        # compliant supplements. Re-confirm on every recompute.
        for interval in intervals:
            if interval.qualifies_sticky:
                self.ledger.upsert_excursion_evidence(
                    shipment_id=shipment_id,
                    lane_id=lane_id,
                    interval_start_ms=interval.start_ms,
                    interval_end_ms=interval.end_ms,
                    severity=interval.severity,
                    peak_temp_c=interval.peak_temp_c,
                    trough_temp_c=interval.trough_temp_c,
                    source_reading_ids=interval.reading_ids,
                    late_reading_ids=interval.late_reading_ids,
                    confirmed_via=interval.confirmed_via,
                )

        # Retraction reconciliation: evidence whose every source reading has been
        # withdrawn is revoked. Retracting a neighboring misread never fabricates
        # coverage -- the gap remains visible in the coverage report.
        current_active_ids = {r.reading_id for r in ev.active_readings}
        for record in self.ledger.list_excursion_evidence(shipment_id, active_only=False):
            if record.status.value == "ACTIVE" and record.source_reading_ids:
                if all(rid not in current_active_ids for rid in record.source_reading_ids):
                    self.ledger.revoke_excursion_evidence(
                        record.evidence_id,
                        reason="all_substantiating_readings_retracted",
                    )
        sticky_evidence = self.ledger.list_excursion_evidence(
            shipment_id, active_only=True
        )

        if base_verdict_id is None:
            active_verdict = self.ledger.get_active_verdict(shipment_id)
            base_verdict_id = active_verdict.verdict_id if active_verdict is not None else None

        previous = self.ledger.latest_receiving_decision(shipment_id)
        oscillation = {
            "oscillation_detected": ev.drift_report.oscillation_detected,
            "oscillation_reversals": ev.drift_report.oscillation_reversals,
            "oscillation_cycles": ev.drift_report.oscillation_cycles,
            "bound_hug_count": ev.drift_report.bound_hug_count,
            "oscillation_amplitude_c": ev.drift_report.oscillation_amplitude_c,
        }

        assessment = gate.decide(
            shipment_id=shipment_id,
            lane_id=lane_id,
            as_of_ms=as_of,
            opened_at_ms=int(opened),
            deadline_ms=deadline,
            base_decision=ev.verdict.decision.value,
            base_reasons=ev.verdict.reasons,
            drift_severity=ev.drift_report.severity.value,
            oscillation=oscillation,
            coverage=coverage,
            intervals=intervals,
            sticky_evidence=sticky_evidence,
            active_reading_ids=[r.reading_id for r in ev.active_readings],
            base_verdict_id=base_verdict_id,
            previous_disposition=previous.disposition if previous is not None else None,
        )

        result = assessment.to_dict()
        if persist:
            persisted_decision, created_new = self.ledger.record_receiving_decision(
                idempotency_key=assessment.idempotency_key,
                shipment_id=shipment_id,
                lane_id=lane_id,
                disposition=assessment.disposition.value,
                session_state=assessment.session_state.value,
                transition=assessment.transition,
                as_of_ms=assessment.as_of_ms,
                opened_at_ms=assessment.opened_at_ms,
                deadline_ms=assessment.deadline_ms,
                wait_remaining_ms=assessment.wait_remaining_ms,
                base_decision=assessment.base_decision,
                base_verdict_id=base_verdict_id,
                drift_severity=assessment.drift_severity,
                reasons=assessment.reasons,
                assessment=result,
            )
            result["created_new_decision"] = created_new
            result["receiving_decision_id"] = persisted_decision.receiving_decision_id
            result["seq"] = persisted_decision.seq
        return result

    def reconcile_ledger(self, manifest: Mapping[str, Any] | dict[str, Any] | None = None) -> dict[str, Any]:
        """Reconcile all ledger tables against an optional replay manifest."""
        return self.ledger.reconcile_ledger(dict(manifest) if manifest is not None else None)

    # Descriptive aliases for the goods-receipt adjudication entry point.
    def receive_shipment(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`adjudicate_receiving`."""
        return self.adjudicate_receiving(*args, **kwargs)

    def evaluate_receiving(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """Alias for :meth:`adjudicate_receiving`."""
        return self.adjudicate_receiving(*args, **kwargs)

    def replay_workload(self, manifest: Mapping[str, Any], mode: str = "sequential", workers: int = 4) -> dict[str, Any]:
        """Alias for :meth:`run_replay`."""
        return self.run_replay(manifest, mode=mode, workers=workers)

    def run_fault_replay(self, manifest: Mapping[str, Any], workers: int = 4) -> dict[str, Any]:
        """Concurrent fault/scenario replay with reconciliation."""
        return self.run_replay(manifest, mode="concurrent", workers=workers)

    def run_replay(
        self,
        manifest: Mapping[str, Any],
        mode: str = "sequential",
        workers: int = 4,
    ) -> dict[str, Any]:
        """Execute a replay manifest and reconcile the resulting ledger."""
        engine = ReplayEngine(self)
        report = engine.run_manifest(dict(manifest), mode=mode, workers=workers)
        reconciliation = self.reconcile_ledger(manifest)
        ok = report.all_checks_passed and bool(reconciliation.get("ok"))
        return {
            "status": "ok" if ok else "failed",
            "mode": report.mode,
            "workers": report.workers,
            "report": report.to_dict(),
            "reconciliation": reconciliation,
        }

    def run_replay_compare(
        self,
        manifest: Mapping[str, Any],
        workers: int = 4,
        time_budget_multiplier: float | None = None,
        memory_budget_multiplier: float | None = None,
    ) -> dict[str, Any]:
        """Run sequential (original) and concurrent replay in isolated ledgers.

        Returns measured wall time / tracemalloc peak memory ratios and explicit
        2x budget verdicts, satisfying the concurrent-replay performance guard.
        """
        cfg = self.receiving_gate.config
        time_limit = float(
            time_budget_multiplier or cfg.replay_time_budget_multiplier
        )
        memory_limit = float(
            memory_budget_multiplier or cfg.replay_memory_budget_multiplier
        )

        with tempfile.TemporaryDirectory(prefix="coldchain_replay_seq_") as seq_dir:
            seq_runtime = ColdChainRuntime(data_dir=seq_dir)
            sequential = seq_runtime.run_replay(manifest, mode="sequential")
        with tempfile.TemporaryDirectory(prefix="coldchain_replay_con_") as con_dir:
            con_runtime = ColdChainRuntime(data_dir=con_dir)
            concurrent = con_runtime.run_replay(
                manifest, mode="concurrent", workers=workers
            )

        seq_metrics = sequential["report"]
        con_metrics = concurrent["report"]
        time_ratio = con_metrics["elapsed_ms"] / max(seq_metrics["elapsed_ms"], 1e-9)
        memory_ratio = con_metrics["peak_memory_bytes"] / max(
            seq_metrics["peak_memory_bytes"], 1
        )
        time_ok = time_ratio <= time_limit
        memory_ok = memory_ratio <= memory_limit
        budget_ok = time_ok and memory_ok
        all_passed = (
            sequential["status"] == "ok"
            and concurrent["status"] == "ok"
            and budget_ok
        )
        return {
            "status": "ok" if all_passed else "failed",
            "workers": workers,
            "budget_multiplier": {
                "time": time_limit,
                "memory": memory_limit,
            },
            "sequential": sequential,
            "concurrent": concurrent,
            "ratios": {
                "elapsed_time": round(time_ratio, 4),
                "peak_memory": round(memory_ratio, 4),
            },
            "budget": {
                "time_within_limit": time_ok,
                "memory_within_limit": memory_ok,
                "ok": budget_ok,
            },
        }

    def ingest_shipment_readings(
        self,
        shipment_id: str,
        lane_id: str,
        raw_items: Sequence[Mapping[str, Any]],
        zone_profile: str = "VACCINE_2_8C",
    ) -> dict[str, Any]:
        """Ingest raw probe readings, persist idempotently, and issue a versioned verdict."""
        payloads = [
            RawProbePayload(
                reading_id=str(item["reading_id"]),
                shipment_id=shipment_id,
                lane_id=str(item.get("lane_id", lane_id)),
                probe_id=str(item.get("probe_id", "probe-default")),
                event_ts=item["event_ts"],
                value=item.get("value"),
                unit=str(item.get("unit", "C")),
                zone_profile=str(item.get("zone_profile", zone_profile)),
                fault_code=item.get("fault_code"),
                ingest_ts=item.get("ingest_ts"),
            )
            for item in raw_items
        ]
        batch_result = self.intake.ingest_batch(payloads)
        inserted_rows = self.ledger.save_readings(batch_result.accepted)
        evaluation = self._compute_trip_evaluation(
            shipment_id=shipment_id,
            lane_id=lane_id,
            zone_profile=zone_profile,
        )
        eval_result = self._persist_trip_verdict(evaluation)
        receiving = self.adjudicate_receiving(
            shipment_id=shipment_id,
            lane_id=lane_id,
            zone_profile=zone_profile,
            evaluation=evaluation,
            base_verdict_id=eval_result["persisted_verdict"]["verdict_id"],
        )
        eval_result["receiving"] = receiving
        eval_result["intake_summary"] = {
            "accepted": len(batch_result.accepted),
            "persisted_new": inserted_rows,
            "duplicates": list(batch_result.duplicate_ids),
            "rejected": list(batch_result.rejected_errors),
            "valid_count": batch_result.valid_count,
            "zero_c_count": batch_result.zero_c_count,
            "missing_count": batch_result.missing_count,
            "fault_count": batch_result.fault_count,
            "late_count": batch_result.late_count,
            "out_of_order_count": batch_result.out_of_order_count,
        }
        return eval_result

    def retract_shipment_reading(
        self,
        shipment_id: str,
        reading_id: str,
        reason: str,
    ) -> dict[str, Any]:
        """Retract a reading, invalidate stale verdicts, and recompute shipment verdict."""
        readings_before = self.ledger.list_readings(shipment_id, include_retracted=True)
        if not readings_before:
            raise LedgerError(
                LedgerErrorCode.READING_NOT_FOUND,
                f"No readings recorded for shipment {shipment_id}",
            )
        lane_id = readings_before[0].lane_id
        zone_profile = readings_before[0].zone_profile

        self.intake.retract_reading(shipment_id, reading_id, reason)
        audit = self.ledger.retract_reading(shipment_id, reading_id, reason)
        prev_id = audit.invalidated_verdict_ids[-1] if audit.invalidated_verdict_ids else None
        evaluation = self._compute_trip_evaluation(
            shipment_id=shipment_id,
            lane_id=lane_id,
            zone_profile=zone_profile,
        )
        recomputed = self._persist_trip_verdict(
            evaluation,
            supersedes_verdict_id=prev_id,
        )
        receiving = self.adjudicate_receiving(
            shipment_id=shipment_id,
            lane_id=lane_id,
            zone_profile=zone_profile,
            evaluation=evaluation,
            base_verdict_id=recomputed["persisted_verdict"]["verdict_id"],
        )
        recomputed["receiving"] = receiving
        recomputed["retraction_audit"] = audit.to_dict()
        return recomputed

    def get_shipment_verdict(self, shipment_id: str) -> dict[str, Any]:
        """Fetch active verdict, verdict history, retraction audits, and receiving ledger."""
        active: PersistedVerdict | None = self.ledger.get_active_verdict(shipment_id)
        history = self.ledger.list_verdicts(shipment_id)
        audits = self.ledger.list_retraction_audits(shipment_id)
        receiving_decisions = self.ledger.list_receiving_decisions(shipment_id)
        baseline = None
        if active is not None:
            baseline = self.ledger.get_active_baseline(active.lane_id)
        elif history:
            baseline = self.ledger.get_active_baseline(history[-1].lane_id)
        return {
            "shipment_id": shipment_id,
            "active_verdict": None if active is None else active.to_dict(),
            "verdict_history_count": len(history),
            "verdict_history": [
                {
                    "verdict_id": v.verdict_id,
                    "decision": v.decision,
                    "status": v.status.value,
                    "baseline_version": v.baseline_version,
                    "baseline_revision": v.baseline_revision,
                    "supersedes_verdict_id": v.supersedes_verdict_id,
                }
                for v in history
            ],
            "retraction_audits": [a.to_dict() for a in audits],
            "receiving_decisions": [d.to_dict() for d in receiving_decisions],
            "excursion_evidence": [
                e.to_dict()
                for e in self.ledger.list_excursion_evidence(shipment_id)
            ],
            "active_baseline": None if baseline is None else baseline.to_dict(),
        }

    def run_demo(self) -> dict[str, Any]:
        """Run end-to-end pharmaceutical cold-chain workflow from fixture workload."""
        fixture_path = _repo_root() / "fixtures" / "sample_workload.json"
        workload = json.loads(fixture_path.read_text(encoding="utf-8"))

        published_baselines: list[dict[str, Any]] = []
        for item in workload["baselines"]:
            published_baselines.append(self.publish_lane_baseline(item))

        shipment_results: list[dict[str, Any]] = []
        for shp in workload["shipments"]:
            res = self.ingest_shipment_readings(
                shipment_id=shp["shipment_id"],
                lane_id=shp["lane_id"],
                raw_items=shp["readings"],
            )
            shipment_results.append(
                {
                    "shipment_id": shp["shipment_id"],
                    "lane_id": shp["lane_id"],
                    "decision": res["persisted_verdict"]["decision"],
                    "baseline_version": res["persisted_verdict"]["baseline_version"],
                    "intake_summary": res["intake_summary"],
                }
            )

        # Demonstrate baseline upgrade + rollback propagation + re-evaluation.
        lane = "LANE-SH-BJ-VAX"
        active_b = self.ledger.get_active_baseline(lane)
        assert active_b is not None
        upgraded = self.publish_lane_baseline(
            {
                "lane_id": lane,
                "version": 2,
                "zone_profile": "VACCINE_2_8C",
                "prior_mean_c": 5.2,
                "probe_bias_c": 0.4,
            },
            expected_revision=active_b.revision,
        )
        self.evaluate_shipment("SHP-2026-VAX-001", lane)
        rolled = self.rollback_lane_baseline(
            lane_id=lane,
            target_version=1,
            expected_revision=upgraded["baseline"]["revision"],
        )
        re_eval = self.evaluate_shipment("SHP-2026-VAX-001", lane)

        # Demonstrate late reading retraction on the drift shipment.
        retracted = self.retract_shipment_reading(
            shipment_id="SHP-2026-DRIFT-003",
            reading_id="d-005",
            reason="probe_detached_during_unload",
        )

        return {
            "status": "ok",
            "journal_mode": self.ledger.journal_mode,
            "published_baselines": len(published_baselines),
            "shipments": shipment_results,
            "rollback_propagation": {
                "active_version_after_rollback": rolled["baseline"]["version"],
                "active_revision_after_rollback": rolled["baseline"]["revision"],
                "invalidated_verdict_count": len(rolled["invalidated_verdict_ids"]),
                "re_evaluated_decision": re_eval["persisted_verdict"]["decision"],
            },
            "retraction_demo": {
                "shipment_id": "SHP-2026-DRIFT-003",
                "audit_id": retracted["retraction_audit"]["audit_id"],
                "post_retraction_decision": retracted["persisted_verdict"]["decision"],
            },
        }

    def run_bench(self, items: int = 1500, batch_size: int = 50) -> dict[str, Any]:
        """Execute scaled cold-chain workload measuring latency, throughput, and peak memory."""
        lane_id = "LANE-BENCH-VAX"
        baseline = self.ensure_baseline(lane_id, "VACCINE_2_8C")
        rng = random.Random(202611)
        base_ts = 1_773_129_600_000
        units = ("C", "F", "K")

        def _run_batch(batch_idx: int, count: int) -> None:
            shp_id = f"SHP-BENCH-{batch_idx:04d}"
            payloads: list[RawProbePayload] = []
            for j in range(count):
                temp_c = 5.0 + rng.gauss(0.0, 0.55)
                unit = units[(batch_idx + j) % 3]
                if unit == "C":
                    val = temp_c
                elif unit == "F":
                    val = temp_c * 9.0 / 5.0 + 32.0
                else:
                    val = temp_c + 273.15
                payloads.append(
                    RawProbePayload(
                        reading_id=f"b{batch_idx}-r{j}",
                        shipment_id=shp_id,
                        lane_id=lane_id,
                        probe_id=f"p-{j % 3}",
                        event_ts=base_ts + (batch_idx * batch_size + j) * 5_000,
                        value=val,
                        unit=unit,
                        zone_profile="VACCINE_2_8C",
                    )
                )
            intake_res = self.intake.ingest_batch(payloads)
            harm = self.harmonizer.harmonize_stream(intake_res.accepted, baseline)
            self.stats.ingest_batch(shp_id, [r.celsius_calibrated for r in harm.readings])
            obs = [
                CausalObservation(
                    reading_id=r.reading_id,
                    event_ts_ms=r.event_ts_ms,
                    temp_c=r.celsius_calibrated,
                    is_soft_excursion=r.is_soft_excursion,
                    is_hard_excursion=r.is_hard_excursion,
                )
                for r in harm.readings
            ]
            shrink = self.empbayes.estimate(obs, baseline)
            calib = self.calibrator.evaluate_stream(
                harm.readings, baseline.version, baseline.revision
            )
            drift_rep = self.drift.detect(harm.readings, baseline)
            self.policy.adjudicate(
                shipment_id=shp_id,
                active_baseline=baseline,
                shrinkage=shrink,
                calibration=calib,
                drift=drift_rep,
                active_reading_ids=[r.reading_id for r in harm.readings],
            )

        metrics = self.bench_harness.run(
            total_items=items,
            batch_size=batch_size,
            batch_fn=_run_batch,
        )
        return {
            "status": "ok",
            "metrics": metrics.to_dict(),
            "buffer_bounded_size": self.intake.buffer_size(),
            "buffer_max_size": self.intake.config.max_buffer_size,
        }

    def run_fuzz(self, seed: int = 42, rounds: int = 12) -> dict[str, Any]:
        """Run adversarial invariant suite across unit, permutation, retraction, and extremes."""
        baseline = _default_baseline("LANE-FUZZ-VAX", "VACCINE_2_8C")

        def _unit_check(rng: random.Random) -> tuple[bool, int, list[str]]:
            temps_c = [round(rng.uniform(2.5, 7.5), 4) for _ in range(12)]
            base_ts = 1_773_200_000_000
            intake_c = ProbeIntakeService()
            intake_mix = ProbeIntakeService()
            p_c = [
                RawProbePayload(f"u-{i}", "S-U", "L-U", "p1", base_ts + i * 1000, t, "C")
                for i, t in enumerate(temps_c)
            ]
            p_mix = []
            for i, t in enumerate(temps_c):
                u = ("C", "F", "K")[i % 3]
                val = t if u == "C" else (t * 9.0 / 5.0 + 32.0 if u == "F" else t + 273.15)
                p_mix.append(
                    RawProbePayload(f"u-{i}", "S-U", "L-U", "p1", base_ts + i * 1000, val, u)
                )
            # Inject one mixed-unit Kelvin-tagged-as-Celsius anomaly to confirm quarantine.
            p_mix.append(
                RawProbePayload("u-bad", "S-U", "L-U", "p2", base_ts + 99_000, 278.15, "C")
            )
            h_c = self.harmonizer.harmonize_stream(intake_c.ingest_batch(p_c).accepted, baseline)
            h_m = self.harmonizer.harmonize_stream(intake_mix.ingest_batch(p_mix).accepted, baseline)
            m_c = compute_moments(r.celsius_calibrated for r in h_c.readings)
            m_m = compute_moments(r.celsius_calibrated for r in h_m.readings)
            ok = (
                m_c.count == m_m.count
                and math.isclose(m_c.mean, m_m.mean, abs_tol=1e-9)
                and math.isclose(m_c.population_variance, m_m.population_variance, abs_tol=1e-9)
                and len(h_m.anomalies) == 1
            )
            codes = [a.code.value for a in h_m.anomalies]
            return ok, len(h_m.anomalies), codes

        def _permutation_check(rng: random.Random) -> tuple[bool, int, list[str]]:
            offset = 10.0 ** rng.choice([0, 6, 9])
            vals = [offset + rng.uniform(-2.0, 2.0) for _ in range(45)]
            ref = compute_moments(vals)
            shuffled = list(vals)
            rng.shuffle(shuffled)
            # Random chunk split + pairwise merge.
            chunks = []
            idx = 0
            while idx < len(shuffled):
                step = rng.randint(1, 9)
                chunks.append(compute_moments(shuffled[idx : idx + step]))
                idx += step
            merged = chunks[0]
            for blk in chunks[1:]:
                merged = merge_moments(merged, blk)
            ok = (
                ref.count == merged.count
                and math.isclose(ref.mean, merged.mean, rel_tol=1e-9, abs_tol=1e-7)
                and math.isclose(
                    ref.population_variance,
                    merged.population_variance,
                    rel_tol=1e-7,
                    abs_tol=1e-7,
                )
            )
            return ok, 0, []

        def _retraction_check(rng: random.Random) -> tuple[bool, int, list[str]]:
            with tempfile.TemporaryDirectory() as tmpdir:
                rt = ColdChainRuntime(data_dir=tmpdir)
                lane = "LANE-FUZZ-RET"
                shp = f"SHP-RET-{rng.randint(1000, 9999)}"
                base_ts = 1_773_300_000_000
                items = [
                    {
                        "reading_id": f"ok-{i}",
                        "probe_id": "p1",
                        "event_ts": base_ts + i * 60_000,
                        "value": round(rng.uniform(4.2, 5.8), 3),
                        "unit": "C",
                    }
                    for i in range(6)
                ]
                items.append(
                    {
                        "reading_id": "bad-spike",
                        "probe_id": "p1",
                        "event_ts": base_ts + 420_000,
                        "value": 18.5,
                        "unit": "C",
                    }
                )
                before = rt.ingest_shipment_readings(shp, lane, items)
                after = rt.retract_shipment_reading(shp, "bad-spike", "calibration_error")
                ok = (
                    before["persisted_verdict"]["decision"] == ReleaseDecision.RECALL_INSPECT.value
                    and after["persisted_verdict"]["decision"] == ReleaseDecision.RELEASE.value
                    and len(after["retraction_audit"]["invalidated_verdict_ids"]) >= 1
                )
                return ok, 1, ["RETRACTION_RECOMPUTED"]

        def _extreme_check(rng: random.Random) -> tuple[bool, int, list[str]]:
            extreme_c = rng.choice([-140.0, 95.0, 220.0])
            intake_e = ProbeIntakeService()
            # Use raw Kelvin or extreme Celsius below contamination threshold for OOD test.
            temp_val = extreme_c if extreme_c < 170.0 else 140.0
            payload = RawProbePayload(
                reading_id="ext-1",
                shipment_id="S-EXT",
                lane_id="LANE-FUZZ-VAX",
                probe_id="p-ext",
                event_ts=1_773_400_000_000,
                value=temp_val,
                unit="C",
                zone_profile="VACCINE_2_8C",
            )
            harm = self.harmonizer.harmonize_stream(
                intake_e.ingest_batch([payload]).accepted, baseline
            )
            calib = self.calibrator.evaluate_stream(
                harm.readings, baseline.version, baseline.revision
            )
            ok = (
                calib.ood_detected
                and math.isfinite(calib.max_probability)
                and 0.0 <= calib.max_probability <= 1.0
                and math.isclose(sum(calib.severity_distribution), 1.0, abs_tol=1e-9)
            )
            return ok, 1 if calib.ood_detected else 0, [t.value for t in calib.ood_tags]

        report = self.fuzz_harness.run_suite(
            seed=seed,
            rounds=rounds,
            unit_check=_unit_check,
            permutation_check=_permutation_check,
            retraction_check=_retraction_check,
            extreme_check=_extreme_check,
        )
        return {"status": "ok" if report.all_passed else "failed", "report": report.to_dict()}
