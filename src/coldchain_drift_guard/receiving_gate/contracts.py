"""Contracts for the goods-receipt (卸货签收) adjudication gate.

The receiving gate reuses the existing trip temperature-control evaluation
(probe intake -> harmonize -> stats -> empirical Bayes -> excursion calibration
-> thermal drift -> release policy) and adds three receipt-specific guarantees:

1. compressor cycling / edge-hugging oscillation produces a WARNING;
2. confirmed long excursions become *sticky* ledger evidence that dense compliant
   late supplements cannot dilute;
3. time coverage is explicit: a retracted adjacent misread leaves an uncovered
   evidence interval that can never be counted as normal, and a bounded wait for
   supplements ends in either HOLD (留观) or resumed SIGN_OFF (恢复签收).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


RECEIVING_POLICY_VERSION = "receiving-gate-v1"


class ReceivingDisposition(str, Enum):
    """Final receiving disposition for a shipment at the unloading gate."""

    SIGN_OFF = "SIGN_OFF"
    HOLD_OBSERVATION = "HOLD_OBSERVATION"
    RECALL_INSPECT = "RECALL_INSPECT"
    WAITING_SUPPLEMENT = "WAITING_SUPPLEMENT"


class ReceivingSessionState(str, Enum):
    """Lifecycle state of the bounded receiving session."""

    OPEN = "OPEN"
    SIGNED_OFF = "SIGNED_OFF"
    HELD = "HELD"
    RECALLED = "RECALLED"


class ReceivingReasonCode(str, Enum):
    """Machine-readable reason codes emitted by the receiving gate."""

    BASE_RELEASE = "WITHIN_COLDCHAIN_SPECIFICATION"
    BASE_HOLD = "TRIP_VERDICT_QUARANTINE_HOLD"
    BASE_RECALL = "TRIP_VERDICT_RECALL_INSPECT"
    OSCILLATION_WARNING = "COMPRESSOR_CYCLING_OSCILLATION_WARNING"
    STICKY_LONG_EXCURSION = "STICKY_LONG_EXCURSION_EVIDENCE"
    EVIDENCE_GAP_WAIT = "EVIDENCE_GAP_WAITING_SUPPLEMENT"
    EVIDENCE_GAP_TIMEOUT = "EVIDENCE_GAP_UNRESOLVED_AT_DEADLINE"
    COVERAGE_LOW = "COVERAGE_RATIO_BELOW_THRESHOLD"
    RESUME_SIGN_OFF = "RESUME_SIGN_OFF_AFTER_EVIDENCE_RESTORED"
    INITIAL_SIGN_OFF = "RECEIVING_SIGN_OFF"


class ReceivingGateError(ValueError):
    """Structured error for invalid receiving policy parameters."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ReceivingPolicyConfig:
    """Thresholds for coverage, sticky excursions, and the bounded supplement wait."""

    # Contracted telemetry cadence for the trip (ms). Auto-inference only when 0.
    expected_cadence_ms: int = 300_000
    cadence_infer_min_diffs: int = 3
    # A spacing d between usable points is material when d > cadence * gap_factor.
    gap_factor: float = 2.0
    # Minimum union coverage of the receiving window by usable measurements.
    min_coverage_ratio: float = 0.90
    # A contiguous out-of-band interval at least this long is sticky evidence.
    long_excursion_min_duration_ms: int = 1_800_000
    # Maximum time the unloading gate waits for late supplementary reports.
    receiving_wait_max_ms: int = 600_000
    # Replay performance budget relative to the sequential original implementation.
    replay_time_budget_multiplier: float = 2.0
    replay_memory_budget_multiplier: float = 2.0

    def __post_init__(self) -> None:
        if self.expected_cadence_ms <= 0:
            raise ReceivingGateError("INVALID_CONFIG", "expected_cadence_ms must be positive")
        if self.gap_factor < 1.0:
            raise ReceivingGateError("INVALID_CONFIG", "gap_factor must be >= 1.0")
        if not (0.0 < self.min_coverage_ratio <= 1.0):
            raise ReceivingGateError(
                "INVALID_CONFIG", "min_coverage_ratio must lie in (0, 1]"
            )
        if self.long_excursion_min_duration_ms <= 0:
            raise ReceivingGateError(
                "INVALID_CONFIG", "long_excursion_min_duration_ms must be positive"
            )
        if self.receiving_wait_max_ms <= 0:
            raise ReceivingGateError(
                "INVALID_CONFIG", "receiving_wait_max_ms must be positive"
            )
        if self.replay_time_budget_multiplier < 1.0:
            raise ReceivingGateError(
                "INVALID_CONFIG", "replay_time_budget_multiplier must be >= 1.0"
            )
        if self.replay_memory_budget_multiplier < 1.0:
            raise ReceivingGateError(
                "INVALID_CONFIG", "replay_memory_budget_multiplier must be >= 1.0"
            )


@dataclass(frozen=True)
class CoverageGap:
    """An interval inside the receiving window lacking usable temperature evidence."""

    start_ms: int
    end_ms: int
    duration_ms: int
    prev_reading_id: str | None
    next_reading_id: str | None
    material: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "duration_ms": self.duration_ms,
            "prev_reading_id": self.prev_reading_id,
            "next_reading_id": self.next_reading_id,
            "material": self.material,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class CoverageReport:
    """Timeline coverage computed from active usable probe measurements."""

    window_start_ms: int
    window_end_ms: int
    window_ms: int
    cadence_ms: int
    usable_point_count: int
    missing_marker_count: int
    fault_marker_count: int
    covered_ms: int
    coverage_ratio: float
    gaps: tuple[CoverageGap, ...] = field(default_factory=tuple)

    @property
    def material_gap_count(self) -> int:
        return sum(1 for gap in self.gaps if gap.material)

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_start_ms": self.window_start_ms,
            "window_end_ms": self.window_end_ms,
            "window_ms": self.window_ms,
            "cadence_ms": self.cadence_ms,
            "usable_point_count": self.usable_point_count,
            "missing_marker_count": self.missing_marker_count,
            "fault_marker_count": self.fault_marker_count,
            "covered_ms": self.covered_ms,
            "coverage_ratio": round(self.coverage_ratio, 6),
            "material_gap_count": self.material_gap_count,
            "gaps": [gap.to_dict() for gap in self.gaps],
        }


@dataclass(frozen=True)
class ExcursionInterval:
    """A contiguous out-of-zone interval detected in the current active stream."""

    interval_id: str
    start_ms: int
    end_ms: int
    duration_ms: int
    severity: str  # SOFT or HARD
    peak_temp_c: float
    trough_temp_c: float
    reading_ids: tuple[str, ...]
    late_reading_ids: tuple[str, ...]
    confirmed_via: str
    qualifies_sticky: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "interval_id": self.interval_id,
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "duration_ms": self.duration_ms,
            "severity": self.severity,
            "peak_temp_c": round(self.peak_temp_c, 6),
            "trough_temp_c": round(self.trough_temp_c, 6),
            "reading_ids": list(self.reading_ids),
            "late_reading_ids": list(self.late_reading_ids),
            "confirmed_via": self.confirmed_via,
            "qualifies_sticky": self.qualifies_sticky,
        }


@dataclass(frozen=True)
class ReceivingAssessment:
    """Pure decision result of the receiving gate for one adjudication moment."""

    shipment_id: str
    lane_id: str
    disposition: ReceivingDisposition
    session_state: ReceivingSessionState
    transition: str
    as_of_ms: int
    opened_at_ms: int
    deadline_ms: int
    wait_remaining_ms: int | None
    reasons: tuple[str, ...]
    reason_codes: tuple[str, ...]
    coverage: CoverageReport
    intervals: tuple[ExcursionInterval, ...]
    sticky_evidence_ids: tuple[str, ...]
    base_decision: str
    base_verdict_id: str | None
    drift_severity: str
    oscillation: dict[str, Any]
    idempotency_key: str
    policy_version: str = RECEIVING_POLICY_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "shipment_id": self.shipment_id,
            "lane_id": self.lane_id,
            "disposition": self.disposition.value,
            "session_state": self.session_state.value,
            "transition": self.transition,
            "as_of_ms": self.as_of_ms,
            "opened_at_ms": self.opened_at_ms,
            "deadline_ms": self.deadline_ms,
            "wait_remaining_ms": self.wait_remaining_ms,
            "reasons": list(self.reasons),
            "reason_codes": list(self.reason_codes),
            "coverage": self.coverage.to_dict(),
            "excursion_intervals": [item.to_dict() for item in self.intervals],
            "sticky_evidence_ids": list(self.sticky_evidence_ids),
            "base_decision": self.base_decision,
            "base_verdict_id": self.base_verdict_id,
            "drift_severity": self.drift_severity,
            "oscillation": dict(self.oscillation),
            "idempotency_key": self.idempotency_key,
            "policy_version": self.policy_version,
        }
