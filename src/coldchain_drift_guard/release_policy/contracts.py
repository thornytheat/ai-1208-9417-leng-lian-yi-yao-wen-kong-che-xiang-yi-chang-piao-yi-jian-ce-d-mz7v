"""Contracts for pharmaceutical cold-chain release and quarantine adjudication."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ReleaseDecision(str, Enum):
    """Final disposition for a cold-chain pharmaceutical shipment."""

    RELEASE = "RELEASE"
    QUARANTINE_HOLD = "QUARANTINE_HOLD"
    RECALL_INSPECT = "RECALL_INSPECT"


class PolicyErrorCode(str, Enum):
    """Typed errors raised by release policy adjudication."""

    INVALID_POLICY_CONFIG = "INVALID_POLICY_CONFIG"
    STALE_BASELINE_VERSION = "STALE_BASELINE_VERSION"


class PolicyError(RuntimeError):
    """Structured exception for invalid policy thresholds or version mismatches."""

    def __init__(self, code: PolicyErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class PolicyConfig:
    """Decision thresholds balancing vaccine safety and sparse-lane smoothness."""

    min_confident_samples: int = 15
    quarantine_prob_threshold: float = 0.35
    sparse_quarantine_prob_threshold: float = 0.62
    recall_prob_threshold: float = 0.78
    quarantine_rate_threshold: float = 0.12
    recall_rate_threshold: float = 0.30
    max_allowed_unit_anomalies: int = 2
    max_missing_fraction_before_hold: float = 0.55

    def __post_init__(self) -> None:
        if not (0.0 < self.quarantine_prob_threshold < self.recall_prob_threshold <= 1.0):
            raise PolicyError(
                PolicyErrorCode.INVALID_POLICY_CONFIG,
                "quarantine_prob_threshold must be strictly less than recall_prob_threshold",
            )
        if not (0.0 < self.quarantine_rate_threshold < self.recall_rate_threshold <= 1.0):
            raise PolicyError(
                PolicyErrorCode.INVALID_POLICY_CONFIG,
                "quarantine_rate_threshold must be strictly less than recall_rate_threshold",
            )


@dataclass(frozen=True)
class ReleaseVerdict:
    """Auditable shipment verdict binding shrinkage, calibration, drift, and baseline version."""

    shipment_id: str
    lane_id: str
    decision: ReleaseDecision
    baseline_version: int
    baseline_revision: int
    idempotency_key: str
    reasons: tuple[str, ...] = field(default_factory=tuple)
    low_sample_advisory: bool = False
    stale_version_detected: bool = False
    sample_count: int = 0
    posterior_mean_c: float = 0.0
    posterior_excursion_rate: float = 0.0
    sustained_probability: float = 0.0
    drift_severity: str = "STABLE"
    ood_detected: bool = False
    unit_anomaly_count: int = 0
    retraction_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "shipment_id": self.shipment_id,
            "lane_id": self.lane_id,
            "decision": self.decision.value,
            "baseline_version": self.baseline_version,
            "baseline_revision": self.baseline_revision,
            "idempotency_key": self.idempotency_key,
            "reasons": list(self.reasons),
            "low_sample_advisory": self.low_sample_advisory,
            "stale_version_detected": self.stale_version_detected,
            "sample_count": self.sample_count,
            "posterior_mean_c": round(self.posterior_mean_c, 6),
            "posterior_excursion_rate": round(self.posterior_excursion_rate, 6),
            "sustained_probability": round(self.sustained_probability, 6),
            "drift_severity": self.drift_severity,
            "ood_detected": self.ood_detected,
            "unit_anomaly_count": self.unit_anomaly_count,
            "retraction_count": self.retraction_count,
        }
