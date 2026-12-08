"""Contracts for SQLite WAL persistence, optimistic locking, audits, and harnesses."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class LedgerErrorCode(str, Enum):
    """Typed errors raised by persistent fleet ledger operations."""

    OPTIMISTIC_LOCK_CONFLICT = "OPTIMISTIC_LOCK_CONFLICT"
    BASELINE_NOT_FOUND = "BASELINE_NOT_FOUND"
    READING_NOT_FOUND = "READING_NOT_FOUND"
    INVALID_BASELINE = "INVALID_BASELINE"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"


class LedgerError(RuntimeError):
    """Structured persistence error with machine-readable code."""

    def __init__(self, code: LedgerErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class VerdictStatus(str, Enum):
    """Lifecycle status of a persisted shipment release verdict."""

    ACTIVE = "ACTIVE"
    INVALIDATED = "INVALIDATED"


@dataclass(frozen=True)
class LaneBaseline:
    """Versioned thermal baseline for a pharmaceutical cold-chain transport lane."""

    lane_id: str
    version: int
    revision: int
    zone_profile: str
    target_c: float
    prior_mean_c: float
    prior_var_c: float
    prior_strength_n0: float
    prior_alpha0: float
    prior_beta0: float
    probe_bias_c: float = 0.0
    bin_edges: tuple[float, ...] = (-3.0, -1.5, -0.5, 0.5, 1.5, 3.0)
    bin_probs: tuple[float, ...] = (0.02, 0.08, 0.40, 0.40, 0.08, 0.02)
    is_active: bool = True
    created_at_ms: int = 0

    def __post_init__(self) -> None:
        if not self.lane_id.strip():
            raise LedgerError(LedgerErrorCode.INVALID_BASELINE, "lane_id must be non-empty")
        if self.version <= 0:
            raise LedgerError(LedgerErrorCode.INVALID_BASELINE, "version must be >= 1")
        if self.revision <= 0:
            raise LedgerError(LedgerErrorCode.INVALID_BASELINE, "revision must be >= 1")
        if self.prior_var_c <= 0.0:
            raise LedgerError(LedgerErrorCode.INVALID_BASELINE, "prior_var_c must be > 0")
        if self.prior_strength_n0 <= 0.0:
            raise LedgerError(
                LedgerErrorCode.INVALID_BASELINE, "prior_strength_n0 must be > 0"
            )
        if self.prior_alpha0 <= 0.0 or self.prior_beta0 <= 0.0:
            raise LedgerError(
                LedgerErrorCode.INVALID_BASELINE, "Beta prior parameters must be > 0"
            )
        if len(self.bin_probs) != len(self.bin_edges):
            raise LedgerError(
                LedgerErrorCode.INVALID_BASELINE,
                "bin_probs length must equal bin_edges length",
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane_id": self.lane_id,
            "version": self.version,
            "revision": self.revision,
            "zone_profile": self.zone_profile,
            "target_c": self.target_c,
            "prior_mean_c": self.prior_mean_c,
            "prior_var_c": self.prior_var_c,
            "prior_strength_n0": self.prior_strength_n0,
            "prior_alpha0": self.prior_alpha0,
            "prior_beta0": self.prior_beta0,
            "probe_bias_c": self.probe_bias_c,
            "bin_edges": list(self.bin_edges),
            "bin_probs": list(self.bin_probs),
            "is_active": self.is_active,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True)
class RetractionAuditEntry:
    """Persistent audit row linking a retracted probe reading to invalidated verdicts."""

    audit_id: str
    shipment_id: str
    reading_id: str
    reason: str
    invalidated_verdict_ids: tuple[str, ...]
    retracted_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "shipment_id": self.shipment_id,
            "reading_id": self.reading_id,
            "reason": self.reason,
            "invalidated_verdict_ids": list(self.invalidated_verdict_ids),
            "retracted_at_ms": self.retracted_at_ms,
        }


@dataclass(frozen=True)
class PersistedVerdict:
    """Stored shipment verdict tied to a specific lane baseline version and revision."""

    verdict_id: str
    idempotency_key: str
    shipment_id: str
    lane_id: str
    baseline_version: int
    baseline_revision: int
    decision: str
    status: VerdictStatus
    supersedes_verdict_id: str | None
    payload: dict[str, Any]
    created_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict_id": self.verdict_id,
            "idempotency_key": self.idempotency_key,
            "shipment_id": self.shipment_id,
            "lane_id": self.lane_id,
            "baseline_version": self.baseline_version,
            "baseline_revision": self.baseline_revision,
            "decision": self.decision,
            "status": self.status.value,
            "supersedes_verdict_id": self.supersedes_verdict_id,
            "payload": self.payload,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True)
class BenchMetrics:
    """Structured throughput, latency, and peak-memory telemetry from bench runs."""

    items: int
    batches: int
    elapsed_ms: float
    throughput_per_sec: float
    p50_batch_ms: float
    p95_batch_ms: float
    peak_memory_bytes: int
    current_memory_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "items": self.items,
            "batches": self.batches,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_per_sec": round(self.throughput_per_sec, 2),
            "p50_batch_ms": round(self.p50_batch_ms, 3),
            "p95_batch_ms": round(self.p95_batch_ms, 3),
            "peak_memory_bytes": self.peak_memory_bytes,
            "current_memory_bytes": self.current_memory_bytes,
        }


@dataclass(frozen=True)
class FuzzCaseReport:
    """Result of one invariant fuzz category."""

    name: str
    rounds: int
    passed: int
    failed: int
    quarantined_anomalies: int
    error_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "rounds": self.rounds,
            "passed": self.passed,
            "failed": self.failed,
            "quarantined_anomalies": self.quarantined_anomalies,
            "error_codes": list(self.error_codes),
        }


@dataclass(frozen=True)
class FuzzSuiteReport:
    """Aggregate report returned by the invariant fuzz harness."""

    seed: int
    total_rounds: int
    all_passed: bool
    cases: tuple[FuzzCaseReport, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "total_rounds": self.total_rounds,
            "all_passed": self.all_passed,
            "cases": [case.to_dict() for case in self.cases],
        }
