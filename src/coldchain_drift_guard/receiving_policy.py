"""Alias module mirroring :mod:`coldchain_drift_guard.receiving_gate`.

The receiving gate is the goods-receipt counterpart of ``release_policy``; this
thin re-export lets integrations import the policy surface as
``coldchain_drift_guard.receiving_policy``.
"""

from __future__ import annotations

from coldchain_drift_guard.receiving_gate import (
    RECEIVING_POLICY_VERSION,
    CaseReplayResult,
    CheckResult,
    CoverageGap,
    CoverageReport,
    ExcursionInterval,
    ReceivingAssessment,
    ReceivingDisposition,
    ReceivingGateError,
    ReceivingGateService,
    ReceivingPolicyConfig,
    ReceivingReasonCode,
    ReceivingSessionState,
    ReplayEngine,
    ReplayRunReport,
    build_receiving_idempotency_key,
    build_synthetic_manifest,
    load_manifest,
)

__all__ = [
    "RECEIVING_POLICY_VERSION",
    "CaseReplayResult",
    "CheckResult",
    "CoverageGap",
    "CoverageReport",
    "ExcursionInterval",
    "ReceivingAssessment",
    "ReceivingDisposition",
    "ReceivingGateError",
    "ReceivingGateService",
    "ReceivingPolicyConfig",
    "ReceivingReasonCode",
    "ReceivingSessionState",
    "ReplayEngine",
    "ReplayRunReport",
    "build_receiving_idempotency_key",
    "build_synthetic_manifest",
    "load_manifest",
]
