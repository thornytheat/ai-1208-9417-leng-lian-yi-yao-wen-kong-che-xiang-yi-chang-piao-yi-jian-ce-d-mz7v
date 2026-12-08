"""Convenience facade for goods-receipt (收货签收) adjudication.

The canonical implementation lives in :mod:`coldchain_drift_guard.receiving_gate`;
this module re-exports its public API under the short ``receiving`` name and adds
the ``ReceivingAdjudicator`` alias for callers that prefer that vocabulary.
"""

from __future__ import annotations

from coldchain_drift_guard.receiving_gate.contracts import (
    RECEIVING_POLICY_VERSION,
    CoverageGap,
    CoverageReport,
    ExcursionInterval,
    ReceivingAssessment,
    ReceivingDisposition,
    ReceivingGateError,
    ReceivingPolicyConfig,
    ReceivingReasonCode,
    ReceivingSessionState,
)
from coldchain_drift_guard.receiving_gate.replay import (
    CaseReplayResult,
    CheckResult,
    ReplayEngine,
    ReplayRunReport,
    build_synthetic_manifest,
    load_manifest,
)
from coldchain_drift_guard.receiving_gate.service import (
    ReceivingGateService,
    build_receiving_idempotency_key,
    infer_cadence_ms,
)

# Domain-vocabulary aliases.
ReceivingAdjudicator = ReceivingGateService
ReceivingVerdict = ReceivingAssessment
ReceivingDecision = ReceivingDisposition

__all__ = [
    "RECEIVING_POLICY_VERSION",
    "CaseReplayResult",
    "CheckResult",
    "CoverageGap",
    "CoverageReport",
    "ExcursionInterval",
    "ReceivingAdjudicator",
    "ReceivingAssessment",
    "ReceivingDecision",
    "ReceivingDisposition",
    "ReceivingGateError",
    "ReceivingGateService",
    "ReceivingPolicyConfig",
    "ReceivingReasonCode",
    "ReceivingSessionState",
    "ReceivingVerdict",
    "ReplayEngine",
    "ReplayRunReport",
    "build_receiving_idempotency_key",
    "build_synthetic_manifest",
    "infer_cadence_ms",
    "load_manifest",
]
