"""Contracts for sliding-window thermal drift detection."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class DriftSeverity(str, Enum):
    """Categorical drift severity derived from PSI, JSD, and causal CUSUM."""

    STABLE = "STABLE"
    WARNING = "WARNING"
    ALERT = "ALERT"


class DriftErrorCode(str, Enum):
    """Typed errors raised by drift detection routines."""

    INVALID_CONFIG = "INVALID_CONFIG"
    CAUSAL_ORDER_VIOLATION = "CAUSAL_ORDER_VIOLATION"
    INVALID_HISTOGRAM = "INVALID_HISTOGRAM"


class DriftError(ValueError):
    """Structured exception for invalid drift parameters or causal violations."""

    def __init__(self, code: DriftErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class DriftConfig:
    """Parameters governing sliding window length, smoothing, and CUSUM sensitivity."""

    window_size: int = 40
    smooth_eps: float = 1e-4
    psi_warn: float = 0.18
    psi_alert: float = 0.35
    jsd_warn: float = 0.10
    jsd_alert: float = 0.22
    cusum_k: float = 0.35
    cusum_h: float = 4.5
    min_window_samples_for_psi: int = 4
    # Compressor cycling / bound-hug oscillation recognition ("冷机反复启停，
    # 箱温贴着上下限来回摆动"). Works on zone-normalized deviation where +/-1
    # is exactly the configured low/high band edge.
    oscillation_min_reversals: int = 4
    oscillation_min_bound_hugs: int = 4
    oscillation_hug_norm: float = 0.70
    oscillation_min_swing_norm: float = 0.90

    def __post_init__(self) -> None:
        if self.window_size <= 0:
            raise DriftError(DriftErrorCode.INVALID_CONFIG, "window_size must be positive")
        if self.smooth_eps <= 0.0:
            raise DriftError(DriftErrorCode.INVALID_CONFIG, "smooth_eps must be > 0")
        if self.cusum_k < 0.0 or self.cusum_h <= 0.0:
            raise DriftError(
                DriftErrorCode.INVALID_CONFIG,
                "cusum_k must be >= 0 and cusum_h must be > 0",
            )
        if self.oscillation_min_reversals < 2 or self.oscillation_min_bound_hugs < 1:
            raise DriftError(
                DriftErrorCode.INVALID_CONFIG,
                "oscillation thresholds require at least 2 reversals and 1 hug",
            )
        if not (0.0 < self.oscillation_hug_norm <= 1.5):
            raise DriftError(
                DriftErrorCode.INVALID_CONFIG,
                "oscillation_hug_norm must be in (0, 1.5]",
            )
        if self.oscillation_min_swing_norm <= 0.0:
            raise DriftError(
                DriftErrorCode.INVALID_CONFIG,
                "oscillation_min_swing_norm must be > 0",
            )


@dataclass(frozen=True)
class ThermalDriftReport:
    """Sliding-window thermal drift diagnostics tied to an active baseline version."""

    lane_id: str
    baseline_version: int
    baseline_revision: int
    window_count: int
    total_evaluated: int
    latest_event_ts_ms: int
    psi: float
    jsd: float
    cusum_pos: float
    cusum_neg: float
    cusum_max: float
    empty_bin_count: int
    observed_bin_probs: tuple[float, ...]
    severity: DriftSeverity
    drift_detected: bool
    causal_verified: bool
    oscillation_detected: bool = False
    oscillation_reversals: int = 0
    oscillation_cycles: int = 0
    bound_hug_count: int = 0
    oscillation_amplitude_c: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane_id": self.lane_id,
            "baseline_version": self.baseline_version,
            "baseline_revision": self.baseline_revision,
            "window_count": self.window_count,
            "total_evaluated": self.total_evaluated,
            "latest_event_ts_ms": self.latest_event_ts_ms,
            "psi": round(self.psi, 6),
            "jsd": round(self.jsd, 6),
            "cusum_pos": round(self.cusum_pos, 6),
            "cusum_neg": round(self.cusum_neg, 6),
            "cusum_max": round(self.cusum_max, 6),
            "empty_bin_count": self.empty_bin_count,
            "observed_bin_probs": [round(p, 6) for p in self.observed_bin_probs],
            "severity": self.severity.value,
            "drift_detected": self.drift_detected,
            "causal_verified": self.causal_verified,
            "oscillation_detected": self.oscillation_detected,
            "oscillation_reversals": self.oscillation_reversals,
            "oscillation_cycles": self.oscillation_cycles,
            "bound_hug_count": self.bound_hug_count,
            "oscillation_amplitude_c": round(self.oscillation_amplitude_c, 6),
        }
