"""Contracts for Empirical Bayes route shrinkage and causal smoothing."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class EmpBayesErrorCode(str, Enum):
    """Typed errors raised by Empirical Bayes shrinkage estimation."""

    INVALID_CONFIG = "INVALID_CONFIG"
    INVALID_OBSERVATION = "INVALID_OBSERVATION"
    CAUSAL_ORDER_VIOLATION = "CAUSAL_ORDER_VIOLATION"


class EmpBayesError(ValueError):
    """Structured exception for Empirical Bayes parameter or ordering errors."""

    def __init__(self, code: EmpBayesErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class EmpBayesConfig:
    """Smoothing and shrinkage hyperparameters for sparse pharmaceutical lanes."""

    ewma_alpha: float = 0.25
    sparse_sample_threshold: int = 15
    credible_z: float = 1.6448536269514722

    def __post_init__(self) -> None:
        if not (0.0 < self.ewma_alpha <= 1.0):
            raise EmpBayesError(
                EmpBayesErrorCode.INVALID_CONFIG,
                f"ewma_alpha must be in (0, 1], got {self.ewma_alpha}",
            )
        if self.sparse_sample_threshold <= 0:
            raise EmpBayesError(
                EmpBayesErrorCode.INVALID_CONFIG,
                "sparse_sample_threshold must be positive",
            )


@dataclass(frozen=True)
class CausalObservation:
    """Minimal time-ordered observation consumed by lane shrinkage estimators."""

    reading_id: str
    event_ts_ms: int
    temp_c: float
    is_soft_excursion: bool
    is_hard_excursion: bool


@dataclass(frozen=True)
class LaneShrinkageEstimate:
    """Posterior smoothed thermal statistics tied to a specific lane baseline version."""

    lane_id: str
    baseline_version: int
    baseline_revision: int
    sample_count: int
    soft_excursion_count: int
    hard_excursion_count: int
    is_sparse_lane: bool
    shrinkage_weight: float
    raw_mean_c: float
    posterior_mean_c: float
    posterior_var_c: float
    raw_excursion_rate: float
    posterior_excursion_rate: float
    posterior_rate_upper: float
    causal_ewma_c: float
    causal_ewma_series_len: int
    max_temp_c: float | None
    min_temp_c: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "lane_id": self.lane_id,
            "baseline_version": self.baseline_version,
            "baseline_revision": self.baseline_revision,
            "sample_count": self.sample_count,
            "soft_excursion_count": self.soft_excursion_count,
            "hard_excursion_count": self.hard_excursion_count,
            "is_sparse_lane": self.is_sparse_lane,
            "shrinkage_weight": round(self.shrinkage_weight, 6),
            "raw_mean_c": round(self.raw_mean_c, 6),
            "posterior_mean_c": round(self.posterior_mean_c, 6),
            "posterior_var_c": round(self.posterior_var_c, 6),
            "raw_excursion_rate": round(self.raw_excursion_rate, 6),
            "posterior_excursion_rate": round(self.posterior_excursion_rate, 6),
            "posterior_rate_upper": round(self.posterior_rate_upper, 6),
            "causal_ewma_c": round(self.causal_ewma_c, 6),
            "causal_ewma_series_len": self.causal_ewma_series_len,
            "max_temp_c": None if self.max_temp_c is None else round(self.max_temp_c, 6),
            "min_temp_c": None if self.min_temp_c is None else round(self.min_temp_c, 6),
        }
