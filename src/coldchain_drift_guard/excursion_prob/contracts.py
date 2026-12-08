"""Contracts for thermal excursion probability calibration and OOD detection."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class OodTag(str, Enum):
    """Out-of-distribution chamber anomaly tags."""

    EXTREME_PHYSICAL_TEMP = "EXTREME_PHYSICAL_TEMP"
    EXTREME_ZONE_DEVIATION = "EXTREME_ZONE_DEVIATION"
    THERMAL_SHOCK_GRADIENT = "THERMAL_SHOCK_GRADIENT"
    EXTREME_LOGIT_SCALE = "EXTREME_LOGIT_SCALE"


class CalibrationErrorCode(str, Enum):
    """Typed errors raised by calibration routines."""

    INVALID_TEMPERATURE_SCALE = "INVALID_TEMPERATURE_SCALE"
    NON_FINITE_LOGIT = "NON_FINITE_LOGIT"
    EMPTY_LOGITS = "EMPTY_LOGITS"


class CalibrationError(ValueError):
    """Structured exception for invalid calibration settings or logits."""

    def __init__(self, code: CalibrationErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class CalibrationConfig:
    """Logistic temperature scaling and OOD detection thresholds."""

    temperature_scale: float = 1.35
    intercept: float = -2.4
    weight_abs_dev: float = 1.55
    weight_hard_flag: float = 3.2
    weight_gradient_c_per_hr: float = 0.04
    gradient_deadband_c: float = 1.5
    gradient_baseline_c_per_hr: float = 12.0
    ood_min_c: float = -100.0
    ood_max_c: float = 65.0
    ood_abs_dev_limit: float = 6.0
    shock_jump_c: float = 15.0
    shock_window_ms: int = 300_000
    extreme_logit_limit: float = 40.0

    def __post_init__(self) -> None:
        if self.temperature_scale <= 0.0:
            raise CalibrationError(
                CalibrationErrorCode.INVALID_TEMPERATURE_SCALE,
                f"temperature_scale must be > 0, got {self.temperature_scale}",
            )


@dataclass(frozen=True)
class ReadingRiskScore:
    """Per-reading calibrated excursion probability and OOD markers."""

    reading_id: str
    event_ts_ms: int
    raw_logit: float
    scaled_logit: float
    probability: float
    log_probability: float
    ood_tags: tuple[OodTag, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class ExcursionCalibration:
    """Shipment-level calibrated excursion risk summary and OOD tagging."""

    baseline_version: int
    baseline_revision: int
    sample_count: int
    max_probability: float
    mean_probability: float
    sustained_probability: float
    max_raw_logit: float
    severity_distribution: tuple[float, float, float]
    ood_detected: bool
    ood_tags: tuple[OodTag, ...] = field(default_factory=tuple)
    ood_reading_ids: tuple[str, ...] = field(default_factory=tuple)
    reading_scores: tuple[ReadingRiskScore, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "baseline_version": self.baseline_version,
            "baseline_revision": self.baseline_revision,
            "sample_count": self.sample_count,
            "max_probability": round(self.max_probability, 6),
            "mean_probability": round(self.mean_probability, 6),
            "sustained_probability": round(self.sustained_probability, 6),
            "max_raw_logit": round(self.max_raw_logit, 4),
            "severity_distribution": [round(p, 6) for p in self.severity_distribution],
            "ood_detected": self.ood_detected,
            "ood_tags": [tag.value for tag in self.ood_tags],
            "ood_reading_ids": list(self.ood_reading_ids),
        }
