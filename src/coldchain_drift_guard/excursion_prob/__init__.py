"""Overflow-safe excursion probability calibration and OOD chamber tagging."""

from .contracts import (
    CalibrationConfig,
    CalibrationError,
    CalibrationErrorCode,
    ExcursionCalibration,
    OodTag,
    ReadingRiskScore,
)
from .service import (
    ExcursionProbService,
    stable_log_sigmoid,
    stable_sigmoid,
    stable_softmax,
)

__all__ = [
    "CalibrationConfig",
    "CalibrationError",
    "CalibrationErrorCode",
    "ExcursionCalibration",
    "ExcursionProbService",
    "OodTag",
    "ReadingRiskScore",
    "stable_log_sigmoid",
    "stable_sigmoid",
    "stable_softmax",
]
