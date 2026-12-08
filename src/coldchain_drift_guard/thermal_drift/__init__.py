"""Sliding-window thermal drift detection with empty-bin immunity and causal ordering."""

from .contracts import (
    DriftConfig,
    DriftError,
    DriftErrorCode,
    DriftSeverity,
    ThermalDriftReport,
)
from .service import (
    ThermalDriftService,
    compute_smoothed_jsd,
    compute_smoothed_psi,
    detect_compressor_oscillation,
)

__all__ = [
    "DriftConfig",
    "DriftError",
    "DriftErrorCode",
    "DriftSeverity",
    "ThermalDriftReport",
    "ThermalDriftService",
    "compute_smoothed_jsd",
    "compute_smoothed_psi",
    "detect_compressor_oscillation",
]
