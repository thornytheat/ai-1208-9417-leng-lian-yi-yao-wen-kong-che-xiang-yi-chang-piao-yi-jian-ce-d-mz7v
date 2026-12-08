"""Contracts for unit conversion, zone-scale normalization, and contamination guards."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TemperatureUnit(str, Enum):
    """Supported physical temperature units."""

    CELSIUS = "C"
    FAHRENHEIT = "F"
    KELVIN = "K"


class UnitErrorCode(str, Enum):
    """Typed error codes for unit harmonization and contamination guards."""

    UNKNOWN_UNIT = "UNKNOWN_UNIT"
    UNKNOWN_ZONE_PROFILE = "UNKNOWN_ZONE_PROFILE"
    UNIT_CONTAMINATION = "UNIT_CONTAMINATION"
    IMPOSSIBLE_PHYSICAL_TEMP = "IMPOSSIBLE_PHYSICAL_TEMP"


class UnitError(ValueError):
    """Structured error raised for invalid unit or zone definitions."""

    def __init__(self, code: UnitErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ChamberZoneProfile:
    """Target band and hard safety limits for a pharmaceutical cold-chain chamber."""

    name: str
    target_c: float
    low_c: float
    high_c: float
    hard_low_c: float
    hard_high_c: float

    def __post_init__(self) -> None:
        if not (self.hard_low_c <= self.low_c < self.target_c < self.high_c <= self.hard_high_c):
            raise UnitError(
                UnitErrorCode.UNKNOWN_ZONE_PROFILE,
                f"Invalid temperature thresholds for zone {self.name}",
            )

    @property
    def half_band_c(self) -> float:
        return (self.high_c - self.low_c) / 2.0

    def normalized_deviation(self, temp_c: float) -> float:
        return (temp_c - self.target_c) / self.half_band_c

    def is_soft_excursion(self, temp_c: float) -> bool:
        return temp_c < self.low_c or temp_c > self.high_c

    def is_hard_excursion(self, temp_c: float) -> bool:
        return temp_c < self.hard_low_c or temp_c > self.hard_high_c


@dataclass(frozen=True)
class HarmonizedReading:
    """Canonical Celsius and zone-normalized probe reading bound to a baseline version."""

    reading_id: str
    shipment_id: str
    lane_id: str
    probe_id: str
    event_ts_ms: int
    source_unit: TemperatureUnit
    raw_value: float
    celsius_raw: float
    celsius_calibrated: float
    zone_profile: str
    normalized_deviation: float
    is_soft_excursion: bool
    is_hard_excursion: bool
    is_zero_c: bool
    baseline_version: int
    baseline_revision: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "reading_id": self.reading_id,
            "shipment_id": self.shipment_id,
            "lane_id": self.lane_id,
            "probe_id": self.probe_id,
            "event_ts_ms": self.event_ts_ms,
            "source_unit": self.source_unit.value,
            "raw_value": round(self.raw_value, 6),
            "celsius_raw": round(self.celsius_raw, 6),
            "celsius_calibrated": round(self.celsius_calibrated, 6),
            "zone_profile": self.zone_profile,
            "normalized_deviation": round(self.normalized_deviation, 6),
            "is_soft_excursion": self.is_soft_excursion,
            "is_hard_excursion": self.is_hard_excursion,
            "is_zero_c": self.is_zero_c,
            "baseline_version": self.baseline_version,
            "baseline_revision": self.baseline_revision,
        }


@dataclass(frozen=True)
class UnitAnomaly:
    """Quarantined reading flagged for unit mismatch or physical impossibility."""

    reading_id: str
    probe_id: str
    declared_unit: str
    raw_value: float | None
    code: UnitErrorCode
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "reading_id": self.reading_id,
            "probe_id": self.probe_id,
            "declared_unit": self.declared_unit,
            "raw_value": self.raw_value,
            "code": self.code.value,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class HarmonizationBatch:
    """Output of harmonizing a stream of raw ProbeReadings against an active baseline."""

    baseline_version: int
    baseline_revision: int
    readings: tuple[HarmonizedReading, ...]
    anomalies: tuple[UnitAnomaly, ...] = field(default_factory=tuple)
    skipped_non_numeric: int = 0
