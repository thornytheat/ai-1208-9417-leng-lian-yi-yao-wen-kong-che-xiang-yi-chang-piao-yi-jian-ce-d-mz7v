"""Contracts and typed errors for multi-probe cold-chain telemetry intake."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ReadingState(str, Enum):
    """Explicit tri-state plus valid classification for probe measurements."""

    VALID = "VALID"
    ZERO_C = "ZERO_C"
    MISSING = "MISSING"
    PROBE_FAULT = "PROBE_FAULT"


class IntakeErrorCode(str, Enum):
    """Typed error codes produced during telemetry intake validation."""

    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    INVALID_PAYLOAD = "INVALID_PAYLOAD"
    DUPLICATE_READING = "DUPLICATE_READING"
    READING_NOT_FOUND = "READING_NOT_FOUND"
    BUFFER_OVERFLOW_EVICTED = "BUFFER_OVERFLOW_EVICTED"


class IntakeError(ValueError):
    """Structured exception raised on unrecoverable intake payload errors."""

    def __init__(self, code: IntakeErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class IntakeConfig:
    """Bounded intake buffer and lateness threshold settings."""

    max_buffer_size: int = 4096
    allowed_lateness_ms: int = 600_000
    fault_sentinels: tuple[float, ...] = (-999.0, -999.9, 999.0, 999.9)
    max_future_skew_ms: int = 86_400_000

    def __post_init__(self) -> None:
        if self.max_buffer_size <= 0:
            raise IntakeError(
                IntakeErrorCode.INVALID_PAYLOAD,
                "max_buffer_size must be a positive integer",
            )
        if self.allowed_lateness_ms < 0:
            raise IntakeError(
                IntakeErrorCode.INVALID_PAYLOAD,
                "allowed_lateness_ms must be non-negative",
            )


@dataclass(frozen=True)
class RawProbePayload:
    """Unnormalized inbound probe reading before UTC and tri-state parsing."""

    reading_id: str
    shipment_id: str
    lane_id: str
    probe_id: str
    event_ts: str | int | float
    value: float | int | str | None
    unit: str = "C"
    zone_profile: str = "VACCINE_2_8C"
    fault_code: str | None = None
    ingest_ts: str | int | float | None = None


@dataclass(frozen=True)
class ProbeReading:
    """Normalized probe telemetry record with UTC timestamp and tri-state tag."""

    reading_id: str
    shipment_id: str
    lane_id: str
    probe_id: str
    event_ts_ms: int
    ingest_ts_ms: int
    raw_value: float | None
    unit: str
    zone_profile: str
    state: ReadingState
    is_late: bool = False
    is_out_of_order: bool = False
    fault_code: str | None = None
    retracted: bool = False
    retract_reason: str | None = None

    def is_usable_measurement(self) -> bool:
        """Return True when the reading carries a real numeric measurement."""
        return (
            not self.retracted
            and self.raw_value is not None
            and self.state in (ReadingState.VALID, ReadingState.ZERO_C)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "reading_id": self.reading_id,
            "shipment_id": self.shipment_id,
            "lane_id": self.lane_id,
            "probe_id": self.probe_id,
            "event_ts_ms": self.event_ts_ms,
            "ingest_ts_ms": self.ingest_ts_ms,
            "raw_value": self.raw_value,
            "unit": self.unit,
            "zone_profile": self.zone_profile,
            "state": self.state.value,
            "is_late": self.is_late,
            "is_out_of_order": self.is_out_of_order,
            "fault_code": self.fault_code,
            "retracted": self.retracted,
            "retract_reason": self.retract_reason,
        }


@dataclass(frozen=True)
class RetractionNotice:
    """Audit record describing a retracted reading in the intake buffer."""

    shipment_id: str
    reading_id: str
    reason: str
    retracted_at_ms: int
    found_in_buffer: bool


@dataclass(frozen=True)
class WatermarkSnapshot:
    """Per-shipment event-time watermark and arrival counters."""

    shipment_id: str
    high_watermark_ms: int
    last_event_ts_ms: int
    late_count: int
    out_of_order_count: int
    buffered_count: int
    evicted_count: int


@dataclass(frozen=True)
class IntakeBatchResult:
    """Structured summary of an ingested probe batch."""

    accepted: tuple[ProbeReading, ...]
    duplicate_ids: tuple[str, ...] = field(default_factory=tuple)
    rejected_errors: tuple[tuple[str, str, str], ...] = field(default_factory=tuple)
    valid_count: int = 0
    zero_c_count: int = 0
    missing_count: int = 0
    fault_count: int = 0
    late_count: int = 0
    out_of_order_count: int = 0
    evicted_count: int = 0
