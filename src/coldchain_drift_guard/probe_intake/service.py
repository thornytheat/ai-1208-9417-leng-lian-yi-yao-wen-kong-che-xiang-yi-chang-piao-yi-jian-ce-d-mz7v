"""Stateful multi-probe telemetry intake with UTC normalization and bounded buffering."""

from __future__ import annotations

from collections import deque
from dataclasses import replace
from datetime import datetime, timezone
import math
import threading
import time
from typing import Iterable

from .contracts import (
    IntakeBatchResult,
    IntakeConfig,
    IntakeError,
    IntakeErrorCode,
    ProbeReading,
    RawProbePayload,
    ReadingState,
    RetractionNotice,
    WatermarkSnapshot,
)

_MISSING_TOKENS = frozenset({"", "none", "null", "na", "n/a", "nan", "-"})
_FAULT_TOKENS = frozenset({"err", "error", "fault", "offline", "open_circuit", "short"})


def normalize_utc_ms(raw_ts: str | int | float | None) -> int:
    """Parse ISO-8601 strings (with any offset) or epoch numbers into UTC milliseconds."""
    if raw_ts is None:
        return int(time.time() * 1000)
    if isinstance(raw_ts, bool):
        raise IntakeError(
            IntakeErrorCode.INVALID_TIMESTAMP,
            "Boolean value is not a valid timestamp",
        )
    if isinstance(raw_ts, (int, float)):
        if not math.isfinite(float(raw_ts)):
            raise IntakeError(
                IntakeErrorCode.INVALID_TIMESTAMP,
                f"Non-finite numeric timestamp: {raw_ts!r}",
            )
        numeric = float(raw_ts)
        # Treat epoch magnitudes below 1e11 as seconds and convert to milliseconds.
        if abs(numeric) < 1e11:
            return int(round(numeric * 1000.0))
        return int(round(numeric))
    if isinstance(raw_ts, str):
        text = raw_ts.strip()
        if not text:
            raise IntakeError(
                IntakeErrorCode.INVALID_TIMESTAMP,
                "Empty timestamp string",
            )
        if text.endswith("Z") or text.endswith("z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            try:
                numeric = float(text)
            except ValueError as exc:
                raise IntakeError(
                    IntakeErrorCode.INVALID_TIMESTAMP,
                    f"Unparseable timestamp: {raw_ts!r}",
                ) from exc
            return normalize_utc_ms(numeric)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        return int(round(dt.timestamp() * 1000.0))
    raise IntakeError(
        IntakeErrorCode.INVALID_TIMESTAMP,
        f"Unsupported timestamp type: {type(raw_ts).__name__}",
    )


def _is_zero_celsius(value: float, unit: str) -> bool:
    """Identify an explicit physical 0.0 C reading regardless of declared unit."""
    norm_unit = unit.strip().upper()
    if norm_unit == "C":
        return abs(value) <= 1e-12
    if norm_unit == "F":
        return abs(value - 32.0) <= 1e-9
    if norm_unit == "K":
        return abs(value - 273.15) <= 1e-9
    return False


class ProbeIntakeService:
    """Ingests raw probe payloads with tri-state classification and bounded storage."""

    def __init__(self, config: IntakeConfig | None = None) -> None:
        self._config = config or IntakeConfig()
        self._lock = threading.RLock()
        self._buffer: deque[ProbeReading] = deque()
        self._by_key: dict[tuple[str, str], ProbeReading] = {}
        self._watermarks: dict[str, int] = {}
        self._last_event_ts: dict[str, int] = {}
        self._late_counts: dict[str, int] = {}
        self._ooo_counts: dict[str, int] = {}
        self._evicted_counts: dict[str, int] = {}

    @property
    def config(self) -> IntakeConfig:
        return self._config

    def buffer_size(self) -> int:
        return len(self._buffer)

    def classify_measurement(
        self,
        raw_value: float | int | str | None,
        unit: str,
        fault_code: str | None,
    ) -> tuple[float | None, ReadingState]:
        """Classify raw payload value into VALID, ZERO_C, MISSING, or PROBE_FAULT."""
        if fault_code is not None and str(fault_code).strip():
            return None, ReadingState.PROBE_FAULT

        if raw_value is None:
            return None, ReadingState.MISSING

        if isinstance(raw_value, bool):
            return None, ReadingState.PROBE_FAULT

        parsed: float
        if isinstance(raw_value, str):
            token = raw_value.strip().lower()
            if token in _MISSING_TOKENS:
                return None, ReadingState.MISSING
            if token in _FAULT_TOKENS:
                return None, ReadingState.PROBE_FAULT
            try:
                parsed = float(token)
            except ValueError:
                return None, ReadingState.PROBE_FAULT
        else:
            parsed = float(raw_value)

        if math.isnan(parsed):
            return None, ReadingState.MISSING
        if not math.isfinite(parsed):
            return None, ReadingState.PROBE_FAULT

        for sentinel in self._config.fault_sentinels:
            if abs(parsed - sentinel) <= 1e-9:
                return None, ReadingState.PROBE_FAULT

        if _is_zero_celsius(parsed, unit):
            return parsed, ReadingState.ZERO_C
        return parsed, ReadingState.VALID

    def ingest_one(self, payload: RawProbePayload) -> tuple[ProbeReading | None, bool, int]:
        """Ingest one probe payload.

        Returns (reading_or_none_if_duplicate, is_duplicate, evicted_count).
        """
        reading_id = str(payload.reading_id).strip()
        shipment_id = str(payload.shipment_id).strip()
        lane_id = str(payload.lane_id).strip()
        probe_id = str(payload.probe_id).strip()
        if not reading_id or not shipment_id or not lane_id or not probe_id:
            raise IntakeError(
                IntakeErrorCode.INVALID_PAYLOAD,
                "reading_id, shipment_id, lane_id, and probe_id must be non-empty",
            )

        key = (shipment_id, reading_id)
        if key in self._by_key:
            return None, True, 0

        event_ts_ms = normalize_utc_ms(payload.event_ts)
        ingest_ts_ms = (
            normalize_utc_ms(payload.ingest_ts)
            if payload.ingest_ts is not None
            else int(time.time() * 1000)
        )
        unit = str(payload.unit or "C").strip().upper()
        zone_profile = str(payload.zone_profile or "VACCINE_2_8C").strip().upper()

        parsed_value, state = self.classify_measurement(
            payload.value, unit, payload.fault_code
        )

        prev_watermark = self._watermarks.get(shipment_id)
        prev_last = self._last_event_ts.get(shipment_id)
        is_out_of_order = prev_last is not None and event_ts_ms < prev_last
        is_late = (
            prev_watermark is not None
            and event_ts_ms < (prev_watermark - self._config.allowed_lateness_ms)
        )

        if prev_watermark is None or event_ts_ms > prev_watermark:
            self._watermarks[shipment_id] = event_ts_ms
        self._last_event_ts[shipment_id] = event_ts_ms

        if is_out_of_order:
            self._ooo_counts[shipment_id] = self._ooo_counts.get(shipment_id, 0) + 1
        if is_late:
            self._late_counts[shipment_id] = self._late_counts.get(shipment_id, 0) + 1

        reading = ProbeReading(
            reading_id=reading_id,
            shipment_id=shipment_id,
            lane_id=lane_id,
            probe_id=probe_id,
            event_ts_ms=event_ts_ms,
            ingest_ts_ms=ingest_ts_ms,
            raw_value=parsed_value,
            unit=unit,
            zone_profile=zone_profile,
            state=state,
            is_late=is_late,
            is_out_of_order=is_out_of_order,
            fault_code=payload.fault_code,
            retracted=False,
            retract_reason=None,
        )

        evicted = self._append_bounded(reading)
        return reading, False, evicted

    def _append_bounded(self, reading: ProbeReading) -> int:
        evicted = 0
        while len(self._buffer) >= self._config.max_buffer_size:
            oldest = self._buffer.popleft()
            self._by_key.pop((oldest.shipment_id, oldest.reading_id), None)
            self._evicted_counts[oldest.shipment_id] = (
                self._evicted_counts.get(oldest.shipment_id, 0) + 1
            )
            evicted += 1
        self._buffer.append(reading)
        self._by_key[(reading.shipment_id, reading.reading_id)] = reading
        return evicted

    def ingest_batch(self, payloads: Iterable[RawProbePayload]) -> IntakeBatchResult:
        """Ingest a batch of probe readings, preserving idempotency and counts."""
        with self._lock:
            return self._ingest_batch_locked(payloads)

    def _ingest_batch_locked(self, payloads: Iterable[RawProbePayload]) -> IntakeBatchResult:
        accepted: list[ProbeReading] = []
        duplicates: list[str] = []
        rejected: list[tuple[str, str, str]] = []
        valid_count = 0
        zero_c_count = 0
        missing_count = 0
        fault_count = 0
        late_count = 0
        ooo_count = 0
        evicted_total = 0

        for payload in payloads:
            try:
                reading, is_dup, evicted = self.ingest_one(payload)
            except IntakeError as exc:
                rejected.append((str(payload.reading_id), exc.code.value, exc.message))
                continue
            evicted_total += evicted
            if is_dup or reading is None:
                duplicates.append(str(payload.reading_id))
                continue
            accepted.append(reading)
            if reading.state == ReadingState.VALID:
                valid_count += 1
            elif reading.state == ReadingState.ZERO_C:
                zero_c_count += 1
            elif reading.state == ReadingState.MISSING:
                missing_count += 1
            elif reading.state == ReadingState.PROBE_FAULT:
                fault_count += 1
            if reading.is_late:
                late_count += 1
            if reading.is_out_of_order:
                ooo_count += 1

        return IntakeBatchResult(
            accepted=tuple(accepted),
            duplicate_ids=tuple(duplicates),
            rejected_errors=tuple(rejected),
            valid_count=valid_count,
            zero_c_count=zero_c_count,
            missing_count=missing_count,
            fault_count=fault_count,
            late_count=late_count,
            out_of_order_count=ooo_count,
            evicted_count=evicted_total,
        )

    def retract_reading(
        self,
        shipment_id: str,
        reading_id: str,
        reason: str,
        retracted_at_ms: int | None = None,
    ) -> RetractionNotice:
        """Mark a buffered reading as retracted while preserving audit lineage."""
        with self._lock:
            return self._retract_reading_locked(
                shipment_id, reading_id, reason, retracted_at_ms
            )

    def _retract_reading_locked(
        self,
        shipment_id: str,
        reading_id: str,
        reason: str,
        retracted_at_ms: int | None = None,
    ) -> RetractionNotice:
        ts_ms = (
            retracted_at_ms
            if retracted_at_ms is not None
            else int(time.time() * 1000)
        )
        key = (shipment_id, reading_id)
        existing = self._by_key.get(key)
        if existing is None:
            return RetractionNotice(
                shipment_id=shipment_id,
                reading_id=reading_id,
                reason=reason,
                retracted_at_ms=ts_ms,
                found_in_buffer=False,
            )

        updated = replace(existing, retracted=True, retract_reason=reason)
        self._by_key[key] = updated
        # Rebuild deque entry in place to keep bounded buffer consistent.
        new_buffer: deque[ProbeReading] = deque()
        for item in self._buffer:
            if item.shipment_id == shipment_id and item.reading_id == reading_id:
                new_buffer.append(updated)
            else:
                new_buffer.append(item)
        self._buffer = new_buffer
        return RetractionNotice(
            shipment_id=shipment_id,
            reading_id=reading_id,
            reason=reason,
            retracted_at_ms=ts_ms,
            found_in_buffer=True,
        )

    def shipment_readings(
        self,
        shipment_id: str,
        include_retracted: bool = False,
        causal_order: bool = True,
    ) -> list[ProbeReading]:
        """Return buffered readings for a shipment, optionally sorted by event time."""
        items = [
            item
            for item in self._buffer
            if item.shipment_id == shipment_id
            and (include_retracted or not item.retracted)
        ]
        if causal_order:
            items.sort(key=lambda r: (r.event_ts_ms, r.reading_id))
        return items

    def watermark(self, shipment_id: str) -> WatermarkSnapshot:
        """Return watermark and arrival telemetry counters for a shipment."""
        buffered = sum(1 for item in self._buffer if item.shipment_id == shipment_id)
        return WatermarkSnapshot(
            shipment_id=shipment_id,
            high_watermark_ms=self._watermarks.get(shipment_id, 0),
            last_event_ts_ms=self._last_event_ts.get(shipment_id, 0),
            late_count=self._late_counts.get(shipment_id, 0),
            out_of_order_count=self._ooo_counts.get(shipment_id, 0),
            buffered_count=buffered,
            evicted_count=self._evicted_counts.get(shipment_id, 0),
        )
