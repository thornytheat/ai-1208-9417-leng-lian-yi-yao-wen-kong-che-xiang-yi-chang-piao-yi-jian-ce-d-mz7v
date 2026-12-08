"""Temperature scale conversion, zone alignment, and mixed-unit contamination guards."""

from __future__ import annotations

import math
from typing import Iterable, Mapping

from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.probe_intake.contracts import ProbeReading, ReadingState

from .contracts import (
    ChamberZoneProfile,
    HarmonizationBatch,
    HarmonizedReading,
    TemperatureUnit,
    UnitAnomaly,
    UnitError,
    UnitErrorCode,
)

DEFAULT_ZONE_PROFILES: dict[str, ChamberZoneProfile] = {
    "VACCINE_2_8C": ChamberZoneProfile(
        name="VACCINE_2_8C",
        target_c=5.0,
        low_c=2.0,
        high_c=8.0,
        hard_low_c=-0.5,
        hard_high_c=12.0,
    ),
    "FROZEN_M20C": ChamberZoneProfile(
        name="FROZEN_M20C",
        target_c=-20.0,
        low_c=-25.0,
        high_c=-15.0,
        hard_low_c=-35.0,
        hard_high_c=-8.0,
    ),
    "ULTRA_COLD_M70C": ChamberZoneProfile(
        name="ULTRA_COLD_M70C",
        target_c=-70.0,
        low_c=-80.0,
        high_c=-60.0,
        hard_low_c=-95.0,
        hard_high_c=-45.0,
    ),
    "AMBIENT_15_25C": ChamberZoneProfile(
        name="AMBIENT_15_25C",
        target_c=20.0,
        low_c=15.0,
        high_c=25.0,
        hard_low_c=8.0,
        hard_high_c=32.0,
    ),
}

_UNIT_ALIASES: dict[str, TemperatureUnit] = {
    "C": TemperatureUnit.CELSIUS,
    "CELSIUS": TemperatureUnit.CELSIUS,
    "DEG_C": TemperatureUnit.CELSIUS,
    "F": TemperatureUnit.FAHRENHEIT,
    "FAHRENHEIT": TemperatureUnit.FAHRENHEIT,
    "DEG_F": TemperatureUnit.FAHRENHEIT,
    "K": TemperatureUnit.KELVIN,
    "KELVIN": TemperatureUnit.KELVIN,
}


def parse_unit(unit_label: str) -> TemperatureUnit:
    """Resolve unit aliases to canonical TemperatureUnit."""
    key = unit_label.strip().upper()
    resolved = _UNIT_ALIASES.get(key)
    if resolved is None:
        raise UnitError(
            UnitErrorCode.UNKNOWN_UNIT,
            f"Unsupported temperature unit: {unit_label!r}",
        )
    return resolved


def convert_to_celsius(value: float, unit: TemperatureUnit | str) -> float:
    """Convert a finite reading from C, F, or K into canonical Celsius."""
    numeric = float(value)
    if not math.isfinite(numeric):
        raise UnitError(
            UnitErrorCode.IMPOSSIBLE_PHYSICAL_TEMP,
            f"Non-finite temperature value: {value!r}",
        )
    resolved = unit if isinstance(unit, TemperatureUnit) else parse_unit(unit)
    if resolved == TemperatureUnit.CELSIUS:
        celsius = numeric
    elif resolved == TemperatureUnit.FAHRENHEIT:
        celsius = (numeric - 32.0) * (5.0 / 9.0)
    else:
        if numeric < 0.0:
            raise UnitError(
                UnitErrorCode.IMPOSSIBLE_PHYSICAL_TEMP,
                f"Kelvin temperature cannot be below absolute zero: {numeric}",
            )
        celsius = numeric - 273.15

    if celsius < -273.15 or celsius > 1000.0:
        raise UnitError(
            UnitErrorCode.IMPOSSIBLE_PHYSICAL_TEMP,
            f"Converted Celsius temperature out of physical bounds: {celsius:.2f} C",
        )
    return celsius


class UnitHarmonizerService:
    """Aligns multi-scale readings into canonical Celsius and guards mixed-unit pollution."""

    def __init__(
        self,
        zones: Mapping[str, ChamberZoneProfile] | None = None,
        contamination_kelvin_floor_c: float = 180.0,
    ) -> None:
        self._zones: dict[str, ChamberZoneProfile] = dict(DEFAULT_ZONE_PROFILES)
        if zones:
            self._zones.update(zones)
        self._contamination_kelvin_floor_c = contamination_kelvin_floor_c

    def get_zone(self, zone_name: str) -> ChamberZoneProfile:
        key = zone_name.strip().upper()
        zone = self._zones.get(key)
        if zone is None:
            raise UnitError(
                UnitErrorCode.UNKNOWN_ZONE_PROFILE,
                f"Unregistered chamber zone profile: {zone_name!r}",
            )
        return zone

    def _detect_mixed_unit_contamination(
        self,
        raw_value: float,
        unit: TemperatureUnit,
        celsius_raw: float,
        zone: ChamberZoneProfile,
        probe_history_c: list[float],
    ) -> str | None:
        """Detect mislabeled Kelvin-as-Celsius or Fahrenheit-as-Celsius contamination."""
        if unit == TemperatureUnit.CELSIUS and raw_value >= self._contamination_kelvin_floor_c:
            # Value looks like an unlabeled Kelvin reading tagged as Celsius.
            as_kelvin_c = raw_value - 273.15
            if zone.hard_low_c - 30.0 <= as_kelvin_c <= zone.hard_high_c + 30.0:
                return (
                    f"Raw reading {raw_value:.2f} tagged as C matches Kelvin scale "
                    f"({as_kelvin_c:.2f} C) for zone {zone.name}"
                )

        if (
            unit == TemperatureUnit.CELSIUS
            and zone.name == "VACCINE_2_8C"
            and 34.0 <= raw_value <= 52.0
            and probe_history_c
        ):
            # If the same probe was reporting normal 2-8 C readings and abruptly emits
            # 36-50 tagged as C, check whether converting as F lands squarely inside [2, 8] C.
            prev_median = sorted(probe_history_c)[len(probe_history_c) // 2]
            as_f_c = (raw_value - 32.0) * (5.0 / 9.0)
            if zone.low_c <= prev_median <= zone.high_c and abs(as_f_c - prev_median) <= 2.5:
                return (
                    f"Sudden Fahrenheit-like value {raw_value:.2f} tagged as C on probe "
                    f"previously near {prev_median:.2f} C (would be {as_f_c:.2f} C as F)"
                )

        if unit == TemperatureUnit.KELVIN and raw_value < 150.0:
            # A Celsius value accidentally labeled K drops below -123 C.
            if zone.hard_low_c - 20.0 <= raw_value <= zone.hard_high_c + 20.0:
                return (
                    f"Raw reading {raw_value:.2f} tagged as K appears to be Celsius "
                    f"for zone {zone.name}"
                )

        if unit == TemperatureUnit.FAHRENHEIT and raw_value >= 250.0:
            as_kelvin_c = raw_value - 273.15
            if zone.hard_low_c - 25.0 <= as_kelvin_c <= zone.hard_high_c + 25.0:
                return (
                    f"Raw reading {raw_value:.2f} tagged as F matches Kelvin scale "
                    f"({as_kelvin_c:.2f} C)"
                )

        return None

    def harmonize_stream(
        self,
        readings: Iterable[ProbeReading],
        baseline: LaneBaseline,
    ) -> HarmonizationBatch:
        """Convert usable ProbeReadings to canonical Celsius bound to baseline version."""
        harmonized: list[HarmonizedReading] = []
        anomalies: list[UnitAnomaly] = []
        skipped_non_numeric = 0
        probe_history: dict[str, list[float]] = {}

        ordered = sorted(readings, key=lambda r: (r.event_ts_ms, r.reading_id))

        for item in ordered:
            if not item.is_usable_measurement():
                skipped_non_numeric += 1
                continue

            assert item.raw_value is not None
            try:
                unit = parse_unit(item.unit)
                zone = self.get_zone(item.zone_profile or baseline.zone_profile)
                celsius_raw = convert_to_celsius(item.raw_value, unit)
            except UnitError as exc:
                anomalies.append(
                    UnitAnomaly(
                        reading_id=item.reading_id,
                        probe_id=item.probe_id,
                        declared_unit=item.unit,
                        raw_value=item.raw_value,
                        code=exc.code,
                        detail=exc.message,
                    )
                )
                continue

            history = probe_history.setdefault(item.probe_id, [])
            contamination_reason = self._detect_mixed_unit_contamination(
                raw_value=item.raw_value,
                unit=unit,
                celsius_raw=celsius_raw,
                zone=zone,
                probe_history_c=history,
            )
            if contamination_reason is not None:
                anomalies.append(
                    UnitAnomaly(
                        reading_id=item.reading_id,
                        probe_id=item.probe_id,
                        declared_unit=item.unit,
                        raw_value=item.raw_value,
                        code=UnitErrorCode.UNIT_CONTAMINATION,
                        detail=contamination_reason,
                    )
                )
                continue

            celsius_calibrated = celsius_raw - baseline.probe_bias_c
            norm_dev = zone.normalized_deviation(celsius_calibrated)
            history.append(celsius_calibrated)
            if len(history) > 32:
                del history[0]

            harmonized.append(
                HarmonizedReading(
                    reading_id=item.reading_id,
                    shipment_id=item.shipment_id,
                    lane_id=item.lane_id,
                    probe_id=item.probe_id,
                    event_ts_ms=item.event_ts_ms,
                    source_unit=unit,
                    raw_value=item.raw_value,
                    celsius_raw=celsius_raw,
                    celsius_calibrated=celsius_calibrated,
                    zone_profile=zone.name,
                    normalized_deviation=norm_dev,
                    is_soft_excursion=zone.is_soft_excursion(celsius_calibrated),
                    is_hard_excursion=zone.is_hard_excursion(celsius_calibrated),
                    is_zero_c=(item.state == ReadingState.ZERO_C),
                    baseline_version=baseline.version,
                    baseline_revision=baseline.revision,
                )
            )

        return HarmonizationBatch(
            baseline_version=baseline.version,
            baseline_revision=baseline.revision,
            readings=tuple(harmonized),
            anomalies=tuple(anomalies),
            skipped_non_numeric=skipped_non_numeric,
        )
