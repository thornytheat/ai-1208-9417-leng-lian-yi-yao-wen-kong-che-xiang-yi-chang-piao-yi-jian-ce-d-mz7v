"""Unit tests for unit_harmonizer C/F/K conversion invariance and contamination guards."""

from __future__ import annotations

import unittest

from coldchain_drift_guard.fleet_ledger.contracts import LaneBaseline
from coldchain_drift_guard.probe_intake.contracts import ProbeReading, ReadingState
from coldchain_drift_guard.unit_harmonizer import (
    UnitError,
    UnitErrorCode,
    UnitHarmonizerService,
    convert_to_celsius,
)


def _baseline(version: int = 1, revision: int = 1, bias: float = 0.0) -> LaneBaseline:
    return LaneBaseline(
        lane_id="LANE-U1",
        version=version,
        revision=revision,
        zone_profile="VACCINE_2_8C",
        target_c=5.0,
        prior_mean_c=5.0,
        prior_var_c=0.5,
        prior_strength_n0=20.0,
        prior_alpha0=1.0,
        prior_beta0=40.0,
        probe_bias_c=bias,
    )


def _reading(
    rid: str,
    val: float | None,
    unit: str,
    ts: int,
    probe: str = "p1",
    zone: str = "VACCINE_2_8C",
    state: ReadingState = ReadingState.VALID,
) -> ProbeReading:
    return ProbeReading(
        reading_id=rid,
        shipment_id="S-U",
        lane_id="LANE-U1",
        probe_id=probe,
        event_ts_ms=ts,
        ingest_ts_ms=ts,
        raw_value=val,
        unit=unit,
        zone_profile=zone,
        state=state,
    )


class TestUnitHarmonizer(unittest.TestCase):
    def test_exact_unit_conversion_invariance_across_c_f_k(self) -> None:
        svc = UnitHarmonizerService()
        base = _baseline(version=2, revision=3)
        batch = svc.harmonize_stream(
            [
                _reading("r-c", 5.0, "C", 1000),
                _reading("r-f", 41.0, "F", 2000),
                _reading("r-k", 278.15, "K", 3000),
            ],
            base,
        )
        self.assertEqual(len(batch.readings), 3)
        self.assertEqual(len(batch.anomalies), 0)
        for item in batch.readings:
            self.assertAlmostEqual(item.celsius_calibrated, 5.0, places=9)
            self.assertAlmostEqual(item.normalized_deviation, 0.0, places=9)
            self.assertEqual(item.baseline_version, 2)
            self.assertEqual(item.baseline_revision, 3)

    def test_quarantines_unlabeled_kelvin_tagged_as_celsius(self) -> None:
        svc = UnitHarmonizerService()
        base = _baseline()
        batch = svc.harmonize_stream(
            [
                _reading("r-ok", 4.8, "C", 1000),
                _reading("r-bad", 278.15, "C", 2000),
            ],
            base,
        )
        self.assertEqual(len(batch.readings), 1)
        self.assertEqual(len(batch.anomalies), 1)
        self.assertEqual(batch.anomalies[0].code, UnitErrorCode.UNIT_CONTAMINATION)
        self.assertEqual(batch.anomalies[0].reading_id, "r-bad")

    def test_quarantines_sudden_fahrenheit_tagged_as_celsius_on_same_probe(self) -> None:
        svc = UnitHarmonizerService()
        base = _baseline()
        batch = svc.harmonize_stream(
            [
                _reading("r1", 5.0, "C", 1000, probe="p-mix"),
                _reading("r2", 5.2, "C", 2000, probe="p-mix"),
                _reading("r3", 41.5, "C", 3000, probe="p-mix"),
            ],
            base,
        )
        self.assertEqual(len(batch.readings), 2)
        self.assertEqual(len(batch.anomalies), 1)
        self.assertEqual(batch.anomalies[0].code, UnitErrorCode.UNIT_CONTAMINATION)

    def test_quarantines_celsius_tagged_as_kelvin_and_negative_kelvin(self) -> None:
        svc = UnitHarmonizerService()
        base = _baseline()
        batch = svc.harmonize_stream(
            [
                _reading("r-ck", 5.0, "K", 1000),
                _reading("r-negk", -10.0, "K", 2000),
            ],
            base,
        )
        self.assertEqual(len(batch.readings), 0)
        self.assertEqual(len(batch.anomalies), 2)
        codes = {a.reading_id: a.code for a in batch.anomalies}
        self.assertEqual(codes["r-ck"], UnitErrorCode.UNIT_CONTAMINATION)
        self.assertEqual(codes["r-negk"], UnitErrorCode.IMPOSSIBLE_PHYSICAL_TEMP)

    def test_baseline_probe_bias_and_zero_celsius_preserved(self) -> None:
        svc = UnitHarmonizerService()
        base = _baseline(version=4, revision=5, bias=0.5)
        batch = svc.harmonize_stream(
            [
                _reading("r-zero", 0.0, "C", 1000, state=ReadingState.ZERO_C),
                _reading("r-miss", None, "C", 2000, state=ReadingState.MISSING),
            ],
            base,
        )
        self.assertEqual(batch.skipped_non_numeric, 1)
        self.assertEqual(len(batch.readings), 1)
        item = batch.readings[0]
        self.assertTrue(item.is_zero_c)
        self.assertAlmostEqual(item.celsius_calibrated, -0.5, places=9)
        self.assertTrue(item.is_soft_excursion)

    def test_unknown_unit_and_zone_profile_rejected_with_typed_error(self) -> None:
        with self.assertRaises(UnitError) as ctx:
            convert_to_celsius(10.0, "RANKINE")
        self.assertEqual(ctx.exception.code, UnitErrorCode.UNKNOWN_UNIT)

        svc = UnitHarmonizerService()
        batch = svc.harmonize_stream(
            [_reading("r-z", 5.0, "C", 1000, zone="UNKNOWN_ZONE")],
            _baseline(),
        )
        self.assertEqual(len(batch.anomalies), 1)
        self.assertEqual(batch.anomalies[0].code, UnitErrorCode.UNKNOWN_ZONE_PROFILE)


if __name__ == "__main__":
    unittest.main()
