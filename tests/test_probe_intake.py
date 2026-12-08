"""Unit tests for probe_intake UTC alignment, tri-state semantics, lateness, and bounded buffer."""

from __future__ import annotations

import unittest

from coldchain_drift_guard.probe_intake import (
    IntakeConfig,
    IntakeError,
    IntakeErrorCode,
    ProbeIntakeService,
    RawProbePayload,
    ReadingState,
    normalize_utc_ms,
)


class TestProbeIntake(unittest.TestCase):
    def test_utc_timestamp_alignment_across_timezones_and_epochs(self) -> None:
        utc_ms = normalize_utc_ms("2026-03-10T08:00:00Z")
        shanghai_ms = normalize_utc_ms("2026-03-10T16:00:00+08:00")
        ny_ms = normalize_utc_ms("2026-03-10T03:00:00-05:00")
        epoch_sec_ms = normalize_utc_ms(utc_ms / 1000.0)
        self.assertEqual(utc_ms, shanghai_ms)
        self.assertEqual(utc_ms, ny_ms)
        self.assertEqual(utc_ms, epoch_sec_ms)

        with self.assertRaises(IntakeError) as ctx:
            normalize_utc_ms("not-a-timestamp")
        self.assertEqual(ctx.exception.code, IntakeErrorCode.INVALID_TIMESTAMP)

    def test_tristate_distinguishes_zero_celsius_missing_and_fault(self) -> None:
        svc = ProbeIntakeService()
        batch = svc.ingest_batch(
            [
                RawProbePayload("r-zero-c", "S1", "L1", "p1", "2026-03-10T08:00:00Z", 0.0, "C"),
                RawProbePayload("r-zero-f", "S1", "L1", "p1", "2026-03-10T08:01:00Z", 32.0, "F"),
                RawProbePayload("r-zero-k", "S1", "L1", "p1", "2026-03-10T08:02:00Z", 273.15, "K"),
                RawProbePayload("r-missing-none", "S1", "L1", "p1", "2026-03-10T08:03:00Z", None, "C"),
                RawProbePayload("r-missing-str", "S1", "L1", "p1", "2026-03-10T08:04:00Z", "  ", "C"),
                RawProbePayload("r-missing-nan", "S1", "L1", "p1", "2026-03-10T08:05:00Z", float("nan"), "C"),
                RawProbePayload("r-fault-sentinel", "S1", "L1", "p1", "2026-03-10T08:06:00Z", -999.0, "C"),
                RawProbePayload("r-fault-code", "S1", "L1", "p1", "2026-03-10T08:07:00Z", 5.0, "C", fault_code="OPEN_CIRCUIT"),
            ]
        )
        self.assertEqual(batch.zero_c_count, 3)
        self.assertEqual(batch.missing_count, 3)
        self.assertEqual(batch.fault_count, 2)
        by_id = {r.reading_id: r for r in batch.accepted}
        self.assertEqual(by_id["r-zero-c"].state, ReadingState.ZERO_C)
        self.assertTrue(by_id["r-zero-c"].is_usable_measurement())
        self.assertEqual(by_id["r-zero-c"].raw_value, 0.0)
        self.assertEqual(by_id["r-missing-none"].state, ReadingState.MISSING)
        self.assertFalse(by_id["r-missing-none"].is_usable_measurement())
        self.assertEqual(by_id["r-fault-sentinel"].state, ReadingState.PROBE_FAULT)
        self.assertFalse(by_id["r-fault-code"].is_usable_measurement())

    def test_out_of_order_and_late_arrival_watermark_tracking(self) -> None:
        svc = ProbeIntakeService(IntakeConfig(max_buffer_size=32, allowed_lateness_ms=120_000))
        base = 1_773_129_600_000
        batch = svc.ingest_batch(
            [
                RawProbePayload("r1", "S2", "L1", "p1", base + 600_000, 5.0, "C"),
                RawProbePayload("r2", "S2", "L1", "p1", base + 540_000, 5.1, "C"),
                RawProbePayload("r3", "S2", "L1", "p1", base + 100_000, 4.9, "C"),
            ]
        )
        self.assertEqual(batch.out_of_order_count, 2)
        self.assertEqual(batch.late_count, 1)
        by_id = {r.reading_id: r for r in batch.accepted}
        self.assertTrue(by_id["r2"].is_out_of_order)
        self.assertFalse(by_id["r2"].is_late)
        self.assertTrue(by_id["r3"].is_late)
        wm = svc.watermark("S2")
        self.assertEqual(wm.high_watermark_ms, base + 600_000)
        self.assertEqual(wm.late_count, 1)

    def test_idempotent_deduplication_by_reading_id(self) -> None:
        svc = ProbeIntakeService()
        p1 = RawProbePayload("dup-1", "S3", "L1", "p1", "2026-03-10T08:00:00Z", 4.5, "C")
        p2 = RawProbePayload("dup-1", "S3", "L1", "p1", "2026-03-10T08:00:00Z", 9.9, "C")
        batch = svc.ingest_batch([p1, p2])
        self.assertEqual(len(batch.accepted), 1)
        self.assertEqual(batch.duplicate_ids, ("dup-1",))
        self.assertEqual(svc.shipment_readings("S3")[0].raw_value, 4.5)

    def test_bounded_buffer_evicts_oldest_without_unbounded_growth(self) -> None:
        svc = ProbeIntakeService(IntakeConfig(max_buffer_size=5, allowed_lateness_ms=60_000))
        payloads = [
            RawProbePayload(f"r-{i}", "S4", "L1", "p1", 1_773_129_600_000 + i * 1000, 5.0, "C")
            for i in range(12)
        ]
        batch = svc.ingest_batch(payloads)
        self.assertEqual(svc.buffer_size(), 5)
        self.assertEqual(batch.evicted_count, 7)
        remaining_ids = [r.reading_id for r in svc.shipment_readings("S4")]
        self.assertEqual(remaining_ids, ["r-7", "r-8", "r-9", "r-10", "r-11"])

    def test_retraction_excludes_reading_from_active_causal_view(self) -> None:
        svc = ProbeIntakeService()
        base = 1_773_129_600_000
        svc.ingest_batch(
            [
                RawProbePayload("r-b", "S5", "L1", "p1", base + 20_000, 12.0, "C"),
                RawProbePayload("r-a", "S5", "L1", "p1", base + 10_000, 4.8, "C"),
            ]
        )
        notice = svc.retract_reading("S5", "r-b", "probe_recalibrated")
        self.assertTrue(notice.found_in_buffer)
        active = svc.shipment_readings("S5", include_retracted=False, causal_order=True)
        self.assertEqual([r.reading_id for r in active], ["r-a"])
        all_items = svc.shipment_readings("S5", include_retracted=True, causal_order=True)
        self.assertEqual([r.reading_id for r in all_items], ["r-a", "r-b"])
        self.assertTrue(all_items[1].retracted)


if __name__ == "__main__":
    unittest.main()
