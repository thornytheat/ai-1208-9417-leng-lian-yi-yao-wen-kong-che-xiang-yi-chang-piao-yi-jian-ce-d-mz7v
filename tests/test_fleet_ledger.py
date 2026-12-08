"""Unit tests for fleet_ledger SQLite WAL persistence, optimistic locking, rollback, and harnesses."""

from __future__ import annotations

import tempfile
import unittest

from coldchain_drift_guard.fleet_ledger import (
    BenchmarkHarness,
    FleetLedgerService,
    InvariantFuzzHarness,
    LaneBaseline,
    LedgerError,
    LedgerErrorCode,
    VerdictStatus,
)
from coldchain_drift_guard.probe_intake.contracts import ProbeReading, ReadingState


def _make_baseline(lane_id: str = "LANE-L1", version: int = 1, bias: float = 0.0) -> LaneBaseline:
    return LaneBaseline(
        lane_id=lane_id,
        version=version,
        revision=1,
        zone_profile="VACCINE_2_8C",
        target_c=5.0,
        prior_mean_c=5.0,
        prior_var_c=0.64,
        prior_strength_n0=24.0,
        prior_alpha0=1.0,
        prior_beta0=49.0,
        probe_bias_c=bias,
    )


class TestFleetLedger(unittest.TestCase):
    def test_sqlite_wal_mode_and_baseline_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ledger1 = FleetLedgerService(data_dir=tmpdir)
            self.assertEqual(ledger1.journal_mode, "WAL")
            saved = ledger1.publish_baseline(_make_baseline("LANE-WAL", version=1))
            self.assertEqual(saved.version, 1)
            self.assertEqual(saved.revision, 1)

            ledger2 = FleetLedgerService(data_dir=tmpdir)
            loaded = ledger2.get_active_baseline("LANE-WAL")
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertEqual(loaded.version, 1)
            self.assertEqual(loaded.revision, 1)

    def test_optimistic_lock_rejects_stale_revision_updates(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ledger = FleetLedgerService(data_dir=tmpdir)
            v1 = ledger.publish_baseline(_make_baseline("LANE-LOCK", version=1), expected_revision=0)
            v2 = ledger.publish_baseline(
                _make_baseline("LANE-LOCK", version=2, bias=0.2),
                expected_revision=v1.revision,
            )
            self.assertEqual(v2.revision, 2)

            with self.assertRaises(LedgerError) as ctx:
                ledger.publish_baseline(
                    _make_baseline("LANE-LOCK", version=3, bias=0.4),
                    expected_revision=v1.revision,
                )
            self.assertEqual(ctx.exception.code, LedgerErrorCode.OPTIMISTIC_LOCK_CONFLICT)

    def test_baseline_rollback_bumps_revision_and_invalidates_active_verdicts(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ledger = FleetLedgerService(data_dir=tmpdir)
            v1 = ledger.publish_baseline(_make_baseline("LANE-RB", version=1))
            v2 = ledger.publish_baseline(
                _make_baseline("LANE-RB", version=2, bias=0.5),
                expected_revision=v1.revision,
            )
            verdict, created = ledger.record_verdict(
                idempotency_key="idem-rb-1",
                shipment_id="SHP-RB",
                lane_id="LANE-RB",
                baseline_version=v2.version,
                baseline_revision=v2.revision,
                decision="RELEASE",
                payload={"ok": True},
            )
            self.assertTrue(created)
            self.assertEqual(verdict.status, VerdictStatus.ACTIVE)

            rolled, stale_ids = ledger.rollback_baseline(
                "LANE-RB", target_version=1, expected_revision=v2.revision
            )
            self.assertEqual(rolled.version, 1)
            self.assertEqual(rolled.revision, 3)
            self.assertEqual(stale_ids, (verdict.verdict_id,))
            self.assertIsNone(ledger.get_active_verdict("SHP-RB"))

    def test_idempotent_verdict_recording_and_retraction_audit_lineage(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ledger = FleetLedgerService(data_dir=tmpdir)
            ledger.publish_baseline(_make_baseline("LANE-RET", version=1))
            reading = ProbeReading(
                reading_id="rd-1",
                shipment_id="SHP-RET",
                lane_id="LANE-RET",
                probe_id="p1",
                event_ts_ms=1000,
                ingest_ts_ms=1000,
                raw_value=14.0,
                unit="C",
                zone_profile="VACCINE_2_8C",
                state=ReadingState.VALID,
            )
            self.assertEqual(ledger.save_readings([reading]), 1)
            self.assertEqual(ledger.save_readings([reading]), 0)

            v1, c1 = ledger.record_verdict(
                idempotency_key="idem-same",
                shipment_id="SHP-RET",
                lane_id="LANE-RET",
                baseline_version=1,
                baseline_revision=1,
                decision="RECALL_INSPECT",
                payload={"v": 1},
            )
            v1_dup, c2 = ledger.record_verdict(
                idempotency_key="idem-same",
                shipment_id="SHP-RET",
                lane_id="LANE-RET",
                baseline_version=1,
                baseline_revision=1,
                decision="RECALL_INSPECT",
                payload={"v": 1},
            )
            self.assertTrue(c1)
            self.assertFalse(c2)
            self.assertEqual(v1.verdict_id, v1_dup.verdict_id)

            audit = ledger.retract_reading("SHP-RET", "rd-1", "faulty_probe")
            self.assertEqual(audit.invalidated_verdict_ids, (v1.verdict_id,))
            self.assertEqual(len(ledger.list_readings("SHP-RET", include_retracted=False)), 0)
            self.assertEqual(len(ledger.list_retraction_audits("SHP-RET")), 1)

    def test_benchmark_harness_collects_latency_and_tracemalloc_peak(self) -> None:
        harness = BenchmarkHarness()
        counter = {"n": 0}

        def _work(_batch_idx: int, count: int) -> None:
            counter["n"] += count
            _ = [i * i for i in range(count)]

        metrics = harness.run(total_items=200, batch_size=25, batch_fn=_work)
        self.assertEqual(counter["n"], 200)
        self.assertEqual(metrics.batches, 8)
        self.assertGreater(metrics.throughput_per_sec, 0.0)
        self.assertGreaterEqual(metrics.p95_batch_ms, metrics.p50_batch_ms)
        self.assertGreater(metrics.peak_memory_bytes, 0)

    def test_invariant_fuzz_harness_aggregates_seeded_results(self) -> None:
        harness = InvariantFuzzHarness()
        report = harness.run_suite(
            seed=7,
            rounds=4,
            unit_check=lambda _r: (True, 1, ["UNIT_CONTAMINATION"]),
            permutation_check=lambda _r: (True, 0, []),
            retraction_check=lambda _r: (True, 1, ["RETRACTED"]),
            extreme_check=lambda _r: (True, 1, ["EXTREME_PHYSICAL_TEMP"]),
        )
        self.assertTrue(report.all_passed)
        self.assertEqual(report.total_rounds, 16)
        self.assertEqual(len(report.cases), 4)


if __name__ == "__main__":
    unittest.main()
