"""Performance guard: concurrent replay wall time and peak memory <= 2x sequential."""

from __future__ import annotations

import unittest

from coldchain_drift_guard.receiving_gate import ReplayEngine, build_synthetic_manifest
from coldchain_drift_guard.runtime import ColdChainRuntime


class TestReplayBudget(unittest.TestCase):
    def test_concurrent_replay_within_two_x_time_and_memory(self) -> None:
        # Deterministic clean workload: 24 independent shipments x 60 readings.
        # run_replay_compare executes sequential and concurrent runs in isolated
        # WAL ledgers and reports measured ratios plus the explicit 2x budget.
        manifest = build_synthetic_manifest(case_count=24, readings_per_case=60, seed=20261208)
        runtime = ColdChainRuntime()  # compare creates its own isolated temp ledgers
        result = runtime.run_replay_compare(manifest, workers=4)

        self.assertEqual(result["status"], "ok", msg=_failure_message(result))
        ratios = result["ratios"]
        self.assertLess(ratios["elapsed_time"], 2.0, msg=f"time ratio={ratios}")
        self.assertLess(ratios["peak_memory"], 2.0, msg=f"memory ratio={ratios}")
        self.assertTrue(result["budget"]["time_within_limit"])
        self.assertTrue(result["budget"]["memory_within_limit"])
        self.assertTrue(result["budget"]["ok"])

        seq = result["sequential"]["report"]
        con = result["concurrent"]["report"]
        self.assertEqual(seq["check_failed"], 0)
        self.assertEqual(con["check_failed"], 0)
        self.assertTrue(result["sequential"]["reconciliation"]["ok"])
        self.assertTrue(result["concurrent"]["reconciliation"]["ok"])
        # Concurrency must actually exercise multiple workers.
        self.assertEqual(con["workers"], 4)
        self.assertEqual(con["cases"], 24)

    def test_higher_worker_count_stays_correct_and_worker_two_is_memory_safe(self) -> None:
        import tempfile

        from coldchain_drift_guard.receiving_gate import ReplayEngine

        manifest = build_synthetic_manifest(case_count=16, readings_per_case=40, seed=7)
        # High concurrency must remain functionally correct (checks + ledger).
        with tempfile.TemporaryDirectory() as tmpdir:
            rt = ColdChainRuntime(data_dir=tmpdir)
            report = ReplayEngine(rt).run_manifest(manifest, mode="concurrent", workers=8)
            failed = [
                f"{c.case_id}:{chk.name}:{chk.detail}"
                for c in report.case_results
                for chk in c.checks
                if not chk.passed
            ]
            self.assertTrue(report.all_checks_passed, msg="; ".join(failed))
            self.assertTrue(rt.reconcile_ledger(manifest)["ok"])

        # The conservative default-style concurrency (2 workers) stays within 2x
        # peak memory even for a small workload.
        runtime = ColdChainRuntime()
        result = runtime.run_replay_compare(
            manifest, workers=2, time_budget_multiplier=2.0, memory_budget_multiplier=2.0
        )
        self.assertTrue(result["budget"]["ok"], msg=_failure_message(result))


def _failure_message(result: dict) -> str:
    lines = [f"status={result.get('status')} ratios={result.get('ratios')} budget={result.get('budget')}"]
    for mode in ("sequential", "concurrent"):
        run = result.get(mode, {})
        report = run.get("report", {})
        for case in report.get("case_results", []):
            for check in case.get("checks", []):
                if not check["passed"]:
                    lines.append(f"{mode} {case['case_id']} {check['name']}: {check['detail']}")
        recon = run.get("reconciliation", {})
        if not recon.get("ok", True):
            lines.append(f"{mode} reconciliation mismatches={recon.get('mismatches')}")
    return "\n".join(lines)


if __name__ == "__main__":
    unittest.main()
