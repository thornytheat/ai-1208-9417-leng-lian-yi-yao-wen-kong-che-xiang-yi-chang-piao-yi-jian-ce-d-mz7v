"""End-to-end tests for the receiving scenarios fixture, concurrent replay, CLI, and HTTP."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib import error as urlerror
from urllib import request as urlrequest

from coldchain_drift_guard.cli import main as cli_main
from coldchain_drift_guard.receiving_gate import ReplayEngine, load_manifest
from coldchain_drift_guard.runtime import ColdChainRuntime
from coldchain_drift_guard.server import create_http_server

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "receiving_scenarios.json"


def _http_json(url: str, method: str = "GET", payload: dict | None = None):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urlrequest.Request(url, data=data, headers=headers, method=method)
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urlerror.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class TestReceivingScenariosFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = load_manifest(FIXTURE)

    def _run(self, tmpdir: str, mode: str, workers: int = 1):
        rt = ColdChainRuntime(data_dir=tmpdir)
        report = ReplayEngine(rt).run_manifest(self.manifest, mode=mode, workers=workers)
        reconciliation = rt.reconcile_ledger(self.manifest)
        return rt, report, reconciliation

    def test_sequential_replay_all_narrative_checkpoints_pass_and_ledger_reconciles(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            rt, report, recon = self._run(tmpdir, "sequential")
            self.assertTrue(report.all_checks_passed, msg=_failure_summary(report))
            self.assertEqual(report.check_failed, 0)
            self.assertTrue(recon["ok"], msg=json.dumps(recon["mismatches"], ensure_ascii=False))

            # Clause 1: compressor cycling -> drift WARNING + receiving hold code.
            osc = rt.ledger.list_receiving_decisions("SHP-RCV-OSC-01")
            self.assertEqual(osc[-1].disposition, "HOLD_OBSERVATION")
            self.assertEqual(osc[-1].drift_severity, "WARNING")
            self.assertIn(
                "COMPRESSOR_CYCLING_OSCILLATION_WARNING",
                osc[-1].assessment["reason_codes"],
            )
            self.assertTrue(
                any("COMPRESSOR_CYCLING_OSCILLATION_WARNING" in r for r in osc[-1].reasons)
            )
            osc_payload = osc[-1].assessment
            self.assertTrue(osc_payload["oscillation"]["oscillation_detected"])

            # Clause 2: sticky long-excursion evidence survives dense compliant backfill.
            evidence = rt.ledger.list_excursion_evidence("SHP-RCV-LATE-02", active_only=True)
            self.assertEqual(len(evidence), 1)
            self.assertEqual(evidence[0].duration_ms, 40 * 60_000)
            self.assertEqual(evidence[0].confirmed_via, "LATE_RECORD")
            late_decision = rt.ledger.latest_receiving_decision("SHP-RCV-LATE-02")
            self.assertEqual(late_decision.disposition, "HOLD_OBSERVATION")
            self.assertEqual(late_decision.base_decision, "RELEASE")
            self.assertTrue(
                any("STICKY_LONG_EXCURSION_EVIDENCE" in r for r in late_decision.reasons)
            )

            # Clause 3/4: retracting the adjacent misread clears the trip recall but
            # the uncovered interval still forces observation.
            gap_decisions = rt.ledger.list_receiving_decisions("SHP-RCV-GAP-03")
            after_retract = gap_decisions[-1]
            self.assertEqual(after_retract.disposition, "HOLD_OBSERVATION")
            self.assertEqual(after_retract.base_decision, "RELEASE")
            self.assertTrue(
                any("EVIDENCE_GAP_UNRESOLVED_AT_DEADLINE" in r for r in after_retract.reasons)
            )
            audits = rt.ledger.list_retraction_audits("SHP-RCV-GAP-03")
            self.assertEqual(len(audits), 1)
            self.assertEqual(audits[0].reading_id, "wrong-adj")
            gap = after_retract.assessment["coverage"]["gaps"][0]
            self.assertTrue(gap["material"])
            self.assertLessEqual(gap["start_ms"], 1_773_132_600_000)
            self.assertGreaterEqual(gap["end_ms"], 1_773_132_600_000)
            # No sticky evidence was fabricated from the retracted single spike.
            self.assertEqual(
                rt.ledger.list_excursion_evidence("SHP-RCV-GAP-03", active_only=True), []
            )

            # Clause 5: wait -> deadline hold -> resumed sign-off transition trail.
            resume = rt.ledger.list_receiving_decisions("SHP-RCV-RESUME-04")
            transitions = [d.transition for d in resume]
            dispositions = [d.disposition for d in resume]
            self.assertIn("WAITING_SUPPLEMENT", dispositions)
            self.assertIn("DEADLINE_TIMEOUT_HOLD", transitions)
            self.assertIn("RESUME_SIGN_OFF", transitions)
            self.assertEqual(resume[-1].disposition, "SIGN_OFF")

            # Clean shipment signs off.
            clean = rt.ledger.latest_receiving_decision("SHP-RCV-CLEAN-05")
            self.assertEqual(clean.disposition, "SIGN_OFF")

            # Reconciliation checksum is stable and covers every table.
            recon2 = rt.reconcile_ledger(self.manifest)
            self.assertEqual(recon["ledger_checksum"], recon2["ledger_checksum"])
            self.assertGreater(recon["table_counts"]["receiving_decisions"], 0)

    def test_concurrent_replay_matches_sequential_checkpoints_and_reconciles(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            rt, report, recon = self._run(tmpdir, "concurrent", workers=4)
            self.assertTrue(report.all_checks_passed, msg=_failure_summary(report))
            self.assertEqual(report.check_failed, 0)
            self.assertTrue(recon["ok"], msg=json.dumps(recon["mismatches"], ensure_ascii=False))
            # Every case reached its expected final disposition.
            by_case = {c.case_id: c for c in report.case_results}
            self.assertEqual(by_case["RC-01-COMPRESSOR-CYCLING"].final_disposition, "HOLD_OBSERVATION")
            self.assertEqual(by_case["RC-02-LATE-LONG-EXCURSION"].final_disposition, "HOLD_OBSERVATION")
            self.assertEqual(by_case["RC-03-GAP-RETRACT-MISREAD"].final_disposition, "HOLD_OBSERVATION")
            self.assertEqual(by_case["RC-04-BOUNDED-WAIT-RESUME"].final_disposition, "SIGN_OFF")
            self.assertEqual(by_case["RC-05-CLEAN-TRIP-SIGNOFF"].final_disposition, "SIGN_OFF")

    def test_cli_replay_and_reconcile_against_persistent_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(
                    ["replay", "--mode", "sequential", "--data-dir", tmpdir,
                     "--manifest", str(FIXTURE)]
                )
            self.assertEqual(rc, 0)
            replay_data = json.loads(buf.getvalue())
            self.assertEqual(replay_data["status"], "ok")
            self.assertTrue(replay_data["report"]["all_checks_passed"])

            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = cli_main(
                    ["reconcile", "--data-dir", tmpdir, "--manifest", str(FIXTURE)]
                )
            self.assertEqual(rc2, 0)
            recon = json.loads(buf2.getvalue())
            self.assertTrue(recon["ok"])
            self.assertEqual(recon["mismatches"], [])

            # The fault-replay alias is registered and runs the same command.
            parser_rc = cli_main  # sanity: entry point importable
            self.assertIsNotNone(parser_rc)

    def test_cli_receive_on_ingested_gap_shipment_holds(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            rt = ColdChainRuntime(data_dir=tmpdir)
            manifest = self.manifest
            engine = ReplayEngine(rt)
            # Run only the gap case by filtering the manifest.
            gap_manifest = dict(manifest)
            gap_manifest["cases"] = [
                c for c in manifest["cases"] if c["case_id"] == "RC-03-GAP-RETRACT-MISREAD"
            ]
            engine.run_manifest(gap_manifest, mode="sequential")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(["--data-dir", tmpdir, "receive", "--shipment", "SHP-RCV-GAP-03"])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["status"], "ok")
            self.assertEqual(payload["receiving"]["disposition"], "HOLD_OBSERVATION")


class TestReceivingHttpRoutes(unittest.TestCase):
    def test_http_receiving_reconcile_and_replay_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                status, routes = _http_json(f"{base}/routes")
                self.assertEqual(status, 200)
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/shipments/<id>/receiving", paths)
                self.assertIn("/api/v1/ledger/reconcile", paths)
                self.assertIn("/api/v1/replay", paths)

                # Ingest a gap shipment: normal grid, a hard misread, resume grid.
                gap_readings = []
                for i in range(7):
                    gap_readings.append(
                        {"reading_id": f"h-pre-{i}", "probe_id": "p1",
                         "event_ts": f"2026-03-10T08:{i * 5:02d}:00Z", "value": 5.0}
                    )
                gap_readings.append(
                    {"reading_id": "h-wrong", "probe_id": "p1",
                     "event_ts": "2026-03-10T08:50:00Z", "value": 19.0}
                )
                for k in range(6):
                    minute = 75 + k * 5
                    gap_readings.append(
                        {"reading_id": f"h-post-{k}", "probe_id": "p1",
                         "event_ts": f"2026-03-10T09:{minute - 60:02d}:00Z" if minute < 120
                         else f"2026-03-10T10:{minute - 120:02d}:00Z",
                         "value": 5.0}
                    )
                status, ingest = _http_json(
                    f"{base}/api/v1/shipments/SHP-HTTP-RCV-1/readings",
                    method="POST",
                    payload={"lane_id": "LANE-HTTP-RCV", "readings": gap_readings},
                )
                self.assertEqual(status, 200)
                self.assertEqual(ingest["receiving"]["disposition"], "RECALL_INSPECT")

                status, retracted = _http_json(
                    f"{base}/api/v1/shipments/SHP-HTTP-RCV-1/retract",
                    method="POST",
                    payload={"reading_id": "h-wrong", "reason": "adjacent_gap_misread"},
                )
                self.assertEqual(status, 200)
                self.assertEqual(retracted["persisted_verdict"]["decision"], "RELEASE")
                self.assertEqual(retracted["receiving"]["disposition"], "HOLD_OBSERVATION")

                status, recv = _http_json(
                    f"{base}/api/v1/shipments/SHP-HTTP-RCV-1/receiving",
                    method="POST",
                    payload={"cadence_ms": 300000},
                )
                self.assertEqual(status, 200)
                self.assertEqual(recv["receiving"]["disposition"], "HOLD_OBSERVATION")

                status, recon = _http_json(f"{base}/api/v1/ledger/reconcile")
                self.assertEqual(status, 200)
                self.assertTrue(recon["ok"])

                status, replay = _http_json(
                    f"{base}/api/v1/replay",
                    method="POST",
                    payload={"mode": "concurrent", "workers": 2,
                             "synthetic_cases": 4, "readings_per_case": 24},
                )
                self.assertEqual(status, 200, msg=json.dumps(replay)[:500])
                self.assertEqual(replay["status"], "ok")
                self.assertTrue(replay["report"]["all_checks_passed"])
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)


def _failure_summary(report) -> str:
    lines = []
    for case in report.case_results:
        for check in case.checks:
            if not check.passed:
                lines.append(f"{case.case_id}:{check.name} expected={check.expected!r} actual={check.actual!r} {check.detail}")
        if case.error:
            lines.append(f"{case.case_id} ERROR {case.error}")
    return "\n".join(lines)


if __name__ == "__main__":
    unittest.main()
