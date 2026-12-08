"""End-to-end tests for ColdChainRuntime, CLI subcommands, and live ThreadingHTTPServer API."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import unittest
from urllib import error as urlerror
from urllib import request as urlrequest

from coldchain_drift_guard.cli import main as cli_main
from coldchain_drift_guard.runtime import ColdChainRuntime
from coldchain_drift_guard.server import create_http_server


def _http_json(
    url: str,
    method: str = "GET",
    payload: dict | None = None,
) -> tuple[int, dict]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urlrequest.Request(url, data=data, headers=headers, method=method)
    try:
        with urlrequest.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urlerror.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class TestCliHttpEndToEnd(unittest.TestCase):
    def test_cli_demo_outputs_valid_json_with_rollback_and_retraction(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["demo"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["status"], "ok")
        self.assertEqual(data["journal_mode"], "WAL")
        self.assertEqual(data["rollback_propagation"]["active_version_after_rollback"], 1)
        self.assertEqual(data["retraction_demo"]["shipment_id"], "SHP-2026-DRIFT-003")

    def test_cli_bench_reports_throughput_p95_and_bounded_buffer(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "300", "--batch-size", "30"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["status"], "ok")
        self.assertEqual(data["metrics"]["items"], 300)
        self.assertGreater(data["metrics"]["throughput_per_sec"], 0.0)
        self.assertGreater(data["metrics"]["peak_memory_bytes"], 0)
        self.assertLessEqual(data["buffer_bounded_size"], data["buffer_max_size"])

    def test_cli_fuzz_passes_all_four_invariant_categories(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["fuzz", "--seed", "19", "--rounds", "5"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["status"], "ok")
        self.assertTrue(data["report"]["all_passed"])
        self.assertEqual(len(data["report"]["cases"]), 4)

    def test_runtime_cross_module_version_propagation_and_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            rt = ColdChainRuntime(data_dir=tmpdir)
            b1 = rt.publish_lane_baseline(
                {"lane_id": "LANE-E2E", "version": 1, "zone_profile": "VACCINE_2_8C"}
            )
            res1 = rt.ingest_shipment_readings(
                shipment_id="SHP-E2E-1",
                lane_id="LANE-E2E",
                raw_items=[
                    {"reading_id": "e1", "probe_id": "p1", "event_ts": "2026-03-10T08:00:00Z", "value": 5.0, "unit": "C"},
                    {"reading_id": "e2", "probe_id": "p2", "event_ts": "2026-03-10T16:05:00+08:00", "value": 41.0, "unit": "F"},
                    {"reading_id": "e3", "probe_id": "p3", "event_ts": "2026-03-10T08:10:00Z", "value": 278.15, "unit": "K"},
                ],
            )
            self.assertEqual(res1["persisted_verdict"]["decision"], "RELEASE")
            self.assertEqual(res1["persisted_verdict"]["baseline_version"], 1)

            b2 = rt.publish_lane_baseline(
                {"lane_id": "LANE-E2E", "version": 2, "zone_profile": "VACCINE_2_8C", "probe_bias_c": 0.3},
                expected_revision=b1["baseline"]["revision"],
            )
            rb = rt.rollback_lane_baseline(
                lane_id="LANE-E2E",
                target_version=1,
                expected_revision=b2["baseline"]["revision"],
            )
            self.assertEqual(rb["baseline"]["version"], 1)
            self.assertEqual(rb["baseline"]["revision"], 3)

            res2 = rt.evaluate_shipment("SHP-E2E-1", "LANE-E2E")
            self.assertEqual(res2["persisted_verdict"]["baseline_version"], 1)
            self.assertEqual(res2["persisted_verdict"]["baseline_revision"], 3)

    def test_http_server_health_routes_baselines_and_shipment_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port = server.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                status, health = _http_json(f"{base_url}/healthz")
                self.assertEqual(status, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "WAL")

                status, routes = _http_json(f"{base_url}/routes")
                self.assertEqual(status, 200)
                self.assertGreaterEqual(len(routes["routes"]), 6)

                status, pub = _http_json(
                    f"{base_url}/api/v1/lane-baselines",
                    method="POST",
                    payload={"lane_id": "LANE-HTTP", "version": 1, "zone_profile": "VACCINE_2_8C"},
                )
                self.assertEqual(status, 201)
                self.assertEqual(pub["baseline"]["revision"], 1)

                status, ingest = _http_json(
                    f"{base_url}/api/v1/shipments/SHP-HTTP-1/readings",
                    method="POST",
                    payload={
                        "lane_id": "LANE-HTTP",
                        "readings": [
                            {"reading_id": "h1", "probe_id": "p1", "event_ts": "2026-03-10T08:00:00Z", "value": 5.0, "unit": "C"},
                            {"reading_id": "h2", "probe_id": "p1", "event_ts": "2026-03-10T08:05:00Z", "value": 16.5, "unit": "C"},
                        ],
                    },
                )
                self.assertEqual(status, 200)
                self.assertEqual(ingest["persisted_verdict"]["decision"], "RECALL_INSPECT")

                status, retracted = _http_json(
                    f"{base_url}/api/v1/shipments/SHP-HTTP-1/retract",
                    method="POST",
                    payload={"reading_id": "h2", "reason": "probe_fault_after_check"},
                )
                self.assertEqual(status, 200)
                self.assertEqual(retracted["persisted_verdict"]["decision"], "RELEASE")

                status, verdict_view = _http_json(f"{base_url}/api/v1/shipments/SHP-HTTP-1/verdict")
                self.assertEqual(status, 200)
                self.assertEqual(verdict_view["active_verdict"]["decision"], "RELEASE")
                self.assertEqual(len(verdict_view["retraction_audits"]), 1)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)

    def test_http_server_optimistic_lock_conflict_and_404_responses(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_http_server(host="127.0.0.1", port=0, data_dir=tmpdir)
            port = server.server_address[1]
            base_url = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                status, _ = _http_json(f"{base_url}/api/v1/shipments/UNKNOWN/verdict")
                self.assertEqual(status, 404)

                status, pub1 = _http_json(
                    f"{base_url}/api/v1/lane-baselines",
                    method="POST",
                    payload={"lane_id": "LANE-CONFLICT", "version": 1},
                )
                self.assertEqual(status, 201)
                self.assertEqual(pub1["baseline"]["revision"], 1)

                status, conflict = _http_json(
                    f"{base_url}/api/v1/lane-baselines",
                    method="POST",
                    payload={
                        "lane_id": "LANE-CONFLICT",
                        "version": 2,
                        "expected_revision": 99,
                    },
                )
                self.assertEqual(status, 409)
                self.assertEqual(conflict["error_code"], "OPTIMISTIC_LOCK_CONFLICT")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
