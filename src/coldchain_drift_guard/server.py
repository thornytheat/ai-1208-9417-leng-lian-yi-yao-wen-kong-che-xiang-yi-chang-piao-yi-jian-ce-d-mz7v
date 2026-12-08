"""Standard-library ThreadingHTTPServer API for cold-chain thermal drift monitoring."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlparse

from coldchain_drift_guard.fleet_ledger import LedgerError, LedgerErrorCode
from coldchain_drift_guard.probe_intake import IntakeError
from coldchain_drift_guard.probe_intake.service import normalize_utc_ms
from coldchain_drift_guard.receiving_gate import build_synthetic_manifest, load_manifest
from coldchain_drift_guard.release_policy import PolicyError
from coldchain_drift_guard.runtime import ColdChainRuntime
from coldchain_drift_guard.unit_harmonizer import UnitError

_READINGS_RE = re.compile(r"^/api/v1/shipments/([^/]+)/readings$")
_RETRACT_RE = re.compile(r"^/api/v1/shipments/([^/]+)/retract$")
_VERDICT_RE = re.compile(r"^/api/v1/shipments/([^/]+)/verdict$")
_RECEIVING_RE = re.compile(r"^/api/v1/shipments/([^/]+)/receiving$")

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "description": "Service and SQLite WAL health"},
    {"method": "GET", "path": "/routes", "description": "Registered HTTP routes"},
    {
        "method": "POST",
        "path": "/api/v1/lane-baselines",
        "description": "Publish or roll back versioned lane thermal baselines",
    },
    {
        "method": "POST",
        "path": "/api/v1/shipments/<id>/readings",
        "description": "Ingest multi-probe readings and issue versioned verdict",
    },
    {
        "method": "POST",
        "path": "/api/v1/shipments/<id>/retract",
        "description": "Retract a probe reading, record audit, and recompute verdict",
    },
    {
        "method": "GET",
        "path": "/api/v1/shipments/<id>/verdict",
        "description": "Query active verdict, history, retraction audit, and receiving ledger",
    },
    {
        "method": "POST",
        "path": "/api/v1/shipments/<id>/receiving",
        "description": "Goods-receipt sign-off adjudication (hold/resume) reusing trip evaluation",
    },
    {
        "method": "GET",
        "path": "/api/v1/ledger/reconcile",
        "description": "Reconcile SQLite ledger counts, checksums, and invariants",
    },
    {
        "method": "POST",
        "path": "/api/v1/replay",
        "description": "Run a receiving replay manifest (sequential/concurrent) with reconciliation",
    },
)


class ColdChainHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer bound to a shared ColdChainRuntime instance."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        runtime: ColdChainRuntime,
    ) -> None:
        self.runtime = runtime
        super().__init__(server_address, ColdChainRequestHandler)


class ColdChainRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP request handler for pharmaceutical cold-chain drift endpoints."""

    server: ColdChainHTTPServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_json(self, status: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0").strip()
        try:
            length = int(length_hdr)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if length < 0 or length > 5_000_000:
            raise ValueError("Request body size out of permitted bounds")
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON request payload must be an object")
        return parsed

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        runtime = self.server.runtime

        if path == "/healthz":
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "coldchain-drift-guard",
                    "journal_mode": runtime.ledger.journal_mode,
                    "data_dir": str(runtime.ledger.data_dir),
                },
            )
            return

        if path == "/routes":
            self._send_json(
                HTTPStatus.OK,
                {
                    "service": "coldchain-drift-guard",
                    "routes": list(ROUTE_CATALOG),
                },
            )
            return

        if path == "/api/v1/ledger/reconcile":
            report = runtime.reconcile_ledger()
            self._send_json(
                HTTPStatus.OK if report.get("ok") else HTTPStatus.CONFLICT, report
            )
            return

        verdict_match = _VERDICT_RE.match(path)
        if verdict_match is not None:
            shipment_id = verdict_match.group(1)
            result = runtime.get_shipment_verdict(shipment_id)
            if result["active_verdict"] is None and result["verdict_history_count"] == 0:
                self._send_json(
                    HTTPStatus.NOT_FOUND,
                    {
                        "error_code": "SHIPMENT_NOT_FOUND",
                        "message": f"No verdict found for shipment {shipment_id}",
                    },
                )
                return
            self._send_json(HTTPStatus.OK, result)
            return

        self._send_json(
            HTTPStatus.NOT_FOUND,
            {"error_code": "ROUTE_NOT_FOUND", "message": f"Unknown GET path: {path}"},
        )

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        runtime = self.server.runtime

        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error_code": "INVALID_JSON", "message": str(exc)},
            )
            return

        try:
            if path == "/api/v1/lane-baselines":
                action = str(body.get("action", "publish")).strip().lower()
                expected_rev = body.get("expected_revision")
                expected_int = None if expected_rev is None else int(expected_rev)
                if action == "rollback":
                    if "lane_id" not in body or "target_version" not in body:
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {
                                "error_code": "MISSING_FIELD",
                                "message": "rollback requires lane_id and target_version",
                            },
                        )
                        return
                    result = runtime.rollback_lane_baseline(
                        lane_id=str(body["lane_id"]),
                        target_version=int(body["target_version"]),
                        expected_revision=expected_int,
                    )
                    self._send_json(HTTPStatus.OK, result)
                    return

                if "lane_id" not in body:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error_code": "MISSING_FIELD", "message": "lane_id is required"},
                    )
                    return
                result = runtime.publish_lane_baseline(body, expected_revision=expected_int)
                self._send_json(HTTPStatus.CREATED, result)
                return

            readings_match = _READINGS_RE.match(path)
            if readings_match is not None:
                shipment_id = readings_match.group(1)
                lane_id = str(body.get("lane_id", "")).strip()
                readings = body.get("readings")
                if not lane_id or not isinstance(readings, list):
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {
                            "error_code": "MISSING_FIELD",
                            "message": "lane_id (string) and readings (list) are required",
                        },
                    )
                    return
                zone_profile = str(body.get("zone_profile", "VACCINE_2_8C"))
                result = runtime.ingest_shipment_readings(
                    shipment_id=shipment_id,
                    lane_id=lane_id,
                    raw_items=readings,
                    zone_profile=zone_profile,
                )
                self._send_json(HTTPStatus.OK, result)
                return

            retract_match = _RETRACT_RE.match(path)
            if retract_match is not None:
                shipment_id = retract_match.group(1)
                reading_id = str(body.get("reading_id", "")).strip()
                reason = str(body.get("reason", "operator_retraction")).strip()
                if not reading_id:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error_code": "MISSING_FIELD", "message": "reading_id is required"},
                    )
                    return
                result = runtime.retract_shipment_reading(
                    shipment_id=shipment_id,
                    reading_id=reading_id,
                    reason=reason,
                )
                self._send_json(HTTPStatus.OK, result)
                return

            receiving_match = _RECEIVING_RE.match(path)
            if receiving_match is not None:
                shipment_id = receiving_match.group(1)

                def _ms(field: str) -> int | None:
                    if field not in body or body[field] is None:
                        return None
                    value = body[field]
                    if isinstance(value, str):
                        return normalize_utc_ms(value)
                    return int(value)

                result = runtime.adjudicate_receiving(
                    shipment_id=shipment_id,
                    lane_id=str(body["lane_id"]) if body.get("lane_id") else None,
                    zone_profile=str(body.get("zone_profile", "VACCINE_2_8C")),
                    as_of_ms=_ms("as_of_ms") or _ms("as_of"),
                    opened_at_ms=_ms("opened_at_ms") or _ms("opened_at"),
                    deadline_ms=_ms("deadline_ms"),
                    wait_max_ms=_ms("wait_max_ms") or _ms("wait_max"),
                    trip_start_ms=_ms("trip_start_ms") or _ms("trip_start"),
                    trip_end_ms=_ms("trip_end_ms") or _ms("trip_end"),
                    cadence_ms=_ms("cadence_ms") or _ms("cadence"),
                )
                self._send_json(HTTPStatus.OK, {"status": "ok", "receiving": result})
                return

            if path == "/api/v1/replay":
                mode = str(body.get("mode", "concurrent")).strip().lower()
                workers = int(body.get("workers", 4))
                if body.get("manifest") is not None:
                    manifest = body["manifest"]
                elif body.get("manifest_path"):
                    manifest = load_manifest(str(body["manifest_path"]))
                elif int(body.get("synthetic_cases", 0) or 0) > 0:
                    manifest = build_synthetic_manifest(
                        case_count=int(body["synthetic_cases"]),
                        readings_per_case=int(body.get("readings_per_case", 60)),
                        seed=int(body.get("seed", 20261208)),
                    )
                else:
                    manifest = load_manifest(
                        str(
                            Path(__file__).resolve().parents[2]
                            / "fixtures"
                            / "receiving_scenarios.json"
                        )
                    )
                if mode == "compare":
                    result = runtime.run_replay_compare(manifest, workers=workers)
                else:
                    result = runtime.run_replay(manifest, mode=mode, workers=workers)
                self._send_json(
                    HTTPStatus.OK if result.get("status") == "ok" else HTTPStatus.CONFLICT,
                    result,
                )
                return

            self._send_json(
                HTTPStatus.NOT_FOUND,
                {"error_code": "ROUTE_NOT_FOUND", "message": f"Unknown POST path: {path}"},
            )
        except LedgerError as exc:
            status = (
                HTTPStatus.CONFLICT
                if exc.code == LedgerErrorCode.OPTIMISTIC_LOCK_CONFLICT
                else (
                    HTTPStatus.NOT_FOUND
                    if exc.code
                    in (LedgerErrorCode.BASELINE_NOT_FOUND, LedgerErrorCode.READING_NOT_FOUND)
                    else HTTPStatus.BAD_REQUEST
                )
            )
            self._send_json(status, {"error_code": exc.code.value, "message": exc.message})
        except (IntakeError, UnitError, PolicyError) as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error_code": exc.code.value, "message": exc.message},
            )
        except (KeyError, TypeError, ValueError) as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error_code": "INVALID_REQUEST", "message": str(exc)},
            )


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    data_dir: str | Path | None = None,
) -> ColdChainHTTPServer:
    """Create a configured ColdChainHTTPServer ready to serve requests."""
    runtime = ColdChainRuntime(data_dir=data_dir)
    return ColdChainHTTPServer((host, port), runtime)


def run_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    data_dir: str | Path | None = None,
) -> None:
    """Run the HTTP API server until interrupted."""
    server = create_http_server(host=host, port=port, data_dir=data_dir)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
