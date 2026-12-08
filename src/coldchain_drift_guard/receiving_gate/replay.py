"""Manifest-driven fault/scenario replay with sequential and bounded concurrent modes.

The engine drives a :class:`~coldchain_drift_guard.runtime.ColdChainRuntime`
(duck-typed) through ordered scenario steps: batch ingestion, retraction, and
receiving-gate checkpoints with declarative expectations. Cases are independent
shipments; in concurrent mode they run on a bounded thread pool against one
shared SQLite WAL ledger, so the resulting 台账 can be reconciled directly.

Performance guardrails (see ``run_replay_compare`` on the runtime and the CLI
``replay --compare`` report): concurrent wall time and tracemalloc peak memory
must each stay within the configured multiple (default 2x) of the sequential
original run.
"""

from __future__ import annotations

import json
import random
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Sequence

from coldchain_drift_guard.probe_intake.service import normalize_utc_ms

from .contracts import ReceivingPolicyConfig


@dataclass(frozen=True)
class CheckResult:
    """One declarative checkpoint assertion."""

    name: str
    passed: bool
    expected: Any
    actual: Any
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "expected": self.expected,
            "actual": self.actual,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class CaseReplayResult:
    """Outcome of replaying one manifest case."""

    case_id: str
    shipment_id: str
    ok: bool
    final_disposition: str | None
    readings_ingested: int
    retractions: int
    receive_checkpoints: int
    checks: tuple[CheckResult, ...] = field(default_factory=tuple)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_id": self.case_id,
            "shipment_id": self.shipment_id,
            "ok": self.ok,
            "final_disposition": self.final_disposition,
            "readings_ingested": self.readings_ingested,
            "retractions": self.retractions,
            "receive_checkpoints": self.receive_checkpoints,
            "checks": [check.to_dict() for check in self.checks],
            "error": self.error,
        }


@dataclass(frozen=True)
class ReplayRunReport:
    """Aggregate replay metrics and checkpoint results for one execution mode."""

    mode: str
    workers: int
    cases: int
    steps: int
    readings: int
    check_total: int
    check_passed: int
    check_failed: int
    all_checks_passed: bool
    elapsed_ms: float
    throughput_cases_per_sec: float
    throughput_readings_per_sec: float
    peak_memory_bytes: int
    current_memory_bytes: int
    case_results: tuple[CaseReplayResult, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "workers": self.workers,
            "cases": self.cases,
            "steps": self.steps,
            "readings": self.readings,
            "check_total": self.check_total,
            "check_passed": self.check_passed,
            "check_failed": self.check_failed,
            "all_checks_passed": self.all_checks_passed,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_cases_per_sec": round(self.throughput_cases_per_sec, 2),
            "throughput_readings_per_sec": round(self.throughput_readings_per_sec, 2),
            "peak_memory_bytes": self.peak_memory_bytes,
            "current_memory_bytes": self.current_memory_bytes,
            "case_results": [case.to_dict() for case in self.case_results],
        }


def load_manifest(path: str | Path) -> dict[str, Any]:
    """Load a replay manifest JSON file."""
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _maybe_ms(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    return normalize_utc_ms(value)


def build_synthetic_manifest(
    case_count: int = 24,
    readings_per_case: int = 60,
    seed: int = 20261208,
    spacing_ms: int = 60_000,
    noise_sd_c: float = 0.12,
) -> dict[str, Any]:
    """Build a deterministic high-throughput clean-workload manifest for perf guards.

    Samples use a one-minute cadence with tight noise around the 5 C target so the
    stream is unambiguously compliant (gradient term stays below its baseline),
    which keeps every synthetic checkpoint a valid SIGN_OFF while exercising the
    full pipeline plus SQLite ledger and receiving adjudication.
    """
    lane_id = "LANE-REPLAY-SYNTH"
    base_ts = 1_773_800_000_000
    baselines = [
        {
            "lane_id": lane_id,
            "version": 1,
            "zone_profile": "VACCINE_2_8C",
            "target_c": 5.0,
            "prior_mean_c": 5.0,
            "prior_var_c": 0.64,
            "prior_strength_n0": 24.0,
            "prior_alpha0": 1.2,
            "prior_beta0": 48.0,
            "probe_bias_c": 0.0,
            "bin_edges": [-3.0, -1.5, -0.5, 0.5, 1.5, 3.0],
            "bin_probs": [0.02, 0.08, 0.40, 0.40, 0.08, 0.02],
        }
    ]
    cases: list[dict[str, Any]] = []
    for case_idx in range(max(1, case_count)):
        rng = random.Random(seed + case_idx * 7919)
        shipment_id = f"SHP-REP-SYN-{case_idx:04d}"
        case_base_ts = base_ts + case_idx * 3_600_000
        readings: list[dict[str, Any]] = []
        for j in range(readings_per_case):
            temp_c = round(5.0 + rng.gauss(0.0, noise_sd_c), 4)
            unit = ("C", "C", "C", "F", "K")[j % 5]
            if unit == "C":
                value: float = temp_c
            elif unit == "F":
                value = round(temp_c * 9.0 / 5.0 + 32.0, 4)
            else:
                value = round(temp_c + 273.15, 4)
            readings.append(
                {
                    "reading_id": f"syn-{case_idx:04d}-r{j:04d}",
                    "probe_id": f"p-{j % 3}",
                    "event_ts": case_base_ts + j * spacing_ms,
                    "value": value,
                    "unit": unit,
                    "zone_profile": "VACCINE_2_8C",
                }
            )
        last_ts = case_base_ts + (readings_per_case - 1) * spacing_ms
        cases.append(
            {
                "case_id": f"SYN-{case_idx:04d}",
                "shipment_id": shipment_id,
                "lane_id": lane_id,
                "zone_profile": "VACCINE_2_8C",
                "steps": [
                    {"op": "ingest", "label": "telemetry", "readings": readings},
                    {
                        "op": "receive",
                        "label": "final-signoff",
                        "as_of_ms": last_ts + ReceivingPolicyConfig().receiving_wait_max_ms,
                        "expect": {"disposition": "SIGN_OFF", "base_decision": "RELEASE"},
                    },
                ],
            }
        )
    return {
        "manifest_id": "synthetic-replay-budget",
        "version": 1,
        "seed": seed,
        "baselines": baselines,
        "cases": cases,
    }


class ReplayEngine:
    """Executes replay manifests against a runtime-like service facade."""

    def __init__(self, runtime: Any) -> None:
        self._runtime = runtime

    def run_manifest(
        self,
        manifest: dict[str, Any],
        mode: str = "sequential",
        workers: int = 4,
    ) -> ReplayRunReport:
        mode = mode.lower().strip()
        if mode not in ("sequential", "concurrent"):
            raise ValueError(f"Unsupported replay mode: {mode!r}")
        workers = max(1, int(workers))

        # Provision manifest baselines first (idempotent-ish publish path).
        for baseline in manifest.get("baselines", []) or []:
            self._runtime.publish_lane_baseline(baseline)

        cases: Sequence[dict[str, Any]] = manifest.get("cases", [])
        total_steps = sum(len(case.get("steps", [])) for case in cases)
        total_readings = sum(
            len(step.get("readings", []))
            for case in cases
            for step in case.get("steps", [])
            if str(step.get("op", "ingest")) == "ingest"
        )

        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()

        t0 = time.perf_counter()
        if mode == "sequential" or workers == 1:
            case_results = [self._run_case(case) for case in cases]
            effective_workers = 1
        else:
            effective_workers = workers
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="replay") as pool:
                futures = [pool.submit(self._run_case, case) for case in cases]
                case_results = [future.result() for future in futures]
        t1 = time.perf_counter()

        current_bytes, peak_bytes = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()

        elapsed_ms = max((t1 - t0) * 1000.0, 1e-6)
        check_total = sum(len(cr.checks) for cr in case_results)
        check_passed = sum(1 for cr in case_results for chk in cr.checks if chk.passed)
        check_failed = check_total - check_passed
        return ReplayRunReport(
            mode=mode,
            workers=effective_workers,
            cases=len(cases),
            steps=total_steps,
            readings=total_readings,
            check_total=check_total,
            check_passed=check_passed,
            check_failed=check_failed,
            all_checks_passed=(check_failed == 0 and all(cr.ok for cr in case_results)),
            elapsed_ms=elapsed_ms,
            throughput_cases_per_sec=float(len(cases)) / (elapsed_ms / 1000.0),
            throughput_readings_per_sec=float(total_readings) / (elapsed_ms / 1000.0),
            peak_memory_bytes=int(peak_bytes),
            current_memory_bytes=int(current_bytes),
            case_results=tuple(case_results),
        )

    # ------------------------------------------------------------------

    def _run_case(self, case: dict[str, Any]) -> CaseReplayResult:
        case_id = str(case.get("case_id", case.get("shipment_id", "case")))
        shipment_id = str(case["shipment_id"])
        lane_id = str(case.get("lane_id", "LANE-REPLAY"))
        zone_profile = str(case.get("zone_profile", "VACCINE_2_8C"))
        checks: list[CheckResult] = []
        readings_ingested = 0
        retractions = 0
        receive_checkpoints = 0
        final_disposition: str | None = None
        error: str | None = None

        try:
            for step_index, step in enumerate(case.get("steps", [])):
                op = str(step.get("op", "ingest")).lower()
                label = str(step.get("label", f"step-{step_index}"))
                if op == "ingest":
                    items = list(step.get("readings", []))
                    result = self._runtime.ingest_shipment_readings(
                        shipment_id=shipment_id,
                        lane_id=lane_id,
                        raw_items=items,
                        zone_profile=zone_profile,
                    )
                    readings_ingested += len(items)
                    receiving = result.get("receiving") or {}
                    if receiving.get("disposition"):
                        final_disposition = str(receiving["disposition"])
                elif op == "retract":
                    result = self._runtime.retract_shipment_reading(
                        shipment_id=shipment_id,
                        reading_id=str(step["reading_id"]),
                        reason=str(step.get("reason", "replay_retraction")),
                    )
                    retractions += 1
                    receiving = result.get("receiving") or {}
                    if receiving.get("disposition"):
                        final_disposition = str(receiving["disposition"])
                elif op == "receive":
                    receive_checkpoints += 1
                    assessment = self._runtime.adjudicate_receiving(
                        shipment_id=shipment_id,
                        lane_id=lane_id,
                        zone_profile=zone_profile,
                        as_of_ms=_maybe_ms(step.get("as_of_ms", step.get("as_of"))),
                        opened_at_ms=_maybe_ms(step.get("opened_at_ms", step.get("opened_at"))),
                        deadline_ms=_maybe_ms(step.get("deadline_ms")),
                        wait_max_ms=_maybe_ms(step.get("wait_max_ms", step.get("wait_max"))),
                        trip_start_ms=_maybe_ms(step.get("trip_start_ms", step.get("trip_start"))),
                        trip_end_ms=_maybe_ms(step.get("trip_end_ms", step.get("trip_end"))),
                        cadence_ms=_maybe_ms(step.get("cadence_ms", step.get("cadence"))),
                    )
                    final_disposition = str(assessment["disposition"])
                    expectations = step.get("expect", {}) or {}
                    ledger_decisions = self._runtime.ledger.list_receiving_decisions(
                        shipment_id
                    )
                    for key, expected in expectations.items():
                        checks.append(
                            self._evaluate(
                                name=f"{label}:{key}",
                                key=key,
                                expected=expected,
                                assessment=assessment,
                                ledger_decisions=ledger_decisions,
                            )
                        )
                else:
                    checks.append(
                        CheckResult(
                            name=f"{label}:unknown_op",
                            passed=False,
                            expected="known op",
                            actual=op,
                            detail=f"Unsupported replay step op {op!r}",
                        )
                    )
        except Exception as exc:  # noqa: BLE001 - replay must record case failures
            error = f"{type(exc).__name__}: {exc}"
            checks.append(
                CheckResult(
                    name="case_exception",
                    passed=False,
                    expected="no exception",
                    actual=error,
                    detail="",
                )
            )

        ok = error is None and all(check.passed for check in checks)
        return CaseReplayResult(
            case_id=case_id,
            shipment_id=shipment_id,
            ok=ok,
            final_disposition=final_disposition,
            readings_ingested=readings_ingested,
            retractions=retractions,
            receive_checkpoints=receive_checkpoints,
            checks=tuple(checks),
            error=error,
        )

    @staticmethod
    def _evaluate(
        *,
        name: str,
        key: str,
        expected: Any,
        assessment: dict[str, Any],
        ledger_decisions: Sequence[Any],
    ) -> CheckResult:
        actual: Any = None
        passed = False
        detail = ""
        try:
            if key == "disposition":
                actual = assessment.get("disposition")
                passed = actual == expected
            elif key == "session_state":
                actual = assessment.get("session_state")
                passed = actual == expected
            elif key == "base_decision":
                actual = assessment.get("base_decision")
                passed = actual == expected
            elif key == "drift_severity":
                actual = assessment.get("drift_severity")
                passed = actual == expected
            elif key == "reason_contains":
                actual = " | ".join(assessment.get("reasons", []))
                passed = str(expected) in actual
                detail = "" if passed else f"substring {expected!r} not in reasons"
            elif key == "reason_code":
                actual = assessment.get("reason_codes", [])
                passed = str(expected) in list(actual)
            elif key == "oscillation_detected":
                actual = bool(assessment.get("oscillation", {}).get("oscillation_detected"))
                passed = actual is bool(expected)
            elif key == "coverage_ratio_min":
                actual = float(assessment["coverage"]["coverage_ratio"])
                passed = actual >= float(expected) - 1e-9
            elif key == "coverage_ratio_max":
                actual = float(assessment["coverage"]["coverage_ratio"])
                passed = actual <= float(expected) + 1e-9
            elif key == "material_gap_count_min":
                actual = int(assessment["coverage"]["material_gap_count"])
                passed = actual >= int(expected)
            elif key == "gap_count_min":
                actual = len(assessment["coverage"]["gaps"])
                passed = actual >= int(expected)
            elif key == "gap_contains_ts":
                target = normalize_utc_ms(expected) if isinstance(expected, str) else int(expected)
                gaps = assessment["coverage"]["gaps"]
                actual = [
                    f"{g['start_ms']}..{g['end_ms']}"
                    for g in gaps
                    if int(g["start_ms"]) <= target <= int(g["end_ms"])
                ]
                passed = bool(actual)
                detail = "" if passed else f"no gap covers ts={target}"
            elif key == "sticky_evidence_count_min":
                actual = len(assessment.get("sticky_evidence_ids", []))
                passed = actual >= int(expected)
            elif key == "wait_remaining_ms":
                actual = assessment.get("wait_remaining_ms")
                passed = actual == int(expected)
            elif key == "transition_contains":
                actual = assessment.get("transition")
                passed = str(expected) in str(actual)
            elif key == "case_has_transition":
                actual = [d.transition for d in ledger_decisions]
                passed = any(str(expected) in str(t) for t in actual)
            elif key == "final_disposition":
                actual = assessment.get("disposition")
                passed = actual == expected
            else:
                actual = None
                passed = False
                detail = f"Unknown expectation key {key!r}"
        except (KeyError, TypeError, ValueError) as exc:
            detail = f"evaluation error: {type(exc).__name__}: {exc}"
            passed = False

        return CheckResult(
            name=name,
            passed=passed,
            expected=expected,
            actual=actual,
            detail=detail,
        )
