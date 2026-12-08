"""Command-line interface for demo, bench, fuzz, replay, receive, reconcile, and serve."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from coldchain_drift_guard.fleet_ledger import LedgerError
from coldchain_drift_guard.receiving_gate import build_synthetic_manifest, load_manifest
from coldchain_drift_guard.runtime import ColdChainRuntime
from coldchain_drift_guard.server import run_http_server


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _add_data_dir_argument(parser: argparse.ArgumentParser) -> None:
    # SUPPRESS keeps the top-level --data-dir value when the flag is omitted after
    # the subcommand, while allowing `cli <subcommand> --data-dir DIR` as well.
    parser.add_argument(
        "--data-dir",
        default=argparse.SUPPRESS,
        help="Optional writable directory for SQLite WAL ledger files.",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="coldchain-drift-guard",
        description="Pharmaceutical cold-chain multi-probe drift monitor and release arbiter.",
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Optional writable directory for SQLite WAL ledger files.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser(
        "demo",
        help="Run end-to-end multi-unit, sparse-lane, rollback, and retraction demo.",
    )
    _add_data_dir_argument(demo_p)

    bench_p = sub.add_parser(
        "bench",
        help="Run throughput, P95 latency, and tracemalloc peak-memory benchmark.",
    )
    _add_data_dir_argument(bench_p)
    bench_p.add_argument("--items", type=int, default=1500, help="Total probe readings.")
    bench_p.add_argument("--batch-size", type=int, default=50, help="Readings per batch.")

    fuzz_p = sub.add_parser(
        "fuzz",
        help="Run adversarial invariant fuzz suite (unit, permutation, retraction, extreme).",
    )
    _add_data_dir_argument(fuzz_p)
    fuzz_p.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    fuzz_p.add_argument("--rounds", type=int, default=12, help="Rounds per invariant check.")

    receive_p = sub.add_parser(
        "receive",
        help="Issue the goods-receipt sign-off verdict for an ingested shipment.",
    )
    _add_data_dir_argument(receive_p)
    receive_p.add_argument("--shipment", required=True, help="Shipment (trip) id.")
    receive_p.add_argument("--lane", default=None, help="Lane id (resolved from ledger if omitted).")
    receive_p.add_argument("--zone-profile", default="VACCINE_2_8C", help="Zone profile name.")
    receive_p.add_argument("--as-of-ms", type=int, default=None, help="Adjudication clock (UTC ms).")
    receive_p.add_argument("--opened-at-ms", type=int, default=None, help="Unload/receiving open time (UTC ms).")
    receive_p.add_argument("--deadline-ms", type=int, default=None, help="Bounded wait deadline (UTC ms).")
    receive_p.add_argument("--wait-max-ms", type=int, default=None, help="Maximum wait for supplements (ms).")
    receive_p.add_argument("--trip-start-ms", type=int, default=None, help="Receiving window start (UTC ms).")
    receive_p.add_argument("--trip-end-ms", type=int, default=None, help="Receiving window end (UTC ms).")
    receive_p.add_argument("--cadence-ms", type=int, default=None, help="Contracted sampling cadence (ms).")

    replay_p = sub.add_parser(
        "replay",
        aliases=["fault-replay"],
        help="Replay receiving scenarios/manifests sequentially or concurrently with ledger reconciliation.",
    )
    _add_data_dir_argument(replay_p)
    replay_p.add_argument(
        "--manifest",
        default=None,
        help="Replay manifest JSON path (default: fixtures/receiving_scenarios.json).",
    )
    replay_p.add_argument(
        "--mode",
        choices=("compare", "sequential", "concurrent"),
        default="compare",
        help="compare runs sequential+concurrent and checks the 2x time/memory budget.",
    )
    replay_p.add_argument("--workers", type=int, default=4, help="Concurrent replay worker threads.")
    replay_p.add_argument(
        "--synthetic-cases",
        type=int,
        default=0,
        help="Generate N synthetic clean cases instead of loading a manifest.",
    )
    replay_p.add_argument("--readings-per-case", type=int, default=60, help="Readings per synthetic case.")
    replay_p.add_argument("--seed", type=int, default=20261208, help="Synthetic workload seed.")
    replay_p.add_argument(
        "--budget-multiplier",
        type=float,
        default=None,
        help="Allowed ratio vs sequential original (default from profile, 2.0).",
    )

    reconcile_p = sub.add_parser(
        "reconcile",
        help="Reconcile the SQLite ledger against tables and an optional replay manifest.",
    )
    _add_data_dir_argument(reconcile_p)
    reconcile_p.add_argument("--manifest", default=None, help="Optional replay manifest JSON path.")

    serve_p = sub.add_parser(
        "serve",
        help="Start built-in ThreadingHTTPServer API.",
    )
    _add_data_dir_argument(serve_p)
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host address.")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind TCP port.")

    return parser


def _resolve_replay_manifest(args: argparse.Namespace) -> dict:
    if args.synthetic_cases and args.synthetic_cases > 0:
        return build_synthetic_manifest(
            case_count=args.synthetic_cases,
            readings_per_case=args.readings_per_case,
            seed=args.seed,
        )
    manifest_path = args.manifest or str(_repo_root() / "fixtures" / "receiving_scenarios.json")
    return load_manifest(manifest_path)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        run_http_server(host=args.host, port=args.port, data_dir=args.data_dir)
        return 0

    if args.command == "demo":
        if args.data_dir is not None:
            runtime = ColdChainRuntime(data_dir=args.data_dir)
            result = runtime.run_demo()
        else:
            with tempfile.TemporaryDirectory(prefix="coldchain_demo_") as tmpdir:
                runtime = ColdChainRuntime(data_dir=tmpdir)
                result = runtime.run_demo()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.command == "bench":
        if args.data_dir is not None:
            runtime = ColdChainRuntime(data_dir=args.data_dir)
            result = runtime.run_bench(items=args.items, batch_size=args.batch_size)
        else:
            with tempfile.TemporaryDirectory(prefix="coldchain_bench_") as tmpdir:
                runtime = ColdChainRuntime(data_dir=tmpdir)
                result = runtime.run_bench(items=args.items, batch_size=args.batch_size)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.command == "fuzz":
        if args.data_dir is not None:
            runtime = ColdChainRuntime(data_dir=args.data_dir)
            result = runtime.run_fuzz(seed=args.seed, rounds=args.rounds)
        else:
            with tempfile.TemporaryDirectory(prefix="coldchain_fuzz_") as tmpdir:
                runtime = ColdChainRuntime(data_dir=tmpdir)
                result = runtime.run_fuzz(seed=args.seed, rounds=args.rounds)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("status") == "ok" else 1

    if args.command == "receive":
        runtime = ColdChainRuntime(data_dir=args.data_dir)
        try:
            receiving = runtime.adjudicate_receiving(
                shipment_id=args.shipment,
                lane_id=args.lane,
                zone_profile=args.zone_profile,
                as_of_ms=args.as_of_ms,
                opened_at_ms=args.opened_at_ms,
                deadline_ms=args.deadline_ms,
                wait_max_ms=args.wait_max_ms,
                trip_start_ms=args.trip_start_ms,
                trip_end_ms=args.trip_end_ms,
                cadence_ms=args.cadence_ms,
            )
        except LedgerError as exc:
            print(
                json.dumps(
                    {"status": "error", "error_code": exc.code.value, "message": exc.message},
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 1
        print(json.dumps({"status": "ok", "receiving": receiving}, ensure_ascii=False, indent=2))
        return 0 if receiving.get("disposition") in ("SIGN_OFF", "HOLD_OBSERVATION", "RECALL_INSPECT", "WAITING_SUPPLEMENT") else 1

    if args.command == "replay" or args.command == "fault-replay":
        manifest = _resolve_replay_manifest(args)
        runtime = ColdChainRuntime(data_dir=args.data_dir)
        if args.mode == "compare":
            result = runtime.run_replay_compare(
                manifest,
                workers=args.workers,
                time_budget_multiplier=args.budget_multiplier,
                memory_budget_multiplier=args.budget_multiplier,
            )
        else:
            if args.data_dir is None:
                with tempfile.TemporaryDirectory(prefix="coldchain_replay_") as tmpdir:
                    runtime = ColdChainRuntime(data_dir=tmpdir)
                    result = runtime.run_replay(
                        manifest, mode=args.mode, workers=args.workers
                    )
            else:
                result = runtime.run_replay(
                    manifest, mode=args.mode, workers=args.workers
                )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("status") == "ok" else 1

    if args.command == "reconcile":
        manifest = load_manifest(args.manifest) if args.manifest else None
        runtime = ColdChainRuntime(data_dir=args.data_dir)
        report = runtime.reconcile_ledger(manifest)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report.get("ok") else 1

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
