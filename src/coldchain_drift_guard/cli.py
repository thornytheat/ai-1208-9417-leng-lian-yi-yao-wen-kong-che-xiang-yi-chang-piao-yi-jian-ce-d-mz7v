"""Command-line interface for demo, bench, fuzz, and serve subcommands."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from typing import Sequence

from coldchain_drift_guard.runtime import ColdChainRuntime
from coldchain_drift_guard.server import run_http_server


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

    sub.add_parser(
        "demo",
        help="Run end-to-end multi-unit, sparse-lane, rollback, and retraction demo.",
    )

    bench_p = sub.add_parser(
        "bench",
        help="Run throughput, P95 latency, and tracemalloc peak-memory benchmark.",
    )
    bench_p.add_argument("--items", type=int, default=1500, help="Total probe readings.")
    bench_p.add_argument("--batch-size", type=int, default=50, help="Readings per batch.")

    fuzz_p = sub.add_parser(
        "fuzz",
        help="Run adversarial invariant fuzz suite (unit, permutation, retraction, extreme).",
    )
    fuzz_p.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    fuzz_p.add_argument("--rounds", type=int, default=12, help="Rounds per invariant check.")

    serve_p = sub.add_parser(
        "serve",
        help="Start built-in ThreadingHTTPServer API.",
    )
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host address.")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind TCP port.")

    return parser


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

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
