"""Command-line entry point for the tablespace relocation runner."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

from . import __version__
from .engine import initialize_root
from .migrator import (
    CRASH_POINTS,
    MigrationRunner,
    cleanup_old,
    recover_root,
    verify_root,
)
from .workload import WorkloadRunner


def _print_json(value: Dict[str, Any]) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def _add_root_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--root", required=True, help="database cluster root")
    parser.add_argument("--tablespace-id", default="main", help="tablespace id")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tablespace-relocation-runner",
        description="Online tablespace relocation with safe cutover and recovery.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_parser = subparsers.add_parser("init-root", help="create a fixture database")
    _add_root_argument(init_parser)
    init_parser.add_argument("--name", default="primary")
    init_parser.add_argument("--accounts", type=int, default=128)
    init_parser.add_argument("--initial-balance", type=int, default=100_000)
    init_parser.add_argument("--heap-mb", type=int, default=16)

    workload_parser = subparsers.add_parser("workload", help="run query/write pressure")
    _add_root_argument(workload_parser)
    workload_parser.add_argument("--duration", type=float, default=2.0)
    workload_parser.add_argument("--workers", type=int, default=8)
    workload_parser.add_argument("--accounts", type=int, default=128)
    workload_parser.add_argument("--initial-balance", type=int, default=100_000)
    workload_parser.add_argument("--seed", type=int, default=0)
    workload_parser.add_argument("--read-ratio", type=float, default=0.35)
    workload_parser.add_argument("--report", default=None)
    workload_parser.add_argument("--receipts-dir", default=None)

    migrate_parser = subparsers.add_parser("migrate", help="run safe relocation")
    _add_root_argument(migrate_parser)
    migrate_parser.add_argument("--target", default=None)
    migrate_parser.add_argument("--rate-mbps", type=float, default=0.0)
    migrate_parser.add_argument("--poll-ms", type=float, default=5.0)
    migrate_parser.add_argument("--catchup-timeout", type=float, default=20.0)
    migrate_parser.add_argument("--access-timeout", type=float, default=60.0)
    migrate_parser.add_argument("--crash-at", choices=sorted(CRASH_POINTS))
    migrate_parser.add_argument("--fault-at", default=None)
    migrate_parser.add_argument("--report", default=None)

    recover_parser = subparsers.add_parser("recover", help="recover an interrupted migration")
    _add_root_argument(recover_parser)
    recover_parser.add_argument("--resume", action="store_true")
    recover_parser.add_argument("--report", default=None)

    verify_parser = subparsers.add_parser("verify", help="verify catalog and WAL state")
    _add_root_argument(verify_parser)

    cleanup_parser = subparsers.add_parser("cleanup-old", help="remove verified old path")
    _add_root_argument(cleanup_parser)
    cleanup_parser.add_argument("--crash-at", choices=["cleanup_start"])

    acceptance_parser = subparsers.add_parser(
        "acceptance", help="run stress, rollback and crash acceptance"
    )
    acceptance_parser.add_argument("--quick", action="store_true")
    acceptance_parser.add_argument("--json", action="store_true")
    acceptance_parser.add_argument("--output", default=None)
    acceptance_parser.add_argument("--workdir", default=None)

    return parser


def _write_optional_report(path: Optional[str], report: Dict[str, Any]) -> None:
    if path:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "init-root":
        root = initialize_root(
            args.root,
            tablespace_id=args.tablespace_id,
            name=args.name,
            account_count=args.accounts,
            initial_balance=args.initial_balance,
            heap_mb=args.heap_mb,
        )
        _print_json({"initialized": str(root), "tablespace_id": args.tablespace_id})
        return 0

    if args.command == "workload":
        runner = WorkloadRunner(
            args.root,
            duration_seconds=args.duration,
            workers=args.workers,
            account_count=args.accounts,
            initial_balance=args.initial_balance,
            seed=args.seed,
            report_path=args.report,
            receipts_dir=args.receipts_dir,
            read_ratio=args.read_ratio,
            tablespace_id=args.tablespace_id,
        )
        report = runner.run()
        _print_json(report)
        return 0 if report["ok"] else 1

    if args.command == "migrate":
        runner = MigrationRunner(
            args.root,
            tablespace_id=args.tablespace_id,
            target_path=args.target,
            rate_mbps=args.rate_mbps,
            poll_interval_seconds=args.poll_ms / 1000.0,
            catchup_timeout_seconds=args.catchup_timeout,
            access_timeout_seconds=args.access_timeout,
            crash_at=args.crash_at,
            fault_at=args.fault_at,
        )
        report = runner.run()
        _write_optional_report(args.report, report)
        _print_json(report)
        return 0 if report.get("success") else 1

    if args.command == "recover":
        report = recover_root(
            args.root,
            resume=args.resume,
            tablespace_id=args.tablespace_id,
        )
        _write_optional_report(args.report, report)
        _print_json(report)
        verification = report.get("verification") or report.get(
            "rollback", {}
        ).get("source_verification")
        return 0 if verification and verification.get("ok") else 1

    if args.command == "verify":
        report = verify_root(args.root, args.tablespace_id)
        _print_json(report)
        return 0 if report.get("ok") else 1

    if args.command == "cleanup-old":
        report = cleanup_old(args.root, crash_at=args.crash_at)
        _print_json(report)
        return 0

    if args.command == "acceptance":
        from .acceptance import run_acceptance

        report = run_acceptance(quick=args.quick, workdir=args.workdir)
        output_path = args.output or str(
            Path(__file__).resolve().parents[1] / "artifacts" / "acceptance-report.json"
        )
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        Path(output_path).write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        if args.json:
            _print_json(report)
        else:
            print_acceptance_summary(report)
            print(f"\nReport written to {output_path}")
        return 0 if report.get("all_pass") else 1

    parser.error(f"unsupported command {args.command}")
    return 2


def print_acceptance_summary(report: Dict[str, Any]) -> None:
    print("Tablespace relocation acceptance")
    print("=" * 56)
    for scenario in report.get("scenarios", []):
        verdict = "PASS" if scenario.get("pass") else "FAIL"
        print(f"[{verdict}] {scenario.get('name')}")
        for key, value in scenario.items():
            if key not in {"name", "pass", "details"}:
                print(f"    {key}: {value}")
    matrix = report.get("crash_matrix", {})
    if matrix:
        print(f"[{('PASS' if matrix.get('pass') else 'FAIL')}] crash_matrix")
        print(f"    cases: {matrix.get('passed_cases')}/{matrix.get('total_cases')}")
    print("=" * 56)
    print("OVERALL:", "PASS" if report.get("all_pass") else "FAIL")


if __name__ == "__main__":
    sys.exit(main())
