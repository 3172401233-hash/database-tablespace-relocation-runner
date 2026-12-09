"""End-to-end acceptance harness.

The harness exercises the same code shipped in the package:

* real filesystem copies and checksums;
* multithreaded query/write pressure with receipts and invariants;
* a concurrent safe migration and the 15% / 5 second SLO thresholds;
* injected migration failure with automatic rollback;
* a naive early-catalog switch negative control;
* separate CLI processes killed with SIGKILL at each recovery point.

It writes a JSON report and exits non-zero if any required check fails.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .catalog import CatalogStore
from .engine import TablespaceDatabase, WalReplica, initialize_root
from .fsutil import copy_file
from .migrator import (
    MigrationRunner,
    cleanup_old,
    hash_file,
    recover_root,
    verify_root,
)
from .workload import WorkloadRunner

REPO_ROOT = Path(__file__).resolve().parents[1]
WAL_LAG_LIMIT_SECONDS = 5.0
THROUGHPUT_MIN_RATIO = 0.85

CRASH_POINTS = [
    "copy_start",
    "copy_half",
    "copy_done",
    "wal_catchup",
    "barrier_lock",
    "catalog_commit",
    "journal_complete",
]
POST_COMMIT_CRASH_POINTS = {"catalog_commit", "journal_complete"}


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _read_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def _cli_env() -> Dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    return env


def _run_cli(*args: str, timeout: float = 120.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "tablespace_relocation.cli", *args],
        cwd=str(REPO_ROOT),
        env=_cli_env(),
        text=True,
        capture_output=True,
        timeout=timeout,
        check=False,
    )


def _start_cli(*args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "tablespace_relocation.cli", *args],
        cwd=str(REPO_ROOT),
        env=_cli_env(),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _verify_receipts(root: Path, active_path: Path) -> Dict[str, Any]:
    replica = WalReplica(active_path)
    transactions = replica.state.transactions
    receipt_files = sorted((root / "reports" / "receipts").glob("worker-*.jsonl"))
    checked = 0
    missing: List[Dict[str, Any]] = []
    for receipt_file in receipt_files:
        for line in receipt_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            receipt = json.loads(line)
            checked += 1
            transaction = transactions.get(int(receipt["seq"]))
            if (
                transaction is None
                or transaction.get("request_id") != receipt["request_id"]
            ):
                missing.append(receipt)
    return {
        "receipt_files": len(receipt_files),
        "receipts_checked": checked,
        "missing_or_mismatched": len(missing),
        "first_mismatch": missing[:3],
        "pass": checked > 0 and not missing,
    }


def scenario_copy_throughput(workdir: Path, quick: bool) -> Dict[str, Any]:
    size_mb = 32 if quick else 64
    source = workdir / "copy-source.bin"
    destination = workdir / "copy-destination.bin"
    pattern = bytes(range(256)) * 4096
    with source.open("wb") as handle:
        for _ in range(size_mb):
            handle.write(pattern)
        handle.flush()
        os.fsync(handle.fileno())
    result = copy_file(source, destination)
    source_hash = hash_file(source)
    throughput_mbps = result.bytes_per_second / (1024 * 1024)
    passed = (
        result.size == size_mb * 1024 * 1024
        and result.sha256 == source_hash
        and throughput_mbps > 1.0
    )
    return {
        "name": "real_copy_throughput",
        "pass": passed,
        "size_mb": size_mb,
        "bytes": result.size,
        "sha256_match": result.sha256 == source_hash,
        "duration_seconds": result.duration_seconds,
        "throughput_mbps": round(throughput_mbps, 2),
    }


def scenario_safe_stress(workdir: Path, quick: bool) -> Dict[str, Any]:
    root = workdir / "stress-db"
    heap_mb = 32 if quick else 128
    baseline_seconds = 0.8 if quick else 2.0
    pressure_seconds = 7.0 if quick else 12.0
    pre_migration_seconds = 2.0 if quick else 3.0
    rate_mbps = 8.0 if quick else 32.0

    initialize_root(
        root,
        account_count=128,
        initial_balance=100_000,
        heap_mb=heap_mb,
    )
    baseline = WorkloadRunner(
        root,
        duration_seconds=baseline_seconds,
        workers=8,
        account_count=128,
        seed=11,
    ).run()

    pressure_runner = WorkloadRunner(
        root,
        duration_seconds=pressure_seconds,
        workers=8,
        account_count=128,
        seed=22,
    )
    pressure_runner.start()
    time.sleep(pre_migration_seconds)
    migration_started = time.monotonic()
    migration = MigrationRunner(
        root,
        rate_mbps=rate_mbps,
        poll_interval_seconds=0.002,
    ).run()
    migration_finished = time.monotonic()
    pressure = pressure_runner.wait()

    migration_window_tps = pressure_runner.tps_between(
        migration_started, migration_finished
    )
    baseline_tps = float(baseline["write_tps"])
    control_start = pressure_runner.started_at + 0.25
    control_tps = pressure_runner.tps_between(control_start, migration_started)
    throughput_ratio = (
        migration_window_tps / control_tps if control_tps > 0 else (
            migration_window_tps / baseline_tps if baseline_tps > 0 else 0.0
        )
    )

    verification_before_cleanup = verify_root(root)
    receipts = _verify_receipts(root, Path(verification_before_cleanup["path"]))
    cleanup = cleanup_old(root)
    old_path = Path(migration["source_path"])
    old_removed = not old_path.exists()

    post = WorkloadRunner(
        root,
        duration_seconds=0.5 if quick else 1.5,
        workers=4,
        account_count=128,
        seed=33,
    ).run()
    final_verification = verify_root(root)
    receipts_after_post = _verify_receipts(
        root, Path(final_verification["path"])
    )

    expected_transactions = (
        int(baseline["committed_writes"])
        + int(pressure["committed_writes"])
        + int(post["committed_writes"])
    )
    wal_lag = migration.get("wal_lag", {})
    checks = {
        "migration_completed": bool(migration.get("success")),
        "baseline_no_errors": baseline["ok"],
        "pressure_no_errors": pressure["ok"],
        "post_switch_no_errors": post["ok"],
        "zero_query_errors_during_migration": pressure["query_errors"] == 0,
        "zero_write_errors_during_migration": pressure["write_errors"] == 0,
        "zero_invariant_violations": pressure["invariant_violations"] == 0
        and post["invariant_violations"] == 0,
        "throughput_ratio_at_least_0_85": throughput_ratio >= THROUGHPUT_MIN_RATIO,
        "wal_p95_lag_at_most_5s": float(wal_lag.get("p95_seconds", 0))
        <= WAL_LAG_LIMIT_SECONDS,
        "wal_max_lag_at_most_5s": float(wal_lag.get("max_seconds", 0))
        <= WAL_LAG_LIMIT_SECONDS,
        "all_receipts_applied": receipts_after_post["pass"],
        "transaction_count_matches": final_verification["transactions"]
        == expected_transactions,
        "catalog_points_target": final_verification["catalog_path"]
        == migration["catalog_path"],
        "old_path_removed_after_verified_commit": old_removed,
    }
    return {
        "name": "concurrent_stress_slo",
        "pass": all(checks.values()),
        "checks": checks,
        "baseline_write_tps": baseline_tps,
        "pre_migration_write_tps": round(control_tps, 2),
        "migration_window_write_tps": round(migration_window_tps, 2),
        "throughput_ratio": round(throughput_ratio, 4),
        "throughput_floor_ratio": THROUGHPUT_MIN_RATIO,
        "pressure": {
            key: pressure[key]
            for key in (
                "committed_writes",
                "successful_reads",
                "query_errors",
                "write_errors",
                "invariant_violations",
                "write_tps",
                "read_qps",
                "write_latency_ms",
                "read_latency_ms",
                "first_error",
            )
        },
        "baseline": {
            key: baseline[key]
            for key in ("committed_writes", "write_tps", "query_errors", "write_errors")
        },
        "post_cleanup": {
            key: post[key]
            for key in (
                "committed_writes",
                "successful_reads",
                "query_errors",
                "write_errors",
                "ok",
            )
        },
        "wal_lag": wal_lag,
        "migration": {
            key: migration.get(key)
            for key in (
                "duration_seconds",
                "copy",
                "barrier_wait_seconds",
                "verified_transactions",
                "target_checksum",
                "catalog_path",
                "source_path",
                "target_path",
            )
        },
        "receipts": receipts_after_post,
        "final_verification": final_verification,
        "cleanup": cleanup,
    }


def scenario_failure_rollback(workdir: Path, quick: bool) -> Dict[str, Any]:
    root = workdir / "rollback-db"
    initialize_root(root, account_count=32, initial_balance=100_000, heap_mb=4)
    workload = WorkloadRunner(
        root,
        duration_seconds=1.2 if quick else 3.0,
        workers=4,
        account_count=32,
        seed=44,
    )
    workload.start()
    time.sleep(0.2)
    migration = MigrationRunner(root, fault_at="copy_done").run()
    pressure = workload.wait()
    recovery = recover_root(root)
    verification = verify_root(root)
    post = WorkloadRunner(
        root,
        duration_seconds=0.4 if quick else 1.0,
        workers=2,
        account_count=32,
        seed=55,
    ).run()
    final_verification = verify_root(root)
    target_dirs = list((root / "tablespaces").glob("main__relocated-*"))
    expected_transactions = int(pressure["committed_writes"]) + int(
        post["committed_writes"]
    )
    checks = {
        "migration_reported_rollback": migration.get("state") == "rolled_back"
        and migration.get("success") is False,
        "pressure_stayed_healthy": pressure["ok"],
        "recovery_returned_source": recovery.get("action")
        == "rolled_back_to_source",
        "catalog_generation_remained_one": verification["catalog_generation"] == 1,
        "catalog_still_points_source": verification["catalog_path"]
        == "tablespaces/main",
        "staging_target_removed": not target_dirs,
        "post_recovery_workload_ok": post["ok"],
        "committed_transactions_preserved": final_verification["transactions"]
        == expected_transactions,
    }
    return {
        "name": "injected_failure_rollback",
        "pass": all(checks.values()),
        "checks": checks,
        "migration_error": migration.get("error"),
        "pressure": {
            key: pressure[key]
            for key in (
                "committed_writes",
                "query_errors",
                "write_errors",
                "invariant_violations",
                "ok",
                "first_error",
            )
        },
        "recovery": recovery,
        "verification": final_verification,
    }


def scenario_naive_negative_control(workdir: Path) -> Dict[str, Any]:
    root = workdir / "naive-negative-db"
    initialize_root(root, account_count=16, initial_balance=100_000, heap_mb=2)
    WorkloadRunner(
        root, duration_seconds=0.3, workers=2, account_count=16, seed=66
    ).run()
    active_path, _entry = CatalogStore(root).location("main")
    bad_target = root / "tablespaces" / "bad-new"
    bad_target.mkdir(parents=True, exist_ok=True)
    copy_file(active_path / "meta.json", bad_target / "meta.json")
    # The anti-pattern from the incident: publish the new path before the copy
    # is complete, then remove the old directory.
    CatalogStore(root).commit_location(
        "main", "tablespaces/bad-new", expected_generation=1
    )
    shutil.rmtree(active_path, ignore_errors=True)

    detections: List[str] = []
    try:
        verify_root(root)
    except Exception as exc:  # noqa: BLE001 - expected negative control
        detections.append(f"verify:{type(exc).__name__}:{exc}")
    try:
        TablespaceDatabase(root).read_account(1)
    except Exception as exc:  # noqa: BLE001 - expected negative control
        detections.append(f"query:{type(exc).__name__}:{exc}")

    passed = len(detections) >= 2
    return {
        "name": "naive_early_catalog_negative_control",
        "pass": passed,
        "detected_failure_signals": detections,
        "detection_count": len(detections),
        "note": "The safe runner never publishes a target before WAL/state verification.",
    }


def run_crash_matrix(workdir: Path, quick: bool) -> Dict[str, Any]:
    matrix_root = workdir / "crash-matrix"
    matrix_root.mkdir(parents=True, exist_ok=True)
    workload_duration = 0.8 if quick else 2.0
    post_duration = 0.4 if quick else 1.0
    cases: List[Dict[str, Any]] = []
    passed_cases = 0

    for point in CRASH_POINTS:
        case_dir = matrix_root / point
        root = case_dir / "db"
        root.mkdir(parents=True, exist_ok=True)
        init = _run_cli(
            "init-root",
            "--root", str(root),
            "--accounts", "32",
            "--heap-mb", "2",
            timeout=60,
        )
        if init.returncode != 0:
            cases.append(
                {"point": point, "pass": False, "stage": "init",
                 "stderr": init.stderr[-1000:]}
            )
            continue

        workload_report = case_dir / "workload.json"
        workload_process = _start_cli(
            "workload",
            "--root", str(root),
            "--duration", str(workload_duration),
            "--workers", "4",
            "--accounts", "32",
            "--report", str(workload_report),
        )
        time.sleep(0.25 if quick else 0.5)
        migration = _run_cli(
            "migrate",
            "--root", str(root),
            "--crash-at", point,
            "--poll-ms", "2",
            timeout=60,
        )
        recovery_report = case_dir / "recover.json"
        recovery = _run_cli(
            "recover",
            "--root", str(root),
            "--report", str(recovery_report),
            timeout=60,
        )
        recovery_data = _read_json(recovery_report, default={})
        try:
            workload_stdout, workload_stderr = workload_process.communicate(
                timeout=workload_duration + 10
            )
        except subprocess.TimeoutExpired:
            workload_process.kill()
            workload_stdout, workload_stderr = workload_process.communicate()
        workload = _read_json(workload_report, default={})
        verify = _run_cli("verify", "--root", str(root), timeout=60)
        post_report = case_dir / "post-recovery.json"
        post = _run_cli(
            "workload",
            "--root", str(root),
            "--duration", str(post_duration),
            "--workers", "2",
            "--accounts", "32",
            "--report", str(post_report),
            timeout=30,
        )
        post_data = _read_json(post_report, default={})

        expected_actions = (
            ["finalized_commit", "already_completed"]
            if point in POST_COMMIT_CRASH_POINTS
            else ["rolled_back_to_source"]
        )
        checks = {
            "migrator_killed_by_signal": migration.returncode == -9,
            "concurrent_workload_ok": bool(workload.get("ok")),
            "recovery_exit_zero": recovery.returncode == 0,
            "recovery_action_correct": recovery_data.get("action") in expected_actions,
            "verify_exit_zero": verify.returncode == 0,
            "post_recovery_workload_ok": bool(post_data.get("ok")),
            "workload_zero_errors": workload.get("query_errors") == 0
            and workload.get("write_errors") == 0,
            "post_zero_errors": post_data.get("query_errors") == 0
            and post_data.get("write_errors") == 0,
        }
        passed = all(checks.values())
        if passed:
            passed_cases += 1
        cases.append(
            {
                "point": point,
                "pass": passed,
                "checks": checks,
                "migration_returncode": migration.returncode,
                "workload": {
                    "committed_writes": workload.get("committed_writes"),
                    "query_errors": workload.get("query_errors"),
                    "write_errors": workload.get("write_errors"),
                    "first_error": workload.get("first_error"),
                },
                "recovery_action": recovery_data.get("action"),
                "active_path": recovery_data.get("active_path"),
                "post_recovery": {
                    "committed_writes": post_data.get("committed_writes"),
                    "query_errors": post_data.get("query_errors"),
                    "write_errors": post_data.get("write_errors"),
                    "first_error": post_data.get("first_error"),
                },
                "recovery_stderr": recovery.stderr[-500:],
                "verify_stderr": verify.stderr[-500:],
                "workload_stderr_tail": workload_stderr[-300:],
            }
        )

    return {
        "name": "process_crash_matrix",
        "pass": passed_cases == len(CRASH_POINTS),
        "total_cases": len(CRASH_POINTS),
        "passed_cases": passed_cases,
        "crash_signal": "SIGKILL",
        "cases": cases,
    }


def run_acceptance(quick: bool = False, workdir: Optional[str] = None) -> Dict[str, Any]:
    owned_workdir = workdir is None
    if workdir:
        run_dir = Path(workdir)
        run_dir.mkdir(parents=True, exist_ok=True)
    else:
        run_dir = Path(tempfile.mkdtemp(prefix="tsr-acceptance-", dir="/tmp"))

    report: Dict[str, Any] = {
        "generated_at": _now(),
        "quick": bool(quick),
        "workdir": str(run_dir),
        "slo": {
            "data_loss": 0,
            "migration_query_errors": 0,
            "wal_lag_max_seconds": WAL_LAG_LIMIT_SECONDS,
            "throughput_min_ratio": THROUGHPUT_MIN_RATIO,
            "rollback_single_valid_path": True,
        },
        "scenarios": [],
    }
    try:
        copy_result = scenario_copy_throughput(run_dir, quick)
        stress = scenario_safe_stress(run_dir, quick)
        rollback = scenario_failure_rollback(run_dir, quick)
        negative = scenario_naive_negative_control(run_dir)
        crash_matrix = run_crash_matrix(run_dir, quick)
        report["copy_throughput"] = copy_result
        report["scenarios"] = [stress, rollback, negative]
        report["crash_matrix"] = crash_matrix
        report["all_pass"] = (
            copy_result["pass"]
            and all(scenario["pass"] for scenario in report["scenarios"])
            and crash_matrix["pass"]
        )
    except Exception as exc:  # noqa: BLE001 - report harness failure
        report["harness_error"] = {
            "type": type(exc).__name__,
            "message": str(exc),
        }
        report["all_pass"] = False
        raise
    finally:
        if owned_workdir and os.environ.get("TSR_KEEP_WORKDIR") != "1":
            shutil.rmtree(run_dir, ignore_errors=True)
    return report


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Run tablespace relocation acceptance")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--output", default=None)
    args = parser.parse_args()
    report = run_acceptance(quick=args.quick, workdir=args.workdir)
    if args.output:
        output_path = Path(args.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        from .cli import print_acceptance_summary

        print_acceptance_summary(report)
    return 0 if report.get("all_pass") else 1


if __name__ == "__main__":
    raise SystemExit(main())
