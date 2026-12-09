"""Multithreaded query/write pressure generator and SLO metrics."""

from __future__ import annotations

import json
import random
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from .engine import TablespaceDatabase
from .fsutil import atomic_write_json


def percentile(values: List[float], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(
        len(ordered) - 1,
        int(round((percent / 100.0) * (len(ordered) - 1))),
    )
    return round(ordered[index], 3)


class WorkloadRunner:
    def __init__(
        self,
        root: object,
        duration_seconds: float = 2.0,
        workers: int = 8,
        account_count: int = 128,
        initial_balance: int = 100_000,
        seed: int = 0,
        report_path: Optional[object] = None,
        receipts_dir: Optional[object] = None,
        read_ratio: float = 0.35,
        tablespace_id: str = "main",
    ) -> None:
        self.root = Path(root)
        self.tablespace_id = tablespace_id
        self.duration_seconds = float(duration_seconds)
        self.workers = int(workers)
        self.account_count = int(account_count)
        self.initial_balance = int(initial_balance)
        self.seed = int(seed)
        self.read_ratio = float(read_ratio)
        self.report_path = Path(report_path) if report_path else None
        self.receipts_dir = Path(receipts_dir) if receipts_dir else (
            self.root / "reports" / "receipts"
        )
        self.database = TablespaceDatabase(self.root, tablespace_id=tablespace_id)
        self._threads: List[threading.Thread] = []
        self._lock = threading.Lock()
        self._deadline = 0.0
        self.started_at = 0.0
        self.finished_at = 0.0
        self.committed_writes = 0
        self.successful_reads = 0
        self.query_errors = 0
        self.write_errors = 0
        self.invariant_violations = 0
        self.first_error: Optional[Dict[str, Any]] = None
        self.write_latency_ms: List[float] = []
        self.read_latency_ms: List[float] = []
        self.write_times: List[float] = []
        self.read_times: List[float] = []
        self.receipt_count = 0

    def _record_error(self, kind: str, exc: BaseException, worker: int) -> None:
        with self._lock:
            if kind == "write":
                self.write_errors += 1
            else:
                self.query_errors += 1
            if self.first_error is None:
                self.first_error = {
                    "kind": kind,
                    "worker": worker,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                }

    def _worker(self, worker_id: int, deadline: float) -> None:
        rng = random.Random(self.seed * 1_000_003 + worker_id + 17)
        self.receipts_dir.mkdir(parents=True, exist_ok=True)
        receipt_path = self.receipts_dir / f"worker-{os_getpid()}-{worker_id}.jsonl"
        counter = 0
        with receipt_path.open("a", encoding="utf-8", buffering=1) as receipts:
            while time.monotonic() < deadline:
                operation_is_read = rng.random() < self.read_ratio
                request_id = f"{self.seed}-{worker_id}-{counter}-{uuid.uuid4().hex[:8]}"
                try:
                    if operation_is_read:
                        account_id = rng.randint(1, self.account_count)
                        started = time.monotonic()
                        balance = self.database.read_account(account_id)
                        latency_ms = (time.monotonic() - started) * 1000.0
                        if balance is None:
                            raise RuntimeError(f"account {account_id} missing")
                        if counter % 25 == 0:
                            total = self.database.total_balance()
                            expected = self.account_count * self.initial_balance
                            if total != expected:
                                with self._lock:
                                    self.invariant_violations += 1
                        with self._lock:
                            self.successful_reads += 1
                            self.read_latency_ms.append(latency_ms)
                            self.read_times.append(time.monotonic())
                    else:
                        from_id = rng.randint(1, self.account_count)
                        to_id = rng.randint(1, self.account_count - 1)
                        if to_id >= from_id:
                            to_id += 1
                        amount = rng.randint(1, 5)
                        started = time.monotonic()
                        seq = self.database.transfer(
                            from_id,
                            to_id,
                            amount,
                            request_id=request_id,
                            worker_id=f"w{worker_id}",
                        )
                        latency_ms = (time.monotonic() - started) * 1000.0
                        receipt = {
                            "seq": seq,
                            "request_id": request_id,
                            "worker": worker_id,
                            "from": from_id,
                            "to": to_id,
                            "amount": amount,
                        }
                        receipts.write(json.dumps(receipt, sort_keys=True) + "\n")
                        with self._lock:
                            self.committed_writes += 1
                            self.receipt_count += 1
                            self.write_latency_ms.append(latency_ms)
                            self.write_times.append(time.monotonic())
                    counter += 1
                except Exception as exc:  # noqa: BLE001 - counted as SLO failure
                    self._record_error(
                        "read" if operation_is_read else "write", exc, worker_id
                    )
                    time.sleep(0.01)

    def start(self) -> "WorkloadRunner":
        self.started_at = time.monotonic()
        self._deadline = self.started_at + self.duration_seconds
        for worker_id in range(self.workers):
            thread = threading.Thread(
                target=self._worker,
                args=(worker_id, self._deadline),
                name=f"tsr-workload-{worker_id}",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)
        return self

    def wait(self) -> Dict[str, Any]:
        for thread in self._threads:
            thread.join()
        self.finished_at = time.monotonic()
        return self.build_report()

    def run(self) -> Dict[str, Any]:
        self.start()
        return self.wait()

    def tps_between(self, start_monotonic: float, end_monotonic: float) -> float:
        if end_monotonic <= start_monotonic:
            return 0.0
        count = sum(
            1 for timestamp in self.write_times
            if start_monotonic <= timestamp <= end_monotonic
        )
        return count / (end_monotonic - start_monotonic)

    def build_report(self) -> Dict[str, Any]:
        elapsed = max(self.finished_at - self.started_at, 1e-9)
        report = {
            "root": str(self.root),
            "duration_seconds": round(elapsed, 6),
            "configured_duration_seconds": self.duration_seconds,
            "workers": self.workers,
            "committed_writes": self.committed_writes,
            "successful_reads": self.successful_reads,
            "query_errors": self.query_errors,
            "write_errors": self.write_errors,
            "invariant_violations": self.invariant_violations,
            "first_error": self.first_error,
            "write_tps": round(self.committed_writes / elapsed, 3),
            "read_qps": round(self.successful_reads / elapsed, 3),
            "write_latency_ms": {
                "p50": percentile(self.write_latency_ms, 50),
                "p95": percentile(self.write_latency_ms, 95),
                "p99": percentile(self.write_latency_ms, 99),
                "max": percentile(self.write_latency_ms, 100),
                "count": len(self.write_latency_ms),
            },
            "read_latency_ms": {
                "p50": percentile(self.read_latency_ms, 50),
                "p95": percentile(self.read_latency_ms, 95),
                "p99": percentile(self.read_latency_ms, 99),
                "max": percentile(self.read_latency_ms, 100),
                "count": len(self.read_latency_ms),
            },
            "latest_sequence": self.database.latest_sequence(),
            "total_balance": self.database.total_balance(),
            "ok": (
                self.query_errors == 0
                and self.write_errors == 0
                and self.invariant_violations == 0
                and self.committed_writes > 0
            ),
        }
        if self.report_path is not None:
            atomic_write_json(self.report_path, report)
        return report


def os_getpid() -> int:
    import os

    return os.getpid()
