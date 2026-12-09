"""Durable online tablespace relocation state machine.

Safety order
------------
1. Copy the live tablespace files into a staging path while the old catalog
   pointer remains unchanged.
2. Tail and replay the appended WAL until the target is caught up.
3. Acquire an exclusive access barrier.  Every database query and write takes
   a shared lock on the same lock file, so the barrier drains in-flight
   operations and blocks new ones without returning errors.
4. Copy the final WAL tail and compare replayed source/target state.
5. Persist ``committing`` journal state, atomically replace ``catalog.json``
   to the verified target, then persist ``completed``.
6. Release the barrier.  Waiters re-read the catalog and use the new path.

The old path is never deleted by the migration itself.  A separate cleanup step
runs only after the catalog points at the target and target verification has
passed.  A crash before catalog commit is recovered to the old sole path; a
crash after catalog commit is recovered forward to the new sole path.
"""

from __future__ import annotations

import hashlib
import os
import signal
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from .catalog import (
    STATE_CATCHING_UP,
    STATE_COMPLETED,
    STATE_COPYING,
    STATE_CUTOVER,
    STATE_FAILED,
    STATE_PLANNED,
    STATE_COMMITTING,
    STATE_CLEANING,
    STATE_ROLLED_BACK,
    CatalogStore,
    JournalStore,
)
from .engine import WalReplica
from .errors import MigrationSafetyError
from .gate import AccessGate
from .fsutil import (
    atomic_write_json,
    copy_tree,
    exclusive_access_lock,
    iter_data_files,
    remove_tree,
)

CRASH_POINTS = {
    "copy_start",
    "copy_half",
    "copy_done",
    "wal_catchup",
    "barrier_lock",
    "catalog_commit",
    "journal_complete",
    "cleanup_start",
}


def _percentile(values: List[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round((percentile / 100.0) * (len(ordered) - 1))))
    return ordered[index]


def hash_file(path: object, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def verify_tablespace(path: object) -> Dict[str, Any]:
    ts_path = Path(path)
    required = ["meta.json", "wal.log", "heap/accounts.heap"]
    missing = [name for name in required if not (ts_path / name).exists()]
    if missing:
        from .errors import TablespaceMissingError

        raise TablespaceMissingError(
            f"tablespace {ts_path} is missing required files: {missing}"
        )
    if (ts_path / "heap" / "accounts.heap").stat().st_size <= 0:
        raise MigrationSafetyError(f"heap file is empty: {ts_path}")
    replica = WalReplica(ts_path)
    state = replica.state
    return {
        "ok": True,
        "path": str(ts_path),
        "accounts": len(state.accounts),
        "transactions": len(state.transactions),
        "last_sequence": state.next_seq - 1,
        "checksum": state.checksum(),
        "partial_wal_tail_bytes": replica.parser.pending_bytes if replica.parser else 0,
    }


def verify_root(root: object, tablespace_id: str = "main") -> Dict[str, Any]:
    catalog_store = CatalogStore(root)
    active_path, entry = catalog_store.location(tablespace_id)
    verification = verify_tablespace(active_path)
    verification["catalog_generation"] = int(entry.get("generation", 1))
    verification["catalog_path"] = entry["path"]
    return verification


def _resolve_under_root(root: Path, raw_path: str) -> Path:
    path = Path(raw_path)
    return path if path.is_absolute() else (root / path)


def rollback_journal(root: object, journal: Dict[str, Any],
                     reason: str, discard_target: bool = True) -> Dict[str, Any]:
    root_path = Path(root)
    store = JournalStore(root_path)
    catalog = CatalogStore(root_path)
    tablespace_id = str(journal["tablespace_id"])
    active_path, active_entry = catalog.location(tablespace_id)
    source_path = _resolve_under_root(root_path, str(journal["source_path"])).resolve()
    target_path = _resolve_under_root(root_path, str(journal["target_path"])).resolve()

    if active_path.resolve() == target_path:
        raise MigrationSafetyError(
            "refusing rollback: catalog already points at the migration target"
        )
    if active_path.resolve() != source_path:
        raise MigrationSafetyError(
            f"catalog active path {active_path} is neither source {source_path} "
            "nor target; manual reconciliation required"
        )

    source_verification = verify_tablespace(source_path)
    removed_target = False
    if discard_target and target_path.exists() and target_path != source_path:
        remove_tree(target_path)
        removed_target = True

    updated = store.update(
        state=STATE_ROLLED_BACK,
        phase="rolled_back",
        error=reason,
        rolled_back_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        rollback={"removed_target": removed_target, "active_path": str(source_path)},
    )
    AccessGate(root_path, tablespace_id).open(
        int(active_entry.get("generation", 1)), str(active_path)
    )
    return {
        "action": "rolled_back_to_source",
        "state": updated["state"],
        "active_path": str(source_path),
        "removed_target": removed_target,
        "source_verification": source_verification,
    }


def recover_root(root: object, resume: bool = False,
                 tablespace_id: str = "main") -> Dict[str, Any]:
    """Recover an interrupted migration to exactly one catalog-valid path."""
    root_path = Path(root)
    store = JournalStore(root_path)
    journal = store.load()
    if journal is None:
        verification = verify_root(root_path, tablespace_id)
        AccessGate(root_path, tablespace_id).open()
        return {"action": "no_journal", "state": "idle", "verification": verification}

    tablespace_id = str(journal.get("tablespace_id") or tablespace_id)
    catalog_store = CatalogStore(root_path)
    active_path, entry = catalog_store.location(tablespace_id)
    target_path = _resolve_under_root(root_path, str(journal["target_path"])).resolve()
    source_path = _resolve_under_root(root_path, str(journal["source_path"])).resolve()
    commit_visible = active_path.resolve() == target_path
    catalog_after = journal.get("catalog_after") or {}
    if not commit_visible and catalog_after.get("generation"):
        commit_visible = int(entry.get("generation", 1)) >= int(
            catalog_after["generation"]
        )

    if journal.get("state") == STATE_COMPLETED and not journal.get("old_cleanup_started"):
        verification = verify_tablespace(active_path)
        AccessGate(root_path, tablespace_id).open(
            int(entry.get("generation", 1)), str(active_path)
        )
        return {
            "action": "already_completed",
            "state": STATE_COMPLETED,
            "active_path": str(active_path),
            "verification": verification,
        }

    if commit_visible or journal.get("state") in {
        STATE_COMMITTING,
        STATE_CLEANING,
    }:
        verification = verify_tablespace(active_path)
        changes: Dict[str, Any] = {
            "state": STATE_COMPLETED,
            "phase": "recovered_forward",
            "error": None,
            "recovered_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        if journal.get("old_cleanup_started") and active_path.resolve() == target_path:
            old_path = source_path
            if old_path.exists() and old_path != active_path:
                remove_tree(old_path)
            changes["old_cleaned"] = True
            changes["phase"] = "old_path_cleaned_after_crash"
        store.update(**changes)
        AccessGate(root_path, tablespace_id).open(
            int(entry.get("generation", 1)), str(active_path)
        )
        return {
            "action": "finalized_commit",
            "state": STATE_COMPLETED,
            "active_path": str(active_path),
            "verification": verification,
            "resume_requested": resume,
        }

    if resume:
        AccessGate(root_path, tablespace_id).open(
            int(entry.get("generation", 1)), str(active_path)
        )
        return {
            "action": "resume_not_supported_in_recovery",
            "state": journal.get("state"),
            "active_path": str(active_path),
            "message": "run migrate again after recovery; the old path is authoritative",
        }
    rollback = rollback_journal(
        root_path, journal, "process interrupted before catalog commit"
    )
    return {
        "action": rollback["action"],
        "state": STATE_ROLLED_BACK,
        "active_path": rollback["active_path"],
        "rollback": rollback,
    }


def cleanup_old(root: object, crash_at: Optional[str] = None) -> Dict[str, Any]:
    """Delete the previous tablespace only after the new path is verified."""
    root_path = Path(root)
    store = JournalStore(root_path)
    journal = store.load()
    if journal is None:
        raise MigrationSafetyError("cannot clean old path without a migration journal")
    if journal.get("old_cleaned"):
        return {"action": "already_cleaned", "old_path": journal["source_path"]}
    if journal.get("state") != STATE_COMPLETED:
        raise MigrationSafetyError(
            f"refusing cleanup in journal state {journal.get('state')}"
        )
    tablespace_id = str(journal["tablespace_id"])
    active_path, active_entry = CatalogStore(root_path).location(tablespace_id)
    target_path = _resolve_under_root(root_path, str(journal["target_path"])).resolve()
    old_path = _resolve_under_root(root_path, str(journal["source_path"])).resolve()
    if active_path.resolve() != target_path:
        raise MigrationSafetyError("catalog does not point at the migrated target")
    verify_tablespace(active_path)
    if old_path == active_path:
        raise MigrationSafetyError("old and active paths are identical")

    store.update(
        state=STATE_CLEANING,
        phase="cleanup_old",
        old_cleanup_started=True,
        cleanup_started_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )
    gate = AccessGate(root_path, tablespace_id)
    gate.drain(
        str(journal.get("migration_id", "cleanup")),
        int(active_entry.get("generation", 1)),
        reason="cleanup_old",
    )
    if crash_at == "cleanup_start":
        sys.stdout.flush()
        sys.stderr.flush()
        os.kill(os.getpid(), signal.SIGKILL)

    if old_path.exists():
        with exclusive_access_lock(
            root_path / "locks" / f"{tablespace_id}.access.lock",
            timeout_seconds=60.0,
        ):
            remove_tree(old_path)
    updated = store.update(
        state=STATE_COMPLETED,
        phase="old_path_cleaned",
        old_cleaned=True,
        old_cleaned_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )
    gate.open(int(active_entry.get("generation", 1)), str(active_path))
    return {
        "action": "old_path_removed",
        "old_path": str(old_path),
        "active_path": str(active_path),
        "journal_state": updated["state"],
    }


class MigrationRunner:
    def __init__(
        self,
        root: object,
        tablespace_id: str = "main",
        target_path: Optional[object] = None,
        rate_mbps: float = 0.0,
        poll_interval_seconds: float = 0.005,
        catchup_timeout_seconds: float = 20.0,
        access_timeout_seconds: float = 60.0,
        crash_at: Optional[str] = None,
        fault_at: Optional[str] = None,
        progress_callback: Optional[Any] = None,
    ) -> None:
        self.root = Path(root)
        self.tablespace_id = tablespace_id
        self.migration_id = uuid.uuid4().hex[:12]
        if target_path is None:
            self.target = (
                self.root / "tablespaces"
                / f"{tablespace_id}__relocated-{self.migration_id[:8]}"
            )
        else:
            target = Path(target_path)
            self.target = target if target.is_absolute() else self.root / target
        self.rate_bps = int(max(0.0, rate_mbps) * 1024 * 1024)
        self.poll_interval_seconds = poll_interval_seconds
        self.catchup_timeout_seconds = catchup_timeout_seconds
        self.access_timeout_seconds = access_timeout_seconds
        self.crash_at = crash_at
        self.fault_at = fault_at
        self.progress_callback = progress_callback
        self.store = JournalStore(self.root)
        self.catalog_store = CatalogStore(self.root)
        self.access_lock_path = self.root / "locks" / f"{tablespace_id}.access.lock"
        self.gate = AccessGate(self.root, tablespace_id)
        self.events: List[Dict[str, Any]] = []
        self.last_report: Optional[Dict[str, Any]] = None

    def _emit(self, phase: str, **details: Any) -> None:
        event = {"monotonic": time.monotonic(), "phase": phase, **details}
        self.events.append(event)
        if self.progress_callback is not None:
            self.progress_callback(event)

    def _crash_point(self, point: str) -> None:
        if self.crash_at == point:
            self._emit("crash", point=point)
            sys.stdout.flush()
            sys.stderr.flush()
            os.kill(os.getpid(), signal.SIGKILL)

    def _fault_point(self, point: str) -> None:
        if self.fault_at == point:
            from .errors import InjectedFault

            raise InjectedFault(f"injected fault at {point}")

    def _catalog_target_string(self) -> str:
        try:
            return self.target.resolve().relative_to(self.root.resolve()).as_posix()
        except ValueError:
            return str(self.target.resolve())

    def _update_journal(self, **changes: Any) -> Dict[str, Any]:
        journal = self.store.load()
        if journal is None:
            raise MigrationSafetyError("journal disappeared during migration")
        journal.update(changes)
        return self.store.save(journal)

    def _read_wal_from(self, wal_path: Path, offset: int) -> bytes:
        with wal_path.open("rb") as handle:
            handle.seek(offset)
            return handle.read(1024 * 1024)

    def _sync_wal_tail(self, source_wal: Path, target_wal: Path,
                       replica: WalReplica, offset: int,
                       lag_samples: List[float]) -> int:
        data = self._read_wal_from(source_wal, offset)
        if not data:
            return offset
        with target_wal.open("ab") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        records = replica.feed_bytes(data)
        lag_samples.extend(
            replica.tail_lag_samples(records, time.monotonic())
        )
        return offset + len(data)

    def _lag_stats(self, samples: List[float]) -> Dict[str, float]:
        return {
            "samples": len(samples),
            "max_seconds": round(max(samples) if samples else 0.0, 6),
            "p50_seconds": round(_percentile(samples, 50), 6),
            "p95_seconds": round(_percentile(samples, 95), 6),
            "p99_seconds": round(_percentile(samples, 99), 6),
            "threshold_seconds": 5.0,
        }

    def run(self) -> Dict[str, Any]:
        started_monotonic = time.monotonic()
        started_wall = time.time()
        catalog = self.catalog_store.load()
        entry = catalog["tablespaces"][self.tablespace_id]
        source_raw = str(entry["path"])
        source_path = _resolve_under_root(self.root, source_raw).resolve()
        if not source_path.exists():
            raise MigrationSafetyError(f"source tablespace does not exist: {source_path}")
        target_catalog_path = self._catalog_target_string()
        self.target.mkdir(parents=True, exist_ok=True)
        journal = self.store.create(
            self.migration_id,
            self.tablespace_id,
            source_raw,
            target_catalog_path,
        )
        journal["catalog_before"] = {
            "generation": int(entry.get("generation", 1)),
            "path": source_raw,
        }
        self.store.save(journal)
        self._emit("planned", source=str(source_path), target=str(self.target))
        self._crash_point("copy_start")

        copy_metrics: Dict[str, Any] = {}
        lag_samples: List[float] = []
        committed_to_catalog = False
        try:
            self._update_journal(state=STATE_COPYING, phase="copy_base")
            copy_started = time.monotonic()
            source_root = source_path

            def copy_crash_hook(relative: str, copied: int) -> None:
                if self.crash_at == "copy_half" and relative.endswith("accounts.heap"):
                    total = (source_root / relative).stat().st_size
                    if copied >= max(1, total // 2):
                        self._crash_point("copy_half")

            manifest = copy_tree(
                source_path,
                self.target,
                rate_bps=self.rate_bps,
                crash_hook=copy_crash_hook,
            )
            atomic_write_json(self.target / "copy-manifest.json", manifest)
            copy_duration = max(time.monotonic() - copy_started, 1e-9)
            copy_bytes = sum(int(item["size"]) for item in manifest)
            copy_metrics = {
                "files": len(manifest),
                "bytes": copy_bytes,
                "duration_seconds": round(copy_duration, 6),
                "bytes_per_second": round(copy_bytes / copy_duration, 3),
                "rate_limit_mbps": self.rate_bps / (1024 * 1024),
            }
            self._update_journal(
                state=STATE_COPYING,
                phase="copy_done",
                copy_manifest=manifest,
                metrics={"copy": copy_metrics},
            )
            self._emit("copy_done", **copy_metrics)
            self._crash_point("copy_done")
            self._fault_point("copy_done")

            self._update_journal(state=STATE_CATCHING_UP, phase="wal_tail")
            source_wal = source_path / "wal.log"
            target_wal = self.target / "wal.log"
            if not source_wal.exists() or not target_wal.exists():
                raise MigrationSafetyError("WAL file missing after base copy")
            replica = WalReplica(self.target)
            offset = target_wal.stat().st_size
            catchup_deadline = time.monotonic() + self.catchup_timeout_seconds
            while True:
                offset = self._sync_wal_tail(
                    source_wal, target_wal, replica, offset, lag_samples
                )
                source_size = source_wal.stat().st_size
                pending = replica.parser.pending_bytes if replica.parser else 0
                if offset >= source_size and pending == 0:
                    break
                if time.monotonic() >= catchup_deadline:
                    raise MigrationSafetyError("initial WAL catch-up timed out")
                time.sleep(self.poll_interval_seconds)
            wal_stats = self._lag_stats(lag_samples)
            self._update_journal(
                state=STATE_CATCHING_UP,
                phase="wal_caught_up",
                wal={
                    "copied_offset": offset,
                    "applied_seq": replica.state.next_seq - 1,
                },
                metrics={"copy": copy_metrics, "wal_lag": wal_stats},
            )
            self._emit("wal_caught_up", wal=wal_stats)
            self._crash_point("wal_catchup")
            self._fault_point("wal_catchup")

            cutover_generation = int(entry.get("generation", 1))
            self._update_journal(state=STATE_CUTOVER, phase="gate_drain")
            self.gate.drain(self.migration_id, cutover_generation, reason="cutover")
            self._emit("gate_draining")
            barrier_started = time.monotonic()
            with exclusive_access_lock(
                self.access_lock_path, self.access_timeout_seconds
            ):
                barrier_wait = time.monotonic() - barrier_started
                self._emit("barrier_acquired", wait_seconds=round(barrier_wait, 6))
                self._crash_point("barrier_lock")
                self._fault_point("barrier_lock")

                # Drain the WAL tail once more while no database operation can
                # hold the shared access lock.
                final_deadline = time.monotonic() + self.catchup_timeout_seconds
                while True:
                    offset = self._sync_wal_tail(
                        source_wal, target_wal, replica, offset, lag_samples
                    )
                    source_size = source_wal.stat().st_size
                    pending = replica.parser.pending_bytes if replica.parser else 0
                    if offset >= source_size and pending == 0:
                        break
                    if time.monotonic() >= final_deadline:
                        raise MigrationSafetyError("final WAL sync timed out")
                    time.sleep(self.poll_interval_seconds)

                source_replica = WalReplica(source_path)
                if source_replica.state.checksum() != replica.state.checksum():
                    raise MigrationSafetyError(
                        "source/target logical state checksum mismatch after WAL replay"
                    )
                for item in manifest:
                    relative = str(item["path"])
                    if relative.endswith("wal.log"):
                        continue
                    target_file = self.target / relative
                    if not target_file.exists():
                        raise MigrationSafetyError(f"copied file missing: {relative}")
                    if hash_file(target_file) != item["sha256"]:
                        raise MigrationSafetyError(f"checksum mismatch for {relative}")
                target_verification = verify_tablespace(self.target)

                catalog_before_generation = cutover_generation
                self._update_journal(
                    state=STATE_COMMITTING,
                    phase="catalog_commit",
                    catalog_after={
                        "generation": catalog_before_generation + 1,
                        "path": target_catalog_path,
                    },
                    metrics={
                        "copy": copy_metrics,
                        "wal_lag": self._lag_stats(lag_samples),
                        "barrier_wait_seconds": round(barrier_wait, 6),
                        "target_verification": target_verification,
                    },
                )
                self.catalog_store.commit_location(
                    self.tablespace_id,
                    target_catalog_path,
                    expected_generation=catalog_before_generation,
                )
                committed_to_catalog = True
                self._emit("catalog_committed", path=target_catalog_path)
                self._crash_point("catalog_commit")

                final_wal_stats = self._lag_stats(lag_samples)
                report = {
                    "success": True,
                    "migration_id": self.migration_id,
                    "state": STATE_COMPLETED,
                    "root": str(self.root),
                    "tablespace_id": self.tablespace_id,
                    "source_path": str(source_path),
                    "target_path": str(self.target),
                    "catalog_path": target_catalog_path,
                    "started_wall": started_wall,
                    "finished_wall": time.time(),
                    "duration_seconds": round(time.monotonic() - started_monotonic, 6),
                    "copy": copy_metrics,
                    "wal_lag": final_wal_stats,
                    "barrier_wait_seconds": round(barrier_wait, 6),
                    "verified_transactions": target_verification["transactions"],
                    "verified_accounts": target_verification["accounts"],
                    "target_checksum": target_verification["checksum"],
                    "events": self.events,
                }
                self._update_journal(
                    state=STATE_COMPLETED,
                    phase="completed",
                    catalog_after={
                        "generation": catalog_before_generation + 1,
                        "path": target_catalog_path,
                    },
                    metrics=report,
                    completed_at=time.strftime(
                        "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
                    ),
                )
                self.gate.open(
                    catalog_before_generation + 1, target_catalog_path
                )
                self._emit("completed", duration=report["duration_seconds"])
                self._crash_point("journal_complete")
                self.last_report = report
                return report
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            if committed_to_catalog:
                self._update_journal(
                    state=STATE_COMMITTING,
                    phase="post_commit_error",
                    error=f"{type(exc).__name__}: {exc}",
                )
                raise
            rollback_info = rollback_journal(
                self.root,
                self.store.load() or journal,
                f"{type(exc).__name__}: {exc}",
            )
            report = {
                "success": False,
                "migration_id": self.migration_id,
                "state": STATE_ROLLED_BACK,
                "error": f"{type(exc).__name__}: {exc}",
                "rollback": rollback_info,
                "events": self.events,
            }
            self.last_report = report
            self._emit("rolled_back", error=report["error"])
            return report
