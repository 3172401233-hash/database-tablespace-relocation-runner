"""A small real transactional tablespace engine backed by WAL files.

This is the executable database side of the relocation runner.  It uses real
files, ``fsync``, CRC frames, threads and ``flock`` barriers rather than an
in-memory timing model.  The logical schema is an account table plus a WAL of
committed transfers; the immutable ``data/accounts.heap`` file represents the
large table file whose physical copy throughput is exercised.

The same WAL replay code is used by the live engine, the migration target
replica and recovery verification, so a switch cannot validate one model and
run another.
"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .catalog import CatalogStore
from .errors import BusinessError, TablespaceMissingError, WalCorruptError
from .framing import (
    RECORD_GENESIS,
    Record,
    append_record,
    encode_record,
    iter_records,
)
from .fsutil import atomic_write_json, shared_access_lock
from .gate import AccessGate


@dataclass
class ReplicaState:
    accounts: Dict[int, int] = field(default_factory=dict)
    transactions: Dict[int, Dict[str, Any]] = field(default_factory=dict)
    next_seq: int = 1
    genesis_seen: bool = False

    def apply_record(self, record: Record) -> None:
        payload = record.payload
        kind = str(payload.get("kind", "commit"))
        if kind == "genesis" or record.record_type == RECORD_GENESIS:
            accounts = payload.get("accounts", {})
            self.accounts = {int(key): int(value) for key, value in accounts.items()}
            self.next_seq = 1
            self.genesis_seen = True
            return

        seq = int(payload["seq"])
        if seq != self.next_seq:
            raise WalCorruptError(
                f"non-contiguous WAL sequence {seq}, expected {self.next_seq}"
            )
        for mutation in payload.get("mutations", []):
            operation = mutation.get("op")
            if operation == "transfer":
                source_id = int(mutation["from"])
                target_id = int(mutation["to"])
                amount = int(mutation["amount"])
                if source_id not in self.accounts or target_id not in self.accounts:
                    raise WalCorruptError("transfer references unknown account")
                if self.accounts[source_id] < amount:
                    raise WalCorruptError("replayed transfer overdraws account")
                self.accounts[source_id] -= amount
                self.accounts[target_id] += amount
            elif operation == "credit":
                account_id = int(mutation["id"])
                self.accounts[account_id] = (
                    self.accounts.get(account_id, 0) + int(mutation["amount"])
                )
            else:
                raise WalCorruptError(f"unknown WAL mutation {operation!r}")
        self.transactions[seq] = payload
        self.next_seq = seq + 1

    def checksum(self) -> str:
        material = json.dumps(
            {
                "accounts": {str(k): v for k, v in sorted(self.accounts.items())},
                "txn_count": len(self.transactions),
                "last_seq": self.next_seq - 1,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        import hashlib

        return hashlib.sha256(material).hexdigest()


class WalReplica:
    """Replays a tablespace WAL and can continue applying appended bytes."""

    def __init__(self, tablespace_path: object) -> None:
        self.path = Path(tablespace_path)
        self.wal_path = self.path / "wal.log"
        self.state = ReplicaState()
        self._parser: Optional[FrameParser] = None
        self._replay_file()

    @property
    def parser(self) -> Optional["FrameParser"]:
        return self._parser

    def _replay_file(self) -> None:
        from .framing import FrameParser

        self._parser = FrameParser()
        if not self.wal_path.exists():
            return
        with self.wal_path.open("rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                for record in self._parser.feed(chunk):
                    self.state.apply_record(record)

    def feed_bytes(self, data: bytes) -> List[Record]:
        if self._parser is None:
            from .framing import FrameParser

            self._parser = FrameParser()
        records = self._parser.feed(data)
        for record in records:
            self.state.apply_record(record)
        return records

    def tail_lag_samples(self, records: List[Record],
                         apply_monotonic: float) -> List[float]:
        samples: List[float] = []
        for record in records:
            committed_at = record.payload.get("committed_monotonic")
            if committed_at is None:
                continue
            lag = max(0.0, apply_monotonic - float(committed_at))
            samples.append(lag)
        return samples


class TablespaceHandle:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.wal_path = path / "wal.log"
        if not self.wal_path.exists():
            raise TablespaceMissingError(f"WAL missing for tablespace {path}")
        replica = WalReplica(path)
        self.state = replica.state
        self.lock = threading.RLock()


def initialize_tablespace(path: object, tablespace_id: str,
                          account_count: int, initial_balance: int,
                          heap_mb: int) -> None:
    """Create a fresh tablespace directory with a real heap file and WAL."""
    ts_path = Path(path)
    (ts_path / "wal").mkdir(parents=True, exist_ok=True)
    (ts_path / "data").mkdir(parents=True, exist_ok=True)
    (ts_path / "heap").mkdir(parents=True, exist_ok=True)
    meta = {
        "tablespace_id": tablespace_id,
        "format": "tsr-file-tablespace/1",
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "account_count": account_count,
        "initial_balance": initial_balance,
        "heap_file": "heap/accounts.heap",
        "wal_file": "wal.log",
    }
    atomic_write_json(ts_path / "meta.json", meta)

    heap_path = ts_path / "heap" / "accounts.heap"
    pattern = bytes(range(256)) * 4096  # exactly 1 MiB
    with heap_path.open("wb") as handle:
        for _ in range(max(0, heap_mb)):
            handle.write(pattern)
        handle.flush()
        os.fsync(handle.fileno())

    accounts = {str(index): initial_balance for index in range(1, account_count + 1)}
    genesis = {
        "kind": "genesis",
        "tablespace_id": tablespace_id,
        "accounts": accounts,
        "initial_balance": initial_balance,
        "committed_monotonic": time.monotonic(),
        "committed_wall": time.time(),
    }
    append_record(ts_path / "wal.log", encode_record(0, genesis, RECORD_GENESIS))


def initialize_root(root: object, tablespace_id: str = "main",
                    name: str = "primary", account_count: int = 128,
                    initial_balance: int = 100_000, heap_mb: int = 16) -> Path:
    root_path = Path(root)
    root_path.mkdir(parents=True, exist_ok=True)
    (root_path / "locks").mkdir(parents=True, exist_ok=True)
    relative_path = f"tablespaces/{tablespace_id}"
    ts_path = root_path / relative_path
    if (root_path / "catalog.json").exists():
        raise FileExistsError(f"root already initialized: {root_path}")
    initialize_tablespace(
        ts_path,
        tablespace_id,
        account_count=account_count,
        initial_balance=initial_balance,
        heap_mb=heap_mb,
    )
    CatalogStore(root_path).initialize(tablespace_id, name, relative_path)
    return root_path


class TablespaceDatabase:
    """Thread-safe database handle that follows the atomic catalog pointer."""

    def __init__(self, root: object, tablespace_id: str = "main",
                 access_timeout_seconds: float = 60.0) -> None:
        self.root = Path(root)
        self.tablespace_id = tablespace_id
        self.catalog_store = CatalogStore(self.root)
        self.access_lock_path = self.root / "locks" / f"{tablespace_id}.access.lock"
        self.access_gate = AccessGate(self.root, tablespace_id)
        self.access_timeout_seconds = access_timeout_seconds
        self._handle_lock = threading.RLock()
        self._handles: Dict[str, TablespaceHandle] = {}
        self._catalog_cache: Optional[Dict[str, Any]] = None
        self._catalog_mtime_ns: Optional[int] = None

    def catalog(self) -> Dict[str, Any]:
        stat = self.catalog_store.path.stat()
        if (
            self._catalog_cache is not None
            and self._catalog_mtime_ns == stat.st_mtime_ns
        ):
            return self._catalog_cache
        catalog = self.catalog_store.load()
        self._catalog_cache = catalog
        self._catalog_mtime_ns = stat.st_mtime_ns
        return catalog

    def resolve(self) -> Tuple[Path, Dict[str, Any]]:
        catalog = self.catalog()
        try:
            entry = catalog["tablespaces"][self.tablespace_id]
        except KeyError as exc:
            raise TablespaceMissingError(
                f"tablespace {self.tablespace_id!r} absent from catalog"
            ) from exc
        raw_path = str(entry["path"])
        path = Path(raw_path)
        if not path.is_absolute():
            path = self.root / path
        return path.resolve(), entry

    def _handle(self) -> TablespaceHandle:
        path, _entry = self.resolve()
        key = str(path)
        with self._handle_lock:
            handle = self._handles.get(key)
            if handle is None:
                if not path.exists():
                    raise TablespaceMissingError(f"tablespace path does not exist: {path}")
                handle = TablespaceHandle(path)
                self._handles[key] = handle
            return handle

    def _wait_for_gate(self) -> None:
        self.access_gate.wait_until_open(timeout_seconds=self.access_timeout_seconds)

    def transfer(self, from_id: int, to_id: int, amount: int,
                 request_id: str, worker_id: str = "worker") -> int:
        if amount <= 0:
            raise BusinessError("transfer amount must be positive")
        self._wait_for_gate()
        with shared_access_lock(
            self.access_lock_path, self.access_timeout_seconds
        ):
            # Re-resolve after taking the barrier: a cutover may have committed
            # while this operation waited for the shared lock.
            handle = self._handle()
            with handle.lock:
                accounts = handle.state.accounts
                if from_id not in accounts or to_id not in accounts:
                    raise BusinessError("unknown account in transfer")
                if accounts[from_id] < amount:
                    raise BusinessError("insufficient funds")
                seq = handle.state.next_seq
                payload = {
                    "kind": "transfer",
                    "seq": seq,
                    "request_id": request_id,
                    "worker_id": worker_id,
                    "committed_monotonic": time.monotonic(),
                    "committed_wall": time.time(),
                    "mutations": [
                        {"op": "transfer", "from": from_id, "to": to_id,
                         "amount": amount}
                    ],
                }
                append_record(handle.wal_path, encode_record(seq, payload))
                handle.state.apply_record(
                    Record(seq, 1, payload)
                )
                return seq

    def read_account(self, account_id: int) -> Optional[int]:
        self._wait_for_gate()
        with shared_access_lock(
            self.access_lock_path, self.access_timeout_seconds
        ):
            handle = self._handle()
            with handle.lock:
                return handle.state.accounts.get(account_id)

    def total_balance(self) -> int:
        self._wait_for_gate()
        with shared_access_lock(
            self.access_lock_path, self.access_timeout_seconds
        ):
            handle = self._handle()
            with handle.lock:
                return sum(handle.state.accounts.values())

    def account_count(self) -> int:
        self._wait_for_gate()
        with shared_access_lock(
            self.access_lock_path, self.access_timeout_seconds
        ):
            handle = self._handle()
            with handle.lock:
                return len(handle.state.accounts)

    def latest_sequence(self) -> int:
        self._wait_for_gate()
        with shared_access_lock(
            self.access_lock_path, self.access_timeout_seconds
        ):
            handle = self._handle()
            with handle.lock:
                return handle.state.next_seq - 1

    def state_checksum(self) -> str:
        self._wait_for_gate()
        with shared_access_lock(
            self.access_lock_path, self.access_timeout_seconds
        ):
            handle = self._handle()
            with handle.lock:
                return handle.state.checksum()
