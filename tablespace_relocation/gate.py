"""Cross-process access gate used around cutover and old-path cleanup.

``flock`` alone can starve an exclusive waiter when shared lockers arrive
continuously.  The gate is an application-level state file: database
operations observe ``draining`` and wait before taking their shared access
lock.  Once existing operations drain, the migration holds the exclusive
lock only for the short catalog commit.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Dict, Optional

from .errors import LockTimeoutError
from .fsutil import atomic_write_json, now_iso, read_json

STATE_OPEN = "open"
STATE_DRAINING = "draining"


class AccessGate:
    def __init__(self, root: object, tablespace_id: str) -> None:
        self.path = Path(root) / "locks" / f"{tablespace_id}.gate.json"
        self._cache: Optional[Dict[str, Any]] = None
        self._mtime_ns: Optional[int] = None

    def read(self) -> Dict[str, Any]:
        try:
            stat = self.path.stat()
        except FileNotFoundError:
            return {"state": STATE_OPEN}
        if self._cache is not None and self._mtime_ns == stat.st_mtime_ns:
            return self._cache
        data = read_json(self.path, default={"state": STATE_OPEN})
        if not isinstance(data, dict):
            data = {"state": STATE_OPEN}
        self._cache = data
        self._mtime_ns = stat.st_mtime_ns
        return data

    def wait_until_open(self, timeout_seconds: float = 60.0,
                        poll_seconds: float = 0.002) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout_seconds
        while True:
            data = self.read()
            if data.get("state") != STATE_DRAINING:
                return data
            if time.monotonic() >= deadline:
                raise LockTimeoutError(
                    f"access gate remained draining for {timeout_seconds}s: {self.path}"
                )
            time.sleep(poll_seconds)

    def drain(self, migration_id: str, generation: int,
              reason: str = "cutover") -> Dict[str, Any]:
        data = {
            "state": STATE_DRAINING,
            "reason": reason,
            "migration_id": migration_id,
            "generation": generation,
            "updated_at": now_iso(),
        }
        atomic_write_json(self.path, data)
        self._cache = data
        self._mtime_ns = self.path.stat().st_mtime_ns
        return data

    def open(self, generation: Optional[int] = None,
             catalog_path: Optional[str] = None) -> Dict[str, Any]:
        data = {
            "state": STATE_OPEN,
            "generation": generation,
            "catalog_path": catalog_path,
            "updated_at": now_iso(),
        }
        atomic_write_json(self.path, data)
        self._cache = data
        self._mtime_ns = self.path.stat().st_mtime_ns
        return data
