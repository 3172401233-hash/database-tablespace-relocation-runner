"""Atomic catalog and migration journal storage.

The catalog is the only mapping from a tablespace name to its active path.
It is replaced atomically with ``rename`` and directory fsync.  A reader
therefore observes either the old complete mapping or the new complete
mapping, never a partially edited path.

The migration journal records the phase and recovery point.  It is separate
from the catalog so a crash can distinguish "before catalog commit" from
"after catalog commit".
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Optional

from .errors import CatalogError
from .fsutil import atomic_write_json, now_iso, read_json

CATALOG_VERSION = 1
JOURNAL_VERSION = 1

STATE_PLANNED = "planned"
STATE_COPYING = "copying"
STATE_CATCHING_UP = "catching_up"
STATE_CUTOVER = "cutover"
STATE_COMMITTING = "committing"
STATE_COMPLETED = "completed"
STATE_CLEANING = "cleaning"
STATE_ROLLED_BACK = "rolled_back"
STATE_FAILED = "failed"

PRE_COMMIT_STATES = {
    STATE_PLANNED,
    STATE_COPYING,
    STATE_CATCHING_UP,
    STATE_CUTOVER,
}


class CatalogStore:
    def __init__(self, root: object, catalog_name: str = "catalog.json") -> None:
        self.root = Path(root)
        self.path = self.root / catalog_name

    def load(self) -> Dict[str, Any]:
        try:
            catalog = read_json(self.path)
        except FileNotFoundError as exc:
            raise CatalogError(f"catalog does not exist: {self.path}") from exc
        if not isinstance(catalog, dict) or catalog.get("version") != CATALOG_VERSION:
            raise CatalogError(f"invalid catalog version or structure: {self.path}")
        tablespaces = catalog.get("tablespaces")
        if not isinstance(tablespaces, dict) or not tablespaces:
            raise CatalogError("catalog has no tablespaces")
        return catalog

    def save(self, catalog: Dict[str, Any]) -> None:
        catalog["version"] = CATALOG_VERSION
        catalog["updated_at"] = now_iso()
        atomic_write_json(self.path, catalog)

    def initialize(self, tablespace_id: str, name: str,
                   relative_path: str) -> Dict[str, Any]:
        catalog = {
            "version": CATALOG_VERSION,
            "active_generation": 1,
            "updated_at": now_iso(),
            "tablespaces": {
                tablespace_id: {
                    "id": tablespace_id,
                    "name": name,
                    "path": relative_path,
                    "generation": 1,
                    "state": "active",
                    "created_at": now_iso(),
                }
            },
        }
        self.save(catalog)
        return catalog

    def location(self, tablespace_id: str) -> tuple[Path, Dict[str, Any]]:
        catalog = self.load()
        try:
            entry = catalog["tablespaces"][tablespace_id]
        except KeyError as exc:
            raise CatalogError(
                f"tablespace {tablespace_id!r} is absent from catalog"
            ) from exc
        raw_path = str(entry["path"])
        path = Path(raw_path)
        if not path.is_absolute():
            path = self.root / path
        return path.resolve(), entry

    def commit_location(self, tablespace_id: str, new_path: str,
                        expected_generation: Optional[int] = None) -> Dict[str, Any]:
        catalog = self.load()
        entry = catalog["tablespaces"][tablespace_id]
        current_generation = int(entry.get("generation", 1))
        if expected_generation is not None and current_generation != expected_generation:
            raise CatalogError(
                f"catalog generation changed: expected {expected_generation}, "
                f"found {current_generation}"
            )
        new_generation = current_generation + 1
        entry.update(
            {
                "path": new_path,
                "generation": new_generation,
                "state": "active",
                "updated_at": now_iso(),
            }
        )
        catalog["active_generation"] = new_generation
        self.save(catalog)
        return catalog


class JournalStore:
    def __init__(self, root: object, journal_name: str = "migration-journal.json") -> None:
        self.root = Path(root)
        self.path = self.root / journal_name

    def load(self) -> Optional[Dict[str, Any]]:
        value = read_json(self.path, default=None)
        if value is None:
            return None
        if not isinstance(value, dict) or value.get("version") != JOURNAL_VERSION:
            raise CatalogError(f"invalid migration journal: {self.path}")
        return value

    def save(self, journal: Dict[str, Any]) -> Dict[str, Any]:
        journal["version"] = JOURNAL_VERSION
        journal["updated_at"] = now_iso()
        atomic_write_json(self.path, journal)
        return journal

    def create(self, migration_id: str, tablespace_id: str,
              source_path: str, target_path: str) -> Dict[str, Any]:
        journal = {
            "version": JOURNAL_VERSION,
            "migration_id": migration_id,
            "tablespace_id": tablespace_id,
            "state": STATE_PLANNED,
            "phase": "planned",
            "source_path": source_path,
            "target_path": target_path,
            "catalog_before": None,
            "catalog_after": None,
            "copy_manifest": [],
            "wal": {"copied_offset": 0, "applied_seq": 0},
            "metrics": {},
            "error": None,
            "created_at": now_iso(),
            "updated_at": now_iso(),
        }
        return self.save(journal)

    def update(self, **changes: Any) -> Dict[str, Any]:
        journal = self.load()
        if journal is None:
            raise CatalogError("migration journal does not exist")
        journal.update(changes)
        return self.save(journal)
