"""Filesystem helpers: atomic JSON, throttled real copies and access locks."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional

from .errors import LockTimeoutError


def fsync_directory(path: object) -> None:
    directory = Path(path)
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(str(directory), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path: object, data: bytes, fsync_file: bool = True) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.parent / (
        f".{target.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
    )
    try:
        with temporary.open("wb") as handle:
            handle.write(data)
            handle.flush()
            if fsync_file:
                os.fsync(handle.fileno())
        os.replace(temporary, target)
        fsync_directory(target.parent)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise
    return target


def atomic_write_json(path: object, value: object) -> Path:
    data = json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True).encode(
        "utf-8"
    )
    return atomic_write_bytes(path, data)


def read_json(path: object, default: Optional[object] = None) -> object:
    target = Path(path)
    if not target.exists():
        if default is not None:
            return default
        raise FileNotFoundError(str(target))
    return json.loads(target.read_text(encoding="utf-8"))


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S.%f", time.gmtime()) + "Z"


@dataclass
class CopyResult:
    relative_path: str
    size: int
    sha256: str
    duration_seconds: float
    bytes_per_second: float


def _throttle(chunk_size: int, bytes_copied: int, started: float,
              rate_bps: int) -> None:
    if rate_bps <= 0:
        return
    expected_elapsed = bytes_copied / float(rate_bps)
    actual_elapsed = time.monotonic() - started
    remaining = expected_elapsed - actual_elapsed
    if remaining > 0:
        time.sleep(min(remaining, 0.25))


def copy_file(
    source: object,
    destination: object,
    chunk_size: int = 1024 * 1024,
    rate_bps: int = 0,
    progress: Optional[Callable[[int, int], None]] = None,
    crash_callback: Optional[Callable[[int], None]] = None,
) -> CopyResult:
    """Copy a real file with checksum, fsync and optional throughput cap.

    The destination is published through a temporary file and rename.  The
    rate cap is a test/acceptance pacing control; with ``rate_bps=0`` the
    copy uses the host's real filesystem throughput.
    """
    source_path = Path(source)
    destination_path = Path(destination)
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination_path.with_name(
        f".{destination_path.name}.copy.{os.getpid()}.{uuid.uuid4().hex[:8]}"
    )
    digest = hashlib.sha256()
    started = time.monotonic()
    copied = 0
    try:
        with source_path.open("rb") as src, temporary.open("wb") as dst:
            while True:
                chunk = src.read(chunk_size)
                if not chunk:
                    break
                digest.update(chunk)
                dst.write(chunk)
                copied += len(chunk)
                if progress is not None:
                    progress(copied, copied)
                if crash_callback is not None:
                    crash_callback(copied)
                _throttle(len(chunk), copied, started, rate_bps)
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(temporary, destination_path)
        fsync_directory(destination_path.parent)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise
    duration = max(time.monotonic() - started, 1e-9)
    return CopyResult(
        relative_path=destination_path.name,
        size=copied,
        sha256=digest.hexdigest(),
        duration_seconds=duration,
        bytes_per_second=copied / duration,
    )


IGNORED_NAMES = {"__pycache__"}
IGNORED_SUFFIXES = (".tmp", ".copy", ".pyc", ".lock")


def is_copy_ignored(path: Path) -> bool:
    if any(part in IGNORED_NAMES for part in path.parts):
        return True
    name = path.name
    return name.endswith(IGNORED_SUFFIXES) or name.startswith(".")


def iter_data_files(root: object) -> List[Path]:
    root_path = Path(root)
    files = [
        path for path in root_path.rglob("*")
        if path.is_file() and not is_copy_ignored(path.relative_to(root_path))
    ]
    return sorted(files, key=lambda item: item.as_posix())


def copy_tree(
    source: object,
    destination: object,
    rate_bps: int = 0,
    progress: Optional[Callable[[str, int], None]] = None,
    crash_hook: Optional[Callable[[str, int], None]] = None,
) -> List[Dict[str, object]]:
    source_root = Path(source)
    destination_root = Path(destination)
    destination_root.mkdir(parents=True, exist_ok=True)
    manifest: List[Dict[str, object]] = []
    for source_file in iter_data_files(source_root):
        relative = source_file.relative_to(source_root)
        target_file = destination_root / relative
        result = copy_file(
            source_file,
            target_file,
            rate_bps=rate_bps,
            progress=lambda copied, _total, rel=relative.as_posix():
            progress(rel, copied) if progress else None,
            crash_callback=(
                lambda copied, rel=relative.as_posix(): crash_hook(rel, copied)
                if crash_hook else None
            ),
        )
        manifest.append(
            {
                "path": relative.as_posix(),
                "size": result.size,
                "sha256": result.sha256,
                "duration_seconds": round(result.duration_seconds, 6),
                "bytes_per_second": round(result.bytes_per_second, 3),
            }
        )
        if progress is not None:
            progress(relative.as_posix(), result.size)
    return manifest


def remove_tree(path: object) -> None:
    target = Path(path)
    if target.exists():
        shutil.rmtree(target)


def move_path(source: object, destination: object) -> None:
    src = Path(source)
    dst = Path(destination)
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(src), str(dst))


class FileLock:
    """Shared/exclusive flock barrier used by database and migration processes."""

    def __init__(self, path: object, exclusive: bool = False,
                 timeout_seconds: float = 60.0) -> None:
        self.path = Path(path)
        self.exclusive = exclusive
        self.timeout_seconds = timeout_seconds
        self._fd: Optional[int] = None

    def __enter__(self) -> "FileLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(str(self.path), os.O_RDWR | os.O_CREAT, 0o644)
        flag = fcntl.LOCK_EX if self.exclusive else fcntl.LOCK_SH
        deadline = time.monotonic() + self.timeout_seconds
        while True:
            try:
                fcntl.flock(self._fd, flag | fcntl.LOCK_NB)
                return self
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise LockTimeoutError(
                        f"timed out waiting for {'exclusive' if self.exclusive else 'shared'} "
                        f"lock {self.path}"
                    )
                time.sleep(0.002)

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None


@contextmanager
def shared_access_lock(path: object, timeout_seconds: float = 60.0) -> Iterator[None]:
    with FileLock(path, exclusive=False, timeout_seconds=timeout_seconds):
        yield


@contextmanager
def exclusive_access_lock(path: object, timeout_seconds: float = 60.0) -> Iterator[None]:
    with FileLock(path, exclusive=True, timeout_seconds=timeout_seconds):
        yield
