"""Length-prefixed, CRC-protected WAL frames.

The frame layout is deliberately small and dependency-free.  A frame is:

    magic(4) version(1) type(1) flags(1) lsn(8) payload_len(4) crc32(4)
    payload(payload_len)

The CRC covers the JSON payload only.  A parser can consume a partial tail
without treating it as corruption; checksum or magic errors are hard errors
because they indicate a damaged or non-WAL file.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass
from typing import Dict, Iterator, List, Optional

from .errors import WalCorruptError

MAGIC = b"TSWR"
VERSION = 1
HEADER_STRUCT = struct.Struct(">4sBBBQII")
HEADER_SIZE = HEADER_STRUCT.size
MAX_PAYLOAD_SIZE = 64 * 1024 * 1024

RECORD_COMMIT = 1
RECORD_BARRIER = 2
RECORD_GENESIS = 3


@dataclass(frozen=True)
class Record:
    lsn: int
    record_type: int
    payload: Dict[str, object]


def encode_record(lsn: int, payload: Dict[str, object],
                  record_type: int = RECORD_COMMIT) -> bytes:
    body = json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    if len(body) > MAX_PAYLOAD_SIZE:
        raise ValueError("WAL payload is too large")
    crc = zlib.crc32(body) & 0xFFFFFFFF
    header = HEADER_STRUCT.pack(
        MAGIC, VERSION, record_type, 0, int(lsn), len(body), crc
    )
    return header + body


def append_record(path: object, record: bytes) -> None:
    """Append one complete frame, fsync it, and coordinate processes via flock."""
    import fcntl
    from pathlib import Path

    wal_path = Path(path)
    wal_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(wal_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        view = memoryview(record)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short WAL write")
            view = view[written:]
        os.fsync(fd)
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


class FrameParser:
    """Incrementally parse frames from arbitrary byte chunks."""

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> List[Record]:
        self._buffer.extend(data)
        records: List[Record] = []
        while True:
            if len(self._buffer) < HEADER_SIZE:
                break
            (magic, version, record_type, _flags, lsn, length,
             expected_crc) = HEADER_STRUCT.unpack_from(self._buffer, 0)
            if magic != MAGIC:
                raise WalCorruptError("WAL frame magic mismatch")
            if version != VERSION:
                raise WalCorruptError(f"unsupported WAL version {version}")
            if length > MAX_PAYLOAD_SIZE:
                raise WalCorruptError(f"WAL payload length {length} too large")
            frame_end = HEADER_SIZE + length
            if len(self._buffer) < frame_end:
                break
            body = bytes(self._buffer[HEADER_SIZE:frame_end])
            actual_crc = zlib.crc32(body) & 0xFFFFFFFF
            if actual_crc != expected_crc:
                raise WalCorruptError("WAL payload CRC mismatch")
            payload = json.loads(body.decode("utf-8"))
            records.append(Record(lsn, record_type, payload))
            del self._buffer[:frame_end]
        return records

    @property
    def pending_bytes(self) -> int:
        return len(self._buffer)


def iter_records(path: object, chunk_size: int = 1024 * 1024) -> Iterator[Record]:
    from pathlib import Path

    parser = FrameParser()
    with Path(path).open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            yield from parser.feed(chunk)
    if parser.pending_bytes:
        # A crash can leave a partial append at the tail.  It is not a corrupt
        # committed prefix; callers that need a strict barrier can check EOF.
        return


def read_records(path: object) -> List[Record]:
    return list(iter_records(path))
