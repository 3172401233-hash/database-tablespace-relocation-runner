import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from tablespace_relocation.framing import (
    FrameParser,
    append_record,
    encode_record,
    read_records,
)
from tablespace_relocation.fsutil import atomic_write_json, copy_file
from tablespace_relocation.gate import AccessGate


class FrameTests(unittest.TestCase):
    def test_encode_parse_round_trip_with_unicode(self):
        payload = {"seq": 7, "note": "表空间迁移", "values": [1, 2, 3]}
        frame = encode_record(7, payload)
        parser = FrameParser()
        records = parser.feed(frame)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].lsn, 7)
        self.assertEqual(records[0].payload, payload)
        self.assertEqual(parser.pending_bytes, 0)

    def test_partial_frame_is_buffered_until_complete(self):
        frame = encode_record(1, {"ok": True})
        parser = FrameParser()
        self.assertEqual(parser.feed(frame[:10]), [])
        self.assertEqual(parser.pending_bytes, 10)
        records = parser.feed(frame[10:])
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].payload["ok"], True)

    def test_corrupt_crc_is_rejected(self):
        frame = bytearray(encode_record(1, {"ok": True}))
        frame[-1] ^= 0xFF
        parser = FrameParser()
        with self.assertRaises(Exception):
            parser.feed(bytes(frame))

    def test_append_and_read_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            wal = Path(tmp) / "wal.log"
            for seq in range(5):
                append_record(wal, encode_record(seq + 1, {"seq": seq + 1}))
            records = read_records(wal)
            self.assertEqual([record.lsn for record in records], [1, 2, 3, 4, 5])


class FileAndGateTests(unittest.TestCase):
    def test_copy_file_preserves_bytes_and_checksum(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source.bin"
            data = bytes((index * 17) % 256 for index in range(2 * 1024 * 1024))
            source.write_bytes(data)
            result = copy_file(source, root / "dest.bin", chunk_size=64 * 1024)
            self.assertEqual(result.size, len(data))
            self.assertEqual(result.sha256, hashlib.sha256(data).hexdigest())
            self.assertEqual((root / "dest.bin").read_bytes(), data)

    def test_atomic_json_and_gate_transition(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "state.json"
            atomic_write_json(path, {"state": "open"})
            self.assertEqual(json.loads(path.read_text())["state"], "open")
            gate = AccessGate(root, "main")
            gate.drain("migration-1", 1)
            self.assertEqual(gate.read()["state"], "draining")
            gate.open(2, "tablespaces/main-new")
            self.assertEqual(gate.read()["state"], "open")
            self.assertEqual(gate.read()["generation"], 2)


if __name__ == "__main__":
    unittest.main()
