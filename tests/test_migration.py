import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from tablespace_relocation.engine import (
    TablespaceDatabase,
    WalReplica,
    initialize_root,
)
from tablespace_relocation.gate import AccessGate
from tablespace_relocation.migrator import (
    MigrationRunner,
    cleanup_old,
    recover_root,
    verify_root,
)
from tablespace_relocation.workload import WorkloadRunner


class ConcurrentMigrationTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name) / "db"
        initialize_root(self.root, account_count=64, initial_balance=100_000, heap_mb=1)

    def tearDown(self):
        self._temp.cleanup()

    def test_concurrent_workload_migration_verification_and_cleanup(self):
        workload = WorkloadRunner(
            self.root,
            duration_seconds=1.0,
            workers=4,
            account_count=64,
            seed=7,
        )
        workload.start()
        time.sleep(0.1)
        report = MigrationRunner(
            self.root, poll_interval_seconds=0.001
        ).run()
        pressure = workload.wait()

        self.assertTrue(report["success"], report)
        self.assertTrue(pressure["ok"], pressure.get("first_error"))
        self.assertEqual(pressure["query_errors"], 0)
        self.assertEqual(pressure["write_errors"], 0)
        self.assertLessEqual(report["wal_lag"]["p95_seconds"], 5.0)
        self.assertLessEqual(report["wal_lag"]["max_seconds"], 5.0)

        verification = verify_root(self.root)
        self.assertEqual(verification["catalog_path"], report["catalog_path"])
        self.assertEqual(
            verification["transactions"], pressure["committed_writes"]
        )

        replica = WalReplica(Path(verification["path"]))
        receipt_dir = self.root / "reports" / "receipts"
        checked = 0
        for receipt_file in receipt_dir.glob("worker-*.jsonl"):
            for line in receipt_file.read_text().splitlines():
                receipt = json.loads(line)
                transaction = replica.state.transactions[receipt["seq"]]
                self.assertEqual(
                    transaction["request_id"], receipt["request_id"]
                )
                checked += 1
        self.assertGreater(checked, 0)

        database = TablespaceDatabase(self.root)
        balance_before_1 = database.read_account(1)
        balance_before_2 = database.read_account(2)
        seq = database.transfer(1, 2, 3, "post-migration-test", "test")
        self.assertEqual(database.read_account(1), balance_before_1 - 3)
        self.assertEqual(database.read_account(2), balance_before_2 + 3)
        self.assertGreaterEqual(seq, pressure["committed_writes"] + 1)

        cleanup = cleanup_old(self.root)
        self.assertEqual(cleanup["action"], "old_path_removed")
        self.assertFalse(Path(report["source_path"]).exists())
        final = verify_root(self.root)
        self.assertTrue(final["ok"])

    def test_fault_after_copy_rolls_back_to_source(self):
        workload = WorkloadRunner(
            self.root,
            duration_seconds=0.8,
            workers=3,
            account_count=64,
            seed=8,
        )
        workload.start()
        time.sleep(0.05)
        report = MigrationRunner(self.root, fault_at="copy_done").run()
        pressure = workload.wait()

        self.assertFalse(report["success"])
        self.assertEqual(report["state"], "rolled_back")
        self.assertTrue(pressure["ok"], pressure.get("first_error"))

        recovery = recover_root(self.root)
        self.assertEqual(recovery["action"], "rolled_back_to_source")
        verification = verify_root(self.root)
        self.assertEqual(verification["catalog_generation"], 1)
        self.assertEqual(verification["catalog_path"], "tablespaces/main")
        self.assertEqual(list((self.root / "tablespaces").glob("main__relocated-*")), [])

        database = TablespaceDatabase(self.root)
        database.transfer(3, 4, 1, "after-rollback", "test")
        self.assertEqual(database.total_balance(), 64 * 100_000)

    def test_fault_at_barrier_releases_gate_and_rolls_back(self):
        report = MigrationRunner(self.root, fault_at="barrier_lock").run()
        self.assertEqual(report["state"], "rolled_back")
        gate = AccessGate(self.root, "main").read()
        self.assertEqual(gate["state"], "open")
        recovery = recover_root(self.root)
        self.assertEqual(recovery["action"], "rolled_back_to_source")
        verify_root(self.root)


class GateWaitTests(unittest.TestCase):
    def test_waiter_blocks_until_gate_opens(self):
        with tempfile.TemporaryDirectory() as tmp:
            gate = AccessGate(Path(tmp), "main")
            gate.drain("migration", 1)
            result = {}

            def wait():
                result["gate"] = gate.wait_until_open(timeout_seconds=2)

            thread = threading.Thread(target=wait)
            thread.start()
            time.sleep(0.05)
            gate.open(2, "tablespaces/main-new")
            thread.join(timeout=2)
            self.assertFalse(thread.is_alive())
            self.assertEqual(result["gate"]["state"], "open")


if __name__ == "__main__":
    unittest.main()
