import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def run_cli(*args, timeout=90):
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return subprocess.run(
        [sys.executable, "-m", "tablespace_relocation.cli", *args],
        cwd=str(REPO_ROOT),
        env=env,
        text=True,
        capture_output=True,
        timeout=timeout,
        check=False,
    )


class CrashProcessTests(unittest.TestCase):
    def test_sigkill_before_commit_recovers_to_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "db"
            init = run_cli(
                "init-root", "--root", str(root), "--accounts", "16", "--heap-mb", "1"
            )
            self.assertEqual(init.returncode, 0, init.stderr)
            crash = run_cli(
                "migrate", "--root", str(root), "--crash-at", "copy_done"
            )
            self.assertEqual(crash.returncode, -9, crash.stdout + crash.stderr)

            report_path = Path(tmp) / "recover.json"
            recovery = run_cli(
                "recover", "--root", str(root), "--report", str(report_path)
            )
            self.assertEqual(recovery.returncode, 0, recovery.stderr)
            report = json.loads(report_path.read_text())
            self.assertEqual(report["action"], "rolled_back_to_source")

            verify = run_cli("verify", "--root", str(root))
            self.assertEqual(verify.returncode, 0, verify.stderr)
            catalog = json.loads((root / "catalog.json").read_text())
            self.assertEqual(catalog["tablespaces"]["main"]["path"], "tablespaces/main")
            self.assertEqual(
                list((root / "tablespaces").glob("main__relocated-*")), []
            )

            workload = run_cli(
                "workload", "--root", str(root), "--duration", "0.3",
                "--workers", "2", "--accounts", "16",
            )
            self.assertEqual(workload.returncode, 0, workload.stderr)

    def test_sigkill_after_catalog_commit_recovers_forward(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "db"
            init = run_cli(
                "init-root", "--root", str(root), "--accounts", "16", "--heap-mb", "1"
            )
            self.assertEqual(init.returncode, 0, init.stderr)
            crash = run_cli(
                "migrate", "--root", str(root), "--crash-at", "catalog_commit"
            )
            self.assertEqual(crash.returncode, -9, crash.stdout + crash.stderr)

            report_path = Path(tmp) / "recover.json"
            recovery = run_cli(
                "recover", "--root", str(root), "--report", str(report_path)
            )
            self.assertEqual(recovery.returncode, 0, recovery.stderr)
            report = json.loads(report_path.read_text())
            self.assertIn(
                report["action"], {"finalized_commit", "already_completed"}
            )
            self.assertTrue(report["verification"]["ok"])

            verify = run_cli("verify", "--root", str(root))
            self.assertEqual(verify.returncode, 0, verify.stderr)
            catalog = json.loads((root / "catalog.json").read_text())
            self.assertNotEqual(
                catalog["tablespaces"]["main"]["path"], "tablespaces/main"
            )

            workload = run_cli(
                "workload", "--root", str(root), "--duration", "0.3",
                "--workers", "2", "--accounts", "16",
            )
            self.assertEqual(workload.returncode, 0, workload.stderr)


if __name__ == "__main__":
    unittest.main()
