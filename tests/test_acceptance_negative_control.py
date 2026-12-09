import tempfile
import unittest
from pathlib import Path

from tablespace_relocation.acceptance import scenario_naive_negative_control


class NegativeControlTests(unittest.TestCase):
    def test_early_catalog_switch_is_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = scenario_naive_negative_control(Path(tmp))
            self.assertTrue(result["pass"], result)
            self.assertGreaterEqual(result["detection_count"], 2)


if __name__ == "__main__":
    unittest.main()
