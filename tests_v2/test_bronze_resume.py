import tempfile
import unittest
from pathlib import Path

from src.v2.bronze_resume import append_only_since, load_receipt, save_receipt


def state(version=2, operation="WRITE", mode="Append"):
    return {"table_id": "table-1", "version": version,
            "history": [{"version": v, "operation": operation,
                         "operationParameters": {"mode": mode}} for v in range(version + 1)]}


class ResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.out = Path(self.tmp.name)
        self.record = {"month": "202401", "rows": 2, "csv_sha256": "abc",
                       "customer_counts": {"member": 2}, "bike_counts": {"classic_bike": 2}}
        self.stats = {**self.record, "source_sha256": "abc", "unique_ids": 2, "missing_ids": 0}

    def test_append_history(self):
        self.assertTrue(append_only_since(state(), 0))
        self.assertTrue(append_only_since(state(), 2))
        self.assertFalse(append_only_since(state(), 3))

    def test_reject_overwrite_and_gap(self):
        self.assertFalse(append_only_since(state(mode="Overwrite"), 0))
        self.assertFalse(append_only_since(state(operation="DELETE"), 0))
        s = state()
        s["history"].pop(1)
        self.assertFalse(append_only_since(s, 0))

    def test_receipt_survives_append(self):
        save_receipt(self.out, self.record, self.stats, state(0))
        self.assertEqual(load_receipt(self.out, self.record, state())["stats"], self.stats)

    def test_reject_changed_source_or_table(self):
        save_receipt(self.out, self.record, self.stats, state(0))
        self.assertIsNone(load_receipt(self.out, {**self.record, "csv_sha256": "different"}, state()))
        self.assertIsNone(load_receipt(self.out, self.record, {**state(), "table_id": "different"}))
        self.assertIsNone(load_receipt(self.out, self.record, state(mode="Overwrite")))

    def test_no_receipt(self):
        self.assertIsNone(load_receipt(self.out, self.record, state()))


if __name__ == "__main__":
    unittest.main()
