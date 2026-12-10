import json
import tempfile
import unittest
from pathlib import Path

from src.v2.ingest_batch import run_batch
from src.v2.preflight import CONFIG


class BatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = json.loads(CONFIG.read_text(encoding="utf-8"))
        self.calls = []

    def fake_ingest(self, config, month, root):
        self.calls.append(month)
        return {"month": month, "rows": 3, "missing_ride_ids": 0,
                "columns": config["expected_columns"],
                "customer_counts": {"member": 2, "casual": 1},
                "bike_counts": {"classic_bike": 1, "electric_bike": 2},
                "zip_bytes": 10, "csv_bytes": 50,
                "action": "verified_existing" if month == "202507" else "ingested"}

    def test_complete_scope_and_reconciliation(self):
        report = run_batch(self.config, self.root, self.fake_ingest)
        self.assertEqual(len(self.calls), 24)
        self.assertEqual((self.calls[0], self.calls[-1]), ("202401", "202512"))
        self.assertEqual(report["rows"], 72)
        self.assertEqual(report["customer_counts"], {"member": 48, "casual": 24})
        self.assertEqual(report["bike_counts"]["electric_bike"], 48)
        self.assertEqual(report["zip_bytes"], 240)
        self.assertFalse(report["duplicate_ids_verified"])
        self.assertEqual(json.loads((self.root / "data/v2/raw/manifest.json").read_text()), report)

    def test_stops_on_failed_month(self):
        def fail(config, month, root):
            if month == "202402":
                raise ValueError("broken input")
            return self.fake_ingest(config, month, root)
        with self.assertRaises(ValueError):
            run_batch(self.config, self.root, fail)
        self.assertEqual(self.calls, ["202401"])
        self.assertFalse((self.root / "data/v2/raw/manifest.json").exists())

    def test_reject_unreconciled_manifest(self):
        def bad(config, month, root):
            result = self.fake_ingest(config, month, root)
            result["customer_counts"] = {"member": 1}
            return result
        with self.assertRaises(ValueError):
            run_batch(self.config, self.root, bad)

    def test_reject_v1_path(self):
        with self.assertRaises(ValueError):
            run_batch({**self.config, "raw_directory": "data/raw"}, self.root, self.fake_ingest)
        self.assertEqual(self.calls, [])


if __name__ == "__main__":
    unittest.main()
