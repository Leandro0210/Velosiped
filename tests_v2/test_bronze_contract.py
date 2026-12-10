import json
import tempfile
import unittest
from pathlib import Path
from src.v2.bronze import load_manifest, validate_stats, coverage_complete
from src.v2.preflight import CONFIG, months_for


class BronzeContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raw = Path(self.tmp.name)
        self.config = json.loads(CONFIG.read_text(encoding="utf-8"))
        months = months_for(self.config["target_years"])
        self.records = [{"month": m, "rows": 2, "missing_ride_ids": 0,
                         "columns": self.config["expected_columns"],
                         "customer_counts": {"member": 2}, "bike_counts": {"electric_bike": 2},
                         "zip_bytes": 1, "csv_bytes": 2} for m in months]
        self.manifest = {"status": "ingestion_complete", "months": months,
                         "months_verified": 24, "rows": 48, "zip_bytes": 24, "csv_bytes": 48,
                         "monthly_trips": dict.fromkeys(months, 2),
                         "customer_counts": {"member": 48}, "bike_counts": {"electric_bike": 48},
                         "files": self.records}

    def write(self):
        (self.raw / "manifest.json").write_text(json.dumps(self.manifest))

    def test_complete_manifest(self):
        self.write()
        self.assertEqual(load_manifest(self.config, self.raw), self.records)

    def test_reject_wrong_global_rows(self):
        self.manifest["rows"] += 1
        self.write()
        with self.assertRaises(ValueError):
            load_manifest(self.config, self.raw)

    def test_reject_incomplete_months(self):
        self.records.pop()
        self.write()
        with self.assertRaises(ValueError):
            load_manifest(self.config, self.raw)

    def test_reject_duplicate_ids(self):
        stats = {**self.records[0], "unique_ids": 1, "missing_ids": 0}
        with self.assertRaises(ValueError):
            validate_stats(stats, self.records[0])

    def test_reject_category_mismatch(self):
        stats = {**self.records[0], "unique_ids": 2, "missing_ids": 0,
                 "bike_counts": {"classic_bike": 2}}
        with self.assertRaises(ValueError):
            validate_stats(stats, self.records[0])

    def test_scooters_preserved(self):
        record = {**self.records[0], "bike_counts": {"electric_scooter": 2}}
        validate_stats({**record, "unique_ids": 2, "missing_ids": 0}, record)

    def test_coverage(self):
        stats = {"invalid_start": 0, "start_outside_source_month": 0,
                 "observed_start_days": 29, "calendar_days": 29}
        self.assertTrue(coverage_complete(stats))
        self.assertFalse(coverage_complete({**stats, "observed_start_days": 28}))
        self.assertFalse(coverage_complete({**stats, "start_outside_source_month": 1}))


if __name__ == "__main__":
    unittest.main()
