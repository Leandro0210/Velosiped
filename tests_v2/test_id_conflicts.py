import unittest
from src.v2.id_conflicts import summarize_groups


class ConflictTests(unittest.TestCase):
    def test_two_distinct_variants_quarantined(self):
        report = summarize_groups([{"id_normalized": "x", "rows": 2,
                                   "variants": 2, "months": ["202406", "202405"]}],
                                  {"rows": 10, "unique_ids": 9, "missing_ids": 0})
        self.assertEqual(report["quarantine_rows"], 2)
        self.assertEqual(report["silver_candidate_rows"], 8)
        self.assertEqual(report["conflicting_ids"], 1)
        self.assertEqual(report["ids_by_source_month_combination"], {"202405,202406": 1})

    def test_identical_rows_conservative_policy(self):
        report = summarize_groups([{"id_normalized": "x", "rows": 3,
                                    "variants": 1, "months": ["202405"]}],
                                  {"rows": 10, "unique_ids": 8, "missing_ids": 0})
        self.assertEqual(report["identical_only_ids"], 1)
        self.assertEqual(report["quarantine_rows"], 3)
        self.assertEqual(report["excess_rows"], 2)

    def test_no_repeated_ids(self):
        self.assertEqual(summarize_groups([], {"rows": 10, "unique_ids": 10,
                                              "missing_ids": 0})["silver_candidate_rows"], 10)

    def test_reject_unaccounted_excess(self):
        with self.assertRaises(ValueError):
            summarize_groups([], {"rows": 10, "unique_ids": 9, "missing_ids": 0})

    def test_reject_missing_ids(self):
        with self.assertRaises(ValueError):
            summarize_groups([], {"rows": 10, "unique_ids": 10, "missing_ids": 1})

    def test_reject_duplicate_group(self):
        row = {"id_normalized": "x", "rows": 2, "variants": 2, "months": ["202405"]}
        with self.assertRaises(ValueError):
            summarize_groups([row, row], {"rows": 10, "unique_ids": 8, "missing_ids": 0})


if __name__ == "__main__":
    unittest.main()
