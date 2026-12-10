import unittest
from src.v2.silver import expected_counts, validate_counts


class SilverContractTests(unittest.TestCase):
    def report(self):
        return {"status": "passed_with_quarantine", "rows": 10, "months": ["202405", "202406"],
                "monthly": [{"month": "202405", "rows": 4}, {"month": "202406", "rows": 6}],
                "id_conflicts": {"quarantine_by_source_month": {"202405": 1, "202406": 1},
                                 "quarantine_rows": 2, "silver_candidate_rows": 8}}

    def test_reconcile(self):
        self.assertEqual(expected_counts(self.report()), {"202405": 3, "202406": 5})

    def test_reject_uncertified(self):
        with self.assertRaises(ValueError):
            expected_counts({**self.report(), "status": "failed"})

    def test_reject_wrong_total(self):
        with self.assertRaises(ValueError):
            expected_counts({**self.report(), "rows": 11})

    def test_reject_wrong_month_counts(self):
        with self.assertRaises(ValueError):
            validate_counts({"202405": 4}, {"202405": 3})

    def test_reject_unexpected_month(self):
        with self.assertRaises(ValueError):
            validate_counts({"202405": 3, "202406": 1}, {"202405": 3})


if __name__ == "__main__":
    unittest.main()
