import unittest
from src.v2.calendar_audit import summarize_calendar


def group(source, day, end, n=1):
    return dict(source_month=source, start_day=day, end_month=end, count=n)


class CalendarTests(unittest.TestCase):
    def test_boundary_reconciles_by_actual_start(self):
        report = summarize_calendar([
            group("202507", "2025-06-30", "202507", 102),
            group("202507", "2025-07-01", "202507", 9),
            group("202506", "2025-06-30", "202506", 7),
        ], ["202506", "202507"])
        self.assertEqual(report["rows"], 118)
        self.assertEqual(report["start_outside_source_month"], 102)
        self.assertEqual(report["mismatch_end_in_source_month"], 102)
        self.assertEqual(report["actual_start_month_counts"], {"202506": 109, "202507": 9})
        self.assertEqual(report["starts_outside_analysis_scope"], 0)

    def test_invalid_and_outside_scope_preserved(self):
        report = summarize_calendar([
            group("202501", None, None, 3),
            group("202501", "2024-12-31", None, 2),
        ], ["202501"])
        self.assertEqual(report["rows"], 5)
        self.assertEqual(report["invalid_start"], 3)
        self.assertEqual(report["starts_outside_analysis_scope"], 2)
        self.assertEqual(report["mismatch_end_not_in_source_or_unknown"], 2)
        self.assertFalse(report["all_requested_days_have_observed_starts"])

    def test_leap_month_observed_not_external_completeness(self):
        report = summarize_calendar([
            group("202402", f"2024-02-{day:02d}", "202402")
            for day in range(1, 30)
        ], ["202402"])
        self.assertTrue(report["all_requested_days_have_observed_starts"])
        self.assertFalse(report["external_completeness_verified"])
        self.assertEqual(report["calendar_months"][0]["calendar_days"], 29)

    def test_reject_unknown_source(self):
        with self.assertRaises(ValueError):
            summarize_calendar([group("202401", "2024-01-01", "202401")], ["202402"])


if __name__ == "__main__":
    unittest.main()
