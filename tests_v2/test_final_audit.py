import unittest
from src.v2.final_audit import weekday_counts, weekly_peaks

class FinalAuditTests(unittest.TestCase):
    def test_calendar(self):
        self.assertEqual(sum(weekday_counts(2024).values()),366)
        self.assertEqual(sum(weekday_counts(2025).values()),365)

    def test_peak_rate_not_volume(self):
        rows=[dict(year=2025,customer_key="member",weekday_iso=3,hour_key=8,trips=530),
              dict(year=2025,customer_key="member",weekday_iso=1,hour_key=9,trips=525)]
        self.assertEqual(weekly_peaks(rows,2025,"member")[0]["weekday_iso"],1)

    def test_filters(self):
        rows=[dict(year=2024,customer_key="casual",weekday_iso=1,hour_key=8,trips=100)]
        self.assertEqual(weekly_peaks(rows,2025,"member"),[])

if __name__=="__main__":
    unittest.main()
