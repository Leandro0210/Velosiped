import unittest
from src.v2.olap import metrics,QUERIES
from src.v2.stations import reconcile

class OlapStationTests(unittest.TestCase):
    def test_weighted_denominators(self):
        r=metrics(dict(trips=10,duration_valid_n=5,duration_sum_minutes=50,
                       distance_valid_n=8,distance_sum_km=16,electric_trips=6,
                       quality_issue_n=2,both_stations_n=8))
        self.assertEqual(r["duration_mean_minutes"],10)
        self.assertEqual(r["distance_mean_km"],2)
        self.assertEqual(r["electric_share"],.6)

    def test_zero_denominator(self):
        r=metrics(dict(trips=1,duration_valid_n=0,duration_sum_minutes=0,
                       distance_valid_n=0,distance_sum_km=0,electric_trips=0,
                       quality_issue_n=1,both_stations_n=0))
        self.assertIsNone(r["duration_mean_minutes"])

    def test_sql_operations(self):
        self.assertEqual(len(QUERIES),8)
        for keyword in ("ROLLUP","CUBE","GROUPING SETS","PIVOT"):
            self.assertTrue(any(keyword in s for s in QUERIES.values()))

    def test_station_totals(self):
        reconcile([dict(start_month="202501",departures=5,arrivals=5,
                        unknown_departures=2,unknown_arrivals=1)],{"202501":5})

    def test_station_missing_bounds(self):
        with self.assertRaises(ValueError):
            reconcile([dict(start_month="202501",departures=5,arrivals=5,
                            unknown_departures=6,unknown_arrivals=0)],{"202501":5})

    def test_station_unbalanced_cohort(self):
        with self.assertRaises(ValueError):
            reconcile([dict(start_month="202501",departures=5,arrivals=4,
                            unknown_departures=0,unknown_arrivals=0)],{"202501":5})

if __name__=="__main__":
    unittest.main()
