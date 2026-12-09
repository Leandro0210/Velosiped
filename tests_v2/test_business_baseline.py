import unittest
import json
from decimal import Decimal
from datetime import date
from src.v2.business_baseline import summarize_activity, compare_years, snapshot_ref, season_key, ratio, json_profile_values


def row(d, c="member", v="electric_bike", n=1, hour=8):
    return dict(start_date=date.fromisoformat(d), customer_type=c, vehicle_type=v, start_hour=hour, trips=n)


def report():
    return dict(status="passed", storage_backend="docker_named_volume", rows=5, unique_ids=5,
                missing_ids=0, silver_path="data/v2/lakehouse/silver/trips_base_recovery",
                silver_table_id="s", silver_version=7, rule_version="silver_base_v1",
                bronze_table_id="b", bronze_version=23, quality={"eligible_bicycle_kpi": 5})


class BusinessTests(unittest.TestCase):
    def test_decimal_profile_json_export(self):
        raw = {"trips": 9007199254740993,
               "duration_mean_minutes": Decimal("13.125"),
               "duration_p25_p50_p75_p90": [Decimal("5.5"), Decimal("9.75"), None, Decimal("33")],
               "distance_valid_n": 10}
        exported = json.loads(json.dumps(json_profile_values(raw), allow_nan=False))
        self.assertEqual(exported["trips"], raw["trips"])
        self.assertEqual(exported["duration_mean_minutes"], 13.125)
        self.assertEqual(exported["duration_p25_p50_p75_p90"], [5.5, 9.75, None, 33.0])

    def test_nonfinite_profile_rejected(self):
        for value in (Decimal("NaN"), Decimal("Infinity"), float("inf"), float("nan")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                json_profile_values({"metric": [value]})

    def test_leap_and_zero_days(self):
        r = summarize_activity([row("2024-02-29", n=2)], 2024)
        feb = next(x for x in r["monthly"] if x["month"] == "202402" and x["group"] == "all")
        self.assertEqual(feb["calendar_days"], 29)
        self.assertEqual(feb["days_with_trips"], 1)
        self.assertAlmostEqual(feb["trips_per_day"], 2/29)
        self.assertEqual(r["annual"][0]["calendar_days"], 366)

    def test_customer_and_vehicle_reconciliation(self):
        r = summarize_activity([row("2025-01-04", n=2),
                                row("2025-01-06", "casual", "classic_bike")], 2025)
        self.assertEqual(r["annual"][0]["trips"], 3)
        self.assertAlmostEqual(r["annual"][0]["electric_share"], 2/3)
        weekend = next(x for x in r["day_type"] if x["group"] == "all" and x["day_type"] == "weekend")
        self.assertEqual(weekend["trips"], 2)
        self.assertEqual(weekend["calendar_days"], 104)

    def test_winter_cross_year(self):
        self.assertEqual(season_key("202412"), ("winter", 2025))
        self.assertEqual(season_key("202501"), ("winter", 2025))

    def test_no_division_by_zero(self):
        self.assertIsNone(ratio(0, 0))
        r = summarize_activity([], 2024)
        self.assertIsNone(r["annual"][0]["electric_share"])

    def test_reject_scooter_and_outside_year(self):
        for bad in (row("2024-01-01", v="electric_scooter"), row("2025-01-01")):
            with self.assertRaises(ValueError):
                summarize_activity([bad], 2024)

    def test_compare_and_reconcile(self):
        p = report()
        a = summarize_activity([row("2024-02-29", n=2)], 2024)
        b = summarize_activity([row("2025-01-04", n=3)], 2025)
        for x in (a, b):
            x["source"] = snapshot_ref(p)
        result = compare_years([a, b], p)
        self.assertEqual(result["eligible_bicycle_trips"], 5)
        winters = [x for x in result["seasons"] if x["season"] == "winter" and x["group"] == "all"]
        self.assertEqual([x["complete"] for x in winters], [False, True, False])
        p["quality"]["eligible_bicycle_kpi"] = 6
        with self.assertRaises(ValueError):
            compare_years([a, b], p)

    def test_stale_snapshot(self):
        p = report()
        a = summarize_activity([], 2024)
        b = summarize_activity([], 2025)
        a["source"] = b["source"] = snapshot_ref(p)
        p["silver_version"] = 8
        with self.assertRaises(ValueError):
            compare_years([a, b], p)


if __name__ == "__main__":
    unittest.main()
