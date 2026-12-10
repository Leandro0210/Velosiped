import unittest
from src.v2.dashboard import validate_weekly, validate_behavior_reference

class BehaviorDashboardTests(unittest.TestCase):
    def test_weekly_exact_margins(self):
        rows=[dict(year=2025,is_weekend=False,hour_key=8,customer_key="member",trips=7)]
        weekly=[dict(year=2025,weekday_iso=1,hour_key=8,customer_key="member",trips=3),
                dict(year=2025,weekday_iso=2,hour_key=8,customer_key="member",trips=4)]
        validate_weekly(weekly,rows)
        with self.assertRaises(ValueError):
            validate_weekly(weekly[:1],rows)
        with self.assertRaises(ValueError):
            validate_weekly(weekly+[weekly[0]],rows)
    def test_behavior_reference_counts(self):
        source={"silver_version":7}
        rows=[]; years=[]; sides=[]
        for y in (2024,2025):
            rows.extend([dict(year=y,behavior_key=0,trips=5),dict(year=y,behavior_key=-1,trips=1)])
            years.append(dict(year=y,status="passed",source=source,profiles=[dict(cluster=0,trips=5)],excluded_trips=1))
            sides.append(dict(year=y,behavior_counts={"0":5},behavior_excluded=1))
        ref=dict(status="passed",source=source,years=years)
        validate_behavior_reference(ref,{"years":sides},rows,source)
        rows[0]["trips"]=4
        with self.assertRaises(ValueError):
            validate_behavior_reference(ref,{"years":sides},rows,source)

if __name__=="__main__":
    unittest.main()
