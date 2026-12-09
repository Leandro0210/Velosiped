import json
import unittest
from src.v2.dashboard import KEYS, MEASURES, safe_json, validate_cube


class DashboardTests(unittest.TestCase):
    def test_safe_payload(self):
        raw={"name":"</script><img src=x>&"}
        encoded=safe_json(raw)
        self.assertNotIn("<",encoded)
        self.assertEqual(json.loads(encoded),raw)

    def fixture(self):
        row=dict(zip(KEYS,(2025,1,False,8,"member","electric_bike",0,0)))
        row.update(dict(zip(MEASURES,(5,5,50.,4,8.,1,4,0))))
        gold={"fact_tables":[{"year":2025,"summary":{k:row[k] for k in MEASURES}}],"represented_trips":5}
        business={"years":[{"year":2025,"monthly":[{"month":"202501","group":"member","trips":5}]}]}
        return row,gold,business

    def test_reconcile(self):
        r,g,b=self.fixture()
        self.assertEqual(validate_cube([r],g,b),5)

    def test_duplicate_grain(self):
        r,g,b=self.fixture()
        with self.assertRaises(ValueError):
            validate_cube([r,r],g,b)

    def test_wrong_measure(self):
        r,g,b=self.fixture()
        r["duration_sum_minutes"]=51.
        with self.assertRaises(ValueError):
            validate_cube([r],g,b)

    def test_wrong_month(self):
        r,g,b=self.fixture()
        r["month"]=2
        with self.assertRaises(ValueError):
            validate_cube([r],g,b)


if __name__=="__main__":
    unittest.main()
