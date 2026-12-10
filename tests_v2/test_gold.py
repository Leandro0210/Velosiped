import unittest
from src.v2.gold import dimensions, validate_margins, expected_margins

class GoldTests(unittest.TestCase):
    def test_calendar(self):
        _,rows=dimensions()["dim_date"]
        self.assertEqual(len(rows),731)
        self.assertEqual(len({r[0] for r in rows}),731)
        self.assertIn((20240229,"2024-02-29",2024,2,4,False,"winter",2024),rows)
        self.assertEqual(next(r for r in rows if r[0]==20241201)[-1],2025)

    def test_unique_dimension_keys(self):
        for schema,rows in dimensions().values():
            self.assertEqual(len({r[0] for r in rows}),len(rows))

    def test_explicit_unknowns(self):
        self.assertIn(-2,[r[0] for r in dimensions()["dim_zone"][1]])
        self.assertIn(-1,[r[0] for r in dimensions()["dim_behavior"][1]])

    def test_margins(self):
        e=(5,{(20250101,"member"):5},{(0,0):5})
        validate_margins(5,e[1],e[2],e)

    def test_reject_same_total_wrong_joint(self):
        e=(5,{(20250101,"member"):5},{(0,0):5})
        with self.assertRaises(ValueError):
            validate_margins(5,e[1],{(1,0):5},e)

    def test_expected_excluded_category(self):
        b={"years":[{"year":2025,"annual":[{"group":"all","trips":2}],
           "daily":[{"date":"2025-01-01","group":"member","trips":2}]}]}
        e={"years":[{"year":2025,"rows":2,"joint_profiles":[
           {"spatial_cluster":-2,"behavior_cluster":None,"trips":2}]}]}
        self.assertEqual(expected_margins(b,e,2025),(2,{(20250101,"member"):2},{(-2,-1):2}))

if __name__=="__main__":
    unittest.main()
