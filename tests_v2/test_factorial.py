import unittest
from src.v2.factorial import ACTIVE, SUPPLEMENTARY, origin_tier, validate_profiles, calculate

def row(i=0,n=5):
    return {**{v:str((i+j)%2) for j,v in enumerate(ACTIVE)},
            "customer":"member","behavior_cluster":"B0","count":n}

class FactorialTests(unittest.TestCase):
    def test_tier_thresholds(self):
        self.assertEqual([origin_tier(n) for n in (0,999,1000,9999,10000)],
                         ["low_or_new","low_or_new","medium","medium","high"])

    def test_reconcile(self):
        self.assertEqual(validate_profiles([row(0),row(1)],10,{"B0":10}),10)

    def test_reject_duplicate(self):
        with self.assertRaises(ValueError):
            validate_profiles([row(),row()],10,{"B0":10})

    def test_reject_wrong_cluster(self):
        with self.assertRaises(ValueError):
            validate_profiles([row()],5,{"B1":5})

    def test_reject_missing_category(self):
        with self.assertRaises(ValueError):
            validate_profiles([{**row(),"customer":None}],5,{"B0":5})

    def test_weighted_inertia_if_numpy_available(self):
        try:
            import numpy
        except ImportError:
            self.skipTest("NumPy math test runs inside analytics container")
        # Independent binary categories: 256 patterns, unequal integer weights.
        rows=[]
        for i in range(256):
            rows.append({**{v:str((i>>j)&1) for j,v in enumerate(ACTIVE)},
                         "customer":"member" if i%2 else "casual",
                         "behavior_cluster":"B"+str(i%2),"count":1+i%3})
        mca,mfa=calculate(rows,rows)
        self.assertAlmostEqual(mca["total_inertia"],1)
        for x in mfa["group_weights"]:
            self.assertAlmostEqual(x["normalized_first_eigenvalue"],1)
        for i in range(3):
            self.assertAlmostEqual(sum(x["contribution_pct"][i] for x in mfa["group_contributions"]),100)

if __name__=="__main__":
    unittest.main()
