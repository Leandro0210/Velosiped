import unittest
from src.v2.enrichment import reconcile, expected_for


def group(zone,cluster,status,n):
    return {"spatial_cluster":zone,"behavior_cluster":cluster,"behavior_status":status,"trips":n}


class EnrichmentTests(unittest.TestCase):
    def test_valid_with_new_cells_and_exclusions(self):
        groups=[group(0,0,"scored",7),group(-2,None,"excluded_features",3)]
        self.assertEqual(reconcile(groups,(10,{0:7,-2:3},{0:7},3))["dq09_invalid_assignments"],0)

    def test_reject_missing_spatial(self):
        with self.assertRaises(ValueError):
            reconcile([group(None,0,"scored",7)],(7,{0:7},{0:7},0))

    def test_reject_missing_prediction(self):
        with self.assertRaises(ValueError):
            reconcile([group(0,None,"scored",7)],(7,{0:7},{0:7},0))

    def test_reject_exclusion_with_prediction(self):
        with self.assertRaises(ValueError):
            reconcile([group(0,0,"excluded_features",7)],(7,{0:7},{},7))

    def test_reject_wrong_margins(self):
        with self.assertRaises(ValueError):
            reconcile([group(0,0,"scored",7)],(7,{1:7},{0:7},0))

    def test_outside_scope_code(self):
        spatial={"profiles":{"2025":[{"cluster":0,"trips":6}]},
                 "coverage":[{"year":2025,"outside_or_invalid_trips":1}]}
        behavior={"years":[{"year":2025,"eligible_trips":7,"excluded_trips":1,
                           "profiles":[{"cluster":0,"trips":6}]}]}
        self.assertEqual(expected_for(spatial,behavior,2025),(7,{0:6,-3:1},{0:6},1))


if __name__=="__main__":
    unittest.main()
