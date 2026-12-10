import unittest
from src.v2.behavior import choose_model, reconcile_profiles


def candidate(k, silhouette, share=.1, actual=None):
    return dict(k=k, actual_clusters=k if actual is None else actual,
                validation_silhouette=silhouette, smallest_validation_share=share)


class BehaviorTests(unittest.TestCase):
    def test_select_valid_model(self):
        self.assertEqual(choose_model([candidate(2,.2), candidate(3,.4),
                                      candidate(4,.8,.01), candidate(5,.9,actual=4)])["k"],3)

    def test_tie_prefers_smaller(self):
        self.assertEqual(choose_model([candidate(3,.3),candidate(2,.3)])["k"],2)

    def test_no_valid_model(self):
        with self.assertRaises(ValueError):
            choose_model([candidate(2,None)])

    def test_reconcile(self):
        p = dict(cluster=0,trips=8,member_trips=5,electric_trips=4,weekend_trips=2)
        self.assertEqual(reconcile_profiles([p],8,10)["excluded_trips"],2)

    def test_reject_wrong_count(self):
        with self.assertRaises(ValueError):
            reconcile_profiles([],8,10)

    def test_reject_impossible_member_count(self):
        with self.assertRaises(ValueError):
            reconcile_profiles([dict(cluster=0,trips=8,member_trips=9,electric_trips=4,weekend_trips=2)],8,10)


if __name__ == "__main__":
    unittest.main()
