import unittest
from src.v2.spatial_selection import choose

def candidate(sil,dominant,noise=0,k=2):
    return {"method":"KMeans","clusters":k,"silhouette_nonnoise":sil,
            "largest_cluster_trip_share":dominant,"noise_trip_share":noise}

class SpatialSelectionTests(unittest.TestCase):
    def test_balanced_over_geometric_score(self):
        a,b=candidate(.6,.92),candidate(.4,.7)
        self.assertEqual(choose([a,b]),(b,"coverage_and_concentration_met"))

    def test_noise_limit(self):
        a,b=candidate(.8,.6,.10),candidate(.3,.7)
        self.assertEqual(choose([a,b])[0],b)

    def test_best_eligible_silhouette(self):
        a,b=candidate(.3,.65),candidate(.4,.75)
        self.assertEqual(choose([a,b])[0],b)

    def test_explicit_compromise(self):
        a,b=candidate(.6,.95),candidate(.3,.85)
        self.assertEqual(choose([a,b]),(b,"concentration_target_not_met_review_required"))

    def test_no_coverage_candidate(self):
        with self.assertRaises(ValueError):
            choose([candidate(.5,.6,.2)])

if __name__=="__main__":
    unittest.main()
