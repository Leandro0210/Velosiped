import unittest
from src.v2.spatial import check_cells, frozen_profile, NEW_CELL, NOISE


def row(i, n=10):
    return {"lat_i": i, "lng_i": -17526, "trips": n, "member_trips": n//2, "electric_trips": n//2}


class SpatialTests(unittest.TestCase):
    def test_reconciliation(self):
        self.assertEqual(check_cells([row(1), row(2, 20)], 30), 30)

    def test_reject_duplicate(self):
        with self.assertRaises(ValueError):
            check_cells([row(1), row(1)], 20)

    def test_reject_wrong_count(self):
        with self.assertRaises(ValueError):
            check_cells([row(1)], 11)

    def test_reject_invalid_category_count(self):
        with self.assertRaises(ValueError):
            check_cells([{**row(1), "member_trips": 11}], 10)

    def test_frozen_new_and_noise_distinguished(self):
        result = frozen_profile([row(1), row(2, 20), row(3, 30)],
                                {(1, -17526): 0, (2, -17526): NOISE})
        counts = {r["cluster"]: r["trips"] for r in result}
        self.assertEqual(counts, {NEW_CELL: 30, NOISE: 20, 0: 10})
        self.assertAlmostEqual(sum(r["trip_share"] for r in result), 1)


if __name__ == "__main__":
    unittest.main()
