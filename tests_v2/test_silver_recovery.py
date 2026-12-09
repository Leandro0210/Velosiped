import unittest
from src.v2.silver import choose_output, select_months


class SilverRecoveryTests(unittest.TestCase):
    def test_select_batch(self):
        expected = {"202401": 2, "202402": 3, "202403": 4, "202404": 5}
        self.assertEqual(select_months(expected, months=["202402", "202401"]),
                         {"202401": 2, "202402": 3})

    def test_reject_invalid_batches(self):
        expected = dict.fromkeys(["202401", "202402", "202403", "202404"], 2)
        for months in ([], ["202401", "202401"], ["202501"], list(expected)):
            with self.subTest(months=months), self.assertRaises(ValueError):
                select_months(expected, months=months)

    def test_preserve_year_mode(self):
        self.assertEqual(select_months({"202401": 2, "202501": 3}, year=2024),
                         {"202401": 2})

    def test_new_and_committed_primary(self):
        self.assertEqual(choose_output(False, False, False, False), "trips_base")
        self.assertEqual(choose_output(True, True, False, False), "trips_base")

    def test_preserve_incomplete_primary(self):
        self.assertEqual(choose_output(True, False, False, False), "trips_base_recovery")
        self.assertEqual(choose_output(True, False, True, True), "trips_base_recovery")

    def test_reject_ambiguous_or_double_incomplete(self):
        for state in ((True, True, True, True), (True, False, True, False),
                      (False, False, True, False)):
            with self.subTest(state=state), self.assertRaises(ValueError):
                choose_output(*state)


if __name__ == "__main__":
    unittest.main()
