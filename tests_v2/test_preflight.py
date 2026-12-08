import io
import unittest
from urllib.error import HTTPError, URLError
from src.v2.preflight import inspect_month, months_for, summarize, inventory, ROOT


class FakeResponse:
    status = 200

    def __init__(self, headers):
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class PreflightTests(unittest.TestCase):
    def test_full_years(self):
        months = months_for([2025, 2024])
        self.assertEqual(len(months), 24)
        self.assertEqual((months[0], months[-1]), ("202401", "202512"))
        self.assertIn("202402", months)

    def test_minimum(self):
        self.assertEqual(len(months_for([2025])), 12)

    def test_reject_invalid_years(self):
        for years in ([], [2025, 2025], ["2025"], [True]):
            with self.subTest(years=years), self.assertRaises(ValueError):
                months_for(years)

    def test_head_only(self):
        def opener(request, timeout):
            self.assertEqual(request.get_method(), "HEAD")
            self.assertEqual(timeout, 20)
            self.assertTrue(request.full_url.endswith("/202501-divvy-tripdata.zip"))
            return FakeResponse({"Content-Length": "1024", "ETag": '"abc"'})
        result = inspect_month("https://example.org", "202501", opener)
        self.assertEqual(result["status"], "available_metadata")
        self.assertEqual(result["zip_bytes"], 1024)

    def test_missing_size(self):
        result = inspect_month("https://example.org", "202501",
                               lambda *a, **k: FakeResponse({}))
        self.assertEqual(result["status"], "unverified")

    def test_http_error(self):
        def opener(request, timeout):
            raise HTTPError(request.full_url, 404, "Missing", {}, io.BytesIO())
        result = inspect_month("https://example.org", "202501", opener)
        self.assertEqual(result["http_status"], 404)
        self.assertEqual(result["status"], "unverified")

    def test_network_error(self):
        def opener(*args, **kwargs):
            raise URLError("offline")
        result = inspect_month("https://example.org", "202501", opener)
        self.assertEqual(result["status"], "unverified")

    def test_summary_fails_closed(self):
        records = [{"status": "available_metadata", "zip_bytes": 10},
                   {"status": "unverified", "zip_bytes": None}]
        result = summarize(records)
        self.assertFalse(result["complete_metadata"])
        self.assertFalse(result["schema_verified"])
        self.assertEqual(result["known_zip_bytes"], 10)
        self.assertFalse(summarize([])["complete_metadata"])

    def test_inventory(self):
        result = inventory(ROOT)
        self.assertGreater(result["disk_total_bytes"], 0)
        self.assertIn("data/v2", result["paths"])


if __name__ == "__main__":
    unittest.main()
