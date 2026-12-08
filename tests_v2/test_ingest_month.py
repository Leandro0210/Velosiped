import csv
import io
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from src.v2.ingest_month import extract_one, ingest, scan_csv
from src.v2.preflight import CONFIG


class Response(io.BytesIO):
    status = 200
    def __init__(self, data, headers):
        super().__init__(data)
        self.headers = headers


class IngestionTests(unittest.TestCase):
    def setUp(self):
        self.config = json.loads(CONFIG.read_text())
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.columns = self.config["expected_columns"]
        self.space = patch("src.v2.ingest_month.require_space")
        self.space.start()
        self.addCleanup(self.space.stop)

    def payload(self, missing=False):
        data = io.StringIO()
        writer = csv.DictWriter(data, fieldnames=self.columns)
        writer.writeheader()
        writer.writerow({**dict.fromkeys(self.columns, ""), "ride_id": "" if missing else "r1",
                         "member_casual": "member", "rideable_type": "electric_bike"})
        return data.getvalue()

    def archive(self, *names, missing=False):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as z:
            for name in names:
                z.writestr(name, self.payload(missing))
        return buffer.getvalue()

    def opener(self, data):
        def open_request(request, timeout):
            return Response(data if request.get_method() == "GET" else b"",
                            {"Content-Length": str(len(data)), "ETag": '"test"'})
        return open_request

    def test_ingest_and_resume(self):
        result = ingest(self.config, "202501", self.root, self.opener(self.archive("rides.csv")))
        self.assertEqual(result["rows"], 1)
        self.assertEqual(result["customer_counts"], {"member": 1})
        self.assertFalse(result["duplicate_ids_verified"])
        def offline(*args, **kwargs):
            self.fail("Existing validated month must not download again")
        self.assertEqual(ingest(self.config, "202501", self.root, offline)["action"], "verified_existing")

    def test_detect_modified_csv(self):
        ingest(self.config, "202501", self.root, self.opener(self.archive("rides.csv")))
        (self.root / "data/v2/raw/202501/202501-divvy-tripdata.csv").write_text("tampered")
        with self.assertRaises(ValueError):
            ingest(self.config, "202501", self.root)

    def test_reject_two_csv(self):
        with self.assertRaises(ValueError):
            ingest(self.config, "202501", self.root, self.opener(self.archive("a.csv", "b.csv")))
        self.assertFalse((self.root / "data/v2/raw/202501").exists())

    def test_reject_missing_identifier(self):
        with self.assertRaises(ValueError):
            ingest(self.config, "202501", self.root, self.opener(self.archive("a.csv", missing=True)))

    def test_reject_schema_change(self):
        p = self.root / "bad.csv"
        p.write_text("ride_id,other\nr1,x\n")
        with self.assertRaises(ValueError):
            scan_csv(p, self.columns)

    def test_reject_wrong_month(self):
        with self.assertRaises(ValueError):
            ingest(self.config, "202301", self.root)

    def test_reject_v1_path(self):
        with self.assertRaises(ValueError):
            ingest({**self.config, "raw_directory": "data/raw"}, "202501", self.root)

    def test_reject_truncated_download(self):
        data = self.archive("a.csv")
        def opener(request, timeout):
            return Response(data[:-1] if request.get_method() == "GET" else b"",
                            {"Content-Length": str(len(data)), "ETag": '"test"'})
        with self.assertRaises(ValueError):
            ingest(self.config, "202501", self.root, opener)
        self.assertFalse((self.root / "data/v2/raw/202501").exists())


if __name__ == "__main__":
    unittest.main()
