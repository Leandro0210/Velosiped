import tempfile
import unittest
from pathlib import Path
from src.v2.silver_native import relative_active_file, copy_verified


class NativeStorageTests(unittest.TestCase):
    def test_verified_copy_and_active_path(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source"
            source.mkdir()
            f = source / "part 1 %20 café.parquet"
            f.write_bytes(b"sample")
            self.assertEqual(relative_active_file(f.as_uri(), source), Path(f.name))
            target = root / "destination" / f.name
            copy_verified(f, target)
            self.assertEqual(target.read_bytes(), b"sample")

    def test_reject_outside_source(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source"
            source.mkdir()
            f = root / "outside.parquet"
            f.write_bytes(b"sample")
            with self.assertRaises(ValueError):
                relative_active_file(f.as_uri(), source)

    def test_localhost_file_uri(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            f = root / "part.parquet"
            f.write_bytes(b"sample")
            uri = f.as_uri().replace("file:///", "file://localhost/", 1)
            self.assertEqual(relative_active_file(uri, root), Path(f.name))

    def test_reject_nonlocal_uri(self):
        with self.assertRaises(ValueError):
            relative_active_file("s3://bucket/file.parquet", Path("/source"))

    def test_reject_missing_file(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with self.assertRaises(ValueError):
                relative_active_file((root / "absent").as_uri(), root)


if __name__ == "__main__":
    unittest.main()
