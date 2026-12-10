"""Pilot ingestion: one official month at a time, isolated from V1."""
import argparse
import csv
import hashlib
import json
import os
import shutil
import tempfile
import time
import zipfile
from collections import Counter
from pathlib import Path
from urllib.request import Request, urlopen

from src.v2.preflight import CONFIG, ROOT, months_for, inspect_month

GIB = 1024 ** 3
RESERVE = 20 * GIB


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def require_space(path, required):
    if shutil.disk_usage(path).free < required + RESERVE:
        raise RuntimeError("Insufficient free disk (including 20 GiB reserve)")


def scan_csv(path, expected):
    customers, bikes = Counter(), Counter()
    rows = 0
    missing_ids = 0
    with path.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file, strict=True)
        columns = reader.fieldnames
        if not columns or len(columns) != len(set(columns)) or set(columns) != set(expected):
            raise ValueError(f"Unexpected CSV schema: {columns}")
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                raise ValueError(f"Malformed CSV record at line {reader.line_num}")
            rows += 1
            missing_ids += not bool(row["ride_id"].strip())
            customers[row["member_casual"].strip() or "__missing__"] += 1
            bikes[row["rideable_type"].strip() or "__missing__"] += 1
    if not rows or missing_ids:
        raise ValueError(f"Invalid row count or missing ride IDs: {rows}, {missing_ids}")
    return {"rows": rows, "columns": columns, "missing_ride_ids": missing_ids,
            "customer_counts": dict(customers), "bike_counts": dict(bikes)}


def extract_one(archive_path, output_path, expected):
    with zipfile.ZipFile(archive_path) as archive:
        candidates = [i for i in archive.infolist()
                      if not i.is_dir() and i.filename.lower().endswith(".csv")
                      and "__MACOSX" not in i.filename.split("/")
                      and not Path(i.filename).name.startswith("._")]
        if len(candidates) != 1:
            raise ValueError(f"Expected exactly one CSV, found {len(candidates)}")
        member = candidates[0]
        require_space(output_path.parent, member.file_size)
        with archive.open(member) as source, output_path.open("xb") as target:
            shutil.copyfileobj(source, target, 1024 * 1024)
        if output_path.stat().st_size != member.file_size:
            raise ValueError("Extracted size mismatch")
    return scan_csv(output_path, expected)


def ingest(config, month, root=ROOT, opener=urlopen):
    if month not in months_for(config["target_years"]):
        raise ValueError("Month outside configured target scope")
    raw = (root / config["raw_directory"]).resolve()
    isolated = (root / "data/v2/raw").resolve()
    if raw != isolated or not raw.is_relative_to(root.resolve()):
        raise ValueError("Only isolated V2 raw directory is permitted")
    raw.mkdir(parents=True, exist_ok=True)
    if any(p.is_symlink() for p in (root / "data", root / "data/v2", root / "data/v2/raw")):
        raise ValueError("Refusing symlinked raw path")
    name = f"{month}-divvy-tripdata"
    destination = raw / month
    if destination.exists():
        if destination.is_symlink():
            raise ValueError("Refusing symlinked month directory")
        manifest = json.loads((destination / "manifest.json").read_text(encoding="utf-8"))
        if manifest["month"] != month:
            raise ValueError("Existing manifest month mismatch")
        for kind in ("zip", "csv"):
            path = destination / f"{name}.{kind}"
            if path.is_symlink() or path.stat().st_size != manifest[f"{kind}_bytes"] or sha256(path) != manifest[f"{kind}_sha256"]:
                raise ValueError(f"Existing {kind} differs from manifest")
        return {**manifest, "action": "verified_existing"}
    metadata = inspect_month(config["base_url"], month, opener)
    if metadata["status"] != "available_metadata":
        raise RuntimeError(f"Cannot verify remote ZIP: {metadata}")
    require_space(raw, metadata["zip_bytes"])
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix=f".{month}-", dir=raw) as temp:
        stage = Path(temp)
        archive = stage / f"{name}.zip"
        extracted = stage / f"{name}.csv"
        with opener(Request(metadata["url"], method="GET"), timeout=120) as response, archive.open("xb") as out:
            if response.status != 200:
                raise ValueError("Unexpected GET status")
            if metadata.get("etag") and response.headers.get("ETag") != metadata["etag"]:
                raise ValueError("Remote ZIP changed after HEAD")
            downloaded = 0
            while chunk := response.read(1024 * 1024):
                downloaded += len(chunk)
                if downloaded > metadata["zip_bytes"]:
                    raise ValueError("Download exceeds verified size")
                out.write(chunk)
        if archive.stat().st_size != metadata["zip_bytes"]:
            raise ValueError("Downloaded size mismatch")
        stats = extract_one(archive, extracted, config["expected_columns"])
        manifest = {"month": month, "source_url": metadata["url"], "etag": metadata.get("etag"),
                    "zip_bytes": archive.stat().st_size, "csv_bytes": extracted.stat().st_size,
                    "zip_sha256": sha256(archive), "csv_sha256": sha256(extracted),
                    **stats, "elapsed_seconds": round(time.monotonic() - started, 3),
                    "duplicate_ids_verified": False}
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        if destination.exists():
            raise FileExistsError(destination)
        os.rename(stage, destination)
    return {**manifest, "action": "ingested"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True)
    parser.add_argument("--execute", action="store_true", required=True,
                        help="Explicitly authorize this single-month download")
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    print(json.dumps(ingest(config, args.month), indent=2))


if __name__ == "__main__":
    main()
