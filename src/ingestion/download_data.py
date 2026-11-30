import csv
import hashlib
import json
import shutil
import zipfile

from datetime import datetime, timezone
from pathlib import Path

import requests


ROOT = Path(__file__).resolve().parents[2]

EXPECTED_COLUMNS = {
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
}


def sha256_file(path):
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def download_file(url, destination):
    if destination.exists():
        print(f"[SKIP] Existing ZIP: {destination.name}")
        return

    temporary = destination.with_suffix(".zip.part")

    print(f"[DOWNLOAD] {url}")

    try:
        with requests.get(
            url,
            stream=True,
            timeout=(30, 120),
        ) as response:
            response.raise_for_status()

            with temporary.open("wb") as file:
                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        file.write(chunk)

        if not zipfile.is_zipfile(temporary):
            raise ValueError("Downloaded file is not a valid ZIP")

        temporary.replace(destination)

    finally:
        temporary.unlink(missing_ok=True)

    print(f"[OK] Downloaded: {destination.name}")


def extract_csv(zip_path, csv_path):
    temporary = csv_path.with_suffix(".csv.part")

    try:
        with zipfile.ZipFile(zip_path) as archive:
            members = [
                name for name in archive.namelist()
                if name.lower().endswith(".csv")
                and not name.startswith("__MACOSX/")
                and not Path(name).name.startswith("._")
            ]

            if len(members) != 1:
                raise ValueError(
                    f"Expected one CSV in {zip_path.name}, "
                    f"found {len(members)}"
                )

            with archive.open(members[0]) as source:
                with temporary.open("wb") as destination:
                    shutil.copyfileobj(source, destination)

        with temporary.open(
            encoding="utf-8-sig", newline=""
        ) as file:
            columns = next(csv.reader(file), [])

        missing = EXPECTED_COLUMNS - set(columns)

        if missing:
            raise ValueError(
                f"Missing columns: {sorted(missing)}"
            )

        temporary.replace(csv_path)

    finally:
        temporary.unlink(missing_ok=True)

    print(f"[OK] Extracted: {csv_path.name}")

    return columns


def main():
    config_path = ROOT / "config" / "dataset.json"

    config = json.loads(
        config_path.read_text(encoding="utf-8")
    )

    raw_dir = ROOT / config["raw_directory"]
    raw_dir.mkdir(parents=True, exist_ok=True)

    manifest = {
        "provider": config["provider"],
        "city": config["city"],
        "processed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "files": [],
    }

    for month in config["months"]:
        filename = f"{month}-divvy-tripdata"

        zip_path = raw_dir / f"{filename}.zip"
        csv_path = raw_dir / f"{filename}.csv"

        url = f"{config['base_url']}/{filename}.zip"

        download_file(url, zip_path)

        columns = extract_csv(zip_path, csv_path)

        record = {
            "month": month,
            "source_url": url,
            "zip_file": zip_path.name,
            "csv_file": csv_path.name,
            "zip_bytes": zip_path.stat().st_size,
            "csv_bytes": csv_path.stat().st_size,
            "zip_sha256": sha256_file(zip_path),
            "csv_sha256": sha256_file(csv_path),
            "columns": columns,
        }

        manifest["files"].append(record)

        print(
            f"[OK] {month}: "
            f"{record['csv_bytes'] / 1024**2:.2f} MiB, "
            f"{len(columns)} columns"
        )

    manifest_path = raw_dir / "manifest.json"
    temporary = manifest_path.with_suffix(".json.part")

    temporary.write_text(
        json.dumps(manifest, indent=4),
        encoding="utf-8",
    )

    temporary.replace(manifest_path)

    print("[OK] Data manifest generated")
    print("[OK] Divvy ingestion completed successfully")


if __name__ == "__main__":
    main()
