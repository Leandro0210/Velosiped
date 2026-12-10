"""Sequential, resumable ingestion of the complete V2 target scope."""
import argparse
import json
import os
import sys
import tempfile
from collections import Counter
from pathlib import Path

from src.v2.ingest_month import ingest
from src.v2.preflight import CONFIG, ROOT, months_for


def validate_month(record, month, columns):
    if record["month"] != month or record["rows"] <= 0:
        raise ValueError(f"Invalid manifest for {month}")
    if record["missing_ride_ids"] != 0:
        raise ValueError(f"Missing identifiers: {month}")
    if len(record["columns"]) != len(columns) or set(record["columns"]) != set(columns):
        raise ValueError(f"Unexpected columns: {month}")
    for key in ("customer_counts", "bike_counts"):
        counts = record[key]
        if any(type(v) is not int or v < 0 for v in counts.values()) or sum(counts.values()) != record["rows"]:
            raise ValueError(f"Unreconciled {key}: {month}")


def run_batch(config, root=ROOT, ingest_one=ingest):
    months = months_for(config["target_years"])
    raw = root / "data/v2/raw"
    if (root / config["raw_directory"]).resolve() != raw.resolve():
        raise ValueError("Only isolated V2 raw path is permitted")
    if any(p.is_symlink() for p in (root / "data", root / "data/v2", raw)):
        raise ValueError("Refusing symlinked raw path")
    records = []
    customers, bikes = Counter(), Counter()
    for index, month in enumerate(months, 1):
        print(f"[{index}/{len(months)}] {month}", file=sys.stderr, flush=True)
        record = ingest_one(config, month, root=root)
        validate_month(record, month, config["expected_columns"])
        customers.update(record["customer_counts"])
        bikes.update(record["bike_counts"])
        records.append(record)
        print(f"[OK] {month}: {record['rows']} rows ({record['action']})",
              file=sys.stderr, flush=True)
    rows = sum(r["rows"] for r in records)
    result = {
        "status": "ingestion_complete",
        "scope": "target",
        "months": months,
        "months_verified": len(records),
        "rows": rows,
        "zip_bytes": sum(r["zip_bytes"] for r in records),
        "csv_bytes": sum(r["csv_bytes"] for r in records),
        "customer_counts": dict(customers),
        "bike_counts": dict(bikes),
        "monthly_trips": {r["month"]: r["rows"] for r in records},
        "duplicate_ids_verified": False,
        "timestamp_coverage_verified": False,
        "files": records,
    }
    raw.mkdir(parents=True, exist_ok=True)
    destination = raw / "manifest.json"
    fd, name = tempfile.mkstemp(prefix=".manifest-", suffix=".json", dir=raw)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(result, out, indent=2)
            out.write("\n")
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", required=True,
                        help="Explicitly authorize sequential target-scope downloads")
    parser.parse_args()
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    result = run_batch(config)
    print(json.dumps({k: v for k, v in result.items() if k != "files"}, indent=2))


if __name__ == "__main__":
    main()
