"""Read-only V2 inventory and remote ZIP metadata. No downloads or writes."""
import argparse
import json
import shutil
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "config/v2/dataset.json"


def months_for(years):
    if not years or any(type(y) is not int or not 2000 <= y <= 2100 for y in years):
        raise ValueError("Expected non-empty calendar years")
    if len(set(years)) != len(years):
        raise ValueError("Duplicate years")
    return [f"{y:04d}{m:02d}" for y in sorted(years) for m in range(1, 13)]


def inspect_month(base_url, month, opener=urlopen):
    url = f"{base_url.rstrip('/')}/{month}-divvy-tripdata.zip"
    record = {"month": month, "url": url, "status": "unverified", "zip_bytes": None}
    try:
        with opener(Request(url, method="HEAD"), timeout=20) as response:
            size = response.headers.get("Content-Length")
            record["http_status"] = response.status
            record["etag"] = response.headers.get("ETag")
            if response.status == 200 and size is not None and int(size) > 0:
                record.update(status="available_metadata", zip_bytes=int(size))
            else:
                record["error"] = "Missing positive size or unexpected HTTP status"
    except HTTPError as error:
        record.update(http_status=error.code, error=str(error))
    except (URLError, OSError, ValueError) as error:
        record["error"] = str(error)
    return record


def summarize(records):
    return {
        "months_requested": len(records),
        "months_available_metadata": sum(x["status"] == "available_metadata" for x in records),
        "known_zip_bytes": sum(x["zip_bytes"] or 0 for x in records),
        "complete_metadata": bool(records) and all(x["status"] == "available_metadata" for x in records),
        "schema_verified": False,
        "decompressed_size_verified": False,
    }


def inventory(root):
    result = {}
    for name in ("data/raw", "data/lakehouse", "artifacts", "docs/evidence",
                 "data/v2", "artifacts/v2"):
        path = root / name
        result[name] = {"exists": path.exists(), "directory": path.is_dir()}
    usage = shutil.disk_usage(root)
    return {"root": str(root), "disk_free_bytes": usage.free,
            "disk_total_bytes": usage.total, "paths": result}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=["minimum", "target"], default="target")
    parser.add_argument("--local-only", action="store_true")
    args = parser.parse_args(argv)
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    months = months_for(config[f"{args.scope}_years"])
    records = [] if args.local_only else [
        inspect_month(config["base_url"], month) for month in months
    ]
    summary = summarize(records)
    report = {"scope": args.scope, "planned_months": months,
              "local": inventory(ROOT), "remote_checked": not args.local_only,
              "remote": summary, "files": records,
              "download_authorized": False,
              "note": "HEAD checks ZIP metadata only. Measure extraction and Spark storage separately."}
    print(json.dumps(report, indent=2))
    return 0 if args.local_only or summary["complete_metadata"] else 2


if __name__ == "__main__":
    sys.exit(main())
