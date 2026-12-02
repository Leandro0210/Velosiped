import json
import hashlib
import shutil

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "docs/evidence/olap"
OUT = ROOT / "artifacts/dashboard"

FILES = [
    "olap_report.json",
    "station_analysis_report.json",
    "station_priority_candidates.csv",
    "station_top_net_outflow.csv",
    "station_top_net_inflow.csv"
]

OUT.mkdir(parents=True, exist_ok=True)

manifest = json.loads(
    (SOURCE / "manifest.json").read_text(encoding="utf-8")
)

index = {
    Path(item["path"]).name: item
    for item in manifest
}

exported = []

for name in FILES:
    source = SOURCE / name
    destination = OUT / name

    item = index[name]

    digest = hashlib.sha256(
        source.read_bytes()
    ).hexdigest()

    assert digest == item["sha256"], name
    assert source.stat().st_size == item["bytes"]

    shutil.copyfile(source, destination)

    exported.append({
        "file": name,
        "sha256": digest,
        "bytes": destination.stat().st_size
    })

    print("[OK]", name)

report = json.loads(
    (OUT / "station_analysis_report.json")
    .read_text(encoding="utf-8")
)

assert report["status"] == "passed"
assert report["cohort_trips"] == 91985
assert report["priority_candidates"] == 10

result = {
    "status": "passed",
    "source": "docs/evidence/olap",
    "scope": "historical_fixed_scenario",
    "files": exported
}

(OUT / "operations_manifest.json").write_text(
    json.dumps(result, indent=4),
    encoding="utf-8"
)

print("[OK] Operational evidence exported and verified")
