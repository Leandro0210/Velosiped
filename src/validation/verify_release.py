import argparse
import hashlib
import json
import subprocess

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

parser = argparse.ArgumentParser()
parser.add_argument("--root", type=Path, default=ROOT)
args = parser.parse_args()

root = args.root.resolve()
evidence = root / "docs/evidence"


def load_json(path):
    return json.loads(
        path.read_text(encoding="utf-8")
    )


def verify(item, field="path"):
    relative = item[field].replace("\\", "/")
    path = root / relative

    assert path.is_file(), relative

    content = path.read_bytes()

    assert hashlib.sha256(content).hexdigest() == (
        item["sha256"]
    ), relative

    if "bytes" in item:
        assert len(content) == item["bytes"], relative

    return relative


verified = []

# Architecture and governance documents

for layer, expected in [
    ("architecture", 5),
    ("governance", 10)
]:
    report = load_json(
        evidence / layer / f"{layer}_report.json"
    )

    assert report["status"] == "passed"
    assert len(report["documents"]) == expected

    for item in report["documents"]:
        verified.append(verify(item))

    print("[OK]", layer, expected, "documents")


# Evidence manifests

for layer, expected in [
    ("architecture", 3),
    ("governance", 5),
    ("dashboard", 15),
    ("olap", 29)
]:
    manifest = load_json(
        evidence / layer / "manifest.json"
    )

    assert len(manifest) == expected

    for item in manifest:
        verified.append(verify(item))

    print("[OK]", layer, expected, "evidence files")


# Delta transaction logs

transactions = 0

for layer in ["lakehouse", "warehouse"]:
    manifest = load_json(
        evidence / layer / "transactions/manifest.json"
    )

    for item in manifest:
        verified.append(verify(item, "evidence"))
        transactions += 1

assert transactions == 17

print("[OK] All 17 Delta transactions verified")


# Historical SCD preservation

before = (
    evidence / "warehouse/scd_history_before.csv"
).read_bytes()

after = (
    evidence / "warehouse/scd_history_after.csv"
).read_bytes()

assert before == after

assert hashlib.sha256(before).hexdigest() == (
    "cc541532c345c094b95f0b2ddc6c7a51942"
    "db48217020ed1b2a70c790ed5c4b7"
)

print("[OK] Historical SCD reports preserved")


# Main analytical results

dashboard = load_json(
    evidence / "dashboard/data/dashboard_data_report.json"
)

governance = load_json(
    evidence / "governance/governance_report.json"
)

architecture = load_json(
    evidence / "architecture/architecture_report.json"
)

assert dashboard["status"] == "passed"
assert governance["status"] == "passed"
assert architecture["status"] == "passed"

assert dashboard["represented_trips"] == 1552701
assert dashboard["validated_kpis"] == 36
assert dashboard["kpi_mismatches"] == 0

assert governance["catalog_assets"] == 19
assert governance["dictionary_fields"] == 78
assert governance["lineage_cycles"] == 0
assert governance["quality_rules_reconciled"] == 10

assert architecture["streaming_deployed"] is False
assert architecture["production_cluster_deployed"] is False

print("[OK] Analytical results reconciled")


# Executed notebooks and figures

notebooks = sorted(
    (root / "notebooks").glob("*.ipynb")
)

executed = sorted(
    evidence.rglob("*.executed.ipynb")
)

figures = sorted(
    path for path in evidence.rglob("*.png")
    if path.parent.name == "figures"
)

assert len(notebooks) >= 8
assert len(executed) >= 8

print("[OK] Source notebooks:", len(notebooks))
print("[OK] Executed notebooks:", len(executed))
print("[OK] Evidence figures:", len(figures))


# Git revision

revision = subprocess.check_output(
    ["git", "rev-parse", "HEAD"],
    cwd=root,
    text=True
).strip()

assert len(verified) == 84

report = {
    "status": "passed",
    "git_revision": revision,
    "manifest_and_document_checks": len(verified),
    "delta_transactions_verified": transactions,
    "historical_report_preserved": True,
    "represented_trips": 1552701,
    "source_notebooks": len(notebooks),
    "executed_notebooks": len(executed),
    "evidence_figures": len(figures),
    "dashboard_kpis": 9,
    "catalog_assets": 19,
    "quality_rules": 10,
    "production_streaming_deployed": False,
    "full_pipeline_rebuilt": False,
    "validation_scope": "Versioned release evidence"
}

print(json.dumps(report, indent=2))
print("[OK] Release evidence validation completed")
