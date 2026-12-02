import csv
import hashlib
import json

from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs/architecture"
OUT = ROOT / "docs/evidence/architecture"

OUT.mkdir(parents=True, exist_ok=True)


def load_json(relative_path):
    return json.loads(
        (ROOT / relative_path).read_text(encoding="utf-8")
    )


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


documents = [
    "current_architecture.md",
    "target_architecture.md",
    "scalability_resilience.md",
    "decisions.md",
    "component_inventory.csv"
]

for name in documents:
    path = DOCS / name

    assert path.is_file(), name
    assert path.stat().st_size > 100, name

    print("[OK] Architecture document:", name)


# Validate Mermaid document structure

for name in [
    "current_architecture.md",
    "target_architecture.md"
]:
    source = (DOCS / name).read_text(encoding="utf-8")

    fence = chr(96) * 3

    assert source.count(fence + "mermaid") == 1
    assert source.count(fence) == 2
    assert "flowchart TD" in source

    print("[OK] Mermaid document structure:", name)


# Validate component inventory

with (DOCS / "component_inventory.csv").open(
    encoding="utf-8", newline=""
) as handle:
    components = list(csv.DictReader(handle))

assert len(components) == 27

assert len({
    row["id"] for row in components
}) == len(components)

implemented = [
    row for row in components
    if row["status"] == "implemented"
]

proposed = [
    row for row in components
    if row["status"] == "proposed"
]

assert len(implemented) == 14
assert len(proposed) == 13

for row in components:
    reference = ROOT / row["reference"]

    assert reference.is_file(), row

    print(
        "[OK]",
        row["status"],
        row["component"]
    )


# Reconcile previous project evidence

lakehouse = load_json("config/lakehouse.json")
warehouse = load_json("config/warehouse.json")

assert len(lakehouse["tables"]) == 6
assert len(warehouse["tables"]) == 5

dashboard = load_json(
    "docs/evidence/dashboard/data/dashboard_data_report.json"
)

spatial = load_json(
    "docs/evidence/dashboard/data/spatial_data_report.json"
)

olap = load_json(
    "docs/evidence/olap/olap_report.json"
)

assert dashboard["status"] == "passed"
assert spatial["status"] == "passed"
assert olap["status"] == "passed"

assert dashboard["represented_trips"] == 1552701
assert dashboard["aggregated_rows"] == 60570
assert dashboard["validated_kpis"] == 36
assert dashboard["kpi_mismatches"] == 0

assert spatial["spatial_cells"] == 1498
assert spatial["aggregated_rows"] == 260918

assert spatial["filter_combination_mismatches"] == 0

assert olap["queries_executed"] == 5
assert len(olap["operations"]) == 4

print("[OK] Architecture statistics reconciled")


# Hypothetical capacity scenarios

scenarios = []

for vehicles in [1000, 10000, 50000]:
    events_per_second = vehicles / 30
    events_per_day = vehicles * 2880
    daily_gb = events_per_day * 500 / 1e9

    scenarios.append({
        "vehicles": vehicles,
        "event_interval_seconds": 30,
        "event_bytes": 500,
        "events_per_second": events_per_second,
        "events_per_day": events_per_day,
        "daily_gb": daily_gb,
        "retention_days": 7,
        "replication_factor": 3,
        "replicated_retention_gb": round(
            daily_gb * 7 * 3, 2
        ),
        "scenario_type": "hypothetical"
    })

assert scenarios[1]["events_per_day"] == 28800000

assert abs(
    scenarios[1]["replicated_retention_gb"] - 302.4
) < 1e-9

with (OUT / "capacity_scenarios.csv").open(
    "w", encoding="utf-8", newline=""
) as handle:
    writer = csv.DictWriter(
        handle,
        fieldnames=scenarios[0].keys(),
        lineterminator="\n"
    )

    writer.writeheader()
    writer.writerows(scenarios)

print("[OK] Capacity scenarios validated")


# Check previously executed tests

dashboard_tests = (
    ROOT / "docs/evidence/dashboard/dashboard_test_results.txt"
).read_text(encoding="utf-8")

regression_tests = (
    ROOT / "docs/evidence/dashboard/regression_test_results.txt"
).read_text(encoding="utf-8")

assert "Ran 18 tests" in dashboard_tests
assert dashboard_tests.rstrip().endswith("OK")
assert "109 passed" in regression_tests

print("[OK] Previous 127 automated tests confirmed")


# Generate architecture report

report = {
    "status": "passed",
    "validated_at_utc": datetime.now(timezone.utc).isoformat(),
    "documents_validated": len(documents),
    "mermaid_documents_checked": 2,
    "mermaid_rendering_verified": False,
    "components_documented": len(components),
    "implemented_components": len(implemented),
    "proposed_components": len(proposed),
    "missing_component_references": 0,
    "represented_trips": 1552701,
    "official_delta_tables": 11,
    "previous_automated_tests_passed": 127,
    "capacity_scenarios": len(scenarios),
    "streaming_deployed": False,
    "production_cluster_deployed": False,
    "production_load_tests_executed": False,
    "capacity_estimates_measured": False,
    "validation_scope": (
        "Documentation, references, historical evidence "
        "and capacity arithmetic"
    ),
    "documents": [
        {
            "path": (DOCS / name).relative_to(ROOT).as_posix(),
            "sha256": sha256(DOCS / name)
        }
        for name in documents
    ]
}

(OUT / "architecture_report.json").write_bytes(
    (
        json.dumps(report, indent=4, allow_nan=False)
        + "\n"
    ).encode("utf-8")
)

print(json.dumps(report, indent=2))
print("[OK] Reference architecture validated")
