import csv
import hashlib
import json

from collections import Counter, defaultdict
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs/governance"
OUT = ROOT / "docs/evidence/governance"

OUT.mkdir(parents=True, exist_ok=True)


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def load_json(relative):
    return json.loads(
        (ROOT / relative).read_text(encoding="utf-8")
    )


def write_csv(path, rows):
    assert rows

    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=list(rows[0]),
            lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


domains = read_csv(DOCS / "data_domains.csv")
assets = read_csv(DOCS / "data_catalog.csv")
dictionary = read_csv(DOCS / "data_dictionary.csv")
lineage = read_csv(DOCS / "data_lineage.csv")
kpis = read_csv(DOCS / "kpi_lineage.csv")
quality = read_csv(DOCS / "quality_responsibilities.csv")
raci = read_csv(DOCS / "raci.csv")

domain_index = {
    row["domain_id"]: row for row in domains
}

asset_index = {
    row["asset_id"]: row for row in assets
}

assert len(domains) == len(domain_index) == 6
assert len(assets) == len(asset_index) == 19

for row in domains:
    assert row["data_owner"].strip()
    assert row["data_steward"].strip()
    assert row["data_custodian"].strip()
    assert row["assignment_status"] == "proposed_role"

print("[OK] Six domains with formal role definitions")

for row in assets:
    assert row["domain_id"] in domain_index
    assert int(row["reference_rows"]) > 0
    assert row["grain"].strip()

    if row["layer"] == "Serving":
        assert (ROOT / row["location"]).is_file()

print("[OK] All catalog assets have assigned domains")

lakehouse = load_json("config/lakehouse.json")
warehouse = load_json("config/warehouse.json")

configured_tables = (
    set(lakehouse["tables"].values())
    | set(warehouse["tables"].values())
)

catalog_tables = {
    row["location"]
    for row in assets
    if row["format"] == "Delta"
}

assert len(configured_tables) == 11
assert configured_tables == catalog_tables

print("[OK] All eleven official Delta tables cataloged")

fields = {
    (row["asset_id"], row["field"])
    for row in dictionary
}

assert len(fields) == len(dictionary)

for row in dictionary:
    assert row["asset_id"] in asset_index
    assert row["data_type"].strip()
    assert row["nullable"] in {"yes", "no"}
    assert row["description"].strip()

print("[OK] Data dictionary validated:", len(dictionary))

graph = defaultdict(set)

for edge in lineage:
    source = edge["source_asset"]
    target = edge["target_asset"]

    assert source in asset_index
    assert target in asset_index
    assert source != target

    assert (ROOT / edge["implementation"]).is_file()

    graph[source].add(target)

assert len(lineage) == len({
    (row["source_asset"], row["target_asset"])
    for row in lineage
})


def reachable(source, target):
    visited = set()
    pending = [source]

    while pending:
        current = pending.pop()

        if current == target:
            return True

        if current in visited:
            continue

        visited.add(current)
        pending.extend(graph[current] - visited)

    return False


for edge in lineage:
    assert not reachable(
        edge["target_asset"],
        edge["source_asset"]
    )

for asset_id in asset_index:
    assert reachable("D01", asset_id), asset_id

assert reachable("D01", "D15")
assert reachable("D01", "D19")

print("[OK] Data lineage graph validated")


# Reconcile KPIs against historical Gold evidence

reference = read_csv(
    ROOT / "docs/evidence/business/business_kpis.csv"
)

gold = read_csv(
    ROOT / "docs/evidence/lakehouse/gold_business_kpis.csv"
)

reference_index = {
    row["kpi_id"]: row for row in reference
}

gold_global = {
    row["kpi_id"]: row
    for row in gold
    if row["source_month"] == "ALL"
}

assert len(reference_index) == 9
assert len(gold) == 36
assert len(gold_global) == 9

assert len(kpis) == len({
    row["kpi_id"] for row in kpis
}) == 9

validated_kpis = []

for row in kpis:
    code = row["kpi_id"]

    assert code in reference_index
    assert code in gold_global

    assert ("D04", row["gold_numerator"]) in fields

    if row["gold_denominator"]:
        assert (
            "D04",
            row["gold_denominator"]
        ) in fields

    assert reachable("D01", row["serving_asset"])
    assert (ROOT / row["consumer"]).is_file()

    historical = reference_index[code]
    observed = gold_global[code]

    numerator = int(float(observed["numerator"]))
    denominator = int(float(observed["denominator"]))

    assert numerator == int(float(historical["numerator"]))
    assert denominator == int(float(historical["denominator"]))
    assert denominator == 1552701

    value = (
        numerator
        if row["calculation"] == "SUM"
        else 100 * numerator / denominator
    )

    assert abs(value - float(observed["value"])) < 1e-8
    assert abs(value - float(historical["value"])) < 1e-8

    validated_kpis.append({
        "kpi_id": code,
        "numerator": numerator,
        "denominator": denominator,
        "reconstructed_value": value,
        "reference_value": float(historical["value"]),
        "status": "passed"
    })

write_csv(
    OUT / "kpi_lineage_validation.csv",
    validated_kpis
)

print("[OK] All nine KPI definitions reconciled")


# Reconcile quality evidence

quality_gold = read_csv(
    ROOT / "docs/evidence/lakehouse/gold_data_quality.csv"
)

affected = defaultdict(int)

for row in quality_gold:
    affected[row["rule_id"]] += int(row["affected_rows"])

expected = {
    "DQ01": 0,
    "DQ02": 0,
    "DQ03": 0,
    "DQ04": 1846,
    "DQ05": 325460,
    "DQ06": 337843,
    "DQ07": 0,
    "DQ08": 1828,
    "DQ09": 0,
    "DQ10": 0,
    "DQ_ANY": 506884
}

assert len(quality_gold) == 33
assert dict(affected) == expected

assert len(quality) == len({
    row["rule_id"] for row in quality
}) == 10

assert {
    row["rule_id"] for row in quality
} == set(expected) - {"DQ_ANY"}

quality_results = []

for row in quality:
    code = row["rule_id"]
    domain = domain_index[row["domain_id"]]

    if row["threshold_policy"] == "zero_tolerance":
        assert affected[code] == 0

    quality_results.append({
        "rule_id": code,
        "affected_rows": affected[code],
        "total_trips": 1552701,
        "affected_pct": 100 * affected[code] / 1552701,
        "data_owner": domain["data_owner"],
        "data_steward": domain["data_steward"],
        "response": row["response"]
    })

write_csv(
    OUT / "quality_governance_results.csv",
    quality_results
)

print("[OK] Ten quality rules reconciled with Gold")


# Validate RACI

assert len(raci) == 12

for row in raci:
    assignments = [
        value
        for key, value in row.items()
        if key != "activity"
    ]

    assert assignments.count("A") == 1
    assert "R" in assignments
    assert set(assignments) <= {"R", "A", "C", "I"}

print("[OK] RACI accountability validated")


# Confirm historical change preservation

before = ROOT / "docs/evidence/warehouse/scd_history_before.csv"
after = ROOT / "docs/evidence/warehouse/scd_history_after.csv"

assert before.read_bytes() == after.read_bytes()

scd = load_json(
    "docs/evidence/warehouse/scd_report.json"
)

assert scd["status"] == "passed"
assert scd["historical_report_preserved"] is True
assert scd["fact_table_modified"] is False

print("[OK] Historical change preservation verified")


# Verify required policies

policies = [
    "governance_policy.md",
    "incident_management.md",
    "change_management.md"
]

for name in policies:
    path = DOCS / name
    assert path.is_file()
    assert path.stat().st_size > 100

print("[OK] Governance policies verified")


# Final report

documents = sorted(
    path for path in DOCS.iterdir()
    if path.suffix in {".csv", ".md"}
)

report = {
    "status": "passed",
    "validated_at_utc": datetime.now(timezone.utc).isoformat(),
    "domains": len(domains),
    "catalog_assets": len(assets),
    "official_delta_tables": len(catalog_tables),
    "assets_without_owner": 0,
    "assets_without_steward": 0,
    "dictionary_fields": len(dictionary),
    "lineage_relationships": len(lineage),
    "lineage_cycles": 0,
    "kpis_reconciled": len(validated_kpis),
    "quality_rules_reconciled": len(quality_results),
    "quality_affected_trips": affected["DQ_ANY"],
    "represented_trips": 1552701,
    "raci_activities": len(raci),
    "policies_validated": len(policies),
    "historical_report_preserved": True,
    "role_assignments_are_proposed": True,
    "central_rbac_deployed": False,
    "documents": [
        {
            "path": path.relative_to(ROOT).as_posix(),
            "sha256": sha256(path)
        }
        for path in documents
    ]
}

(OUT / "governance_report.json").write_bytes(
    (
        json.dumps(report, indent=4, allow_nan=False)
        + "\n"
    ).encode("utf-8")
)

print(json.dumps(report, indent=2))
print("[OK] Data governance validated")
