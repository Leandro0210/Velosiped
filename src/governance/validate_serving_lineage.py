import csv
import hashlib
import json
import math

import pandas as pd

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs/governance"
OUT = ROOT / "docs/evidence/governance"
DATA = ROOT / "docs/evidence/dashboard/data"


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


dictionary = {
    (row["asset_id"], row["field"])
    for row in read_csv(DOCS / "data_dictionary.csv")
}

lineage = read_csv(DOCS / "kpi_lineage.csv")

manifest = json.loads(
    (DATA / "dashboard_data_report.json")
    .read_text(encoding="utf-8")
)

for item in manifest["files"]:
    digest = hashlib.sha256(
        (DATA / item["file"]).read_bytes()
    ).hexdigest()

    assert digest == item["sha256"]

demand = pd.read_parquet(DATA / "demand.parquet")
reference = pd.read_parquet(DATA / "reference_kpis.parquet")

assert len(demand) == 60570
assert demand["trips"].sum() == 1552701
assert len(reference) == 36

results = []

for row in lineage:

    for field in row["raw_fields"].split("|"):
        assert ("D02", field) in dictionary

    for field in row["silver_fields"].split("|"):
        assert ("D03", field) in dictionary

    numerator_field = row["gold_numerator"]

    assert numerator_field in demand.columns
    assert row["serving_asset"] == "D15"

    assert row["calculation"] in {
        "SUM", "PERCENTAGE"
    }

    periods = sorted(
        demand["source_month"].unique()
    ) + ["ALL"]

    for period in periods:

        selected = (
            demand
            if period == "ALL"
            else demand.loc[
                demand["source_month"] == period
            ]
        )

        numerator = int(
            selected[numerator_field].sum()
        )

        denominator = int(selected["trips"].sum())

        if row["calculation"] == "SUM":
            value = numerator

        else:
            assert row["gold_denominator"] == "trips"
            value = 100 * numerator / denominator

        observed = reference.loc[
            (reference["source_month"] == period)
            & (reference["kpi_id"] == row["kpi_id"])
        ]

        assert len(observed) == 1

        observed = observed.iloc[0]

        assert numerator == int(observed["numerator"])
        assert denominator == int(observed["denominator"])

        assert math.isclose(
            value,
            float(observed["value"]),
            rel_tol=0,
            abs_tol=1e-8
        )

        results.append({
            "kpi_id": row["kpi_id"],
            "source_month": period,
            "source_column": numerator_field,
            "numerator": numerator,
            "denominator": denominator,
            "reconstructed_value": value,
            "reference_value": float(observed["value"]),
            "status": "passed"
        })

    print("[OK]", row["kpi_id"], "source-to-serving lineage")

assert len(results) == 36

pd.DataFrame(results).to_csv(
    OUT / "serving_lineage_validation.csv",
    index=False,
    lineterminator="\n"
)

print("[OK] Raw and Silver dictionary references verified")
print("[OK] All 36 serving KPI values reconciled")
