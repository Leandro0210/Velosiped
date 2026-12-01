import json
from pathlib import Path
from urllib.parse import unquote

import numpy as np
import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/lakehouse"

TOTAL = 1552701

MONTHLY = {
    "202504": 371341,
    "202505": 502456,
    "202506": 678904,
}


def load_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )


def load_csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)


def delta_actions(path, version):
    file = (
        path / "_delta_log"
        / f"{version:020d}.json"
    )

    assert file.is_file(), file

    return [
        json.loads(line)
        for line in file.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]


def added_files(actions):
    return [
        row["add"]
        for row in actions
        if "add" in row
    ]


def removed_files(actions):
    return [
        row["remove"]
        for row in actions
        if "remove" in row
    ]


def assert_file_exists(root, relative):
    direct = root / relative
    decoded = root / unquote(relative)

    assert (
        direct.is_file()
        or decoded.is_file()
    ), relative


@pytest.fixture(scope="module")
def bronze():
    return load_json("bronze_report.json")


@pytest.fixture(scope="module")
def silver():
    return load_json("silver_report.json")


@pytest.fixture(scope="module")
def gold():
    return load_json("gold_report.json")


@pytest.fixture(scope="module")
def compaction():
    return load_json("compaction_report.json")


@pytest.fixture(scope="module")
def travel():
    return load_json("time_travel_report.json")


def test_bronze_source_integrity(bronze):
    assert bronze["status"] == "passed"
    assert bronze["format"] == "delta"

    assert len(bronze["source_files"]) == 3

    assert all(
        item["hash_verified"]
        for item in bronze["source_files"]
    )

    assert all(
        len(item["sha256"]) == 64
        for item in bronze["source_files"]
    )

    assert len(bronze["original_columns"]) == 13
    assert len(bronze["metadata_columns"]) == 4

    assert bronze["source_statistics"] == (
        bronze["bronze_statistics"]
    )

    assert bronze["bronze_statistics"] == {
        "rows": TOTAL,
        "unique_ride_ids": TOTAL,
        "missing_ride_ids": 0,
        "monthly_trips": MONTHLY,
    }

    assert bronze[
        "original_values_comparison"
    ] == {
        "compared_rows": TOTAL,
        "mismatched_rows": 0,
    }


def test_bronze_transaction_log(bronze):
    path = ROOT / bronze["table_path"]

    actions = delta_actions(path, 0)

    files = added_files(actions)

    assert len(files) == bronze["active_data_files"]

    assert sum(
        int(row["size"])
        for row in files
    ) == bronze["active_data_bytes"]

    assert {
        row["partitionValues"]["source_month"]
        for row in files
    } == set(MONTHLY)

    for row in files:
        assert_file_exists(path, row["path"])

    assert not removed_files(actions)


def test_silver_preserves_all_trips(silver):
    assert silver["status"] == "passed"

    assert silver["source_bronze_version"] == 0

    assert silver["source_trips"] == TOTAL
    assert silver["silver_trips"] == TOTAL
    assert silver["unique_rides"] == TOTAL

    assert silver["discarded_trips"] == 0
    assert silver["monthly_trips"] == MONTHLY

    assert not silver["observed_distance_imputed"]

    assert silver[
        "stored_values_comparison"
    ] == {
        "compared_rows": TOTAL,
        "mismatched_rows": 0,
    }

    assert silver[
        "behavior_model_version"
    ] == "bkm_v1"

    assert silver[
        "spatial_model_version"
    ] == "optics_v1"


def test_silver_quality_rules(silver):
    rules = load_csv(
        "silver_quality_rules.csv"
    ).set_index("rule_id")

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
    }

    assert rules["affected_rows"].to_dict() == expected

    assert rules["reconciled"].all()

    np.testing.assert_allclose(
        rules["affected_pct"],
        rules["affected_rows"] / TOTAL * 100,
    )

    stats = silver["quality_statistics"]

    assert stats["both_stations_missing"] == 156455
    assert stats["either_station_missing"] == 506848
    assert stats["rows_with_quality_issues"] == 506884
    assert stats["distance_missing"] == 1828


def test_silver_monthly_quality(silver):
    table = load_csv(
        "silver_monthly_quality.csv",
        dtype={"source_month": str},
    )

    assert table.set_index(
        "source_month"
    )["trips"].to_dict() == MONTHLY

    assert table[
        "distance_missing"
    ].tolist() == [289, 551, 988]

    assert table[
        "rows_with_quality_issues"
    ].sum() == 506884

    np.testing.assert_allclose(
        table["distance_missing_pct"],
        table["distance_missing"]
        / table["trips"] * 100,
    )


def test_silver_factorial_reconciliation(silver):
    result = silver[
        "factorial_reconciliation"
    ]

    assert result["reference_profiles"] == 23252
    assert result["silver_profiles"] == 23252

    assert result["represented_trips"] == TOTAL
    assert result["mismatched_profiles"] == 0

    assignments = silver["assignment_statistics"]

    assert assignments["rows"] == TOTAL
    assert assignments["unique_rides"] == TOTAL
    assert assignments["invalid_assignments"] == 0


def test_gold_tables_and_grains(gold):
    assert gold["status"] == "passed"

    assert gold["represented_trips"] == TOTAL
    assert gold["source_silver_version"] == 0

    assert gold["tables_created_or_validated"] == 4

    expected = {
        "gold_segment": 60570,
        "gold_station": 8103,
        "gold_kpis": 36,
        "gold_quality": 33,
    }

    for name, table in gold["tables"].items():
        assert table["rows"] == expected[name]

        assert table["format"] == "delta"

        assert table["missing_rows"] == 0
        assert table["unexpected_rows"] == 0

        assert table["source_silver_version"] == 0

        path = ROOT / table["table_path"]

        actions = delta_actions(
            path,
            table["latest_delta_version"]
        )

        files = added_files(actions)

        assert len(files) == table["active_data_files"]

        for row in files:
            assert_file_exists(path, row["path"])


def test_gold_integrated_demand(gold):
    actual = load_csv(
        "gold_zone_behavior_matrix.csv",
        index_col=0,
    )

    reference = pd.read_csv(
        ROOT
        / "docs/evidence/business"
        / "zone_behavior_matrix.csv",
        index_col=0,
    )

    pd.testing.assert_frame_equal(
        actual,
        reference,
        check_dtype=False,
    )

    assert actual.to_numpy().sum() == TOTAL

    demand = load_csv(
        "gold_integrated_demand.csv",
        dtype={"mes": str},
    )

    assert len(demand) == 457

    assert demand["trips"].sum() == TOTAL

    assert demand.groupby(
        "mes"
    )["trips"].sum().to_dict() == MONTHLY

    assert gold[
        "segment_validation"
    ]["integrated_demand_reconciled"]


def test_gold_station_roles(gold):
    station = load_csv(
        "gold_station_monthly.csv",
        dtype={"source_month": str},
    )

    assert len(station) == 6

    assert station["events"].sum() == TOTAL * 2

    for _, group in station.groupby("role"):
        assert group.set_index(
            "source_month"
        )["events"].to_dict() == MONTHLY

    missing = station.groupby(
        "role"
    )["missing_station_events"].sum().to_dict()

    assert missing == {
        "origin": 325460,
        "destination": 337843,
    }

    assert gold[
        "station_validation"
    ]["total_station_events"] == TOTAL * 2


def test_gold_kpi_reconciliation(gold):
    kpis = load_csv(
        "gold_business_kpis.csv",
        dtype={"source_month": str},
    )

    assert len(kpis) == 36

    quarter = kpis[
        kpis["period_level"] == "quarter"
    ].set_index("kpi_id")

    monthly = kpis[
        kpis["period_level"] == "month"
    ]

    reference = pd.read_csv(
        ROOT
        / "docs/evidence/business/business_kpis.csv"
    ).set_index("kpi_id")

    quarter = quarter.loc[reference.index]

    for field in ["numerator", "denominator"]:
        np.testing.assert_array_equal(
            quarter[field],
            reference[field],
        )

        np.testing.assert_array_equal(
            monthly.groupby("kpi_id")[field]
            .sum().loc[quarter.index],
            quarter[field],
        )

    np.testing.assert_allclose(
        quarter["value"],
        reference["value"],
    )

    for row in kpis.itertuples():
        expected = (
            row.numerator
            if row.metric_type == "count"
            else row.numerator
            / row.denominator * 100
        )

        assert row.value == pytest.approx(expected)

    assert gold[
        "kpi_validation"
    ]["mismatched_kpis"] == 0


def test_gold_quality_reconciliation(gold):
    quality = load_csv(
        "gold_data_quality.csv"
    )

    assert len(quality) == 33

    assert quality[
        "affected_rows"
    ].between(0, quality["trips"]).all()

    np.testing.assert_allclose(
        quality["affected_pct"],
        quality["affected_rows"]
        / quality["trips"] * 100,
    )

    summary = quality[
        quality["rule_id"] == "DQ_ANY"
    ]

    assert summary["affected_rows"].sum() == 506884

    assert gold[
        "quality_validation"
    ]["mismatched_quality_counts"] == 0


def test_compaction_results(compaction):
    assert compaction["status"] == "passed"

    assert compaction["version_before"] == 0
    assert compaction["version_after"] == 1

    assert compaction["active_files_before"] == 48
    assert compaction["active_files_after"] == 3

    assert compaction["files_reduced"] == 45

    assert compaction[
        "file_reduction_pct"
    ] == pytest.approx(93.75)

    assert compaction["trips_before"] == TOTAL
    assert compaction["trips_after"] == TOTAL

    assert compaction[
        "row_comparison"
    ] == {
        "compared_rows": TOTAL,
        "mismatched_rows": 0,
    }

    assert compaction["quality_statistics_preserved"]

    assert compaction["historical_snapshot_readable"]

    assert not compaction["vacuum_executed"]


def test_compaction_transaction_log(compaction):
    path = ROOT / compaction["table_path"]

    initial = delta_actions(path, 0)
    optimized = delta_actions(path, 1)

    old_files = added_files(initial)
    new_files = added_files(optimized)
    removed = removed_files(optimized)

    assert len(old_files) == 48
    assert len(new_files) == 3
    assert len(removed) == 48

    assert {
        row["path"] for row in removed
    } == {
        row["path"] for row in old_files
    }

    assert all(
        not row["dataChange"]
        for row in new_files + removed
    )

    for row in old_files + new_files:
        assert_file_exists(path, row["path"])

    assert sum(
        row["size"] for row in new_files
    ) == compaction["active_bytes_after"]

    operations = [
        row["commitInfo"]["operation"]
        for row in optimized
        if "commitInfo" in row
    ]

    assert operations == ["OPTIMIZE"]


def test_time_travel_snapshots(travel):
    assert travel["status"] == "passed"

    assert travel["version_0"] == {
        "rows": 9,
        "represented_trips": 371341,
        "months": 1,
    }

    assert travel["version_1"] == {
        "rows": 27,
        "represented_trips": TOTAL,
        "months": 3,
    }

    assert travel["additional_trips_represented"] == (
        TOTAL - 371341
    )

    assert travel["sql_version_0_trips"] == 371341
    assert travel["sql_version_1_trips"] == TOTAL

    assert travel["historical_snapshot_verified"]
    assert travel["latest_snapshot_verified"]

    assert not travel["production_gold_modified"]
    assert not travel["synthetic_records_added"]

    assert not travel["vacuum_executed"]


def test_time_travel_transaction_log(travel):
    path = ROOT / travel["experimental_table"]

    version_zero = delta_actions(path, 0)
    version_one = delta_actions(path, 1)

    assert not removed_files(version_zero)
    assert not removed_files(version_one)

    files_zero = added_files(version_zero)
    files_one = added_files(version_one)

    assert len(files_zero) == 1
    assert len(files_one) == 1

    for row in files_zero + files_one:
        assert_file_exists(path, row["path"])

    commit = next(
        row["commitInfo"]
        for row in version_one
        if "commitInfo" in row
    )

    assert commit["operation"] == "WRITE"

    assert commit[
        "operationParameters"
    ]["mode"] == "Append"

    assert int(
        commit["operationMetrics"]["numOutputRows"]
    ) == 18


def test_time_travel_kpis():
    actual = load_csv(
        "time_travel_kpi_comparison.csv"
    )

    gold = load_csv(
        "gold_business_kpis.csv",
        dtype={"source_month": str},
    )

    assert len(actual) == 18

    for version, reference in [
        (
            0,
            gold[gold["source_month"] == "202504"]
        ),
        (
            1,
            gold[gold["period_level"] == "quarter"]
        ),
    ]:
        group = actual[
            actual["delta_version"] == version
        ].set_index("kpi_id").sort_index()

        reference = reference.set_index(
            "kpi_id"
        ).sort_index()

        for field in ["numerator", "denominator"]:
            np.testing.assert_array_equal(
                group[field],
                reference[field],
            )

        np.testing.assert_allclose(
            group["value"],
            reference["value"],
        )


def test_lakehouse_inventory():
    inventory = load_csv(
        "lakehouse_inventory.csv"
    )

    assert len(inventory) == 6

    assert inventory["table"].is_unique

    assert inventory.groupby(
        "layer"
    ).size().to_dict() == {
        "Bronze": 1,
        "Silver": 1,
        "Gold": 4,
    }

    silver = inventory[
        inventory["layer"] == "Silver"
    ].iloc[0]

    assert silver["version"] == 1
    assert silver["active_files"] == 3


def test_lakehouse_notebook_and_figures():
    notebook = load_json(
        "06_lakehouse_medallion.executed.ipynb"
    )

    cells = [
        cell for cell in notebook["cells"]
        if cell["cell_type"] == "code"
    ]

    assert cells

    for cell in cells:
        assert cell["execution_count"] is not None

        assert all(
            output["output_type"] != "error"
            for output in cell["outputs"]
        )

    figures = list(
        (OUT / "figures").glob("*.png")
    )

    assert len(figures) == 8

    for figure in figures:
        with figure.open("rb") as file:
            assert file.read(8) == bytes.fromhex(
                "89504e470d0a1a0a"
            )

    html = OUT / "06_lakehouse_medallion.executed.html"

    assert html.is_file()
    assert html.stat().st_size > 0
