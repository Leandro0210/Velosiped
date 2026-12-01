import json
import hashlib
from pathlib import Path

import pandas as pd
import numpy as np
import nbformat

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/warehouse"

TOTAL = 1552701

CONFIG = json.loads(
    (ROOT / "config/warehouse.json")
    .read_text(encoding="utf-8")
)

def report(name):
    result = json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )

    assert result["status"] == "passed"

    return result

def csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)

def transaction(table, version):
    path = (
        ROOT
        / CONFIG["tables"][table]
        / "_delta_log"
        / f"{version:020d}.json"
    )

    assert path.exists(), path

    return [
        json.loads(line)
        for line in path.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip()
    ]


def test_dimension_inventory():
    r = report("dimensions_report.json")

    expected = {
        "dim_estacion": 2911,
        "dim_tiempo": 2208,
        "dim_usuario": 2,
        "dim_segmento": 9,
    }

    assert {
        key: value["rows"]
        for key, value in r["dimensions"].items()
    } == expected

    assert r["source_trips"] == TOTAL

    assert sum(expected.values()) == 5130


def test_dimension_surrogate_keys():
    r = report("dimensions_report.json")

    for name, info in r["dimensions"].items():
        data = csv(f"{name}.csv")

        key = info["surrogate_key"]

        assert len(data) == info["rows"]
        assert data[key].notna().all()
        assert data[key].is_unique

        assert info["unique_surrogate_keys"]
        assert info["unique_natural_keys"]
        assert info["stored_values_reconciled"]


def test_unknown_station_and_original_ids():
    station = csv(
        "dim_estacion.csv",
        dtype={"station_id": str}
    )

    unknown = station.loc[
        station["estacion_sk"] == 0
    ]

    assert len(unknown) == 1
    assert unknown["station_id"].isna().all()

    known = station.loc[
        station["estacion_sk"] != 0
    ]

    assert len(known) == 2910
    assert known["station_id"].notna().all()
    assert known["station_id"].is_unique

    assert known["station_name"].duplicated().any()


def test_calendar_coverage():
    calendar = csv("dim_tiempo.csv")

    assert len(calendar) == 2208

    assert calendar["fecha"].nunique() == 92

    assert calendar["fecha"].min() == "2025-03-31"
    assert calendar["fecha"].max() == "2025-06-30"

    assert not calendar.duplicated(
        ["fecha", "hora"]
    ).any()

    assert (
        calendar.groupby("fecha")["hora"].nunique() == 24
    ).all()

    march = calendar.loc[
        calendar["fecha"] == "2025-03-31"
    ]

    assert set(march["tiempo_sk"]) == set(
        range(2185, 2209)
    )


def test_dimension_source_coverage():
    r = report("dimensions_report.json")

    assert all(
        value == 0
        for value in r["source_coverage"].values()
    )

    assert r["temporal_validation"][
        "trips_before_nominal_period"
    ] == 11


def test_fact_grain_and_primary_keys():
    r = report("facts_report.json")

    s = r["statistics"]

    assert s["rows"] == TOTAL
    assert s["unique_rides"] == TOTAL
    assert s["unique_surrogate_keys"] == TOTAL
    assert s["represented_trips"] == TOTAL

    assert s["null_ride_ids"] == 0
    assert s["null_surrogate_keys"] == 0
    assert s["invalid_trip_counts"] == 0

    assert r["primary_key"] == "viaje_sk"
    assert r["natural_key"] == "ride_id"


def test_fact_foreign_keys():
    r = report("facts_report.json")

    assert len(r["foreign_keys"]) == 6

    assert all(
        value == 0
        for value in r["foreign_key_violations"].values()
    )

    for key in r["foreign_keys"]:
        assert r["statistics"][f"null_{key}"] == 0


def test_full_fact_reconciliation():
    r = report("facts_report.json")

    for name in [
        "storage_comparison",
        "source_comparison"
    ]:
        assert r[name]["compared_rows"] == TOTAL
        assert r[name]["mismatched_rows"] == 0


def test_station_role_reconciliation():
    r = csv("fact_station_roles.csv").set_index("role")

    assert r["events"].sum() == TOTAL * 2

    assert r.loc["origin", "events"] == TOTAL
    assert r.loc["destination", "events"] == TOTAL

    assert r.loc["origin", "unknown_events"] == 325460
    assert r.loc["destination", "unknown_events"] == 337843


def test_source_calendar_months():
    r = csv(
        "fact_source_calendar_comparison.csv",
        dtype={
            "source_month": str,
            "anio_mes": str
        }
    )

    assert r["trips"].sum() == TOTAL

    assert r.loc[
        r["source_month"] != r["anio_mes"],
        "trips"
    ].sum() == 262

    assert r.groupby("source_month")[
        "trips"
    ].sum().to_dict() == {
        "202504": 371341,
        "202505": 502456,
        "202506": 678904,
    }

    assert r.groupby("anio_mes")[
        "trips"
    ].sum().to_dict() == {
        "202503": 11,
        "202504": 371376,
        "202505": 502615,
        "202506": 678699,
    }


def test_incomplete_facts_preserved():
    s = report("facts_report.json")["statistics"]

    assert s["unknown_origin"] == 325460
    assert s["unknown_destination"] == 337843
    assert s["missing_distance"] == 1828
    assert s["quality_affected_trips"] == 506884


def test_segment_distribution():
    data = csv("fact_segment_distribution.csv")

    assert len(data) == 16
    assert data["trips"].sum() == TOTAL

    assert data.groupby(
        "segmento_comportamiento"
    )["trips"].sum().to_dict() == {
        "B0": 761710,
        "B1": 373229,
        "B2": 417762,
    }

    assert data.groupby("zona")[
        "trips"
    ].sum().to_dict() == {
        "C0": 1012,
        "C1": 1216,
        "C2": 62830,
        "C3": 1128557,
        "C4": 3031,
        "Movilidad dispersa": 356055,
    }


def test_scd2_interval_integrity():
    r = report("scd_report.json")

    data = csv(
        "dim_segmento_scd.csv",
        keep_default_na=False
    )

    assert len(data) == 10
    assert data["segmento_sk"].is_unique

    assert r["dimension_validation"][
        "current_versions"
    ] == 9

    assert r["dimension_validation"][
        "historical_versions"
    ] == 1

    assert r["dimension_validation"][
        "overlapping_intervals"
    ] == 0

    assert r["dimension_validation"][
        "invalid_intervals"
    ] == 0

    b1 = data.loc[
        data["codigo_segmento"] == "B1"
    ].sort_values("version_definicion")

    assert b1["segmento_sk"].tolist() == [8, 10]

    assert b1["version_definicion"].tolist() == [1, 2]

    assert b1.iloc[0]["vigente_hasta"] == "2025-07-01"
    assert b1.iloc[1]["vigente_desde"] == "2025-07-01"

    assert b1.iloc[1]["vigente_hasta"] == ""


def test_scd2_actual_delta_merge():
    r = report("scd_report.json")

    actions = transaction(
        "dim_segmento",
        r["dimension_version_after"]
    )

    commits = [
        item["commitInfo"]
        for item in actions
        if "commitInfo" in item
    ]

    assert len(commits) == 1

    commit = commits[0]

    assert commit["operation"] == "MERGE"

    metrics = commit["operationMetrics"]

    assert int(metrics["numTargetRowsUpdated"]) == 1
    assert int(metrics["numTargetRowsInserted"]) == 1
    assert int(metrics["numTargetRowsDeleted"]) == 0

    assert r["fact_table_modified"] is False

    assert r["fact_delta_version_before"] == (
        r["fact_delta_version_after"]
    )


def test_scd2_historical_report_preserved():
    before = OUT / "scd_history_before.csv"
    after = OUT / "scd_history_after.csv"

    assert before.read_bytes() == after.read_bytes()

    assert hashlib.sha256(
        before.read_bytes()
    ).digest() == hashlib.sha256(
        after.read_bytes()
    ).digest()

    data = pd.read_csv(after)

    assert len(data) == 48
    assert data["trips"].sum() == TOTAL

    b1 = data.loc[
        data["segmento"] == "B1"
    ]

    assert b1["trips"].sum() == 373229
    assert set(b1["segmento_sk"]) == {8}
    assert set(b1["version_definicion"]) == {1}


def test_scd2_boundary_resolution():
    data = csv("scd_boundary_test.csv")

    assert dict(zip(
        data["test_case"],
        data["segmento_comportamiento_sk"]
    )) == {
        "before": 8,
        "boundary": 10,
        "after": 10,
    }

    r = report("scd_report.json")

    assert r["new_definition_assigned_trips"] == 0
    assert r["synthetic_facts_persisted"] is False
    assert r["model_retrained"] is False

    assert all(
        value == 0
        for value in r[
            "invalid_fact_validity_intervals"
        ].values()
    )


def test_gold_reconciliation_and_kpis():
    r = report("gold_reconciliation_report.json")

    assert r["gold_tables_validated"] == 4
    assert r["total_gold_rows_reconciled"] == 68742
    assert r["missing_rows"] == 0
    assert r["unexpected_rows"] == 0

    for result in r["results"].values():
        assert result["actual_rows"] == result["expected_rows"]
        assert result["missing_rows"] == 0
        assert result["unexpected_rows"] == 0

    assert r["station_metadata_validation"][
        "missing_rows"
    ] == 0

    assert r["station_metadata_validation"][
        "unexpected_rows"
    ] == 0

    assert r["historical_scd_used"] is True
    assert r["gold_tables_modified"] is False
    assert r["fact_table_modified"] is False
    assert r["dimension_tables_modified"] is False

    actual = csv("warehouse_business_kpis.csv")

    expected = pd.read_csv(
        ROOT / "docs/evidence/lakehouse/gold_business_kpis.csv"
    )

    keys = ["source_month", "kpi_id"]

    actual = actual.sort_values(keys).reset_index(drop=True)
    expected = expected.sort_values(keys).reset_index(drop=True)

    assert len(actual) == 36

    for column in keys + ["numerator", "denominator"]:
        pd.testing.assert_series_equal(
            actual[column],
            expected[column]
        )

    np.testing.assert_allclose(
        actual["value"],
        expected["value"],
        rtol=1e-10,
        atol=1e-10
    )

    quality = csv("warehouse_data_quality.csv")

    assert len(quality) == 33

    assert quality.loc[
        quality["rule_id"] == "DQ_ANY",
        "affected_rows"
    ].sum() == 506884


def test_warehouse_notebook_and_figures():
    path = OUT / "07_dimensional_model.executed.ipynb"

    notebook = nbformat.read(
        str(path),
        as_version=4
    )

    for cell in notebook.cells:
        if cell.cell_type == "code":
            assert cell.execution_count is not None

            assert not any(
                output.get("output_type") == "error"
                for output in cell.outputs
            )

    figures = list(
        (OUT / "figures").glob("*.png")
    )

    assert len(figures) == 7

    for figure in figures:
        assert figure.stat().st_size > 1000

        assert figure.read_bytes().startswith(
            b"\x89PNG\r\n\x1a\n"
        )

    assert (
        OUT / "07_dimensional_model.executed.html"
    ).stat().st_size > 1000
