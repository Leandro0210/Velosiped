import json
import hashlib
from pathlib import Path

import pandas as pd
import nbformat

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/olap"
SQL = ROOT / "sql/olap"

TOTAL = 1552701


def report(name):
    data = json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )

    assert data["status"] == "passed"

    return data


def csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)


def test_olap_source_integrity():
    r = report("olap_report.json")

    assert r["source_statistics"] == {
        "rows": TOTAL,
        "unique_rides": TOTAL,
        "trips": TOTAL
    }

    assert set(r["operations"]) == {
        "roll-up", "drill-down", "slice", "dice"
    }

    assert r["calendar_basis"] == "trip_start_date"
    assert r["delta_tables_modified"] is False

    stations = report("station_analysis_report.json")

    assert stations["source_versions"] == r["source_versions"]
    assert stations["delta_tables_modified"] is False


def test_sql_query_integrity():
    olap = report("olap_report.json")
    stations = report("station_analysis_report.json")

    executions = olap["executions"] + stations["executions"]

    assert len(executions) == 7
    assert sum(x["rows"] for x in executions) == 2639

    assert len({
        x["query"] for x in executions
    }) == 7

    for item in executions:
        text = (SQL / item["query"]).read_text(
            encoding="utf-8"
        )

        digest = hashlib.sha256(
            text.encode("utf-8")
        ).hexdigest()

        assert digest == item["sql_sha256"]

        assert len(csv(item["output"])) == item["rows"]
        assert item["elapsed_seconds"] >= 0


def test_rollup_hierarchy():
    data = csv(
        "01_rollup.csv",
        dtype={"anio_mes": str}
    )

    assert len(data) == 8

    monthly = data.loc[
        data["aggregation_level"] == "month"
    ]

    assert monthly.set_index(
        "anio_mes"
    )["trips"].to_dict() == {
        "202503": 11,
        "202504": 371376,
        "202505": 502615,
        "202506": 678699
    }

    for level in ["month", "quarter", "year", "total"]:
        frame = data.loc[
            data["aggregation_level"] == level
        ]

        assert frame["trips"].sum() == TOTAL
        assert frame["electric_trips"].sum() == 973858
        assert frame["member_trips"].sum() == 968755

    quarters = data.loc[
        data["aggregation_level"] == "quarter"
    ]

    assert quarters.set_index(
        "trimestre"
    )["trips"].to_dict() == {
        1: 11,
        2: 1552690
    }


def test_drilldown_hierarchy():
    data = csv("02_drilldown.csv")

    assert len(data) == 751

    days = data.loc[
        data["aggregation_level"] == "day"
    ]

    hours = data.loc[
        data["aggregation_level"] == "hour"
    ]

    month = data.loc[
        data["aggregation_level"] == "month"
    ]

    assert len(days) == 30
    assert len(hours) == 720
    assert len(month) == 1

    assert not hours.duplicated(["fecha", "hora"]).any()

    for frame in [days, hours, month]:
        assert frame["trips"].sum() == 678699

    pd.testing.assert_series_equal(
        hours.groupby("fecha")["trips"].sum().sort_index(),
        days.set_index("fecha")["trips"].sort_index()
    )

    peak = days.loc[days["trips"].idxmax()]

    assert peak["fecha"] == "2025-06-28"
    assert peak["trips"] == 31913


def test_hourly_demand():
    hourly = csv("03_hourly_demand.csv")

    assert set(hourly["hora"]) == set(range(24))
    assert hourly["hora"].is_unique

    assert hourly["trips"].sum() == 678699
    assert hourly["c3_trips"].sum() == 502105

    assert (hourly["c3_trips"] <= hourly["trips"]).all()

    peak = hourly.loc[hourly["trips"].idxmax()]

    assert peak["hora"] == 17
    assert peak["trips"] == 69573

    assert hourly.loc[
        hourly["hora"].isin([16, 17, 18]),
        "trips"
    ].sum() == 187406


def test_slice_selection():
    data = csv("04_slice.csv")

    assert len(data) == 30
    assert set(data["zona"]) == {"C3"}

    assert data["trips"].sum() == 502105

    assert set(data["segmento_comportamiento"]) == {
        "B0", "B1", "B2"
    }

    assert not data.duplicated([
        "zona",
        "segmento_comportamiento",
        "horario",
        "tipo_dia"
    ]).any()


def test_dice_selection():
    data = csv("05_dice.csv")
    sliced = csv("04_slice.csv")

    assert len(data) == 24
    assert data["trips"].sum() == 91985

    assert set(data["zona"]) == {"C3"}
    assert set(data["hora"]) == {16, 17, 18}

    assert set(data["segmento_comportamiento"]) == {
        "B0", "B2"
    }

    assert set(data["tipo_dia"]) == {"Laboral"}

    assert set(data["rideable_type"]) == {
        "classic_bike", "electric_bike"
    }

    expected = sliced.loc[
        sliced["segmento_comportamiento"].isin(["B0", "B2"])
        & (sliced["horario"] == "Tarde")
        & (sliced["tipo_dia"] == "Laboral"),
        "trips"
    ].sum()

    assert expected == data["trips"].sum()

    top = data.sort_values(
        "trips", ascending=False
    ).iloc[0]

    assert top["trips"] == 7026
    assert top["hora"] == 17
    assert top["segmento_comportamiento"] == "B2"
    assert top["rideable_type"] == "electric_bike"
    assert top["cliente"] == "Miembro"


def test_independent_gold_validation():
    r = report("olap_independent_validation.json")

    assert r["queries_validated"] == 5
    assert r["rows_validated"] == 837
    assert r["reference_rows"] == 60570
    assert r["represented_trips"] == TOTAL

    assert r["exact_count_validation"] is True
    assert r["mismatched_rows"] == 0
    assert r["gold_modified"] is False

    for result in r["results"]:
        assert result["mismatched_rows"] == 0
        assert result["maximum_mean_absolute_error"] <= 1e-6


def test_station_event_reconciliation():
    r = report("station_analysis_report.json")

    cohort = csv("06_dice_stations.csv")
    network = csv("07_station_temporal_balance.csv")

    assert len(cohort) == 651
    assert len(network) == 1151

    assert cohort["departures"].sum() == 91985
    assert cohort["arrivals"].sum() == 91985
    assert cohort["total_events"].sum() == 183970

    assert network["departures"].sum() == 140906
    assert network["arrivals"].sum() == 138475
    assert network["total_events"].sum() == 279381

    for frame, balance in [
        (cohort, "cohort_net_flow"),
        (network, "net_flow")
    ]:
        assert frame["estacion_sk"].is_unique

        assert (
            frame["departures"] + frame["arrivals"]
            == frame["total_events"]
        ).all()

        assert (
            frame["arrivals"] - frame["departures"]
            == frame[balance]
        ).all()

        assert len(
            frame.loc[frame["estacion_sk"] == 0]
        ) == 1

    assert cohort["cohort_net_flow"].sum() == 0
    assert network["net_flow"].sum() == -2431

    assert r["cohort_silver_validation"] == {
        "rows_compared": 651,
        "mismatched_rows": 0
    }

    assert r["network_silver_validation"] == {
        "rows_compared": 1151,
        "mismatched_rows": 0
    }


def test_station_priority_ranking():
    candidates = csv(
        "station_priority_candidates.csv",
        dtype={"station_id": str}
    )

    cohort = csv(
        "06_dice_stations.csv",
        dtype={"station_id": str}
    )

    expected = (
        cohort.loc[
            (cohort["estacion_sk"] != 0)
            & (cohort["departures"] > 0)
        ]
        .sort_values(
            ["departures", "estacion_sk"],
            ascending=[False, True]
        )
        .head(10)
    )

    assert len(candidates) == 10

    assert candidates["priority_rank"].tolist() == list(
        range(1, 11)
    )

    assert candidates["estacion_sk"].tolist() == (
        expected["estacion_sk"].tolist()
    )

    assert candidates["departures"].sum() == 10696

    assert candidates.iloc[0]["station_id"] == "CHI01747"
    assert candidates.iloc[0]["departures"] == 1675

    assert (candidates["network_net_flow"] < 0).sum() == 9
    assert (candidates["network_net_flow"] > 0).sum() == 1

    assert candidates["inventory_verification_required"].all()


def test_station_flow_extremes():
    network = csv("07_station_temporal_balance.csv")
    outflow = csv("station_top_net_outflow.csv")
    inflow = csv("station_top_net_inflow.csv")

    known = network.loc[
        network["estacion_sk"] != 0
    ]

    expected_outflow = known.loc[
        known["net_flow"] < 0
    ].sort_values(
        ["net_flow", "estacion_sk"],
        ascending=[True, True]
    ).head(10)

    expected_inflow = known.loc[
        known["net_flow"] > 0
    ].sort_values(
        ["net_flow", "estacion_sk"],
        ascending=[False, True]
    ).head(10)

    assert outflow["estacion_sk"].tolist() == (
        expected_outflow["estacion_sk"].tolist()
    )

    assert inflow["estacion_sk"].tolist() == (
        expected_inflow["estacion_sk"].tolist()
    )

    assert outflow.iloc[0]["station_id"] == "CHI00449"
    assert outflow.iloc[0]["net_flow"] == -854

    assert inflow.iloc[0]["station_id"] == "CHI00427"
    assert inflow.iloc[0]["net_flow"] == 372

    r = report("station_analysis_report.json")

    assert r["inventory_available"] is False
    assert r["confirmed_stockout"] is False
    assert r["redistribution_benefit_verified"] is False


def test_olap_notebook_and_figures():
    notebook = nbformat.read(
        str(OUT / "08_olap_analysis.executed.ipynb"),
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

    assert len(figures) == 8

    for figure in figures:
        assert figure.stat().st_size > 1000

        assert figure.read_bytes().startswith(
            b"\x89PNG\r\n\x1a\n"
        )

    assert (
        OUT / "08_olap_analysis.executed.html"
    ).stat().st_size > 1000

    summary = csv("all_olap_query_executions.csv")

    assert len(summary) == 7
    assert summary["rows"].sum() == 2639

    business = csv("olap_business_summary.csv")

    assert business["indicator"].is_unique
