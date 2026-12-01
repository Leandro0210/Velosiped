import json
import hashlib
import sys
import time
from pathlib import Path

import pandas as pd

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0, str(ROOT / "src/warehouse")
)

from build_dimensions import (
    create_delta_spark,
    table_path,
)

from build_facts import (
    read_dimensions,
    decode_facts,
)


CONFIG = json.loads(
    (ROOT / "config/olap.json")
    .read_text(encoding="utf-8")
)

OUT = ROOT / "artifacts/olap"

WAREHOUSE = ROOT / "artifacts/warehouse"

SQL = ROOT / "sql/olap"

TOTAL = CONFIG["expected_trips"]


def report(name):
    result = json.loads(
        (WAREHOUSE / name).read_text(encoding="utf-8")
    )

    assert result["status"] == "passed"

    return result


def latest_version(spark, name):
    return int(
        DeltaTable.forPath(
            spark, str(table_path(name))
        ).history(1).select("version").first()[0]
    )


def snapshot(spark, name, version):
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(table_path(name)))
    )


def create_analytical_view(spark):
    facts_report = report("facts_report.json")

    scd_report = report("scd_report.json")

    reconciliation = report(
        "gold_reconciliation_report.json"
    )

    dimensions, versions = read_dimensions(spark)

    versions["dim_segmento"] = scd_report[
        "dimension_version_after"
    ]

    dimensions["dim_segmento"] = snapshot(
        spark,
        "dim_segmento",
        versions["dim_segmento"]
    )

    assert versions == reconciliation[
        "dimension_versions"
    ]

    versions["fact_viajes"] = facts_report[
        "fact_delta_version"
    ]

    for name, version in versions.items():
        assert latest_version(
            spark, name
        ) == version

    facts = snapshot(
        spark,
        "fact_viajes",
        versions["fact_viajes"]
    ).select(
        "ride_id",
        "source_month",
        "estacion_origen_sk",
        "estacion_destino_sk",
        "tiempo_sk",
        "usuario_sk",
        "segmento_espacial_sk",
        "segmento_comportamiento_sk",
        "rideable_type",
        "duration_min",
        "distance_km",
        "has_quality_issue",
        "trip_count"
    )

    decoded = decode_facts(
        facts, dimensions
    )

    analytical = decoded.select(
        "ride_id",
        "source_month",
        F.col("start_date").alias("fecha"),
        F.col("start_hour").alias("hora"),
        F.year("start_date").alias("anio"),
        F.quarter("start_date").alias("trimestre"),
        "anio_mes",
        "horario",
        "tipo_dia",
        "zona",
        "segmento_comportamiento",
        "spatial_model_version",
        "behavior_model_version",
        "member_casual",
        "cliente",
        "rideable_type",
        "duration_min",
        "distance_km",
        "has_quality_issue",
        "estacion_origen_sk",
        "estacion_destino_sk",
        "start_station_id",
        "end_station_id",
        "trip_count"
    ).persist(StorageLevel.DISK_ONLY)

    try:
        stats = analytical.agg(
            F.count("*").alias("rows"),
            F.countDistinct("ride_id").alias("unique_rides"),
            F.sum("trip_count").alias("trips")
        ).first().asDict()

        assert all(
            value == TOTAL for value in stats.values()
        ), stats

        analytical.createOrReplaceTempView(
            "olap_trips"
        )

        print("[OK] OLAP analytical view created")

        return analytical, versions, stats

    except Exception:
        analytical.unpersist(blocking=True)
        raise


def execute_query(spark, filename):
    source = (SQL / filename).read_text(
        encoding="utf-8"
    )

    started = time.perf_counter()

    data = spark.sql(source).toPandas()

    elapsed = time.perf_counter() - started

    assert len(data) > 0, filename

    destination = OUT / filename.replace(
        ".sql", ".csv"
    )

    data.to_csv(destination, index=False)

    info = {
        "query": filename,
        "rows": len(data),
        "elapsed_seconds": elapsed,
        "sql_sha256": hashlib.sha256(
            source.encode("utf-8")
        ).hexdigest(),
        "output": destination.name
    }

    print(
        f"[OK] {filename}: {len(data)} rows",
        flush=True
    )

    return data, info


def validate_results(spark, results):
    rollup = results["01_rollup.sql"]

    monthly = rollup.loc[
        rollup["aggregation_level"] == "month"
    ]

    month_totals = dict(zip(
        monthly["anio_mes"],
        monthly["trips"].astype(int)
    ))

    assert month_totals == {
        "202503": 11,
        "202504": 371376,
        "202505": 502615,
        "202506": 678699
    }

    assert sum(month_totals.values()) == TOTAL

    total = rollup.loc[
        rollup["aggregation_level"] == "total"
    ]

    assert len(total) == 1
    assert int(total.iloc[0]["trips"]) == TOTAL
    assert int(total.iloc[0]["electric_trips"]) == 973858
    assert int(total.iloc[0]["member_trips"]) == 968755

    peak_month = max(
        month_totals,
        key=month_totals.get
    )

    assert peak_month == CONFIG["focus_month"]

    june_total = month_totals[peak_month]

    drill = results["02_drilldown.sql"]

    days = drill.loc[
        drill["aggregation_level"] == "day"
    ]

    hours = drill.loc[
        drill["aggregation_level"] == "hour"
    ]

    month = drill.loc[
        drill["aggregation_level"] == "month"
    ]

    assert len(days) == 30
    assert len(month) == 1

    assert days["trips"].sum() == june_total
    assert hours["trips"].sum() == june_total
    assert month["trips"].sum() == june_total

    daily_from_hours = hours.groupby(
        "fecha"
    )["trips"].sum().sort_index()

    daily = days.set_index(
        "fecha"
    )["trips"].sort_index()

    pd.testing.assert_series_equal(
        daily_from_hours, daily
    )

    peak_day = days.sort_values(
        ["trips", "fecha"],
        ascending=[False, True]
    ).iloc[0]

    hourly = results["03_hourly_demand.sql"]

    assert hourly["trips"].sum() == june_total

    assert hourly["hora"].nunique() == 24

    peak_hour = hourly.sort_values(
        ["trips", "hora"],
        ascending=[False, True]
    ).iloc[0]

    sliced = results["04_slice.sql"]

    assert set(sliced["zona"]) == {
        CONFIG["focus_zone"]
    }

    slice_total = int(
        sliced["trips"].sum()
    )

    assert slice_total == int(
        hourly["c3_trips"].sum()
    )

    diced = results["05_dice.sql"]

    assert set(diced["zona"]) == {
        CONFIG["focus_zone"]
    }

    assert set(
        diced["segmento_comportamiento"]
    ).issubset(
        CONFIG["dice_behavior_segments"]
    )

    assert set(diced["hora"]).issubset(
        CONFIG["dice_hours"]
    )

    assert set(diced["tipo_dia"]) == {
        CONFIG["dice_day_type"]
    }

    assert set(diced["rideable_type"]).issubset(
        CONFIG["dice_bicycle_types"]
    )

    dice_total = int(
        diced["trips"].sum()
    )

    expected_dice = int(
        sliced.loc[
            sliced["segmento_comportamiento"].isin(
                CONFIG["dice_behavior_segments"]
            )
            & (sliced["horario"] == "Tarde")
            & (
                sliced["tipo_dia"]
                == CONFIG["dice_day_type"]
            ),
            "trips"
        ].sum()
    )

    assert dice_total == expected_dice

    assert 0 < dice_total <= slice_total <= june_total

    assert not diced.duplicated([
        "zona",
        "segmento_comportamiento",
        "hora",
        "tipo_dia",
        "rideable_type",
        "cliente"
    ]).any()

    return {
        "calendar_month_totals": month_totals,
        "peak_month": peak_month,
        "peak_month_trips": june_total,
        "peak_day": str(peak_day["fecha"]),
        "peak_day_trips": int(peak_day["trips"]),
        "peak_hour": int(peak_hour["hora"]),
        "peak_hour_trips": int(peak_hour["trips"]),
        "slice_trips": slice_total,
        "slice_share_of_focus_month": (
            100 * slice_total / june_total
        ),
        "dice_trips": dice_total,
        "dice_share_of_slice": (
            100 * dice_total / slice_total
        ),
        "dice_share_of_focus_month": (
            100 * dice_total / june_total
        ),
        "dice_combinations": len(diced),
        "rollup_reconciled": True,
        "drilldown_reconciled": True,
        "slice_reconciled": True,
        "dice_reconciled": True
    }


def main():
    started = time.perf_counter()

    OUT.mkdir(parents=True, exist_ok=True)

    spark = create_delta_spark(
        "VelosipedOLAP"
    )

    analytical = None

    try:
        assert spark.conf.get(
            "spark.sql.session.timeZone"
        ) == CONFIG["timezone"]

        # The versioned SQL files implement this analysis scope.
        # Fail if configuration changes without updating SQL.
        assert CONFIG["focus_month"] == "202506"
        assert CONFIG["focus_zone"] == "C3"
        assert CONFIG["dice_behavior_segments"] == ["B0", "B2"]
        assert CONFIG["dice_hours"] == [16, 17, 18]
        assert CONFIG["dice_day_type"] == "Laboral"

        analytical, versions, stats = (
            create_analytical_view(spark)
        )

        filenames = [
            "01_rollup.sql",
            "02_drilldown.sql",
            "03_hourly_demand.sql",
            "04_slice.sql",
            "05_dice.sql"
        ]

        results = {}
        executions = []

        for filename in filenames:
            data, info = execute_query(
                spark, filename
            )

            results[filename] = data
            executions.append(info)

        validation = validate_results(
            spark, results
        )

        for name, version in versions.items():
            assert latest_version(
                spark, name
            ) == version

        pd.DataFrame(executions).to_csv(
            OUT / "olap_query_executions.csv",
            index=False
        )

        summary = {
            "status": "passed",
            "analysis_scope": CONFIG,
            "calendar_basis": "trip_start_date",
            "source_versions": versions,
            "source_statistics": stats,
            "operations": [
                "roll-up",
                "drill-down",
                "slice",
                "dice"
            ],
            "queries_executed": len(executions),
            "executions": executions,
            "validation": validation,
            "delta_tables_modified": False,
            "elapsed_seconds": time.perf_counter() - started
        }

        (OUT / "olap_report.json").write_text(
            json.dumps(
                summary,
                indent=4,
                ensure_ascii=False,
                default=str,
                allow_nan=False
            ),
            encoding="utf-8"
        )

        print("\n=== OLAP REPORT ===")

        print(json.dumps(
            summary,
            indent=2,
            ensure_ascii=False,
            default=str
        ))

        print("\n=== TOP DICE COMBINATIONS ===")

        print(
            results["05_dice.sql"]
            .head(10).to_string(index=False)
        )

        print("[OK] All four OLAP operations validated")
        print("[OK] No Delta tables modified")

    finally:
        if analytical is not None:
            analytical.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
