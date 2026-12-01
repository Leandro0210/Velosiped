import json
import time

import pandas as pd

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

from build_dimensions import (
    ROOT,
    OUT,
    CONFIG,
    TOTAL,
    create_delta_spark,
    load_silver,
    table_path,
    lakehouse_path,
    save_report,
)

from build_facts import (
    read_dimensions,
    decode_facts,
)

from build_gold import (
    build_segment,
    build_station,
    build_kpis,
    build_quality,
)


EXPECTED_ROWS = {
    "gold_segment": 60570,
    "gold_station": 8103,
    "gold_kpis": 36,
    "gold_quality": 33,
}


def read_report(name):
    report = json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )

    assert report["status"] == "passed", name

    return report


def latest_version(spark, path):
    return int(
        DeltaTable.forPath(
            spark, str(path)
        ).history(1).select("version").first()[0]
    )


def read_delta(spark, path, version):
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(path))
    )


def restore_categories(decoded):
    duration = F.col("duration_min")

    return (
        decoded.withColumn(
            "bicicleta",
            F.when(
                F.col("rideable_type") == "electric_bike",
                "Electrica"
            ).when(
                F.col("rideable_type") == "classic_bike",
                "Clasica"
            ).otherwise("Desconocida")
        )
        .withColumn(
            "duracion",
            F.when(
                duration.isNull() | (duration <= 0),
                "Desconocida"
            ).when(
                duration < 5,
                "Menos de 5 min"
            ).when(
                duration < 15,
                "5 a menos de 15 min"
            ).when(
                duration < 30,
                "15 a menos de 30 min"
            ).otherwise("30 min o mas")
        )
        .withColumn(
            "estaciones",
            F.when(
                (F.col("estacion_origen_sk") != 0)
                & (F.col("estacion_destino_sk") != 0),
                "Ambas registradas"
            ).when(
                F.col("estacion_origen_sk") != 0,
                "Solo origen"
            ).when(
                F.col("estacion_destino_sk") != 0,
                "Solo destino"
            ).otherwise("Ninguna registrada")
        )
    )


def compare(name, actual, expected, columns=None):
    if columns is None:
        columns = [
            column
            for column in expected.columns
            if column != "source_silver_version"
        ]

        assert set(actual.columns) == set(columns), name

    left = actual.select(*columns)
    right = expected.select(*columns)

    actual_rows = left.count()
    expected_rows = right.count()

    missing_rows = right.exceptAll(left).count()
    unexpected_rows = left.exceptAll(right).count()

    report = {
        "table": name,
        "expected_rows": expected_rows,
        "actual_rows": actual_rows,
        "compared_columns": len(columns),
        "missing_rows": missing_rows,
        "unexpected_rows": unexpected_rows,
    }

    assert expected_rows == EXPECTED_ROWS[name], report
    assert actual_rows == expected_rows, report
    assert missing_rows == 0, report
    assert unexpected_rows == 0, report

    print(
        f"[OK] {name}: {actual_rows} rows reconciled",
        flush=True
    )

    return report


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedGoldReconciliation"
    )

    cached = []

    try:
        facts_report = read_report("facts_report.json")
        scd_report = read_report("scd_report.json")

        fact_version = facts_report["fact_delta_version"]

        segment_version = scd_report[
            "dimension_version_after"
        ]

        gold_version = CONFIG["reference_gold_version"]

        dimensions, versions = read_dimensions(spark)

        assert latest_version(
            spark, table_path("dim_segmento")
        ) == segment_version

        dimensions["dim_segmento"] = read_delta(
            spark,
            table_path("dim_segmento"),
            segment_version
        )

        versions["dim_segmento"] = segment_version

        assert dimensions["dim_segmento"].count() == 10

        facts = read_delta(
            spark,
            table_path("fact_viajes"),
            fact_version
        )

        assert facts.count() == TOTAL

        # Decode facts with the updated SCD dimension,
        # including historical surrogate keys.
        decoded = restore_categories(
            decode_facts(facts, dimensions)
        ).persist(StorageLevel.DISK_ONLY)

        cached.append(decoded)

        assert decoded.count() == TOTAL

        assert decoded.agg(
            F.sum("trip_count")
        ).first()[0] == TOTAL

        assert decoded.select(
            "ride_id"
        ).distinct().count() == TOTAL

        print("[OK] Star schema decoded")

        gold = {}

        for name in EXPECTED_ROWS:
            path = lakehouse_path(name)

            assert latest_version(
                spark, path
            ) == gold_version

            gold[name] = read_delta(
                spark, path, gold_version
            )

            provenance = gold[name].select(
                "source_silver_version"
            ).distinct().collect()

            assert len(provenance) == 1

            assert provenance[0][0] == 0

        results = {}

        # 1. Segment-level aggregates.
        segment = build_segment(
            decoded
        ).persist(StorageLevel.DISK_ONLY)

        cached.append(segment)

        results["gold_segment"] = compare(
            "gold_segment",
            segment,
            gold["gold_segment"]
        )

        assert segment.agg(
            F.sum("trips")
        ).first()[0] == TOTAL

        # 2. Station events by ID, month and role.
        # Canonical dimension names cannot reconstruct
        # historical name variants per month and role.
        station_events = build_station(
            decoded.withColumn(
                "start_station_name",
                F.lit(None).cast("string")
            ).withColumn(
                "end_station_name",
                F.lit(None).cast("string")
            )
        )

        station_columns = [
            "source_month",
            "role",
            "station_id",
            "station_missing",
            "station_events",
        ]

        results["gold_station"] = compare(
            "gold_station",
            station_events,
            gold["gold_station"],
            station_columns
        )

        assert station_events.agg(
            F.sum("station_events")
        ).first()[0] == TOTAL * 2

        # Validate the original historical station names
        # separately against the pinned Silver snapshot.
        station_metadata = build_station(
            load_silver(spark).select(
                "source_month",
                "start_station_id",
                "end_station_id",
                "start_station_name",
                "end_station_name"
            )
        )

        metadata_columns = [
            "source_month",
            "role",
            "station_id",
            "station_missing",
            "station_name",
            "observed_name_variants",
        ]

        station_metadata_result = compare(
            "gold_station",
            station_metadata,
            gold["gold_station"],
            metadata_columns
        )

        print("[OK] Historical station metadata reconciled")

        # 3. Global and monthly KPIs.
        reference = pd.read_csv(
            ROOT
            / "docs/evidence/business/business_kpis.csv"
        )

        kpis = build_kpis(
            spark,
            segment,
            reference
        )

        results["gold_kpis"] = compare(
            "gold_kpis",
            kpis,
            gold["gold_kpis"]
        )

        kpis.orderBy(
            "source_month", "kpi_id"
        ).toPandas().to_csv(
            OUT / "warehouse_business_kpis.csv",
            index=False
        )

        # 4. Data quality rules.
        quality = build_quality(
            spark, decoded
        )

        results["gold_quality"] = compare(
            "gold_quality",
            quality,
            gold["gold_quality"]
        )

        quality.orderBy(
            "source_month", "rule_id"
        ).toPandas().to_csv(
            OUT / "warehouse_data_quality.csv",
            index=False
        )

        # Verify that reconciliation was read-only.
        assert latest_version(
            spark, table_path("fact_viajes")
        ) == fact_version

        for name, version in versions.items():
            assert latest_version(
                spark, table_path(name)
            ) == version

        for name in EXPECTED_ROWS:
            assert latest_version(
                spark, lakehouse_path(name)
            ) == gold_version

        total_rows = sum(
            row["actual_rows"]
            for row in results.values()
        )

        assert total_rows == 68742

        pd.DataFrame(
            list(results.values())
        ).to_csv(
            OUT / "gold_reconciliation_summary.csv",
            index=False
        )

        report = {
            "status": "passed",
            "represented_trips": TOTAL,
            "fact_delta_version": fact_version,
            "dimension_versions": versions,
            "reference_gold_version": gold_version,
            "gold_tables_validated": len(results),
            "total_gold_rows_reconciled": total_rows,
            "results": results,
            "station_metadata_validation": station_metadata_result,
            "station_metadata_source": "Silver version 1",
            "station_measure_source": "Star schema",
            "station_events": TOTAL * 2,
            "monthly_kpis_validated": 27,
            "global_kpis_validated": 9,
            "quality_rows_validated": 33,
            "missing_rows": sum(
                row["missing_rows"]
                for row in results.values()
            ),
            "unexpected_rows": sum(
                row["unexpected_rows"]
                for row in results.values()
            ),
            "historical_scd_used": True,
            "gold_tables_modified": False,
            "fact_table_modified": False,
            "dimension_tables_modified": False,
            "elapsed_seconds": time.perf_counter() - started,
        }

        save_report(
            "gold_reconciliation_report.json",
            report
        )

        print("\n=== GOLD RECONCILIATION ===")

        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            default=str
        ))

        print("[OK] All four Gold tables reconciled")
        print("[OK] All historical KPIs preserved")
        print("[OK] No Delta tables modified")

    finally:
        for frame in reversed(cached):
            frame.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
