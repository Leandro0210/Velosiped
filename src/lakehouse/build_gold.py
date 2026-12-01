import json
import time

import numpy as np
import pandas as pd

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

from common import (
    ROOT,
    OUT,
    CONFIG,
    create_delta_spark,
    table_path,
    save_json,
)

from build_silver import FLAGS, RULES


EVIDENCE = ROOT / "docs/evidence"
TOTAL = CONFIG["expected_trips"]

MONTHLY = CONFIG["expected_monthly_trips"]

SEGMENT_GRAIN = [
    "source_month",
    "start_date",
    "start_hour",
    "horario",
    "tipo_dia",
    "zona",
    "segmento_comportamiento",
    "cliente",
    "bicicleta",
    "behavior_model_version",
    "spatial_model_version",
]

KPI_COLUMNS = {
    "KPI01": "trips",
    "KPI02": "electric_trips",
    "KPI03": "member_trips",
    "KPI04": "c3_trips",
    "KPI05": "dispersed_trips",
    "KPI06": "evening_trips",
    "KPI07": "distance_missing_trips",
    "KPI08": "complete_station_trips",
    "KPI09": "long_trips",
}


def count_when(condition, name):
    return F.count(
        F.when(condition, 1)
    ).alias(name)


def read_json(path):
    return json.loads(
        path.read_text(encoding="utf-8")
    )


def build_segment(silver):
    duration_valid = ~F.col("duration_missing")
    distance_valid = ~F.col("distance_missing")

    return silver.groupBy(
        *SEGMENT_GRAIN
    ).agg(
        F.count("*").alias("trips"),

        count_when(
            F.col("bicicleta") == "Electrica",
            "electric_trips"
        ),

        count_when(
            F.col("cliente") == "Miembro",
            "member_trips"
        ),

        count_when(
            F.col("zona") == "C3",
            "c3_trips"
        ),

        count_when(
            F.col("zona") == "Movilidad dispersa",
            "dispersed_trips"
        ),

        count_when(
            F.col("horario") == "Tarde",
            "evening_trips"
        ),

        count_when(
            F.col("distance_missing"),
            "distance_missing_trips"
        ),

        count_when(
            F.col("estaciones")
            == "Ambas registradas",
            "complete_station_trips"
        ),

        count_when(
            F.col("duracion") == "30 min o mas",
            "long_trips"
        ),

        count_when(
            duration_valid,
            "duration_valid_trips"
        ),

        count_when(
            distance_valid,
            "distance_valid_trips"
        ),

        count_when(
            F.col("has_quality_issue"),
            "quality_affected_trips"
        ),

        F.coalesce(
            F.sum(
                F.when(
                    duration_valid,
                    F.round(
                        "duration_min", 6
                    ).cast("decimal(20,6)")
                )
            ),
            F.lit(0).cast("decimal(30,6)")
        ).alias("duration_sum_min"),

        F.coalesce(
            F.sum(
                F.when(
                    distance_valid,
                    F.round(
                        "distance_km", 6
                    ).cast("decimal(20,6)")
                )
            ),
            F.lit(0).cast("decimal(30,6)")
        ).alias("distance_sum_km"),
    )


def build_station(silver):
    # Each trip contributes exactly one origin event
    # and one destination event.
    events = (
        silver.select(
            "source_month",
            F.explode(
                F.array(
                    F.struct(
                        F.lit("origin").alias("role"),
                        F.col(
                            "start_station_id"
                        ).alias("station_id"),
                        F.col(
                            "start_station_name"
                        ).alias("station_name"),
                    ),
                    F.struct(
                        F.lit("destination").alias("role"),
                        F.col(
                            "end_station_id"
                        ).alias("station_id"),
                        F.col(
                            "end_station_name"
                        ).alias("station_name"),
                    ),
                )
            ).alias("event")
        )
        .select(
            "source_month",
            "event.*"
        )
        .withColumn(
            "station_missing",
            F.col("station_id").isNull()
        )
    )

    return events.groupBy(
        "source_month",
        "role",
        "station_id",
        "station_missing",
    ).agg(
        F.count("*").alias("station_events"),

        F.min(
            F.when(
                ~F.col("station_missing"),
                F.col("station_name")
            )
        ).alias("station_name"),

        F.countDistinct(
            F.when(
                ~F.col("station_missing"),
                F.col("station_name")
            )
        ).alias("observed_name_variants"),
    )


def build_kpis(spark, segment, reference):
    metrics = list(KPI_COLUMNS.values())

    aggregates = [
        F.sum(column).alias(column)
        for column in metrics
    ]

    monthly = (
        segment.groupBy("source_month")
        .agg(*aggregates)
        .withColumn(
            "period_level",
            F.lit("month")
        )
    )

    global_summary = (
        segment.agg(*aggregates)
        .withColumn(
            "source_month",
            F.lit("ALL")
        )
        .withColumn(
            "period_level",
            F.lit("quarter")
        )
    )

    periods = monthly.unionByName(
        global_summary
    )

    rows = [
        F.struct(
            F.lit(kpi_id).alias("kpi_id"),
            F.col(column).alias("numerator"),
        )
        for kpi_id, column in KPI_COLUMNS.items()
    ]

    long = (
        periods.select(
            "source_month",
            "period_level",
            F.col("trips").alias("denominator"),
            F.explode(
                F.array(*rows)
            ).alias("metric")
        )
        .select(
            "source_month",
            "period_level",
            "denominator",
            "metric.*"
        )
    )

    metadata = spark.createDataFrame(
        reference[[
            "kpi_id",
            "name",
            "unit",
            "metric_type",
            "formula",
        ]].to_dict(orient="records")
    )

    return (
        long.join(
            F.broadcast(metadata),
            on="kpi_id",
            how="inner"
        )
        .withColumn(
            "value",
            F.when(
                F.col("metric_type") == "count",
                F.col("numerator").cast("double")
            ).otherwise(
                F.col("numerator")
                / F.col("denominator") * 100
            )
        )
    )


def build_quality(spark, silver):
    expressions = [
        F.count("*").alias("trips")
    ]

    expressions.extend([
        count_when(
            F.col(flag),
            flag
        )
        for flag in FLAGS
    ])

    expressions.append(
        count_when(
            F.col("has_quality_issue"),
            "dq_any"
        )
    )

    monthly = silver.groupBy(
        "source_month"
    ).agg(*expressions)

    rule_pairs = list(zip(
        RULES["rules"],
        FLAGS
    ))

    rule_pairs.append((
        {
            "id": "DQ_ANY",
            "name": "Al menos una incidencia",
            "severity": "summary",
            "action": "monitor",
        },
        "dq_any",
    ))

    rows = [
        F.struct(
            F.lit(rule["id"]).alias("rule_id"),
            F.col(flag).alias("affected_rows")
        )
        for rule, flag in rule_pairs
    ]

    metadata = spark.createDataFrame([
        {
            "rule_id": rule["id"],
            "name": rule["name"],
            "severity": rule["severity"],
            "action": rule["action"],
        }
        for rule, flag in rule_pairs
    ])

    return (
        monthly.select(
            "source_month",
            "trips",
            F.explode(
                F.array(*rows)
            ).alias("rule")
        )
        .select(
            "source_month",
            "trips",
            "rule.*"
        )
        .join(
            F.broadcast(metadata),
            on="rule_id",
            how="inner"
        )
        .withColumn(
            "affected_pct",
            F.col("affected_rows")
            / F.col("trips") * 100
        )
        .withColumn(
            "quality_rules_version",
            F.lit(RULES["version"])
        )
    )


def publish_table(
    spark,
    name,
    frame,
    silver_version,
    grain
):
    destination = table_path(name)

    destination.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    expected = (
        frame.withColumn(
            "source_silver_version",
            F.lit(silver_version).cast("long")
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    try:
        rows = expected.count()

        assert rows > 0

        assert (
            expected.select(*grain)
            .distinct().count()
            == rows
        ), f"Invalid grain: {name}"

        if DeltaTable.isDeltaTable(
            spark,
            str(destination)
        ):
            action = "validated_existing_table"

        else:
            if destination.exists():
                raise RuntimeError(
                    f"Invalid destination: {destination}"
                )

            (
                expected.coalesce(4)
                .write
                .format("delta")
                .mode("errorifexists")
                .save(str(destination))
            )

            action = "created"

        actual = (
            spark.read.format("delta")
            .load(str(destination))
        )

        assert set(actual.columns) == set(
            expected.columns
        )

        assert actual.count() == rows

        actual = actual.select(
            *expected.columns
        )

        # Compare complete row multisets,
        # including duplicate multiplicities.
        missing = expected.exceptAll(
            actual
        ).count()

        unexpected = actual.exceptAll(
            expected
        ).count()

        assert missing == 0
        assert unexpected == 0

        delta = DeltaTable.forPath(
            spark,
            str(destination)
        )

        detail = delta.detail().first().asDict()

        latest_version = int(
            delta.history(1)
            .select("version")
            .first()[0]
        )

        result = {
            "action": action,
            "table_path": CONFIG["tables"][name],
            "format": detail["format"],
            "rows": rows,
            "grain": grain,
            "missing_rows": missing,
            "unexpected_rows": unexpected,
            "source_silver_version": silver_version,
            "latest_delta_version": latest_version,
            "active_data_files": int(
                detail["numFiles"]
            ),
            "active_data_bytes": int(
                detail["sizeInBytes"]
            ),
        }

        print(
            f"[OK] {name}: {rows} rows validated",
            flush=True
        )

        return actual, result

    finally:
        expected.unpersist(blocking=True)


def validate_segment(segment):
    # Independent reference from the previous
    # business intelligence phase.
    dimensions = [
        "zona",
        "segmento_comportamiento",
        "horario",
        "tipo_dia",
        "mes",
    ]

    observed = (
        segment.withColumnRenamed(
            "source_month", "mes"
        )
        .groupBy(*dimensions)
        .agg(
            F.sum("trips").alias("trips")
        )
        .toPandas()
    )

    reference = pd.read_csv(
        EVIDENCE
        / "business/integrated_demand.csv",
        dtype={"mes": str},
    )

    pd.testing.assert_frame_equal(
        observed[
            dimensions + ["trips"]
        ].sort_values(
            dimensions
        ).reset_index(drop=True),

        reference[
            dimensions + ["trips"]
        ].sort_values(
            dimensions
        ).reset_index(drop=True),

        check_dtype=False,
    )

    assert int(observed["trips"].sum()) == TOTAL

    assert observed.groupby(
        "mes"
    )["trips"].sum().to_dict() == MONTHLY

    observed.to_csv(
        OUT / "gold_integrated_demand.csv",
        index=False
    )

    matrix = observed.pivot_table(
        index="zona",
        columns="segmento_comportamiento",
        values="trips",
        aggfunc="sum",
        fill_value=0,
    )

    original_matrix = pd.read_csv(
        EVIDENCE
        / "business/zone_behavior_matrix.csv",
        index_col=0
    )

    matrix = matrix.reindex(
        index=original_matrix.index,
        columns=original_matrix.columns
    )

    np.testing.assert_array_equal(
        matrix.to_numpy(),
        original_matrix.to_numpy(),
    )

    matrix.to_csv(
        OUT / "gold_zone_behavior_matrix.csv"
    )

    return {
        "represented_trips": TOTAL,
        "integrated_demand_rows": len(observed),
        "integrated_demand_reconciled": True,
        "zone_behavior_matrix_reconciled": True,
    }


def validate_station(station, silver_report):
    monthly = (
        station.groupBy(
            "source_month",
            "role"
        )
        .agg(
            F.sum(
                "station_events"
            ).alias("events"),

            F.sum(
                F.when(
                    F.col("station_missing"),
                    F.col("station_events")
                ).otherwise(0)
            ).alias("missing_station_events"),

            F.countDistinct(
                "station_id"
            ).alias("known_stations"),
        )
        .orderBy(
            "source_month",
            "role"
        )
        .toPandas()
    )

    assert len(monthly) == 6

    assert int(
        monthly["events"].sum()
    ) == TOTAL * 2

    reference = {
        row["source_month"]: row
        for row in silver_report[
            "monthly_quality"
        ]
    }

    for row in monthly.itertuples():
        assert row.events == MONTHLY[
            row.source_month
        ]

        key = (
            "start_station_missing"
            if row.role == "origin"
            else "end_station_missing"
        )

        assert (
            row.missing_station_events
            == reference[row.source_month][key]
        )

    monthly.to_csv(
        OUT / "gold_station_monthly.csv",
        index=False
    )

    known = station.filter(
        ~F.col("station_missing")
    )

    ranked = (
        known.groupBy(
            "role",
            "station_id"
        )
        .agg(
            F.min("station_name")
            .alias("station_name"),

            F.sum("station_events")
            .alias("station_events"),
        )
        .toPandas()
    )

    top = pd.concat([
        group.nlargest(
            10, "station_events"
        )
        for _, group in ranked.groupby("role")
    ], ignore_index=True)

    top.to_csv(
        OUT / "gold_top_stations.csv",
        index=False
    )

    return {
        "total_station_events": TOTAL * 2,
        "origin_events": TOTAL,
        "destination_events": TOTAL,
        "missing_origin_events": int(
            monthly.loc[
                monthly["role"] == "origin",
                "missing_station_events"
            ].sum()
        ),
        "missing_destination_events": int(
            monthly.loc[
                monthly["role"] == "destination",
                "missing_station_events"
            ].sum()
        ),
        "monthly_roles_reconciled": True,
    }


def validate_kpis(kpis, reference):
    actual = (
        kpis.orderBy(
            "source_month",
            "kpi_id"
        ).toPandas()
    )

    assert len(actual) == 36

    quarter = actual[
        actual["period_level"] == "quarter"
    ].set_index("kpi_id")

    expected = reference.set_index("kpi_id")

    quarter = quarter.loc[
        expected.index
    ]

    np.testing.assert_array_equal(
        quarter["numerator"],
        expected["numerator"],
    )

    np.testing.assert_array_equal(
        quarter["denominator"],
        expected["denominator"],
    )

    np.testing.assert_allclose(
        quarter["value"],
        expected["value"],
        rtol=1e-10,
        atol=1e-10,
    )

    # Independently calculate monthly KPIs
    # using the original weighted profiles.
    profiles = pd.read_csv(
        EVIDENCE
        / "factorial/factorial_profiles.csv",
        dtype={"mes": str}
    )

    for row in actual.itertuples():
        if row.period_level == "quarter":
            selected = profiles
            assert row.source_month == "ALL"

        else:
            selected = profiles[
                profiles["mes"]
                == row.source_month
            ]

        original = expected.loc[row.kpi_id]

        filters = json.loads(
            original["filters"]
        )

        mask = pd.Series(
            True,
            index=selected.index
        )

        for column, values in filters.items():
            mask &= selected[column].isin(
                values
            )

        numerator = int(
            selected.loc[mask, "count"].sum()
        )

        denominator = int(
            selected["count"].sum()
        )

        assert row.numerator == numerator
        assert row.denominator == denominator

        value = (
            numerator
            if row.metric_type == "count"
            else numerator / denominator * 100
        )

        np.testing.assert_allclose(
            row.value,
            value,
            rtol=1e-10,
            atol=1e-10,
        )

    actual.to_csv(
        OUT / "gold_business_kpis.csv",
        index=False
    )

    return {
        "global_kpis_validated": 9,
        "monthly_kpis_validated": 27,
        "total_kpi_values_validated": 36,
        "mismatched_kpis": 0,
    }


def validate_quality(quality, silver_report):
    actual = (
        quality.orderBy(
            "source_month",
            "rule_id"
        ).toPandas()
    )

    assert len(actual) == 33

    assert (
        actual["affected_rows"]
        <= actual["trips"]
    ).all()

    totals = actual.groupby(
        "rule_id"
    )["affected_rows"].sum().to_dict()

    for rule in silver_report["quality_rules"]:
        assert totals[
            rule["rule_id"]
        ] == rule["affected_rows"]

    assert totals["DQ_ANY"] == silver_report[
        "quality_statistics"
    ]["rows_with_quality_issues"]

    monthly = {
        row["source_month"]: row
        for row in silver_report[
            "monthly_quality"
        ]
    }

    fields = {
        "DQ04": "duration_outliers",
        "DQ05": "start_station_missing",
        "DQ06": "end_station_missing",
        "DQ08": "distance_missing",
        "DQ_ANY": "rows_with_quality_issues",
    }

    for row in actual.itertuples():
        assert row.trips == MONTHLY[
            row.source_month
        ]

        if row.rule_id in fields:
            assert row.affected_rows == monthly[
                row.source_month
            ][fields[row.rule_id]]

        np.testing.assert_allclose(
            row.affected_pct,
            row.affected_rows / row.trips * 100,
        )

    actual.to_csv(
        OUT / "gold_data_quality.csv",
        index=False
    )

    return {
        "quality_rules_validated": 10,
        "monthly_rule_rows": 30,
        "monthly_distinct_issue_summaries": 3,
        "rows_with_quality_issues": totals[
            "DQ_ANY"
        ],
        "mismatched_quality_counts": 0,
    }


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedGoldAggregation"
    )

    try:
        silver_report = read_json(
            OUT / "silver_report.json"
        )

        assert silver_report["status"] == "passed"

        assert silver_report["silver_trips"] == TOTAL
        assert silver_report["discarded_trips"] == 0

        silver_version = silver_report[
            "latest_delta_version"
        ]

        silver = (
            spark.read.format("delta")
            .option(
                "versionAsOf",
                silver_version
            )
            .load(
                str(table_path("silver"))
            )
        )

        assert silver.count() == TOTAL

        reference_kpis = pd.read_csv(
            EVIDENCE
            / "business/business_kpis.csv"
        )

        tables = {}

        segment, tables["gold_segment"] = (
            publish_table(
                spark,
                "gold_segment",
                build_segment(silver),
                silver_version,
                SEGMENT_GRAIN,
            )
        )

        segment_validation = validate_segment(
            segment
        )

        station, tables["gold_station"] = (
            publish_table(
                spark,
                "gold_station",
                build_station(silver),
                silver_version,
                [
                    "source_month",
                    "role",
                    "station_id",
                ],
            )
        )

        station_validation = validate_station(
            station,
            silver_report,
        )

        kpis, tables["gold_kpis"] = (
            publish_table(
                spark,
                "gold_kpis",
                build_kpis(
                    spark,
                    segment,
                    reference_kpis,
                ),
                silver_version,
                [
                    "source_month",
                    "period_level",
                    "kpi_id",
                ],
            )
        )

        kpi_validation = validate_kpis(
            kpis,
            reference_kpis
        )

        quality, tables["gold_quality"] = (
            publish_table(
                spark,
                "gold_quality",
                build_quality(
                    spark,
                    silver
                ),
                silver_version,
                [
                    "source_month",
                    "rule_id",
                ],
            )
        )

        quality_validation = validate_quality(
            quality,
            silver_report
        )

        report = {
            "status": "passed",
            "layer": "gold",
            "source_silver_version": silver_version,
            "represented_trips": TOTAL,
            "tables_created_or_validated": 4,
            "tables": tables,
            "segment_validation": segment_validation,
            "station_validation": station_validation,
            "kpi_validation": kpi_validation,
            "quality_validation": quality_validation,
            "station_roles": [
                "origin",
                "destination",
            ],
            "station_missing_policy": (
                "Preserve null station ID as a "
                "separate analytical group"
            ),
            "station_name_policy": (
                "Minimum observed non-null name per "
                "station ID, month and role; "
                "name variants retained as a count"
            ),
            "measure_precision": (
                "Duration and observed distance rounded "
                "to six decimal places per valid trip "
                "before decimal summation"
            ),
            "elapsed_seconds": (
                time.perf_counter() - started
            ),
        }

        save_json(
            "gold_report.json",
            report
        )

        print("\n=== GOLD REPORT ===")

        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False
        ))

        print("\n=== GLOBAL KPIS ===")

        kpis.filter(
            F.col("period_level") == "quarter"
        ).select(
            "kpi_id",
            "name",
            "numerator",
            "denominator",
            "value",
            "unit",
        ).orderBy("kpi_id").show(
            truncate=False
        )

        print("\n[OK] Four Gold Delta tables validated")
        print("[OK] Integrated demand reconciled")
        print("[OK] Origin and destination roles reconciled")
        print("[OK] Nine global KPIs validated")
        print("[OK] Twenty-seven monthly KPIs validated")
        print("[OK] Quality counts reconciled")
        print("[OK] Gold layer validated")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
