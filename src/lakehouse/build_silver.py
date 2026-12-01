import json
import time
from functools import reduce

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
    sha256_file,
    save_json,
)


RULES = json.loads(
    (ROOT / "config/data_quality_rules.json")
    .read_text(encoding="utf-8")
)

EVIDENCE = ROOT / "docs/evidence"

SPATIAL = (
    EVIDENCE / "spatial/spatial_clusters.csv"
)

ASSIGNMENTS = (
    ROOT / "artifacts/scalable"
    / "behavior_assignments.parquet"
)

FACTORIAL = (
    EVIDENCE / "factorial/factorial_profiles.csv"
)

TOTAL = CONFIG["expected_trips"]

FLAGS = [
    "dq01_identifier",
    "dq02_timestamp",
    "dq03_duration",
    "dq04_duration_outlier",
    "dq05_start_station",
    "dq06_end_station",
    "dq07_start_coordinates",
    "dq08_end_coordinates",
    "dq09_segmentation",
    "dq10_categories",
]


def count_when(condition, name):
    return F.count(
        F.when(condition, 1)
    ).alias(name)


def valid_coordinates(lat, lng):
    return F.coalesce(
        F.col(lat).between(-90, 90)
        & F.col(lng).between(-180, 180),
        F.lit(False),
    )


def normalize_string(column):
    trimmed = F.trim(F.col(column))

    return F.when(
        trimmed == "",
        F.lit(None).cast("string")
    ).otherwise(trimmed)


def transform_bronze(bronze, version):
    df = bronze

    string_columns = [
        "ride_id",
        "rideable_type",
        "member_casual",
        "start_station_id",
        "start_station_name",
        "end_station_id",
        "end_station_name",
    ]

    for column in string_columns:
        df = df.withColumn(
            column,
            normalize_string(column)
        )

    df = (
        df.withColumn(
            "start_ts",
            F.expr(
                "try_cast(started_at as timestamp)"
            )
        )
        .withColumn(
            "end_ts",
            F.expr(
                "try_cast(ended_at as timestamp)"
            )
        )
    )

    for column in [
        "start_lat",
        "start_lng",
        "end_lat",
        "end_lng",
    ]:
        df = df.withColumn(
            f"{column}_num",
            F.expr(
                f"try_cast({column} as double)"
            )
        )

    df = df.withColumn(
        "duration_min",
        (
            F.col("end_ts").cast("double")
            - F.col("start_ts").cast("double")
        ) / 60
    )

    start_valid = valid_coordinates(
        "start_lat_num",
        "start_lng_num",
    )

    end_valid = valid_coordinates(
        "end_lat_num",
        "end_lng_num",
    )

    lat1 = F.radians(
        F.col("start_lat_num")
    )

    lat2 = F.radians(
        F.col("end_lat_num")
    )

    delta_lat = lat2 - lat1

    delta_lng = F.radians(
        F.col("end_lng_num")
        - F.col("start_lng_num")
    )

    a = (
        F.sin(delta_lat / 2) ** 2
        + F.cos(lat1)
        * F.cos(lat2)
        * F.sin(delta_lng / 2) ** 2
    )

    a = F.greatest(
        F.lit(0.0),
        F.least(F.lit(1.0), a)
    )

    distance = F.when(
        start_valid & end_valid,
        2 * 6371.0088
        * F.atan2(
            F.sqrt(a),
            F.sqrt(1 - a)
        )
    )

    df = (
        df.withColumn(
            "distance_km",
            distance
        )
        .withColumn(
            "start_date",
            F.to_date("start_ts")
        )
        .withColumn(
            "start_hour",
            F.hour("start_ts")
        )
        .withColumn(
            "weekday",
            F.pmod(
                F.dayofweek("start_ts") + 5,
                F.lit(7)
            ).cast("int")
        )
        .withColumn(
            "is_weekend",
            F.col("weekday").isin(5, 6)
            .cast("int")
        )
        .withColumn(
            "bronze_version",
            F.lit(version).cast("long")
        )
        .withColumn(
            "quality_rules_version",
            F.lit(RULES["version"])
        )
    )

    df = (
        df.withColumn(
            "dq01_identifier",
            F.col("ride_id").isNull()
        )
        .withColumn(
            "dq02_timestamp",
            F.col("start_ts").isNull()
            | F.col("end_ts").isNull()
        )
        .withColumn(
            "dq03_duration",
            F.coalesce(
                F.col("duration_min") <= 0,
                F.lit(False)
            )
        )
        .withColumn(
            "dq04_duration_outlier",
            F.coalesce(
                F.col("duration_min")
                > CONFIG["quality"][
                    "maximum_regular_duration_minutes"
                ],
                F.lit(False)
            )
        )
        .withColumn(
            "dq05_start_station",
            F.col("start_station_id").isNull()
        )
        .withColumn(
            "dq06_end_station",
            F.col("end_station_id").isNull()
        )
        .withColumn(
            "dq07_start_coordinates",
            ~start_valid
        )
        .withColumn(
            "dq08_end_coordinates",
            ~end_valid
        )
        .withColumn(
            "dq10_categories",
            ~F.coalesce(
                F.col("member_casual").isin(
                    "member", "casual"
                )
                & F.col("rideable_type").isin(
                    "classic_bike", "electric_bike"
                ),
                F.lit(False)
            )
        )
    )

    # Raw strings remain available in Bronze.
    # Silver stores typed dates and coordinates.
    return df.drop(
        "started_at",
        "ended_at",
        "start_lat",
        "start_lng",
        "end_lat",
        "end_lng",
    )


def integrate_segments(spark, df):
    assignments = (
        spark.read.parquet(str(ASSIGNMENTS))
        .select(
            "ride_id",
            "behavior_cluster",
            "model_version"
        )
        .withColumnRenamed(
            "model_version",
            "behavior_model_version"
        )
    )

    stats = assignments.agg(
        F.count("*").alias("rows"),
        F.countDistinct(
            "ride_id"
        ).alias("unique_rides"),
        count_when(
            ~F.coalesce(
                F.col("behavior_cluster").isin(0, 1, 2)
                & (
                    F.col("behavior_model_version")
                    == CONFIG["behavior_model_version"]
                ),
                F.lit(False)
            ),
            "invalid_assignments"
        )
    ).first().asDict()

    assert stats["rows"] == TOTAL
    assert stats["unique_rides"] == TOTAL
    assert stats["invalid_assignments"] == 0

    grid = pd.read_csv(SPATIAL)

    rows = [
        (
            int(round(row.latitude * 200)),
            int(round(row.longitude * 200)),
            int(row.optics_cluster)
        )
        for row in grid.itertuples()
    ]

    assert len(rows) == 1498

    assert len({
        (lat, lng)
        for lat, lng, cluster in rows
    }) == len(rows)

    assert set(
        cluster
        for lat, lng, cluster in rows
    ) == {-1, 0, 1, 2, 3, 4}

    zones = spark.createDataFrame(
        rows,
        "grid_lat long, grid_lng long, spatial_cluster int"
    )

    result = (
        df.join(
            assignments,
            on="ride_id",
            how="left"
        )
        .withColumn(
            "grid_lat",
            F.floor(
                F.col("start_lat_num") * 200
            ).cast("long")
        )
        .withColumn(
            "grid_lng",
            F.floor(
                F.col("start_lng_num") * 200
            ).cast("long")
        )
        .join(
            F.broadcast(zones),
            on=["grid_lat", "grid_lng"],
            how="left"
        )
        .withColumn(
            "spatial_model_version",
            F.when(
                F.col("spatial_cluster").isNotNull(),
                F.lit(CONFIG["spatial_model_version"])
            )
        )
        .withColumn(
            "dq09_segmentation",
            ~F.coalesce(
                F.col("behavior_cluster").isin(0, 1, 2)
                & F.col("spatial_cluster").isin(
                    -1, 0, 1, 2, 3, 4
                ),
                F.lit(False)
            )
        )
    )

    return result, stats


def add_business_categories(df):
    duration = F.col("duration_min")
    distance = F.col("distance_km")
    hour = F.col("start_hour")

    df = (
        df.withColumn(
            "cliente",
            F.when(
                F.col("member_casual") == "member",
                "Miembro"
            ).when(
                F.col("member_casual") == "casual",
                "Ocasional"
            ).otherwise("Desconocido")
        )
        .withColumn(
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
            "distancia",
            F.when(
                distance.isNull(),
                "Desconocida"
            ).when(
                distance < 1,
                "Menos de 1 km"
            ).when(
                distance < 3,
                "1 a menos de 3 km"
            ).when(
                distance < 5,
                "3 a menos de 5 km"
            ).otherwise("5 km o mas")
        )
        .withColumn(
            "horario",
            F.when(
                hour.isNull(),
                "Desconocido"
            ).when(
                hour < 6,
                "Madrugada"
            ).when(
                hour < 10,
                "Manana"
            ).when(
                hour < 16,
                "Mediodia"
            ).when(
                hour < 19,
                "Tarde"
            ).otherwise("Noche")
        )
        .withColumn(
            "tipo_dia",
            F.when(
                F.col("is_weekend").isNull(),
                "Desconocido"
            ).when(
                F.col("is_weekend") == 1,
                "Fin de semana"
            ).otherwise("Laboral")
        )
        .withColumn(
            "mes",
            F.col("source_month")
            .cast("string")
        )
        .withColumn(
            "zona",
            F.when(
                F.col("spatial_cluster") == -1,
                "Movilidad dispersa"
            ).otherwise(
                F.concat(
                    F.lit("C"),
                    F.col("spatial_cluster")
                    .cast("string")
                )
            )
        )
        .withColumn(
            "segmento_comportamiento",
            F.concat(
                F.lit("B"),
                F.col("behavior_cluster")
                .cast("string")
            )
        )
        .withColumn(
            "estaciones",
            F.when(
                ~F.col("dq05_start_station")
                & ~F.col("dq06_end_station"),
                "Ambas registradas"
            ).when(
                ~F.col("dq05_start_station"),
                "Solo origen"
            ).when(
                ~F.col("dq06_end_station"),
                "Solo destino"
            ).otherwise("Ninguna registrada")
        )
    )

    df = (
        df.withColumn(
            "distance_missing",
            F.col("distance_km").isNull()
        )
        .withColumn(
            "duration_missing",
            F.col("duration_min").isNull()
            | F.col("dq03_duration")
        )
        .withColumn(
            "has_quality_issue",
            reduce(
                lambda a, b: a | b,
                [F.col(flag) for flag in FLAGS],
                F.lit(False)
            )
        )
        .withColumn(
            "quality_issue_count",
            reduce(
                lambda a, b: a + b,
                [
                    F.col(flag).cast("int")
                    for flag in FLAGS
                ],
                F.lit(0)
            )
        )
    )

    return df


def quality_statistics(df):
    expressions = [
        F.count("*").alias("rows"),
        F.countDistinct(
            "ride_id"
        ).alias("unique_rides"),
        count_when(
            F.col("distance_missing"),
            "distance_missing"
        ),
        count_when(
            F.col("duration_missing"),
            "duration_missing"
        ),
        count_when(
            F.col("dq05_start_station")
            & F.col("dq06_end_station"),
            "both_stations_missing"
        ),
        count_when(
            F.col("dq05_start_station")
            | F.col("dq06_end_station"),
            "either_station_missing"
        ),
        count_when(
            F.col("has_quality_issue"),
            "rows_with_quality_issues"
        ),
    ]

    expressions.extend([
        count_when(F.col(flag), flag)
        for flag in FLAGS
    ])

    return df.agg(
        *expressions
    ).first().asDict()


def validate_quality(stats):
    assert stats["rows"] == TOTAL

    # Duplicate identifiers are a blocking
    # table-level integrity violation.
    assert stats["unique_rides"] == TOTAL

    rows = []

    for rule, flag in zip(
        RULES["rules"], FLAGS
    ):
        count = int(stats[flag])

        if rule["action"] == "block_publication":
            assert count == 0, (
                rule["id"], count
            )

        assert count == rule["expected_affected"], (
            rule["id"],
            count,
            rule["expected_affected"]
        )

        rows.append({
            "rule_id": rule["id"],
            "name": rule["name"],
            "severity": rule["severity"],
            "action": rule["action"],
            "affected_rows": count,
            "affected_pct": count / TOTAL * 100,
            "expected_for_historical_batch": (
                rule["expected_affected"]
            ),
            "reconciled": True,
        })

    assert stats["distance_missing"] == 1828
    assert stats["duration_missing"] == 0

    assert stats[
        "both_stations_missing"
    ] == 156455

    assert stats[
        "either_station_missing"
    ] == 506848

    return rows


def validate_factorial_profiles(df):
    reference = pd.read_csv(
        FACTORIAL,
        dtype={"mes": str}
    )

    variables = [
        column
        for column in reference.columns
        if column != "count"
    ]

    actual = (
        df.groupBy(*variables)
        .count()
        .toPandas()
    )

    assert int(actual["count"].sum()) == TOTAL

    assert len(actual) == len(reference)

    comparison = actual.merge(
        reference,
        on=variables,
        how="outer",
        suffixes=("_silver", "_reference"),
        indicator=True,
        validate="one_to_one"
    )

    mismatch = (
        (comparison["_merge"] != "both")
        | (
            comparison["count_silver"]
            != comparison["count_reference"]
        )
    )

    mismatches = int(mismatch.sum())

    assert mismatches == 0, (
        comparison.loc[mismatch].head(20)
        .to_string(index=False)
    )

    return {
        "reference_profiles": len(reference),
        "silver_profiles": len(actual),
        "represented_trips": TOTAL,
        "mismatched_profiles": mismatches,
        "reference_sha256": sha256_file(FACTORIAL),
    }


def compare_saved_table(expected, actual):
    assert set(expected.columns) == set(actual.columns)

    left = expected.alias("expected")
    right = actual.alias("actual")

    joined = left.join(
        right,
        F.col("expected.ride_id")
        == F.col("actual.ride_id"),
        how="full"
    )

    same = reduce(
        lambda a, b: a & b,
        [
            F.col(f"expected.{column}").eqNullSafe(
                F.col(f"actual.{column}")
            )
            for column in expected.columns
            if column != "ride_id"
        ],
        F.lit(True)
    )

    mismatch = (
        F.col("expected.ride_id").isNull()
        | F.col("actual.ride_id").isNull()
        | ~same
    )

    result = joined.agg(
        F.count("*").alias("compared_rows"),
        count_when(
            mismatch,
            "mismatched_rows"
        )
    ).first().asDict()

    assert result["compared_rows"] == TOTAL
    assert result["mismatched_rows"] == 0, result

    return result


def main():
    started = time.perf_counter()

    OUT.mkdir(
        parents=True,
        exist_ok=True
    )

    spark = create_delta_spark(
        "VelosipedSilverTransformation"
    )

    silver = None
    stored = None

    try:
        bronze_report = json.loads(
            (OUT / "bronze_report.json")
            .read_text(encoding="utf-8")
        )

        assert bronze_report["status"] == "passed"

        bronze_version = bronze_report[
            "latest_delta_version"
        ]

        bronze_path = str(table_path("bronze"))

        current_version = (
            DeltaTable.forPath(
                spark, bronze_path
            ).history(1)
            .select("version")
            .first()[0]
        )

        assert current_version == bronze_version

        bronze = (
            spark.read.format("delta")
            .option(
                "versionAsOf",
                bronze_version
            )
            .load(bronze_path)
        )

        transformed = transform_bronze(
            bronze,
            bronze_version
        )

        integrated, assignment_stats = (
            integrate_segments(
                spark,
                transformed
            )
        )

        silver = add_business_categories(
            integrated
        ).persist(StorageLevel.DISK_ONLY)

        stats = quality_statistics(silver)

        quality_rows = validate_quality(stats)

        print(
            "[OK] Quality rules validated",
            flush=True
        )

        monthly = {
            row.source_month: int(row["count"])
            for row in silver.groupBy(
                "source_month"
            ).count().collect()
        }

        assert monthly == CONFIG[
            "expected_monthly_trips"
        ]

        reconciliation = validate_factorial_profiles(
            silver
        )

        print(
            "[OK] All factorial profiles reconciled",
            flush=True
        )

        destination = table_path("silver")

        destination.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        exists = DeltaTable.isDeltaTable(
            spark,
            str(destination)
        )

        if exists:
            action = "validated_existing_table"
        else:
            if destination.exists():
                raise RuntimeError(
                    "Destination is not a Delta table: "
                    + str(destination)
                )

            (
                silver.write
                .format("delta")
                .mode("errorifexists")
                .partitionBy("source_month")
                .save(str(destination))
            )

            action = "created"

        stored = (
            spark.read.format("delta")
            .load(str(destination))
            .persist(StorageLevel.DISK_ONLY)
        )

        stored_stats = quality_statistics(stored)

        assert stored_stats == stats

        stored_comparison = compare_saved_table(
            silver,
            stored
        )

        print(
            "[OK] Stored Silver rows verified",
            flush=True
        )

        pd.DataFrame(quality_rows).to_csv(
            OUT / "silver_quality_rules.csv",
            index=False
        )

        monthly_quality = (
            stored.groupBy("source_month")
            .agg(
                F.count("*").alias("trips"),
                count_when(
                    F.col("distance_missing"),
                    "distance_missing"
                ),
                count_when(
                    F.col("dq05_start_station"),
                    "start_station_missing"
                ),
                count_when(
                    F.col("dq06_end_station"),
                    "end_station_missing"
                ),
                count_when(
                    F.col("has_quality_issue"),
                    "rows_with_quality_issues"
                ),
                count_when(
                    F.col("dq04_duration_outlier"),
                    "duration_outliers"
                )
            )
            .orderBy("source_month")
            .toPandas()
        )

        monthly_quality["distance_missing_pct"] = (
            monthly_quality["distance_missing"]
            / monthly_quality["trips"] * 100
        )

        monthly_quality.to_csv(
            OUT / "silver_monthly_quality.csv",
            index=False
        )

        assert int(
            monthly_quality["trips"].sum()
        ) == TOTAL

        assert (
            monthly_quality["distance_missing"]
            .tolist()
        ) == [289, 551, 988]

        delta_table = DeltaTable.forPath(
            spark,
            str(destination)
        )

        detail = delta_table.detail().first().asDict()

        latest_version = int(
            delta_table.history(1)
            .select("version")
            .first()[0]
        )

        report = {
            "status": "passed",
            "action": action,
            "layer": "silver",
            "source_bronze_version": bronze_version,
            "latest_delta_version": latest_version,
            "table_path": CONFIG["tables"]["silver"],
            "format": detail["format"],
            "partition_columns": detail[
                "partitionColumns"
            ],
            "source_trips": TOTAL,
            "silver_trips": stats["rows"],
            "discarded_trips": (
                TOTAL - stats["rows"]
            ),
            "unique_rides": stats["unique_rides"],
            "quality_rules_version": RULES["version"],
            "quality_statistics": stats,
            "quality_rules": quality_rows,
            "monthly_trips": monthly,
            "monthly_quality": monthly_quality.to_dict(
                orient="records"
            ),
            "behavior_model_version": CONFIG[
                "behavior_model_version"
            ],
            "spatial_model_version": CONFIG[
                "spatial_model_version"
            ],
            "spatial_grid_sha256": sha256_file(SPATIAL),
            "assignment_statistics": assignment_stats,
            "factorial_reconciliation": reconciliation,
            "stored_values_comparison": stored_comparison,
            "active_data_files": int(detail["numFiles"]),
            "active_data_bytes": int(detail["sizeInBytes"]),
            "schema": json.loads(stored.schema.json()),
            "observed_distance_imputed": False,
            "elapsed_seconds": (
                time.perf_counter() - started
            ),
        }

        save_json(
            "silver_report.json",
            report
        )

        print("\n=== SILVER QUALITY RULES ===")
        print(
            pd.DataFrame(quality_rows)
            .round(6)
            .to_string(index=False)
        )

        print("\n=== MONTHLY DATA QUALITY ===")
        print(
            monthly_quality.round(6)
            .to_string(index=False)
        )

        print("\n=== FACTORIAL RECONCILIATION ===")
        print(json.dumps(
            reconciliation,
            indent=2
        ))

        print("\n=== SILVER DELTA HISTORY ===")
        delta_table.history().select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

        print("\n[OK] All trips preserved")
        print("[OK] Quality rules reconciled")
        print("[OK] Model assignments integrated")
        print("[OK] Observed distance not imputed")
        print("[OK] Factorial profiles reconciled")
        print("[OK] Silver layer validated")

    finally:
        if stored is not None:
            stored.unpersist(blocking=True)

        if silver is not None:
            silver.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
