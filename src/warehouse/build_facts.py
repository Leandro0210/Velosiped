import json
import time

from functools import reduce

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
    save_report,
)


FOREIGN_KEYS = {
    "estacion_origen_sk": ("dim_estacion", "estacion_sk"),
    "estacion_destino_sk": ("dim_estacion", "estacion_sk"),
    "tiempo_sk": ("dim_tiempo", "tiempo_sk"),
    "usuario_sk": ("dim_usuario", "usuario_sk"),
    "segmento_espacial_sk": ("dim_segmento", "segmento_sk"),
    "segmento_comportamiento_sk": ("dim_segmento", "segmento_sk"),
}

QUALITY_FLAGS = [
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

PASSTHROUGH = [
    "ride_id",
    "source_month",
    "source_file",
    "source_sha256",
    "start_ts",
    "end_ts",
    "start_lat_num",
    "start_lng_num",
    "end_lat_num",
    "end_lng_num",
    "rideable_type",
    "duration_min",
    "distance_km",
    "duration_missing",
    "distance_missing",
    "has_quality_issue",
    "quality_issue_count",
    "quality_rules_version",
    *QUALITY_FLAGS,
]

NATURAL_KEYS = [
    "start_station_id",
    "end_station_id",
    "start_date",
    "start_hour",
    "member_casual",
    "zona",
    "segmento_comportamiento",
    "spatial_model_version",
    "behavior_model_version",
    "horario",
    "tipo_dia",
]


def read_dimensions(spark):
    report = json.loads(
        (OUT / "dimensions_report.json")
        .read_text(encoding="utf-8")
    )

    assert report["status"] == "passed"

    assert report["source_silver_version"] == (
        CONFIG["source_silver_version"]
    )

    dimensions = {}
    versions = {}

    for name, info in report["dimensions"].items():
        version = info["delta_version"]

        frame = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(str(table_path(name)))
        )

        key = info["surrogate_key"]

        assert frame.count() == info["rows"]

        assert frame.select(key).distinct().count() == info["rows"]

        assert frame.filter(
            F.col(key).isNull()
        ).count() == 0

        dimensions[name] = frame
        versions[name] = version

    return dimensions, versions


def attach_station(frame, station, source_key, target_key):
    lookup = station.filter(
        ~F.col("station_missing")
    ).select(
        F.col("station_id").alias("_station_id"),
        F.col("estacion_sk").alias(target_key)
    )

    result = (
        frame.join(
            F.broadcast(lookup),
            F.col(source_key) == F.col("_station_id"),
            how="left"
        )
        .drop("_station_id")
    )

    # Only genuinely missing station IDs receive key 0.
    # An unmatched known ID remains null and fails validation.
    return result.withColumn(
        target_key,
        F.when(
            F.col(source_key).isNull(),
            F.lit(CONFIG["unknown_station_key"]).cast("long")
        ).otherwise(F.col(target_key))
    )


def attach_segment(
    frame,
    segments,
    kind,
    code_field,
    model_field,
    target_key
):
    lookup = segments.filter(
        F.col("tipo_segmento") == kind
    ).alias("d")

    source = frame.alias("s")

    condition = (
        (F.col(f"s.{code_field}") == F.col("d.codigo_segmento"))
        & (F.col(f"s.{model_field}") == F.col("d.modelo_origen"))
        & (F.col("s.start_date") >= F.col("d.vigente_desde"))
        & (
            F.col("d.vigente_hasta").isNull()
            | (F.col("s.start_date") < F.col("d.vigente_hasta"))
        )
    )

    return source.join(
        F.broadcast(lookup),
        condition,
        how="left"
    ).select(
        "s.*",
        F.col("d.segmento_sk").alias(target_key)
    )


def build_fact(silver, dimensions):
    result = silver

    station = dimensions["dim_estacion"]

    result = attach_station(
        result,
        station,
        "start_station_id",
        "estacion_origen_sk"
    )

    result = attach_station(
        result,
        station,
        "end_station_id",
        "estacion_destino_sk"
    )

    temporal = dimensions["dim_tiempo"].select(
        F.col("fecha").alias("start_date"),
        F.col("hora").alias("start_hour"),
        "tiempo_sk"
    )

    result = result.join(
        F.broadcast(temporal),
        on=["start_date", "start_hour"],
        how="left"
    )

    users = dimensions["dim_usuario"].select(
        "member_casual",
        "usuario_sk"
    )

    result = result.join(
        F.broadcast(users),
        on="member_casual",
        how="left"
    )

    segments = dimensions["dim_segmento"]

    result = attach_segment(
        result,
        segments,
        "espacial",
        "zona",
        "spatial_model_version",
        "segmento_espacial_sk"
    )

    result = attach_segment(
        result,
        segments,
        "comportamiento",
        "segmento_comportamiento",
        "behavior_model_version",
        "segmento_comportamiento_sk"
    )

    # Stable 64-bit surrogate key.
    # Uniqueness is checked against the entire dataset.
    result = result.withColumn(
        "viaje_sk",
        F.xxhash64(
            F.lit("velosiped:fact_viajes:v1"),
            F.col("ride_id")
        )
    )

    return (
        result.withColumn(
            "trip_count",
            F.lit(1).cast("long")
        )
        .withColumn(
            "source_silver_version",
            F.lit(CONFIG["source_silver_version"]).cast("long")
        )
        .select(
            "viaje_sk",
            *FOREIGN_KEYS.keys(),
            "trip_count",
            "source_silver_version",
            *PASSTHROUGH
        )
    )


def count_when(condition):
    return F.count(F.when(condition, 1))


def validate_fact(frame):
    stats = frame.agg(
        F.count("*").alias("rows"),
        F.countDistinct("ride_id").alias("unique_rides"),
        F.countDistinct("viaje_sk").alias("unique_surrogate_keys"),
        count_when(
            F.col("ride_id").isNull()
        ).alias("null_ride_ids"),
        count_when(
            F.col("viaje_sk").isNull()
        ).alias("null_surrogate_keys"),
        F.sum("trip_count").alias("represented_trips"),
        count_when(
            F.col("trip_count").isNull()
            | (F.col("trip_count") != 1)
        ).alias("invalid_trip_counts"),
        count_when(
            F.col("estacion_origen_sk") == 0
        ).alias("unknown_origin"),
        count_when(
            F.col("estacion_destino_sk") == 0
        ).alias("unknown_destination"),
        count_when(
            F.col("distance_km").isNull()
        ).alias("missing_distance"),
        count_when(
            F.col("has_quality_issue")
        ).alias("quality_affected_trips"),
        *[
            count_when(
                F.col(key).isNull()
            ).alias(f"null_{key}")
            for key in FOREIGN_KEYS
        ]
    ).first().asDict()

    for key in [
        "rows",
        "unique_rides",
        "unique_surrogate_keys",
        "represented_trips",
    ]:
        assert stats[key] == TOTAL, stats

    assert stats["unknown_origin"] == 325460
    assert stats["unknown_destination"] == 337843

    assert stats["missing_distance"] == 1828
    assert stats["quality_affected_trips"] == 506884

    assert stats["invalid_trip_counts"] == 0

    assert all(
        value == 0
        for key, value in stats.items()
        if key.startswith("null_")
    ), stats

    return stats


def validate_foreign_keys(facts, dimensions):
    result = {}

    for fk, (dimension, pk) in FOREIGN_KEYS.items():
        valid_keys = dimensions[dimension].select(
            F.col(pk).alias(fk)
        )

        missing = facts.select(fk).distinct().join(
            F.broadcast(valid_keys),
            on=fk,
            how="left_anti"
        ).count()

        result[fk] = missing

        assert missing == 0, (fk, missing)

        print(f"[OK] Foreign key: {fk}", flush=True)

    return result


def compare_by_ride(expected, actual, columns):
    left = (
        expected.select("ride_id", *columns)
        .withColumn("_present", F.lit(1))
        .alias("e")
    )

    right = (
        actual.select("ride_id", *columns)
        .withColumn("_present", F.lit(1))
        .alias("a")
    )

    joined = left.join(
        right,
        on="ride_id",
        how="full_outer"
    )

    differences = [
        ~F.col(f"e.{name}").eqNullSafe(F.col(f"a.{name}"))
        for name in columns
    ]

    mismatch = reduce(
        lambda a, b: a | b,
        differences,
        F.col("e._present").isNull()
        | F.col("a._present").isNull()
    )

    result = joined.agg(
        F.count("*").alias("compared_rows"),
        count_when(mismatch).alias("mismatched_rows")
    ).first().asDict()

    assert result["compared_rows"] == TOTAL
    assert result["mismatched_rows"] == 0, result

    return result


def decode_facts(facts, dimensions):
    origin = dimensions["dim_estacion"].select(
        F.col("estacion_sk").alias("estacion_origen_sk"),
        F.col("station_id").alias("start_station_id")
    )

    destination = dimensions["dim_estacion"].select(
        F.col("estacion_sk").alias("estacion_destino_sk"),
        F.col("station_id").alias("end_station_id")
    )

    temporal = dimensions["dim_tiempo"].select(
        "tiempo_sk",
        F.col("fecha").alias("start_date"),
        F.col("hora").alias("start_hour"),
        "horario",
        "tipo_dia",
        "anio_mes"
    )

    users = dimensions["dim_usuario"].select(
        "usuario_sk",
        "member_casual",
        "cliente"
    )

    spatial = dimensions["dim_segmento"].filter(
        F.col("tipo_segmento") == "espacial"
    ).select(
        F.col("segmento_sk").alias("segmento_espacial_sk"),
        F.col("codigo_segmento").alias("zona"),
        F.col("modelo_origen").alias("spatial_model_version")
    )

    behavior = dimensions["dim_segmento"].filter(
        F.col("tipo_segmento") == "comportamiento"
    ).select(
        F.col("segmento_sk").alias("segmento_comportamiento_sk"),
        F.col("codigo_segmento").alias("segmento_comportamiento"),
        F.col("modelo_origen").alias("behavior_model_version")
    )

    result = facts

    for key, lookup in [
        ("estacion_origen_sk", origin),
        ("estacion_destino_sk", destination),
        ("tiempo_sk", temporal),
        ("usuario_sk", users),
        ("segmento_espacial_sk", spatial),
        ("segmento_comportamiento_sk", behavior),
    ]:
        result = result.join(
            F.broadcast(lookup),
            on=key,
            how="inner"
        )

    return result


def save_aggregations(decoded):
    OUT.mkdir(parents=True, exist_ok=True)

    monthly = (
        decoded.groupBy("source_month")
        .agg(F.sum("trip_count").alias("trips"))
        .orderBy("source_month")
        .toPandas()
    )

    assert dict(zip(
        monthly["source_month"],
        monthly["trips"]
    )) == {
        "202504": 371341,
        "202505": 502456,
        "202506": 678904,
    }

    monthly.to_csv(
        OUT / "fact_monthly_trips.csv",
        index=False
    )

    calendar = (
        decoded.groupBy("anio_mes")
        .agg(F.sum("trip_count").alias("trips"))
        .orderBy("anio_mes")
        .toPandas()
    )

    assert calendar["trips"].sum() == TOTAL

    assert int(
        calendar.loc[
            calendar["anio_mes"] == "202503",
            "trips"
        ].sum()
    ) == 11

    calendar.to_csv(
        OUT / "fact_calendar_months.csv",
        index=False
    )

    cross_month = (
        decoded.groupBy("source_month", "anio_mes")
        .agg(F.sum("trip_count").alias("trips"))
        .orderBy("source_month", "anio_mes")
        .toPandas()
    )

    cross_month.to_csv(
        OUT / "fact_source_calendar_comparison.csv",
        index=False
    )

    segments = (
        decoded.groupBy("zona", "segmento_comportamiento")
        .agg(F.sum("trip_count").alias("trips"))
        .orderBy("zona", "segmento_comportamiento")
        .toPandas()
    )

    assert segments["trips"].sum() == TOTAL

    segments.to_csv(
        OUT / "fact_segment_distribution.csv",
        index=False
    )

    customers = (
        decoded.groupBy("cliente")
        .agg(F.sum("trip_count").alias("trips"))
        .orderBy("cliente")
        .toPandas()
    )

    assert dict(zip(
        customers["cliente"],
        customers["trips"]
    )) == {
        "Miembro": 968755,
        "Ocasional": 583946,
    }

    customers.to_csv(
        OUT / "fact_customer_distribution.csv",
        index=False
    )

    stations = []

    for role, key in [
        ("origin", "estacion_origen_sk"),
        ("destination", "estacion_destino_sk"),
    ]:
        stats = decoded.agg(
            F.sum("trip_count").alias("events"),
            count_when(
                F.col(key) == 0
            ).alias("unknown_events")
        ).first().asDict()

        assert stats["events"] == TOTAL

        stations.append({"role": role, **stats})

    import pandas as pd

    pd.DataFrame(stations).to_csv(
        OUT / "fact_station_roles.csv",
        index=False
    )

    return {
        "source_months": len(monthly),
        "calendar_months": len(calendar),
        "march_trips": 11,
        "observed_segment_combinations": len(segments),
        "station_roles": stations,
    }


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedFactTrips"
    )

    cached = []

    try:
        dimensions, versions = read_dimensions(spark)

        silver = load_silver(spark).select(
            *PASSTHROUGH,
            *NATURAL_KEYS
        ).persist(StorageLevel.DISK_ONLY)

        cached.append(silver)

        assert silver.count() == TOTAL

        facts = build_fact(
            silver, dimensions
        ).persist(StorageLevel.DISK_ONLY)

        cached.append(facts)

        before = validate_fact(facts)

        print("[OK] Fact rows and keys validated", flush=True)

        path = table_path("fact_viajes")

        if DeltaTable.isDeltaTable(spark, str(path)):
            action = "validated_existing"

        else:
            assert not path.exists(), path

            (
                facts.repartition(
                    8, "source_month", "ride_id"
                )
                .write.format("delta")
                .partitionBy("source_month")
                .mode("errorifexists")
                .save(str(path))
            )

            action = "created"

        delta = DeltaTable.forPath(spark, str(path))

        version = int(
            delta.history(1)
            .select("version")
            .first()[0]
        )

        stored = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(str(path))
            .persist(StorageLevel.DISK_ONLY)
        )

        cached.append(stored)

        after = validate_fact(stored)

        assert before == after
        assert set(stored.columns) == set(facts.columns)

        storage_comparison = compare_by_ride(
            facts,
            stored,
            [
                name for name in facts.columns
                if name != "ride_id"
            ]
        )

        print("[OK] Stored facts reconciled", flush=True)

        facts.unpersist(blocking=True)

        foreign_keys = validate_foreign_keys(
            stored, dimensions
        )

        decoded = decode_facts(
            stored, dimensions
        ).persist(StorageLevel.DISK_ONLY)

        cached.append(decoded)

        assert decoded.count() == TOTAL

        source_comparison = compare_by_ride(
            silver,
            decoded,
            [
                name for name in PASSTHROUGH + NATURAL_KEYS
                if name != "ride_id"
            ]
        )

        print("[OK] Decoded facts match Silver", flush=True)

        silver.unpersist(blocking=True)

        aggregations = save_aggregations(decoded)

        detail = delta.detail().first().asDict()

        report = {
            "status": "passed",
            "action": action,
            "table_path": CONFIG["tables"]["fact_viajes"],
            "format": detail["format"],
            "grain": "One row per original Divvy ride",
            "source_silver_version": CONFIG["source_silver_version"],
            "dimension_versions": versions,
            "fact_delta_version": version,
            "primary_key": "viaje_sk",
            "natural_key": "ride_id",
            "surrogate_key_method": "Deterministic signed 64-bit xxhash",
            "foreign_keys": {
                key: {
                    "dimension": dimension,
                    "referenced_key": pk,
                }
                for key, (dimension, pk) in FOREIGN_KEYS.items()
            },
            "statistics": after,
            "foreign_key_violations": foreign_keys,
            "storage_comparison": storage_comparison,
            "source_comparison": source_comparison,
            "aggregations": aggregations,
            "active_files": int(detail["numFiles"]),
            "active_bytes": int(detail["sizeInBytes"]),
            "partition_columns": detail["partitionColumns"],
            "schema": [
                {
                    "name": field.name,
                    "type": field.dataType.simpleString()
                }
                for field in stored.schema.fields
            ],
            "elapsed_seconds": time.perf_counter() - started,
        }

        save_report("facts_report.json", report)

        print("\n=== FACTS REPORT ===")

        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            default=str
        ))

        print("\n=== FACT SAMPLE ===")

        stored.select(
            "viaje_sk",
            "ride_id",
            *FOREIGN_KEYS.keys(),
            "duration_min",
            "distance_km"
        ).show(5, truncate=False)

        print("[OK] Fact table validated")
        print("[OK] All six foreign keys verified")
        print("[OK] All original rides preserved")
        print("[OK] Full source reconciliation passed")

    finally:
        for frame in reversed(cached):
            frame.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
