import json
import sys
import time

from datetime import date, timedelta
from pathlib import Path

from delta.tables import DeltaTable

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel


ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(ROOT / "src/lakehouse")
)

from common import (
    create_delta_spark,
    table_path as lakehouse_path,
)


CONFIG = json.loads(
    (ROOT / "config/warehouse.json")
    .read_text(encoding="utf-8")
)

OUT = ROOT / "artifacts/warehouse"

TOTAL = CONFIG["expected_trips"]

START = date.fromisoformat(
    CONFIG["period_start"]
)

END = date.fromisoformat(
    CONFIG["period_end"]
)


CALENDAR_START = date.fromisoformat(
    CONFIG["calendar_start"]
)

CALENDAR_END = date.fromisoformat(
    CONFIG["calendar_end"]
)

CALENDAR_DAYS = (
    CALENDAR_END - CALENDAR_START
).days + 1

CALENDAR_HOURS = CALENDAR_DAYS * 24


def table_path(name):
    return ROOT / CONFIG["tables"][name]


def save_report(name, report):
    OUT.mkdir(parents=True, exist_ok=True)

    (OUT / name).write_text(
        json.dumps(
            report,
            indent=4,
            ensure_ascii=False,
            default=str
        ),
        encoding="utf-8"
    )


def load_silver(spark):
    report = json.loads(
        (
            ROOT
            / "artifacts/lakehouse"
            / "compaction_report.json"
        ).read_text(encoding="utf-8")
    )

    assert report["status"] == "passed"

    version = CONFIG[
        "source_silver_version"
    ]

    assert report["version_after"] == version

    assert report[
        "row_comparison"
    ]["mismatched_rows"] == 0

    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(lakehouse_path("silver")))
    )


def build_station(spark, silver):
    origins = silver.select(
        F.col("start_station_id")
        .alias("station_id"),

        F.col("start_station_name")
        .alias("station_name")
    )

    destinations = silver.select(
        F.col("end_station_id")
        .alias("station_id"),

        F.col("end_station_name")
        .alias("station_name")
    )

    events = origins.unionByName(
        destinations
    )

    grouped = (
        events.groupBy("station_id")
        .agg(
            F.min("station_name")
            .alias("station_name"),

            F.countDistinct("station_name")
            .alias("observed_name_variants"),

            F.count("*")
            .alias("station_events")
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    try:
        stats = grouped.agg(
            F.sum("station_events")
            .alias("events"),

            F.sum(
                F.when(
                    F.col("station_id").isNull(),
                    F.col("station_events")
                ).otherwise(0)
            ).alias("unknown_events")
        ).first().asDict()

        assert stats["events"] == TOTAL * 2

        assert stats["unknown_events"] == (
            325460 + 337843
        )

        known = (
            grouped.filter(
                F.col("station_id").isNotNull()
            )
            .withColumn(
                "estacion_sk",
                F.row_number().over(
                    Window.orderBy("station_id")
                ).cast("long")
            )
            .withColumn(
                "station_name",
                F.coalesce(
                    F.col("station_name"),
                    F.lit("Sin nombre registrado")
                )
            )
            .withColumn(
                "station_missing",
                F.lit(False)
            )
            .select(
                "estacion_sk",
                "station_id",
                "station_name",
                "observed_name_variants",
                "station_missing"
            )
        )

        unknown = spark.createDataFrame(
            [
                (
                    CONFIG["unknown_station_key"],
                    None,
                    "Estacion desconocida",
                    0,
                    True
                )
            ],
            """
            estacion_sk long,
            station_id string,
            station_name string,
            observed_name_variants long,
            station_missing boolean
            """
        )

        result = known.unionByName(unknown)

        expected_stations = grouped.filter(
            F.col("station_id").isNotNull()
        ).count()

        result = result.persist(
            StorageLevel.DISK_ONLY
        )

        assert result.count() == (
            expected_stations + 1
        )

        return result, {
            "known_stations": expected_stations,
            "unknown_dimension_rows": 1,
            "represented_station_events": int(
                stats["events"]
            ),
            "unknown_station_events": int(
                stats["unknown_events"]
            )
        }

    finally:
        grouped.unpersist(blocking=True)


def time_band(hour):
    if hour < 6:
        return "Madrugada"

    if hour < 10:
        return "Manana"

    if hour < 16:
        return "Mediodia"

    if hour < 19:
        return "Tarde"

    return "Noche"


def build_time(spark):
    weekdays = [
        "Lunes",
        "Martes",
        "Miercoles",
        "Jueves",
        "Viernes",
        "Sabado",
        "Domingo",
    ]

    rows = []

    days = CALENDAR_DAYS

    for offset in range(days):
        current = CALENDAR_START + timedelta(days=offset)

        for hour in range(24):
            rows.append((
                (
                    ((END - START).days + 1) * 24
                    + offset * 24 + hour + 1
                    if current < START
                    else (current - START).days * 24
                    + hour + 1
                ),
                current,
                hour,
                current.year,
                (current.month - 1) // 3 + 1,
                current.month,
                current.strftime("%Y%m"),
                current.day,
                current.weekday(),
                weekdays[current.weekday()],
                current.weekday() >= 5,
                time_band(hour),
                (
                    "Fin de semana"
                    if current.weekday() >= 5
                    else "Laboral"
                ),
            ))

    return spark.createDataFrame(
        rows,
        """
        tiempo_sk long,
        fecha date,
        hora int,
        anio int,
        trimestre int,
        mes int,
        anio_mes string,
        dia int,
        dia_semana int,
        nombre_dia string,
        es_fin_semana boolean,
        horario string,
        tipo_dia string
        """
    )


def build_user(spark):
    return spark.createDataFrame(
        [
            (1, "member", "Miembro"),
            (2, "casual", "Ocasional"),
        ],
        """
        usuario_sk long,
        member_casual string,
        cliente string
        """
    )


def build_segment(spark):
    spatial = [
        (
            "C0",
            "Nucleo de baja actividad A"
        ),
        (
            "C1",
            "Nucleo de baja actividad B"
        ),
        (
            "C2",
            "Nucleo secundario de demanda"
        ),
        (
            "C3",
            "Nucleo de demanda intensiva"
        ),
        (
            "C4",
            "Nucleo de demanda moderada-baja"
        ),
        (
            "Movilidad dispersa",
            "Movilidad dispersa"
        ),
    ]

    behavior = [
        (
            "B0",
            "Movilidad urbana de corta distancia"
        ),
        (
            "B1",
            "Movilidad intermedia con mayor uso electrico"
        ),
        (
            "B2",
            "Movilidad extendida con mayor actividad vespertina"
        ),
    ]

    rows = []

    groups = [
        (
            "espacial",
            CONFIG["spatial_model_version"],
            spatial
        ),
        (
            "comportamiento",
            CONFIG["behavior_model_version"],
            behavior
        ),
    ]

    for kind, model, segments in groups:
        for code, name in segments:
            rows.append((
                len(rows) + 1,
                kind,
                code,
                name,
                model,
                CONFIG["initial_definition_version"],
                CALENDAR_START,
                None,
                True,
            ))

    return spark.createDataFrame(
        rows,
        """
        segmento_sk long,
        tipo_segmento string,
        codigo_segmento string,
        nombre_segmento string,
        modelo_origen string,
        version_definicion int,
        vigente_desde date,
        vigente_hasta date,
        es_actual boolean
        """
    )


def reconcile_initial_dimension(
    spark, name, frame, path
):
    existing = (
        spark.read.format("delta")
        .load(str(path))
        .select(*frame.columns)
    )

    if name == "dim_tiempo":
        missing = frame.exceptAll(existing)
        unexpected = existing.exceptAll(frame)

        assert unexpected.count() == 0

        missing_count = missing.count()

        if missing_count == 0:
            return "validated_existing"

        assert not DeltaTable.isDeltaTable(
            spark,
            str(table_path("fact_viajes"))
        ), "Facts already exist"

        assert existing.count() == 2184
        assert missing_count == 24

        assert missing.filter(
            F.col("fecha") != F.lit(CALENDAR_START)
        ).count() == 0

        assert missing.filter(
            ~F.col("tiempo_sk").between(2185, 2208)
        ).count() == 0

        (
            missing.coalesce(1)
            .write.format("delta")
            .mode("append")
            .save(str(path))
        )

        print("[OK] 24 calendar hours appended")

        return "calendar_extended"

    if name == "dim_segmento":
        if (
            frame.exceptAll(existing).count() == 0
            and existing.exceptAll(frame).count() == 0
        ):
            return "validated_existing"

        assert not DeltaTable.isDeltaTable(
            spark,
            str(table_path("fact_viajes"))
        ), "Facts already exist"

        previous = frame.withColumn(
            "vigente_desde",
            F.lit(START)
        )

        assert existing.count() == 9
        assert previous.exceptAll(existing).count() == 0
        assert existing.exceptAll(previous).count() == 0

        DeltaTable.forPath(
            spark, str(path)
        ).update(
            condition=(
                (F.col("version_definicion") == 1)
                & F.col("es_actual")
                & (F.col("vigente_desde") == F.lit(START))
            ),
            set={
                "vigente_desde": F.lit(CALENDAR_START)
            }
        )

        print("[OK] Initial segment validity corrected")

        return "initial_validity_corrected"

    return "validated_existing"


def publish_dimension(
    spark,
    name,
    frame,
    key,
    natural_key
):
    path = table_path(name)

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    rows = frame.count()

    assert rows > 0

    assert frame.filter(
        F.col(key).isNull()
    ).count() == 0

    assert frame.select(
        key
    ).distinct().count() == rows

    assert frame.select(
        *natural_key
    ).distinct().count() == rows

    if DeltaTable.isDeltaTable(
        spark,
        str(path)
    ):
        action = reconcile_initial_dimension(
            spark, name, frame, path
        )

    else:
        if path.exists():
            raise RuntimeError(
                f"Invalid destination: {path}"
            )

        (
            frame.coalesce(1)
            .write.format("delta")
            .mode("errorifexists")
            .save(str(path))
        )

        action = "created"

    stored = (
        spark.read.format("delta")
        .load(str(path))
        .select(*frame.columns)
    )

    assert stored.count() == rows

    assert frame.exceptAll(
        stored
    ).count() == 0

    assert stored.exceptAll(
        frame
    ).count() == 0

    delta = DeltaTable.forPath(
        spark,
        str(path)
    )

    detail = delta.detail().first().asDict()

    version = int(
        delta.history(1)
        .select("version")
        .first()[0]
    )

    result = {
        "table": name,
        "path": CONFIG["tables"][name],
        "action": action,
        "rows": rows,
        "surrogate_key": key,
        "natural_key": natural_key,
        "unique_surrogate_keys": True,
        "unique_natural_keys": True,
        "stored_values_reconciled": True,
        "format": detail["format"],
        "delta_version": version,
        "active_files": int(detail["numFiles"]),
        "active_bytes": int(detail["sizeInBytes"]),
    }

    print(
        f"[OK] {name}: {rows} rows",
        flush=True
    )

    return stored, result


def validate_source_coverage(
    silver,
    station,
    temporal,
    users,
    segments
):
    # All observed station IDs must exist.
    observed_stations = (
        silver.select(
            F.col("start_station_id")
            .alias("station_id")
        )
        .unionByName(
            silver.select(
                F.col("end_station_id")
                .alias("station_id")
            )
        )
        .filter(
            F.col("station_id").isNotNull()
        )
        .distinct()
    )

    missing_stations = observed_stations.join(
        station.select("station_id"),
        on="station_id",
        how="left_anti"
    ).count()

    missing_time = (
        silver.select(
            F.col("start_date").alias("fecha"),
            F.col("start_hour").alias("hora")
        )
        .distinct()
        .join(
            F.broadcast(
                temporal.select("fecha", "hora")
            ),
            on=["fecha", "hora"],
            how="left_anti"
        ).count()
    )

    missing_users = (
        silver.select("member_casual")
        .distinct()
        .join(
            F.broadcast(
                users.select("member_casual")
            ),
            on="member_casual",
            how="left_anti"
        ).count()
    )

    spatial = segments.filter(
        F.col("tipo_segmento") == "espacial"
    ).select(
        F.col("codigo_segmento").alias("zona"),

        F.col("modelo_origen")
        .alias("spatial_model_version")
    )

    behavior = segments.filter(
        F.col("tipo_segmento") == "comportamiento"
    ).select(
        F.col("codigo_segmento")
        .alias("segmento_comportamiento"),

        F.col("modelo_origen")
        .alias("behavior_model_version")
    )

    missing_spatial = (
        silver.select(
            "zona",
            "spatial_model_version"
        )
        .distinct()
        .join(
            F.broadcast(spatial),
            on=["zona", "spatial_model_version"],
            how="left_anti"
        ).count()
    )

    missing_behavior = (
        silver.select(
            "segmento_comportamiento",
            "behavior_model_version"
        )
        .distinct()
        .join(
            F.broadcast(behavior),
            on=[
                "segmento_comportamiento",
                "behavior_model_version"
            ],
            how="left_anti"
        ).count()
    )

    result = {
        "unmatched_station_ids": missing_stations,
        "unmatched_time_keys": missing_time,
        "unmatched_user_types": missing_users,
        "unmatched_spatial_segments": missing_spatial,
        "unmatched_behavior_segments": missing_behavior,
    }

    assert all(
        value == 0
        for value in result.values()
    ), result

    return result


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedDimensionalModel"
    )

    station_frame = None
    silver = None

    try:
        silver = load_silver(spark)

        silver = silver.select(
            "ride_id",
            "start_station_id",
            "start_station_name",
            "end_station_id",
            "end_station_name",
            "start_date",
            "start_hour",
            "member_casual",
            "zona",
            "segmento_comportamiento",
            "spatial_model_version",
            "behavior_model_version",
        ).persist(
            StorageLevel.DISK_ONLY
        )

        assert silver.count() == TOTAL

        tables = {}

        station_frame, station_stats = (
            build_station(spark, silver)
        )

        station, tables["dim_estacion"] = (
            publish_dimension(
                spark,
                "dim_estacion",
                station_frame,
                "estacion_sk",
                ["station_id"]
            )
        )

        station_frame.unpersist(
            blocking=True
        )

        temporal, tables["dim_tiempo"] = (
            publish_dimension(
                spark,
                "dim_tiempo",
                build_time(spark),
                "tiempo_sk",
                ["fecha", "hora"]
            )
        )

        users, tables["dim_usuario"] = (
            publish_dimension(
                spark,
                "dim_usuario",
                build_user(spark),
                "usuario_sk",
                ["member_casual"]
            )
        )

        segments, tables["dim_segmento"] = (
            publish_dimension(
                spark,
                "dim_segmento",
                build_segment(spark),
                "segmento_sk",
                [
                    "tipo_segmento",
                    "codigo_segmento",
                    "version_definicion",
                ]
            )
        )

        assert temporal.count() == CALENDAR_HOURS
        assert users.count() == 2
        assert segments.count() == 9

        assert station.filter(
            F.col("estacion_sk") == 0
        ).count() == 1

        assert segments.filter(
            F.col("es_actual")
        ).count() == 9

        temporal_validation = silver.agg(
            F.min("start_date").alias("minimum_date"),
            F.max("start_date").alias("maximum_date"),
            F.count(
                F.when(
                    F.col("start_date") < F.lit(START),
                    1
                )
            ).alias("trips_before_nominal_period"),
            F.count(
                F.when(
                    F.col("start_date") > F.lit(END),
                    1
                )
            ).alias("trips_after_nominal_period")
        ).first().asDict()

        assert temporal_validation["minimum_date"] == CALENDAR_START
        assert temporal_validation["maximum_date"] == CALENDAR_END
        assert temporal_validation["trips_before_nominal_period"] == 11
        assert temporal_validation["trips_after_nominal_period"] == 0

        coverage = validate_source_coverage(
            silver,
            station,
            temporal,
            users,
            segments
        )

        print(
            "[OK] Dimension source coverage verified",
            flush=True
        )

        duplicate_names = (
            station.filter(
                ~F.col("station_missing")
            )
            .groupBy("station_name")
            .agg(
                F.count("*").alias("station_ids")
            )
            .filter(
                F.col("station_ids") > 1
            )
            .orderBy(
                F.desc("station_ids"),
                "station_name"
            )
        )

        OUT.mkdir(
            parents=True,
            exist_ok=True
        )

        duplicate_names.toPandas().to_csv(
            OUT / "duplicate_station_names.csv",
            index=False
        )

        for name, frame, key in [
            (
                "dim_estacion",
                station,
                "estacion_sk"
            ),
            (
                "dim_tiempo",
                temporal,
                "tiempo_sk"
            ),
            (
                "dim_usuario",
                users,
                "usuario_sk"
            ),
            (
                "dim_segmento",
                segments,
                "segmento_sk"
            )
        ]:
            frame.orderBy(key).toPandas().to_csv(
                OUT / f"{name}.csv",
                index=False
            )

        report = {
            "status": "passed",
            "source_silver_version": CONFIG[
                "source_silver_version"
            ],
            "source_trips": TOTAL,
            "dimensions": tables,
            "station_statistics": station_stats,
            "source_coverage": coverage,
            "calendar_days": CALENDAR_DAYS,
            "calendar_hours": CALENDAR_HOURS,
            "calendar_start": str(CALENDAR_START),
            "calendar_end": str(CALENDAR_END),
            "nominal_period_start": str(START),
            "nominal_period_end": str(END),
            "temporal_validation": temporal_validation,
            "user_types": 2,
            "spatial_segments": 6,
            "behavior_segments": 3,
            "duplicate_station_names": (
                duplicate_names.count()
            ),
            "unknown_station_key": 0,
            "scd_initial_version": 1,
            "scd_validity_policy": (
                "Retrospective analytical validity "
                "from the earliest observed trip date"
            ),
            "elapsed_seconds": (
                time.perf_counter() - started
            ),
        }

        save_report(
            "dimensions_report.json",
            report
        )

        print("\n=== DIMENSIONS REPORT ===")

        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            default=str
        ))

        print("\n=== SEGMENT DIMENSION ===")
        segments.orderBy(
            "segmento_sk"
        ).show(truncate=False)

        print("\n[OK] Four Delta dimensions validated")
        print("[OK] Surrogate keys verified")
        print("[OK] Unknown stations preserved")
        print("[OK] Source coverage verified")

    finally:
        if station_frame is not None:
            station_frame.unpersist(
                blocking=True
            )

        if silver is not None:
            silver.unpersist(
                blocking=True
            )

        spark.stop()


if __name__ == "__main__":
    main()
