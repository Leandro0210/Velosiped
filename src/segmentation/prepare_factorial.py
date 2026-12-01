import json
from pathlib import Path

import pandas as pd

from pyspark.sql import functions as F

from prepare_features import create_spark


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "factorial"
SCALABLE = ROOT / "artifacts" / "scalable"
SPATIAL = ROOT / "artifacts" / "spatial"

CONFIG = json.loads(
    (ROOT / "config" / "factorial_analysis.json")
    .read_text(encoding="utf-8")
)

ACTIVE = [
    variable
    for group in CONFIG["groups"].values()
    for variable in group
]

SUPPLEMENTARY = CONFIG["supplementary_variables"]


def main():
    OUT.mkdir(parents=True, exist_ok=True)

    spark = create_spark("VelosipedFactorialPreparation")

    try:
        features = spark.read.parquet(
            str(SCALABLE / "features.parquet")
        )

        assignments = spark.read.parquet(
            str(SCALABLE / "behavior_assignments.parquet")
        )

        expected = json.loads(
            (SCALABLE / "feature_report.json")
            .read_text(encoding="utf-8")
        )["feature_rows"]

        grid = pd.read_csv(
            SPATIAL / "spatial_clusters.csv"
        )

        multiplier = CONFIG["grid_multiplier"]

        grid_rows = [
            (
                int(round(row.latitude * multiplier)),
                int(round(row.longitude * multiplier)),
                int(row.optics_cluster),
            )
            for row in grid.itertuples()
        ]

        assert len({
            (lat, lng)
            for lat, lng, _ in grid_rows
        }) == len(grid_rows)

        zones = spark.createDataFrame(
            grid_rows,
            "grid_lat long, grid_lng long, spatial_cluster int"
        )

        assert assignments.count() == expected

        assert (
            assignments
            .select("ride_id")
            .distinct()
            .count()
            == expected
        )

        assert assignments.filter(
            ~F.col("model_version").eqNullSafe(
                F.lit(CONFIG["behavior_model_version"])
            )
        ).count() == 0

        joined = (
            features
            .join(
                assignments.select(
                    "ride_id",
                    "behavior_cluster",
                ),
                on="ride_id",
                how="left",
            )
            .withColumn(
                "grid_lat",
                F.floor(
                    F.col("start_lat_num") * multiplier
                ).cast("long")
            )
            .withColumn(
                "grid_lng",
                F.floor(
                    F.col("start_lng_num") * multiplier
                ).cast("long")
            )
            .join(
                F.broadcast(zones),
                on=["grid_lat", "grid_lng"],
                how="left",
            )
        )

        verification = joined.agg(
            F.count("*").alias("rows"),
            F.countDistinct("ride_id").alias("unique_rides"),
            F.count(
                F.when(
                    F.col("behavior_cluster").isNull(), 1
                )
            ).alias("missing_behavior"),
            F.count(
                F.when(
                    F.col("spatial_cluster").isNull(), 1
                )
            ).alias("missing_spatial"),
        ).first().asDict()

        assert verification["rows"] == expected
        assert verification["unique_rides"] == expected
        assert verification["missing_behavior"] == 0
        assert verification["missing_spatial"] == 0

        print("[OK] Both segmentations joined successfully")

        duration = F.col("duration_min")
        distance = F.col("distance_km")
        hour = F.col("start_hour")

        categorical = (
            joined
            .withColumn(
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
                    duration < 5, "Menos de 5 min"
                ).when(
                    duration < 15, "5 a menos de 15 min"
                ).when(
                    duration < 30, "15 a menos de 30 min"
                ).otherwise("30 min o mas")
            )
            .withColumn(
                "distancia",
                F.when(
                    distance.isNull(),
                    "Desconocida"
                ).when(
                    distance < 1, "Menos de 1 km"
                ).when(
                    distance < 3, "1 a menos de 3 km"
                ).when(
                    distance < 5, "3 a menos de 5 km"
                ).otherwise("5 km o mas")
            )
            .withColumn(
                "horario",
                F.when(
                    hour < 6, "Madrugada"
                ).when(
                    hour < 10, "Manana"
                ).when(
                    hour < 16, "Mediodia"
                ).when(
                    hour < 19, "Tarde"
                ).otherwise("Noche")
            )
            .withColumn(
                "tipo_dia",
                F.when(
                    F.col("is_weekend") == 1,
                    "Fin de semana"
                ).otherwise("Laboral")
            )
            .withColumn(
                "mes",
                F.col("source_month").cast("string")
            )
            .withColumn(
                "zona",
                F.when(
                    F.col("spatial_cluster") == -1,
                    "Movilidad dispersa"
                ).otherwise(
                    F.concat(
                        F.lit("C"),
                        F.col("spatial_cluster").cast("string")
                    )
                )
            )
            .withColumn(
                "estaciones",
                F.when(
                    (F.col("start_station_missing") == 0)
                    & (F.col("end_station_missing") == 0),
                    "Ambas registradas"
                ).when(
                    F.col("start_station_missing") == 0,
                    "Solo origen"
                ).when(
                    F.col("end_station_missing") == 0,
                    "Solo destino"
                ).otherwise("Ninguna registrada")
            )
            .withColumn(
                "segmento_comportamiento",
                F.concat(
                    F.lit("B"),
                    F.col("behavior_cluster").cast("string")
                )
            )
        )

        variables = ACTIVE + SUPPLEMENTARY

        aggregated = (
            categorical
            .groupBy(*variables)
            .count()
            .orderBy(*variables)
        )

        # Only aggregated combinations enter pandas.
        profiles = aggregated.toPandas()

        assert not profiles.empty
        assert profiles[variables].notna().all().all()
        assert not profiles.duplicated(variables).any()

        assert int(profiles["count"].sum()) == expected

        behavior = (
            profiles.groupby("segmento_comportamiento")
            ["count"].sum().to_dict()
        )

        spatial = (
            profiles.groupby("zona")
            ["count"].sum().to_dict()
        )

        behavior_reference = pd.read_csv(
            SCALABLE / "business_behavior_profiles.csv"
        )

        spatial_reference = pd.read_csv(
            SPATIAL / "business_spatial_profiles.csv"
        )

        expected_behavior = {
            row.segment_code: int(row.trips)
            for row in behavior_reference.itertuples()
        }

        expected_spatial = {
            (
                "Movilidad dispersa"
                if row.optics_cluster == -1
                else f"C{row.optics_cluster}"
            ): int(row.trips)
            for row in spatial_reference.itertuples()
        }

        assert behavior == expected_behavior
        assert spatial == expected_spatial

        profiles.to_csv(
            OUT / "factorial_profiles.csv",
            index=False,
        )

        frequencies = []

        for variable in variables:
            counts = profiles.groupby(
                variable
            )["count"].sum()

            for category, count in counts.items():
                frequencies.append({
                    "variable": variable,
                    "category": str(category),
                    "trips": int(count),
                    "share": float(count / expected),
                    "rare": bool(
                        count / expected
                        < CONFIG["rare_category_threshold"]
                    ),
                    "supplementary": (
                        variable in SUPPLEMENTARY
                    ),
                })

        frequency_df = pd.DataFrame(frequencies)

        frequency_df.to_csv(
            OUT / "category_frequencies.csv",
            index=False,
        )

        report = {
            "source_trips": expected,
            "represented_trips": int(
                profiles["count"].sum()
            ),
            "aggregated_profiles": len(profiles),
            "compression_factor": (
                expected / len(profiles)
            ),
            "active_variables": ACTIVE,
            "supplementary_variables": SUPPLEMENTARY,
            "groups": CONFIG["groups"],
            "verification": verification,
            "behavior_totals": {
                key: int(value)
                for key, value in behavior.items()
            },
            "spatial_totals": {
                key: int(value)
                for key, value in spatial.items()
            },
            "rare_categories": frequency_df[
                frequency_df["rare"]
            ].to_dict(orient="records"),
        }

        (OUT / "factorial_data_report.json").write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        print("\n=== CATEGORY FREQUENCIES ===")
        print(frequency_df.to_string(index=False))

        print("\n=== FACTORIAL DATA REPORT ===")
        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ))

        print("[OK] All trips preserved")
        print("[OK] Spatial segments reconciled")
        print("[OK] Behavior segments reconciled")
        print("[OK] Factorial preparation completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
