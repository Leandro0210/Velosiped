import json
import math
import time

from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)
from pyspark.ml.feature import (
    VectorAssembler,
    StandardScaler,
)
from pyspark.ml.functions import vector_to_array


ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
OUT = ROOT / "artifacts" / "scalable"

CONFIG = json.loads(
    (ROOT / "config" / "scalable_clustering.json")
    .read_text(encoding="utf-8")
)


CONTINUOUS = [
    "log_duration",
    "log_distance",
    "hour_sin",
    "hour_cos",
    "day_sin",
    "day_cos",
    "start_lat_num",
    "start_lng_num",
]

BINARY = [
    "is_member",
    "is_electric",
    "duration_missing",
    "distance_missing",
]


def create_spark(name, shuffle_partitions=None):
    spark = (
        SparkSession.builder
        .appName(name)
        .master(CONFIG["spark_master"])
        .config("spark.ui.enabled", "false")
        .config(
            "spark.sql.shuffle.partitions",
            str(shuffle_partitions or CONFIG["shuffle_partitions"]),
        )
        .config(
            "spark.sql.session.timeZone",
            CONFIG["timezone"],
        )
        .config(
            "spark.sql.csv.parser.columnPruning.enabled",
            "false",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


def count_when(condition):
    return F.count(F.when(condition, 1))


def valid_coordinate(lat, lng):
    return F.coalesce(
        F.col(lat).between(-90, 90)
        & F.col(lng).between(-180, 180),
        F.lit(False),
    )


def main():
    start = time.perf_counter()

    OUT.mkdir(parents=True, exist_ok=True)

    manifest = json.loads(
        (RAW / "manifest.json").read_text()
    )

    eda = json.loads(
        (
            ROOT / "artifacts" / "eda"
            / "eda_report.json"
        ).read_text()
    )

    columns = manifest["files"][0]["columns"]

    assert all(
        item["columns"] == columns
        for item in manifest["files"]
    )

    schema = StructType([
        StructField(c, StringType(), True)
        for c in columns
    ])

    paths = [
        str(RAW / item["csv_file"])
        for item in manifest["files"]
    ]

    spark = create_spark(
        "VelosipedFeatureEngineering",
        CONFIG["feature_shuffle_partitions"],
    )

    try:
        df = (
            spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .schema(schema)
            .csv(paths)
            .withColumn(
                "source_month",
                F.regexp_extract(
                    F.input_file_name(),
                    r"(\d{6})-divvy-tripdata\.csv$",
                    1,
                ),
            )
        )

        for c in columns:
            df = df.withColumn(
                c,
                F.when(
                    F.trim(F.col(c)) == "",
                    None,
                ).otherwise(F.col(c)),
            )

        df = (
            df.withColumn(
                "start_ts",
                F.expr(
                    "try_cast(started_at as timestamp)"
                ),
            )
            .withColumn(
                "end_ts",
                F.expr(
                    "try_cast(ended_at as timestamp)"
                ),
            )
            .withColumn(
                "duration_min",
                (
                    F.col("end_ts").cast("double")
                    - F.col("start_ts").cast("double")
                ) / 60,
            )
        )

        for c in [
            "start_lat",
            "start_lng",
            "end_lat",
            "end_lng",
        ]:
            df = df.withColumn(
                f"{c}_num",
                F.expr(f"try_cast({c} as double)"),
            )

        # Haversine distance.
        lat1 = F.radians(F.col("start_lat_num"))
        lat2 = F.radians(F.col("end_lat_num"))

        delta_lat = lat2 - lat1

        delta_lon = F.radians(
            F.col("end_lng_num")
            - F.col("start_lng_num")
        )

        a = (
            F.pow(F.sin(delta_lat / 2), 2)
            + F.cos(lat1)
            * F.cos(lat2)
            * F.pow(F.sin(delta_lon / 2), 2)
        )

        a = F.greatest(
            F.lit(0.0),
            F.least(F.lit(1.0), a),
        )

        coords_valid = (
            valid_coordinate(
                "start_lat_num",
                "start_lng_num",
            )
            & valid_coordinate(
                "end_lat_num",
                "end_lng_num",
            )
        )

        df = df.withColumn(
            "distance_km",
            F.when(
                coords_valid,
                2 * CONFIG["earth_radius_km"]
                * F.asin(F.sqrt(a)),
            ),
        )

        df = (
            df.withColumn(
                "valid_duration",
                F.when(
                    F.col("duration_min") > 0,
                    F.col("duration_min"),
                ),
            )
            .withColumn(
                "duration_missing",
                F.col("valid_duration")
                .isNull().cast("double"),
            )
            .withColumn(
                "distance_missing",
                F.col("distance_km")
                .isNull().cast("double"),
            )
            .withColumn(
                "start_station_missing",
                F.col("start_station_id")
                .isNull().cast("int"),
            )
            .withColumn(
                "end_station_missing",
                F.col("end_station_id")
                .isNull().cast("int"),
            )
        )

        df.persist(StorageLevel.DISK_ONLY)

        total = df.count()

        assert total == eda["total_trips"]

        quality = df.agg(
            F.countDistinct("ride_id")
            .alias("unique_rides"),

            count_when(
                F.col("ride_id").isNull()
            ).alias("missing_ride_id"),

            count_when(
                F.col("start_ts").isNull()
            ).alias("missing_start_timestamp"),

            count_when(
                ~F.coalesce(
                    F.col("start_lat_num")
                    .between(41.5, 42.2)
                    & F.col("start_lng_num")
                    .between(-88.2, -87.3),
                    F.lit(False),
                )
            ).alias("invalid_start_coordinates"),

            count_when(
                ~F.coalesce(
                    F.col("member_casual")
                    .isin("member", "casual"),
                    F.lit(False),
                )
            ).alias("unknown_customer_type"),

            count_when(
                ~F.coalesce(
                    F.col("rideable_type")
                    .isin("electric_bike", "classic_bike"),
                    F.lit(False),
                )
            ).alias("unknown_bicycle_type"),

            F.sum("duration_missing")
            .alias("duration_imputed"),

            F.sum("distance_missing")
            .alias("distance_imputed"),

            F.sum("start_station_missing")
            .alias("missing_start_station"),

            F.sum("end_station_missing")
            .alias("missing_end_station"),
        ).first().asDict()

        assert quality["unique_rides"] == total

        for key in [
            "missing_ride_id",
            "missing_start_timestamp",
            "invalid_start_coordinates",
            "unknown_customer_type",
            "unknown_bicycle_type",
        ]:
            assert quality[key] == 0, key

        probabilities = [
            0.5,
            CONFIG["outlier_quantile"],
        ]

        quantiles = df.approxQuantile(
            ["valid_duration", "distance_km"],
            probabilities,
            CONFIG["quantile_relative_error"],
        )

        assert all(len(q) == 2 for q in quantiles)

        duration_median, duration_cap = quantiles[0]
        distance_median, distance_cap = quantiles[1]

        print("\n=== IMPUTATION AND CAPPING ===")

        print(f"Duration median: {duration_median}")
        print(f"Duration P99: {duration_cap}")
        print(f"Distance median: {distance_median}")
        print(f"Distance P99: {distance_cap}")

        clipping = df.agg(
            count_when(
                F.col("valid_duration") > duration_cap
            ).alias("duration_capped"),

            count_when(
                F.col("distance_km") > distance_cap
            ).alias("distance_capped"),
        ).first().asDict()

        prepared = (
            df.withColumn(
                "duration_model",
                F.least(
                    F.coalesce(
                        F.col("valid_duration"),
                        F.lit(duration_median),
                    ),
                    F.lit(duration_cap),
                ),
            )
            .withColumn(
                "distance_model",
                F.least(
                    F.coalesce(
                        F.col("distance_km"),
                        F.lit(distance_median),
                    ),
                    F.lit(distance_cap),
                ),
            )
            .withColumn(
                "log_duration",
                F.log1p("duration_model"),
            )
            .withColumn(
                "log_distance",
                F.log1p("distance_model"),
            )
            .withColumn(
                "start_hour",
                F.hour("start_ts"),
            )
            .withColumn(
                "weekday",
                F.pmod(
                    F.dayofweek("start_ts") + 5,
                    F.lit(7),
                ),
            )
        )

        hour_fraction = (
            F.hour("start_ts")
            + F.minute("start_ts") / 60
            + F.second("start_ts") / 3600
        )

        hour_angle = (
            hour_fraction * 2 * math.pi / 24
        )

        day_angle = (
            F.col("weekday") * 2 * math.pi / 7
        )

        prepared = (
            prepared
            .withColumn(
                "hour_sin", F.sin(hour_angle)
            )
            .withColumn(
                "hour_cos", F.cos(hour_angle)
            )
            .withColumn(
                "day_sin", F.sin(day_angle)
            )
            .withColumn(
                "day_cos", F.cos(day_angle)
            )
            .withColumn(
                "is_weekend",
                F.col("weekday").isin(5, 6).cast("int"),
            )
            .withColumn(
                "is_member",
                (
                    F.col("member_casual") == "member"
                ).cast("double"),
            )
            .withColumn(
                "is_electric",
                (
                    F.col("rideable_type")
                    == "electric_bike"
                ).cast("double"),
            )
        )

        assembler = VectorAssembler(
            inputCols=CONTINUOUS,
            outputCol="continuous_features",
            handleInvalid="error",
        )

        assembled = assembler.transform(prepared)

        scaler = StandardScaler(
            inputCol="continuous_features",
            outputCol="scaled_continuous",
            withMean=True,
            withStd=True,
        )

        scaler_model = scaler.fit(assembled)

        scaled = scaler_model.transform(assembled)

        # Keep binary features at 0 or 1.
        # Avoid amplifying rare missing-data flags.
        final_assembler = VectorAssembler(
            inputCols=["scaled_continuous"] + BINARY,
            outputCol="features",
            handleInvalid="error",
        )

        featured = final_assembler.transform(scaled)

        selected = featured.select(
            "ride_id",
            "source_month",
            "start_ts",
            "end_ts",
            "start_station_id",
            "end_station_id",
            "start_station_name",
            "end_station_name",
            "start_lat_num",
            "start_lng_num",
            "end_lat_num",
            "end_lng_num",
            "member_casual",
            "rideable_type",
            "duration_min",
            "distance_km",
            "start_hour",
            "weekday",
            "is_weekend",
            "duration_model",
            "distance_model",
            "duration_missing",
            "distance_missing",
            "start_station_missing",
            "end_station_missing",
            "features",
        )

        feature_path = OUT / "features.parquet"

        (
            selected
            .repartition(
                CONFIG["feature_shuffle_partitions"],
                "ride_id",
            )
            .write.mode("overwrite")
            .parquet(str(feature_path))
        )

        scaler_model.write().overwrite().save(
            str(OUT / "scaler_model")
        )

        validated = spark.read.parquet(
            str(feature_path)
        )

        vectors = validated.withColumn(
            "feature_array",
            vector_to_array("features"),
        )

        dimensions = len(CONTINUOUS) + len(BINARY)

        verification = vectors.agg(
            F.count("*").alias("rows"),

            F.countDistinct("ride_id")
            .alias("unique_rides"),

            count_when(
                F.size("feature_array") != dimensions
            ).alias("invalid_dimensions"),

            count_when(
                F.exists(
                    "feature_array",
                    lambda x: (
                        x.isNull()
                        | F.isnan(x)
                        | (F.abs(x) == float("inf"))
                    ),
                )
            ).alias("invalid_vectors"),
        ).first().asDict()

        assert verification["rows"] == total
        assert verification["unique_rides"] == total
        assert verification["invalid_dimensions"] == 0
        assert verification["invalid_vectors"] == 0

        report = {
            "spark_version": spark.version,
            "source_trips": total,
            "feature_rows": verification["rows"],
            "feature_dimensions": dimensions,
            "continuous_features": CONTINUOUS,
            "binary_features": BINARY,
            "quality": quality,
            "clipping": clipping,
            "imputation": {
                "duration_median": duration_median,
                "distance_median": distance_median,
            },
            "caps": {
                "duration_p99": duration_cap,
                "distance_p99": distance_cap,
            },
            "scaler_mean": (
                scaler_model.mean.toArray().tolist()
            ),
            "scaler_std": (
                scaler_model.std.toArray().tolist()
            ),
            "verification": verification,
            "configuration": CONFIG,
            "source_files": manifest["files"],
            "elapsed_seconds": (
                time.perf_counter() - start
            ),
        }

        (OUT / "feature_report.json").write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        print("\n=== FEATURE QUALITY REPORT ===")

        print(json.dumps(quality, indent=2))

        print("\n=== CLIPPING ===")

        print(json.dumps(clipping, indent=2))

        print("\n=== FEATURE VERIFICATION ===")

        print(json.dumps(verification, indent=2))

        print(f"\n[OK] Source trips: {total:,}")
        print(f"[OK] Feature dimensions: {dimensions}")
        print("[OK] All rides preserved")
        print("[OK] All feature vectors valid")
        print("[OK] Feature engineering completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
