import json

from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
)


ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
OUTPUT = ROOT / "artifacts" / "eda"


def collect_rows(df):
    return [row.asDict(recursive=True) for row in df.collect()]


def count_when(condition):
    return F.count(F.when(condition, 1))


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)

    manifest = json.loads(
        (RAW / "manifest.json").read_text(encoding="utf-8")
    )

    files = manifest["files"]
    columns = files[0]["columns"]

    assert all(
        item["columns"] == columns for item in files
    ), "Inconsistent CSV headers"

    paths = [
        str(RAW / item["csv_file"])
        for item in files
    ]

    schema = StructType([
        StructField(column, StringType(), True)
        for column in columns
    ])

    spark = (
        SparkSession.builder
        .appName("VelosipedEDA")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "America/Chicago")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n[INFO] Reading all CSV files")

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

        for column in columns:
            df = df.withColumn(
                column,
                F.when(
                    F.trim(F.col(column)) == "",
                    None,
                ).otherwise(F.col(column)),
            )

        df = (
            df.withColumn(
                "start_ts",
                F.expr("try_cast(started_at as timestamp)"),
            )
            .withColumn(
                "end_ts",
                F.expr("try_cast(ended_at as timestamp)"),
            )
            .withColumn(
                "duration_min",
                (
                    F.col("end_ts").cast("double")
                    - F.col("start_ts").cast("double")
                ) / 60,
            )
            .withColumn(
                "start_hour",
                F.hour("start_ts"),
            )
        )

        for column in [
            "start_lat", "start_lng",
            "end_lat", "end_lng",
        ]:
            df = df.withColumn(
                f"{column}_num",
                F.expr(f"try_cast({column} as double)"),
            )

        df.persist(StorageLevel.DISK_ONLY)

        total = df.count()

        assert total > 0, "Empty dataset"

        print(f"\n[OK] Total trips: {total:,}")

        # 1. Trips per source month
        monthly = (
            df.groupBy("source_month")
            .count()
            .orderBy("source_month")
        )

        print("\n=== TRIPS PER MONTH ===")
        monthly.show(truncate=False)

        # 2. Missing values
        null_counts = df.agg(*[
            count_when(F.col(c).isNull()).alias(c)
            for c in columns
        ]).first().asDict()

        missing = [
            {
                "column": column,
                "null_count": int(count),
                "null_percentage": round(
                    count / total * 100, 4
                ),
            }
            for column, count in null_counts.items()
        ]

        missing.sort(
            key=lambda item: item["null_count"],
            reverse=True,
        )

        print("\n=== MISSING VALUES ===")

        for item in missing:
            print(
                f"{item['column']:25s} "
                f"{item['null_count']:10,d} "
                f"{item['null_percentage']:8.4f}%"
            )

        # 3. Duplicate ride identifiers
        ids = df.agg(
            F.count("ride_id").alias("non_null_ids"),
            F.countDistinct("ride_id").alias("unique_ids"),
        ).first().asDict()

        duplicates = (
            ids["non_null_ids"] - ids["unique_ids"]
        )

        print("\n=== DUPLICATE IDS ===")
        print(f"Unique IDs: {ids['unique_ids']:,}")
        print(f"Extra duplicate IDs: {duplicates:,}")

        # 4. Customer and bicycle types
        customers = (
            df.groupBy("member_casual")
            .count()
            .orderBy(F.desc("count"))
        )

        bicycles = (
            df.groupBy("rideable_type")
            .count()
            .orderBy(F.desc("count"))
        )

        print("\n=== CUSTOMER TYPES ===")
        customers.show(truncate=False)

        print("\n=== BICYCLE TYPES ===")
        bicycles.show(truncate=False)

        # 5. Data quality diagnostics
        quality = df.agg(
            count_when(
                F.col("started_at").isNotNull()
                & F.col("start_ts").isNull()
            ).alias("invalid_start_timestamp"),

            count_when(
                F.col("ended_at").isNotNull()
                & F.col("end_ts").isNull()
            ).alias("invalid_end_timestamp"),

            count_when(
                F.col("duration_min").isNull()
            ).alias("missing_duration"),

            count_when(
                F.col("duration_min") <= 0
            ).alias("non_positive_duration"),

            count_when(
                F.col("duration_min") > 1440
            ).alias("duration_over_24h"),

            count_when(
                F.col("start_station_id").isNull()
            ).alias("missing_start_station"),

            count_when(
                F.col("end_station_id").isNull()
            ).alias("missing_end_station"),

            count_when(
                F.col("start_station_id").isNull()
                & F.col("end_station_id").isNull()
            ).alias("missing_both_stations"),

            count_when(
                ~F.coalesce(
                    F.col("start_lat_num").between(-90, 90)
                    & F.col("start_lng_num").between(-180, 180),
                    F.lit(False),
                )
            ).alias("unusable_start_coordinates"),

            count_when(
                ~F.coalesce(
                    F.col("end_lat_num").between(-90, 90)
                    & F.col("end_lng_num").between(-180, 180),
                    F.lit(False),
                )
            ).alias("unusable_end_coordinates"),
        ).first().asDict()

        print("\n=== DATA QUALITY ===")

        for key, value in quality.items():
            print(f"{key}: {value:,}")

        # 6. Duration statistics
        positive = df.filter(
            F.col("duration_min") > 0
        )

        duration = positive.agg(
            F.count("*").alias("count"),
            F.min("duration_min").alias("min"),
            F.max("duration_min").alias("max"),
            F.avg("duration_min").alias("mean"),
            F.stddev("duration_min").alias("stddev"),
            F.percentile_approx(
                "duration_min",
                0.25,
                10000,
            ).alias("p25"),
            F.percentile_approx(
                "duration_min",
                0.50,
                10000,
            ).alias("median"),
            F.percentile_approx(
                "duration_min",
                0.75,
                10000,
            ).alias("p75"),
            F.percentile_approx(
                "duration_min",
                0.95,
                10000,
            ).alias("p95"),
            F.percentile_approx(
                "duration_min",
                0.99,
                10000,
            ).alias("p99"),
        ).first().asDict()

        print("\n=== POSITIVE TRIP DURATION (MINUTES) ===")

        for key, value in duration.items():
            print(
                f"{key}: "
                f"{round(value, 4) if value is not None else None}"
            )

        # 7. Hourly demand
        hourly = (
            df.filter(F.col("start_hour").isNotNull())
            .groupBy("start_hour")
            .count()
            .orderBy("start_hour")
        )

        print("\n=== TRIPS PER HOUR ===")
        hourly.show(24, truncate=False)

        # 8. Most used start stations
        stations = (
            df.filter(
                F.col("start_station_name").isNotNull()
            )
            .groupBy("start_station_name")
            .count()
            .orderBy(
                F.desc("count"),
                F.asc("start_station_name"),
            )
            .limit(10)
        )

        print("\n=== TOP 10 START STATIONS ===")
        stations.show(truncate=False)


        # Duration distribution
        bounds = [0, 1, 5, 10, 15, 20, 30, 60, 120, 1440]

        duration_bins = []

        expressions = [
            count_when(
                (F.col("duration_min") >= lower)
                & (F.col("duration_min") < upper)
            ).alias(f"bin_{index}")
            for index, (lower, upper)
            in enumerate(zip(bounds, bounds[1:]))
        ]

        expressions.append(
            count_when(
                F.col("duration_min") >= 1440
            ).alias("last_bin")
        )

        counts = positive.agg(
            *expressions
        ).first().asDict()

        for index, (lower, upper) in enumerate(
            zip(bounds, bounds[1:])
        ):
            duration_bins.append({
                "interval": f"{lower}-{upper}",
                "count": counts[f"bin_{index}"],
            })

        duration_bins.append({
            "interval": "1440+",
            "count": counts["last_bin"],
        })

        # Geographic density, exploratory Chicago window
        spatial = df.filter(
            F.col("start_lat_num").between(41.5, 42.2)
            & F.col("start_lng_num").between(-88.2, -87.3)
        )

        spatial_grid = (
            spatial
            .withColumn(
                "latitude",
                F.floor(F.col("start_lat_num") * 200) / 200
            )
            .withColumn(
                "longitude",
                F.floor(F.col("start_lng_num") * 200) / 200
            )
            .groupBy("latitude", "longitude")
            .count()
            .orderBy("latitude", "longitude")
        )

        grid_rows = collect_rows(spatial_grid)
        spatial_trips = sum(row["count"] for row in grid_rows)

        print(f"[OK] Duration intervals: {len(duration_bins)}")
        print(f"[OK] Spatial grid cells: {len(grid_rows)}")
        print(f"[OK] Trips in spatial window: {spatial_trips:,}")

        # 9. Reproducible EDA report
        report = {
            "provider": manifest["provider"],
            "city": manifest["city"],
            "spark_version": spark.version,
            "total_trips": total,
            "original_columns": columns,
            "source_files": files,
            "monthly_trips": collect_rows(monthly),
            "missing_values": missing,
            "ride_identifiers": ids,
            "duplicate_ride_ids": duplicates,
            "customer_types": collect_rows(customers),
            "bicycle_types": collect_rows(bicycles),
            "quality": quality,
            "duration_statistics": duration,
            "duration_bins": duration_bins,
            "spatial_grid": grid_rows,
            "spatial_window_trips": spatial_trips,
            "spatial_outside_window": total - spatial_trips,
            "hourly_trips": collect_rows(hourly),
            "top_start_stations": collect_rows(stations),
        }

        report_path = OUTPUT / "eda_report.json"

        report_path.write_text(
            json.dumps(report, indent=4, ensure_ascii=False),
            encoding="utf-8",
        )

        print(f"\n[OK] EDA report: {report_path}")
        print("[OK] Exploratory analysis completed successfully")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
