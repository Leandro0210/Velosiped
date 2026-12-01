from pyspark.sql import functions as F

from build_dimensions import (
    create_delta_spark,
    load_silver,
    table_path,
    START,
    END,
)


def main():
    spark = create_delta_spark(
        "VelosipedTimeDiagnosis"
    )

    try:
        silver = load_silver(spark)

        temporal = (
            spark.read.format("delta")
            .load(str(table_path("dim_tiempo")))
        )

        print("\n=== EXPECTED CALENDAR ===")

        print("Start:", START)
        print("End:", END)

        print("\n=== ACTUAL DATE RANGE ===")

        silver.agg(
            F.min("start_date").alias("minimum_date"),
            F.max("start_date").alias("maximum_date"),
            F.min("start_ts").alias("minimum_timestamp"),
            F.max("start_ts").alias("maximum_timestamp"),
        ).show(truncate=False)

        print("\n=== DATE RANGE BY SOURCE MONTH ===")

        silver.groupBy("source_month").agg(
            F.count("*").alias("trips"),
            F.min("start_date").alias("minimum_date"),
            F.max("start_date").alias("maximum_date"),
        ).orderBy("source_month").show(truncate=False)

        unmatched = (
            silver.alias("s")
            .join(
                temporal.alias("t"),
                (
                    F.col("s.start_date")
                    == F.col("t.fecha")
                )
                & (
                    F.col("s.start_hour")
                    == F.col("t.hora")
                ),
                how="left_anti"
            )
        )

        print("\n=== UNMATCHED TIME COMBINATIONS ===")

        unmatched.groupBy(
            "source_month",
            "start_date",
            "start_hour",
        ).count().show(truncate=False)

        print("\n=== AFFECTED TRIPS ===")

        unmatched.select(
            "ride_id",
            "source_month",
            "start_ts",
            "end_ts",
            "start_date",
            "start_hour",
            "duration_min",
        ).show(50, truncate=False)

        print("Total affected trips:", unmatched.count())

        print("\n=== NULL TEMPORAL VALUES ===")

        silver.agg(
            F.count(
                F.when(
                    F.col("start_date").isNull(), 1
                )
            ).alias("null_dates"),
            F.count(
                F.when(
                    F.col("start_hour").isNull(), 1
                )
            ).alias("null_hours"),
        ).show(truncate=False)

        print("\n[OK] Time coverage diagnosis completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
