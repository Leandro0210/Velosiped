import json
import time
from functools import reduce
from importlib.metadata import version

from delta.tables import DeltaTable

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

from common import (
    RAW,
    CONFIG,
    ORIGINAL_COLUMNS,
    create_delta_spark,
    table_path,
    sha256_file,
    save_json,
)


METADATA_COLUMNS = [
    "source_month",
    "source_file",
    "source_sha256",
]

COMPARISON_COLUMNS = (
    ORIGINAL_COLUMNS + METADATA_COLUMNS
)


def read_verified_source(spark):
    manifest = json.loads(
        (RAW / "manifest.json")
        .read_text(encoding="utf-8")
    )

    schema = StructType([
        StructField(name, StringType(), True)
        for name in ORIGINAL_COLUMNS
    ])

    frames = []
    verified_files = []
    observed_months = set()

    for item in manifest["files"]:
        path = RAW / item["csv_file"]

        month = str(item["month"])

        assert month not in observed_months, month

        observed_months.add(month)

        assert item["columns"] == ORIGINAL_COLUMNS

        assert path.is_file(), path

        assert path.stat().st_size == int(
            item["csv_bytes"]
        )

        digest = sha256_file(path)

        assert digest == item["csv_sha256"], (
            f"SHA-256 mismatch: {path}"
        )

        # Keep the original fields as strings.
        # No trimming, casting, clipping or imputation.
        frame = (
            spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
            .schema(schema)
            .csv(str(path))
            .withColumn(
                "source_month",
                F.lit(month)
            )
            .withColumn(
                "source_file",
                F.lit(path.name)
            )
            .withColumn(
                "source_sha256",
                F.lit(digest)
            )
        )

        frames.append(frame)

        verified_files.append({
            "month": month,
            "file": path.name,
            "bytes": path.stat().st_size,
            "sha256": digest,
            "hash_verified": True,
        })

        print(
            f"[OK] Original file verified: {path.name}",
            flush=True
        )

    assert observed_months == set(
        CONFIG["expected_monthly_trips"]
    )

    assert frames

    source = reduce(
        lambda a, b: a.unionByName(b),
        frames
    )

    return source, verified_files


def collect_statistics(df):
    row = df.agg(
        F.count("*").alias("rows"),

        F.countDistinct(
            "ride_id"
        ).alias("unique_ride_ids"),

        F.count(
            F.when(
                F.col("ride_id").isNull()
                | (F.trim("ride_id") == ""),
                1
            )
        ).alias("missing_ride_ids"),
    ).first().asDict()

    monthly = {
        r.source_month: int(r["count"])
        for r in df.groupBy(
            "source_month"
        ).count().collect()
    }

    return {
        "rows": int(row["rows"]),
        "unique_ride_ids": int(
            row["unique_ride_ids"]
        ),
        "missing_ride_ids": int(
            row["missing_ride_ids"]
        ),
        "monthly_trips": monthly,
    }


def validate_statistics(stats):
    expected = CONFIG["expected_trips"]

    assert stats["rows"] == expected, stats

    assert stats["unique_ride_ids"] == expected, (
        "Duplicate ride identifiers detected"
    )

    assert stats["missing_ride_ids"] == 0

    assert stats["monthly_trips"] == CONFIG[
        "expected_monthly_trips"
    ], stats


def validate_original_values(source, bronze):
    # Both datasets have unique ride_id values.
    # Compare every original field and source
    # metadata using null-safe equality.

    left = source.select(
        *COMPARISON_COLUMNS
    ).alias("original")

    right = bronze.select(
        *COMPARISON_COLUMNS
    ).alias("bronze")

    joined = left.join(
        right,
        F.col("original.ride_id")
        == F.col("bronze.ride_id"),
        how="full"
    )

    equal_fields = [
        F.col(f"original.{column}").eqNullSafe(
            F.col(f"bronze.{column}")
        )
        for column in COMPARISON_COLUMNS
        if column != "ride_id"
    ]

    all_equal = reduce(
        lambda a, b: a & b,
        equal_fields,
        F.lit(True)
    )

    mismatch = (
        F.col("original.ride_id").isNull()
        | F.col("bronze.ride_id").isNull()
        | ~all_equal
    )

    result = joined.agg(
        F.count("*").alias("compared_rows"),

        F.count(
            F.when(mismatch, 1)
        ).alias("mismatched_rows")
    ).first().asDict()

    assert result["compared_rows"] == CONFIG[
        "expected_trips"
    ]

    assert result["mismatched_rows"] == 0, result

    return result


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedBronzeIngestion"
    )

    source = None
    bronze = None

    try:
        destination = table_path("bronze")

        destination.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        print("\n=== VERIFYING ORIGINAL FILES ===")

        source, files = read_verified_source(spark)

        source = source.persist(
            StorageLevel.DISK_ONLY
        )

        original_stats = collect_statistics(
            source
        )

        validate_statistics(original_stats)

        print(
            "[OK] Source rows:",
            original_stats["rows"],
            flush=True
        )

        # Bronze is immutable for this historical batch.
        # Never silently overwrite an existing table.
        exists = DeltaTable.isDeltaTable(
            spark,
            str(destination)
        )

        if exists:
            print(
                "[INFO] Existing Bronze table detected."
                " Validating instead of overwriting."
            )

            action = "validated_existing_table"

        else:
            if destination.exists():
                raise RuntimeError(
                    "Destination exists but is not a "
                    f"valid Delta table: {destination}"
                )

            print(
                "[INFO] Writing Bronze Delta table",
                flush=True
            )

            (
                source.withColumn(
                    "ingested_at",
                    F.current_timestamp()
                )
                .write
                .format("delta")
                .mode("errorifexists")
                .partitionBy("source_month")
                .save(str(destination))
            )

            action = "created"

        bronze = (
            spark.read
            .format("delta")
            .load(str(destination))
            .persist(StorageLevel.DISK_ONLY)
        )

        bronze_stats = collect_statistics(bronze)

        validate_statistics(bronze_stats)

        assert bronze_stats == original_stats

        expected_columns = set(
            COMPARISON_COLUMNS + ["ingested_at"]
        )

        assert set(bronze.columns) == expected_columns

        assert all(
            isinstance(
                bronze.schema[column].dataType,
                StringType
            )
            for column in ORIGINAL_COLUMNS
        )

        assert bronze.filter(
            F.col("ingested_at").isNull()
        ).count() == 0

        print(
            "[OK] Bronze schema and counts verified",
            flush=True
        )

        comparison = validate_original_values(
            source,
            bronze
        )

        print(
            "[OK] Exact comparison against original "
            "CSV values completed",
            flush=True
        )

        delta_table = DeltaTable.forPath(
            spark,
            str(destination)
        )

        detail = delta_table.detail().first().asDict()

        history = (
            delta_table.history()
            .orderBy("version")
            .collect()
        )

        history_rows = [
            {
                "version": int(row["version"]),
                "timestamp": str(row["timestamp"]),
                "operation": row["operation"],
                "operation_parameters": (
                    row["operationParameters"]
                ),
                "operation_metrics": (
                    row["operationMetrics"]
                ),
            }
            for row in history
        ]

        assert detail["format"] == "delta"

        assert detail["partitionColumns"] == [
            "source_month"
        ]

        assert (
            destination / "_delta_log"
        ).is_dir()

        report = {
            "status": "passed",
            "action": action,
            "layer": "bronze",
            "provider": CONFIG["provider"],
            "city": CONFIG["city"],
            "spark_version": spark.version,
            "delta_version": version("delta-spark"),
            "table_path": CONFIG["tables"]["bronze"],
            "format": detail["format"],
            "original_columns": ORIGINAL_COLUMNS,
            "metadata_columns": (
                METADATA_COLUMNS + ["ingested_at"]
            ),
            "partition_columns": (
                detail["partitionColumns"]
            ),
            "source_statistics": original_stats,
            "bronze_statistics": bronze_stats,
            "source_files": files,
            "original_values_comparison": comparison,
            "active_data_files": int(
                detail["numFiles"]
            ),
            "active_data_bytes": int(
                detail["sizeInBytes"]
            ),
            "latest_delta_version": max(
                row["version"]
                for row in history_rows
            ),
            "history": history_rows,
            "elapsed_seconds": (
                time.perf_counter() - started
            ),
        }

        save_json(
            "bronze_report.json",
            report
        )

        print("\n=== BRONZE SCHEMA ===")
        bronze.printSchema()

        print("\n=== BRONZE DELTA HISTORY ===")
        delta_table.history().select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

        print("\n=== BRONZE REPORT ===")
        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False
        ))

        print("\n[OK] Source hashes verified")
        print("[OK] All original trips preserved")
        print("[OK] Original field values preserved")
        print("[OK] Monthly counts reconciled")
        print("[OK] Delta transaction log verified")
        print("[OK] Bronze layer validated")

    finally:
        if bronze is not None:
            bronze.unpersist(blocking=True)

        if source is not None:
            source.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
