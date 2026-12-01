import json
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import (
    OUT,
    CONFIG,
    create_delta_spark,
    table_path,
    save_json,
)

from build_silver import (
    compare_saved_table,
    quality_statistics,
)


def load_snapshot(spark, path, version):
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(path))
    )


def history_records(delta):
    return [
        {
            "version": int(row["version"]),
            "timestamp": str(row["timestamp"]),
            "operation": row["operation"],
            "operation_parameters": row["operationParameters"],
            "operation_metrics": row["operationMetrics"],
        }
        for row in delta.history()
        .orderBy("version").collect()
    ]


def initial_files(path):
    log = (
        path / "_delta_log"
        / "00000000000000000000.json"
    )

    additions = []

    with log.open(encoding="utf-8") as file:
        for line in file:
            action = json.loads(line)

            if "add" in action:
                additions.append(action["add"])

    assert additions

    return additions


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedSilverCompaction"
    )

    try:
        silver_report = json.loads(
            (OUT / "silver_report.json")
            .read_text(encoding="utf-8")
        )

        gold_report = json.loads(
            (OUT / "gold_report.json")
            .read_text(encoding="utf-8")
        )

        assert silver_report["status"] == "passed"
        assert gold_report["status"] == "passed"

        path = table_path("silver")
        delta = DeltaTable.forPath(spark, str(path))

        baseline_version = gold_report[
            "source_silver_version"
        ]

        assert baseline_version == 0

        history_before = history_records(delta)

        # Prevent compaction against an unexpected
        # logical update of the historical dataset.
        assert history_before[0]["operation"] == "WRITE"

        assert all(
            row["operation"] == "OPTIMIZE"
            for row in history_before[1:]
        )

        before_files = initial_files(path)

        files_before = len(before_files)

        bytes_before = sum(
            int(row["size"])
            for row in before_files
        )

        assert files_before == 48

        original = load_snapshot(
            spark, path, baseline_version
        )

        original_stats = quality_statistics(original)

        assert original_stats == silver_report[
            "quality_statistics"
        ]

        spark.conf.set(
            "spark.databricks.delta.optimize.minFileSize",
            str(128 * 1024 * 1024)
        )

        spark.conf.set(
            "spark.databricks.delta.optimize.maxFileSize",
            str(128 * 1024 * 1024)
        )

        optimization_metrics = []
        optimization_seconds = None

        if len(history_before) == 1:
            print(
                "[INFO] Executing Delta OPTIMIZE",
                flush=True
            )

            optimization_started = time.perf_counter()

            optimization_metrics = [
                row.asDict(recursive=True)
                for row in delta.optimize()
                .executeCompaction()
                .collect()
            ]

            optimization_seconds = (
                time.perf_counter()
                - optimization_started
            )

            action = "compacted"

        else:
            action = "validated_existing_compaction"

            print(
                "[INFO] Existing compaction detected",
                flush=True
            )

        history_after = history_records(delta)

        latest_version = history_after[-1]["version"]

        assert latest_version > baseline_version

        assert history_after[-1][
            "operation"
        ] == "OPTIMIZE"

        optimized = load_snapshot(
            spark, path, latest_version
        )

        optimized_stats = quality_statistics(
            optimized
        )

        assert original_stats == optimized_stats

        assert optimized_stats["rows"] == CONFIG[
            "expected_trips"
        ]

        assert (
            optimized_stats["unique_rides"]
            == CONFIG["expected_trips"]
        )

        print(
            "[OK] Quality statistics preserved",
            flush=True
        )

        comparison = compare_saved_table(
            original,
            optimized
        )

        assert comparison["mismatched_rows"] == 0

        print(
            "[OK] Every Silver field preserved",
            flush=True
        )

        detail = delta.detail().first().asDict()

        files_after = int(detail["numFiles"])
        bytes_after = int(detail["sizeInBytes"])

        assert files_after < files_before

        assert detail["partitionColumns"] == [
            "source_month"
        ]

        monthly = [
            row.asDict()
            for row in optimized.groupBy(
                "source_month"
            ).agg(
                F.count("*").alias("trips")
            ).orderBy(
                "source_month"
            ).collect()
        ]

        assert {
            row["source_month"]: row["trips"]
            for row in monthly
        } == CONFIG["expected_monthly_trips"]

        report = {
            "status": "passed",
            "action": action,
            "table_path": CONFIG["tables"]["silver"],
            "version_before": baseline_version,
            "version_after": latest_version,
            "active_files_before": files_before,
            "active_files_after": files_after,
            "files_reduced": files_before - files_after,
            "file_reduction_pct": (
                100 * (files_before - files_after)
                / files_before
            ),
            "active_bytes_before": bytes_before,
            "active_bytes_after": bytes_after,
            "average_file_bytes_before": (
                bytes_before / files_before
            ),
            "average_file_bytes_after": (
                bytes_after / files_after
            ),
            "target_file_size_bytes": 128 * 1024 * 1024,
            "trips_before": original_stats["rows"],
            "trips_after": optimized_stats["rows"],
            "quality_statistics_preserved": True,
            "row_comparison": comparison,
            "monthly_trips": monthly,
            "partition_columns": detail[
                "partitionColumns"
            ],
            "optimization_metrics": optimization_metrics,
            "optimization_seconds": optimization_seconds,
            "history": history_after,
            "historical_snapshot_readable": True,
            "gold_source_version": baseline_version,
            "vacuum_executed": False,
            "elapsed_seconds": (
                time.perf_counter() - started
            ),
        }

        save_json(
            "compaction_report.json",
            report
        )

        print("\n=== COMPACTION REPORT ===")

        print(json.dumps(
            report,
            indent=2,
            default=str
        ))

        print("\n=== DELTA HISTORY ===")

        delta.history().select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

        print("[OK] Small-file compaction completed")
        print("[OK] Historical version remains readable")
        print("[OK] No logical records modified")
        print("[OK] Gold source version preserved")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
