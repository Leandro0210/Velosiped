import json
import time

import pandas as pd

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import (
    ROOT,
    OUT,
    CONFIG,
    create_delta_spark,
    table_path,
    save_json,
)

from compact_silver import history_records


DEMO = OUT / "time_travel_demo"


def read_version(spark, path, version):
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(path))
    )


def assert_same_rows(actual, expected):
    actual = actual.select(*expected.columns)

    assert actual.count() == expected.count()

    assert actual.exceptAll(expected).count() == 0

    assert expected.exceptAll(actual).count() == 0


def snapshot_statistics(df):
    rows = df.count()

    totals = df.filter(
        F.col("kpi_id") == "KPI01"
    ).agg(
        F.sum("numerator").alias("trips"),
        F.countDistinct(
            "source_month"
        ).alias("months")
    ).first()

    return {
        "rows": rows,
        "represented_trips": int(totals["trips"]),
        "months": int(totals["months"]),
    }


def main():
    started = time.perf_counter()

    spark = create_delta_spark(
        "VelosipedTimeTravel"
    )

    try:
        gold_report = json.loads(
            (OUT / "gold_report.json")
            .read_text(encoding="utf-8")
        )

        compaction_report = json.loads(
            (OUT / "compaction_report.json")
            .read_text(encoding="utf-8")
        )

        assert gold_report["status"] == "passed"

        assert compaction_report["status"] == "passed"

        gold_version = gold_report[
            "tables"
        ]["gold_kpis"]["latest_delta_version"]

        gold = read_version(
            spark,
            table_path("gold_kpis"),
            gold_version
        )

        monthly = gold.filter(
            F.col("period_level") == "month"
        )

        april = monthly.filter(
            F.col("source_month") == "202504"
        )

        later_months = monthly.filter(
            F.col("source_month").isin(
                "202505", "202506"
            )
        )

        assert april.count() == 9
        assert later_months.count() == 18
        assert monthly.count() == 27

        exists = DeltaTable.isDeltaTable(
            spark, str(DEMO)
        )

        if not exists:
            if DEMO.exists():
                raise RuntimeError(
                    "Invalid experimental table path"
                )

            april.coalesce(1).write.format(
                "delta"
            ).mode(
                "errorifexists"
            ).save(str(DEMO))

            print(
                "[OK] Experimental version 0 created",
                flush=True
            )

        delta = DeltaTable.forPath(
            spark, str(DEMO)
        )

        history = history_records(delta)

        latest_version = history[-1]["version"]

        assert latest_version in [0, 1]

        original = read_version(
            spark, DEMO, 0
        )

        assert_same_rows(
            original, april
        )

        if latest_version == 0:
            later_months.coalesce(1).write.format(
                "delta"
            ).mode(
                "append"
            ).save(str(DEMO))

            print(
                "[OK] May and June appended",
                flush=True
            )

        history = history_records(delta)

        assert [
            row["version"]
            for row in history
        ] == [0, 1]

        assert all(
            row["operation"] == "WRITE"
            for row in history
        )

        # Read the old snapshot AFTER the append.
        version_zero = read_version(
            spark, DEMO, 0
        )

        version_one = read_version(
            spark, DEMO, 1
        )

        assert_same_rows(
            version_zero, april
        )

        assert_same_rows(
            version_one, monthly
        )

        stats_zero = snapshot_statistics(
            version_zero
        )

        stats_one = snapshot_statistics(
            version_one
        )

        assert stats_zero == {
            "rows": 9,
            "represented_trips": 371341,
            "months": 1,
        }

        assert stats_one == {
            "rows": 27,
            "represented_trips": 1552701,
            "months": 3,
        }

        # Demonstrate the equivalent SQL syntax.
        sql_zero = spark.sql(f"""
            SELECT SUM(numerator) AS trips
            FROM delta.`{DEMO}` VERSION AS OF 0
            WHERE kpi_id = 'KPI01'
        """).first()["trips"]

        sql_one = spark.sql(f"""
            SELECT SUM(numerator) AS trips
            FROM delta.`{DEMO}` VERSION AS OF 1
            WHERE kpi_id = 'KPI01'
        """).first()["trips"]

        assert sql_zero == 371341
        assert sql_one == 1552701

        rows = []

        for version, frame in [
            (0, version_zero),
            (1, version_one),
        ]:
            values = (
                frame.groupBy("kpi_id")
                .agg(
                    F.sum(
                        "numerator"
                    ).alias("numerator"),
                    F.sum(
                        "denominator"
                    ).alias("denominator"),
                    F.first(
                        "metric_type"
                    ).alias("metric_type"),
                    F.first("name").alias("name"),
                    F.first("unit").alias("unit"),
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
                .withColumn(
                    "delta_version",
                    F.lit(version)
                )
                .orderBy("kpi_id")
                .toPandas()
            )

            rows.append(values)

        comparison = pd.concat(
            rows, ignore_index=True
        )

        assert len(comparison) == 18

        comparison.to_csv(
            OUT / "time_travel_kpi_comparison.csv",
            index=False
        )

        # Ensure that the original Gold table
        # has not been modified by the demonstration.
        gold_delta = DeltaTable.forPath(
            spark,
            str(table_path("gold_kpis"))
        )

        gold_current = int(
            gold_delta.history(1)
            .select("version")
            .first()[0]
        )

        assert gold_current == gold_version

        report = {
            "status": "passed",
            "experimental_table": str(
                DEMO.relative_to(ROOT)
            ),
            "source_gold_version": gold_version,
            "source_data": (
                "Real monthly Gold KPI records"
            ),
            "experiment_type": (
                "Progressive historical publication"
            ),
            "version_0": stats_zero,
            "version_1": stats_one,
            "additional_trips_represented": (
                stats_one["represented_trips"]
                - stats_zero["represented_trips"]
            ),
            "sql_version_0_trips": int(sql_zero),
            "sql_version_1_trips": int(sql_one),
            "historical_snapshot_verified": True,
            "latest_snapshot_verified": True,
            "kpi_comparison_rows": len(comparison),
            "production_gold_modified": False,
            "synthetic_records_added": False,
            "vacuum_executed": False,
            "history": history,
            "elapsed_seconds": (
                time.perf_counter() - started
            ),
        }

        save_json(
            "time_travel_report.json",
            report
        )

        print("\n=== VERSION 0 ===")

        version_zero.select(
            "source_month",
            "kpi_id",
            "numerator",
            "value"
        ).orderBy(
            "kpi_id"
        ).show(truncate=False)

        print("\n=== VERSION 1 ===")

        version_one.filter(
            F.col("kpi_id") == "KPI01"
        ).select(
            "source_month",
            "numerator"
        ).orderBy(
            "source_month"
        ).show(truncate=False)

        print("\n=== DELTA HISTORY ===")

        delta.history().select(
            "version",
            "timestamp",
            "operation"
        ).show(truncate=False)

        print("\n=== TIME TRAVEL REPORT ===")

        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False
        ))

        print("[OK] Historical snapshot recovered")
        print("[OK] Latest snapshot reconciled")
        print("[OK] Python and SQL Time Travel verified")
        print("[OK] Production Gold unchanged")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
