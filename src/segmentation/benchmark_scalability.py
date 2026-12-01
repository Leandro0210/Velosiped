import json
import math
import time
import platform

from pathlib import Path

import numpy as np
import pandas as pd

from pyspark import StorageLevel
from pyspark.sql import functions as F

from prepare_features import create_spark, CONFIG
from scalable_clustering import build_estimator


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "scalable"


def subset(df, fraction):
    # Deterministic, nested subsets based on ride_id.
    if fraction == 1.0:
        return df

    bucket = F.pmod(
        F.xxhash64(
            F.col("ride_id"),
            F.lit(CONFIG["random_seed"]),
        ),
        F.lit(1_000_000),
    )

    threshold = int(fraction * 1_000_000)

    return df.filter(bucket < threshold)


def main():
    spark = create_spark("VelosipedScalabilityBenchmark")

    try:
        report = json.loads(
            (OUT / "clustering_report.json")
            .read_text(encoding="utf-8")
        )

        source = (
            spark.read.parquet(
                str(OUT / "features.parquet")
            )
            .select("ride_id", "features")
            .repartition(
                CONFIG["training_partitions"],
                "ride_id",
            )
            .persist(StorageLevel.DISK_ONLY)
        )

        total = source.count()

        assert total == report["training_rows"]

        k = CONFIG["selected_k"]

        repetitions = CONFIG["scalability_repetitions"]

        heap_gib = (
            spark._jvm.java.lang.Runtime
            .getRuntime().maxMemory()
            / 1024**3
        )

        environment = {
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "jvm_heap_gib": heap_gib,
            "partitions": source.rdd.getNumPartitions(),
            "storage_level": "DISK_ONLY",
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "random_seed": CONFIG["random_seed"],
        }

        print("\n=== BENCHMARK ENVIRONMENT ===")
        print(json.dumps(environment, indent=2))

        assert (
            environment["partitions"]
            == CONFIG["training_partitions"]
        )

        print("\n[INFO] JVM warm-up")

        warmup = subset(
            source,
            CONFIG["benchmark_warmup_fraction"],
        )

        build_estimator(k).fit(warmup)

        print("[OK] Warm-up completed")

        results = []

        for fraction in CONFIG["scalability_fractions"]:
            print(f"\n=== DATA FRACTION: {fraction:.0%} ===")

            sample = subset(source, fraction)

            if fraction != 1.0:
                sample = sample.persist(
                    StorageLevel.DISK_ONLY
                )

            try:
                rows = sample.count()

                assert rows > 0

                if fraction == 1.0:
                    assert rows == total

                partitions = sample.rdd.getNumPartitions()

                assert (
                    partitions
                    == CONFIG["training_partitions"]
                )

                for repetition in range(
                    1, repetitions + 1
                ):
                    estimator = build_estimator(k)

                    started = time.perf_counter()

                    model = estimator.fit(sample)

                    elapsed = (
                        time.perf_counter() - started
                    )

                    actual_k = len(
                        model.clusterCenters()
                    )

                    assert actual_k == k
                    assert elapsed > 0

                    row = {
                        "fraction": fraction,
                        "rows": rows,
                        "repetition": repetition,
                        "requested_k": k,
                        "actual_k": actual_k,
                        "partitions": partitions,
                        "fit_seconds": elapsed,
                        "rows_per_second": rows / elapsed,
                    }

                    results.append(row)

                    print(
                        f"[OK] {fraction:.0%} | "
                        f"rep={repetition} | "
                        f"rows={rows:,} | "
                        f"time={elapsed:.2f}s"
                    )

                    pd.DataFrame(results).to_csv(
                        OUT / "benchmark_runs.csv",
                        index=False,
                    )

                    del model

            finally:
                if fraction != 1.0:
                    sample.unpersist(blocking=True)

        runs = pd.DataFrame(results)

        expected_runs = (
            len(CONFIG["scalability_fractions"])
            * repetitions
        )

        assert len(runs) == expected_runs

        summary = (
            runs.groupby("fraction")
            .agg(
                rows=("rows", "first"),
                repetitions=("fit_seconds", "size"),
                median_seconds=("fit_seconds", "median"),
                mean_seconds=("fit_seconds", "mean"),
                std_seconds=("fit_seconds", "std"),
                min_seconds=("fit_seconds", "min"),
                max_seconds=("fit_seconds", "max"),
            )
            .reset_index()
            .sort_values("fraction")
        )

        summary["median_rows_per_second"] = (
            summary["rows"]
            / summary["median_seconds"]
        )

        summary["coefficient_of_variation_pct"] = (
            summary["std_seconds"]
            / summary["mean_seconds"]
            * 100
        )

        base_rows = summary["rows"].iloc[0]
        base_time = summary["median_seconds"].iloc[0]

        summary["data_growth_factor"] = (
            summary["rows"] / base_rows
        )

        summary["time_growth_factor"] = (
            summary["median_seconds"] / base_time
        )

        summary["linear_reference_seconds"] = (
            base_time
            * summary["data_growth_factor"]
        )

        slope = float(
            np.polyfit(
                np.log(summary["rows"]),
                np.log(summary["median_seconds"]),
                1,
            )[0]
        )

        summary.to_csv(
            OUT / "scalability_summary.csv",
            index=False,
        )

        benchmark_report = {
            "algorithm": "BisectingKMeans",
            "selected_k": k,
            "total_dataset_rows": total,
            "completed_runs": len(runs),
            "warmup_fraction": (
                CONFIG["benchmark_warmup_fraction"]
            ),
            "timing_scope": "estimator.fit only",
            "environment": environment,
            "sampling": (
                "Nested deterministic xxhash64 subsets"
            ),
            "empirical_log_log_slope": slope,
            "summary": json.loads(
                summary.to_json(orient="records")
            ),
            "limitations": [
                "Single machine running Spark local mode",
                "Fixed partition count and memory",
                "Precomputed features and cached input",
                "Sequential execution by dataset fraction",
                "Timing may vary due to JVM and disk state",
                "Empirical slope is not formal complexity",
            ],
        }

        (OUT / "benchmark_report.json").write_text(
            json.dumps(
                benchmark_report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        print("\n=== SCALABILITY SUMMARY ===")

        print(
            summary.round(4).to_string(index=False)
        )

        print(
            "\nEmpirical log-log slope:",
            round(slope, 4),
        )

        print(
            f"[OK] Benchmark runs: "
            f"{len(runs)}/{expected_runs}"
        )

        print("[OK] Full dataset benchmark completed")
        print("[OK] Scalability report generated")

        source.unpersist(blocking=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
