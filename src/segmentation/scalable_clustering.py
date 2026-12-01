import json
import time

from pathlib import Path

import numpy as np
import pandas as pd

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.ml.clustering import BisectingKMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.ml.stat import Summarizer

from prepare_features import (
    create_spark,
    CONFIG,
)


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "scalable"


def evaluate_davies_bouldin(predictions):
    # Compute actual centroids from assigned records.
    centroids = (
        predictions
        .groupBy("prediction")
        .agg(
            Summarizer.mean(
                F.col("features")
            ).alias("centroid")
        )
        .withColumn(
            "centroid_array",
            vector_to_array("centroid"),
        )
        .drop("centroid")
    )

    distances = (
        predictions
        .withColumn(
            "feature_array",
            vector_to_array("features"),
        )
        .join(
            F.broadcast(centroids),
            on="prediction",
            how="inner",
        )
        .withColumn(
            "squared_distance",
            F.aggregate(
                F.zip_with(
                    "feature_array",
                    "centroid_array",
                    lambda x, y: (x - y) * (x - y),
                ),
                F.lit(0.0),
                lambda acc, value: acc + value,
            ),
        )
        .withColumn(
            "euclidean_distance",
            F.sqrt("squared_distance"),
        )
    )

    stats = (
        distances.groupBy(
            "prediction",
            "centroid_array",
        )
        .agg(
            F.count("*").alias("size"),

            F.avg("euclidean_distance")
            .alias("scatter"),

            F.sum("squared_distance")
            .alias("wcss"),
        )
        .orderBy("prediction")
        .collect()
    )

    # Only K aggregate records enter Python.
    centers = np.array([
        row["centroid_array"]
        for row in stats
    ])

    scatter = np.array([
        row["scatter"]
        for row in stats
    ])

    cluster_count = len(stats)

    db = None

    if cluster_count >= 2:
        center_distances = np.linalg.norm(
            centers[:, None, :]
            - centers[None, :, :],
            axis=2,
        )

        off_diagonal = ~np.eye(
            cluster_count,
            dtype=bool,
        )

        if np.all(
            center_distances[off_diagonal] > 1e-12
        ):
            np.fill_diagonal(
                center_distances,
                np.inf,
            )

            ratios = (
                scatter[:, None]
                + scatter[None, :]
            ) / center_distances

            db = float(
                np.mean(
                    np.max(ratios, axis=1)
                )
            )

    return {
        "davies_bouldin": db,
        "actual_clusters": cluster_count,
        "wcss": float(
            sum(row["wcss"] for row in stats)
        ),
        "cluster_sizes": [
            {
                "cluster": int(row["prediction"]),
                "size": int(row["size"]),
            }
            for row in stats
        ],
    }


def build_estimator(k):
    return BisectingKMeans(
        k=k,
        seed=CONFIG["random_seed"],
        maxIter=CONFIG["max_iterations"],
        featuresCol="features",
        predictionCol="prediction",
        distanceMeasure="euclidean",
    )


def main():
    spark = create_spark("VelosipedScalableClustering")

    try:
        feature_report = json.loads(
            (OUT / "feature_report.json")
            .read_text(encoding="utf-8")
        )

        df = (
            spark.read.parquet(
                str(OUT / "features.parquet")
            )
            .select(
                "ride_id",
                "features",
            )
            .repartition(
                CONFIG["training_partitions"],
                "ride_id",
            )
            .persist(
                StorageLevel.DISK_ONLY
            )
        )

        total = df.count()

        assert total == feature_report["feature_rows"]

        print(f"[INFO] Full dataset: {total:,} trips")
        print(f"[INFO] Spark version: {spark.version}")
        print(f"[INFO] Master: {spark.sparkContext.master}")
        print(f"[INFO] Partitions: {df.rdd.getNumPartitions()}")

        heap_bytes = (
            spark._jvm.java.lang.Runtime
            .getRuntime().maxMemory()
        )

        print(
            f"[INFO] JVM maximum heap: "
            f"{heap_bytes / 1024**3:.2f} GiB"
        )

        assert (
            df.rdd.getNumPartitions()
            == CONFIG["training_partitions"]
        )

        print("[OK] Optimized partitioning enabled")
        print("[INFO] Storage level: DISK_ONLY")


        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="prediction",
            metricName="silhouette",
            distanceMeasure="squaredEuclidean",
        )

        results = []

        for k in CONFIG["k_values"]:
            print(f"\n[TRAIN] Bisecting K-Means k={k}")

            estimator = build_estimator(k)

            started = time.perf_counter()

            model = estimator.fit(df)

            fit_seconds = (
                time.perf_counter() - started
            )

            predictions = (
                model.transform(df)
                .select("features", "prediction")
                .persist(
                    StorageLevel.DISK_ONLY
                )
            )

            evaluation_start = time.perf_counter()

            try:
                actual_rows = predictions.count()

                assert actual_rows == total

                metrics = evaluate_davies_bouldin(
                    predictions
                )

                sizes = metrics["cluster_sizes"]

                assert sum(
                    row["size"] for row in sizes
                ) == total

                actual_k = metrics["actual_clusters"]

                silhouette = (
                    float(evaluator.evaluate(predictions))
                    if 2 <= actual_k < total
                    else None
                )

                evaluation_seconds = (
                    time.perf_counter()
                    - evaluation_start
                )

                row = {
                    "requested_k": k,
                    "actual_clusters": actual_k,
                    "training_rows": total,
                    "silhouette": silhouette,
                    "davies_bouldin": (
                        metrics["davies_bouldin"]
                    ),
                    "wcss": metrics["wcss"],
                    "fit_seconds": fit_seconds,
                    "evaluation_seconds": (
                        evaluation_seconds
                    ),
                    "smallest_cluster_pct": (
                        min(s["size"] for s in sizes)
                        / total * 100
                    ),
                    "largest_cluster_pct": (
                        max(s["size"] for s in sizes)
                        / total * 100
                    ),
                    "cluster_sizes": sizes,
                }

                model_path = (
                    OUT / "models" / f"k_{k}"
                )

                model.write().overwrite().save(
                    str(model_path)
                )

                results.append(row)

                print(
                    json.dumps(
                        row,
                        indent=2,
                        allow_nan=False,
                    )
                )

                # Preserve completed experiments.
                (OUT / "training_progress.json").write_text(
                    json.dumps(
                        results,
                        indent=4,
                        allow_nan=False,
                    ),
                    encoding="utf-8",
                )

            finally:
                predictions.unpersist(blocking=True)

        comparison = pd.DataFrame(results)

        comparison.drop(
            columns=["cluster_sizes"]
        ).to_csv(
            OUT / "model_comparison.csv",
            index=False,
        )

        report = {
            "algorithm": "BisectingKMeans",
            "implementation": "Spark MLlib",
            "spark_version": spark.version,
            "spark_master": (
                spark.sparkContext.master
            ),
            "training_rows": total,
            "partitions": df.rdd.getNumPartitions(),
            "random_seed": CONFIG["random_seed"],
            "silhouette_distance": (
                "squaredEuclidean"
            ),
            "davies_bouldin_distance": (
                "euclidean"
            ),
            "results": results,
        }

        (OUT / "clustering_report.json").write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        print("\n=== SCALABLE CLUSTERING COMPARISON ===")

        print(
            comparison.drop(
                columns=["cluster_sizes"]
            ).round(4).to_string(index=False)
        )

        print("\n[OK] All configurations completed")
        print("[OK] Full dataset used for training")
        print("[OK] All predictions reconciled")
        print("[OK] Models saved")
        print("[OK] Scalable clustering completed")

        df.unpersist(blocking=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
