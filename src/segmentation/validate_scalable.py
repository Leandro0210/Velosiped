import json
from pathlib import Path

import numpy as np
import pandas as pd

from pyspark.sql import functions as F
from pyspark.ml.clustering import BisectingKMeansModel
from pyspark.ml.evaluation import ClusteringEvaluator

from sklearn.metrics import (
    davies_bouldin_score,
    silhouette_score,
)

from prepare_features import create_spark, CONFIG
from scalable_clustering import evaluate_davies_bouldin


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "scalable"


def read_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )


def write_json(name, content):
    (OUT / name).write_text(
        json.dumps(
            content,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )


def main():
    spark = create_spark("VelosipedScalableValidation")

    try:
        training = read_json("clustering_report.json")
        selection = read_json("selection_report.json")

        total = training["training_rows"]
        k = CONFIG["selected_k"]

        features = spark.read.parquet(
            str(OUT / "features.parquet")
        ).select("ride_id", "features")

        assignments = spark.read.parquet(
            str(OUT / "behavior_assignments.parquet")
        )

        stats = assignments.agg(
            F.count("*").alias("rows"),
            F.countDistinct("ride_id").alias("unique_rides"),
            F.countDistinct("behavior_cluster").alias("clusters"),
            F.count(
                F.when(
                    F.col("behavior_cluster").isNull(), 1
                )
            ).alias("null_labels"),
        ).first().asDict()

        assert stats["rows"] == total
        assert stats["unique_rides"] == total
        assert stats["clusters"] == k
        assert stats["null_labels"] == 0

        model = BisectingKMeansModel.load(
            str(OUT / "models" / f"k_{k}")
        )

        expected = model.transform(features).select(
            "ride_id",
            F.col("prediction").alias("expected_cluster"),
        )

        joined = expected.join(
            assignments,
            on="ride_id",
            how="full_outer",
        )

        mismatch = (
            joined
            .filter(
                F.col("expected_cluster").isNull()
                | F.col("behavior_cluster").isNull()
                | (
                    F.col("expected_cluster")
                    != F.col("behavior_cluster")
                )
                | ~F.col("model_k").eqNullSafe(F.lit(k))
                | ~F.col("model_version").eqNullSafe(
                    F.lit("bkm_v1")
                )
            )
            .count()
        )

        assert mismatch == 0
        assert joined.count() == total

        print("[OK] All ride assignments match saved model")

        # Collect only 2,000 reproducibly selected vectors.
        sample = (
            features.join(
                assignments.select(
                    "ride_id",
                    F.col("behavior_cluster")
                    .alias("prediction"),
                ),
                on="ride_id",
            )
            .orderBy(
                F.xxhash64(
                    "ride_id",
                    F.lit(CONFIG["random_seed"]),
                ),
                "ride_id",
            )
            .limit(2000)
            .select("features", "prediction")
        )

        rows = sample.collect()

        assert len(rows) == 2000

        X = np.array([
            row["features"].toArray()
            for row in rows
        ])

        labels = np.array([
            row["prediction"]
            for row in rows
        ])

        assert len(np.unique(labels)) == k

        reference_df = spark.createDataFrame(
            rows,
            schema=sample.schema,
        )

        spark_db = evaluate_davies_bouldin(
            reference_df
        )["davies_bouldin"]

        sklearn_db = float(
            davies_bouldin_score(X, labels)
        )

        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="prediction",
            metricName="silhouette",
            distanceMeasure="squaredEuclidean",
        )

        spark_silhouette = float(
            evaluator.evaluate(reference_df)
        )

        sklearn_silhouette = float(
            silhouette_score(
                X,
                labels,
                metric="sqeuclidean",
            )
        )

        assert np.isclose(
            spark_db, sklearn_db,
            rtol=1e-7, atol=1e-9
        )

        assert np.isclose(
            spark_silhouette,
            sklearn_silhouette,
            rtol=1e-7, atol=1e-9
        )

        reference = {
            "sample_rows": len(rows),
            "sample_clusters": len(np.unique(labels)),
            "davies_bouldin_spark": spark_db,
            "davies_bouldin_sklearn": sklearn_db,
            "davies_bouldin_absolute_error": abs(
                spark_db - sklearn_db
            ),
            "silhouette_spark": spark_silhouette,
            "silhouette_sklearn": sklearn_silhouette,
            "silhouette_absolute_error": abs(
                spark_silhouette - sklearn_silhouette
            ),
        }

        print("\n=== METRIC CROSS-VALIDATION ===")
        print(json.dumps(reference, indent=2))

        # Validate the management-oriented selection.
        candidates = [
            row for row in training["results"]
            if 3 <= row["requested_k"] <= 5
        ]

        best_silhouette = max(
            candidates,
            key=lambda row: row["silhouette"],
        )

        best_db = min(
            candidates,
            key=lambda row: row["davies_bouldin"],
        )

        assert best_silhouette["requested_k"] == k
        assert best_db["requested_k"] == k

        profiles = pd.read_csv(
            OUT / "behavior_profiles.csv"
        )

        profiles = profiles[
            profiles["k"] == k
        ].copy().sort_values("cluster")

        assert profiles["cluster"].tolist() == [0, 1, 2]
        assert profiles["trips"].sum() == total

        # Guard against attaching names to incorrect clusters.
        assert (
            profiles["median_duration_min"]
            .is_monotonic_increasing
        )

        assert (
            profiles["median_distance_km"]
            .is_monotonic_increasing
        )

        assert int(
            profiles.loc[
                profiles["electric_share"].idxmax(),
                "cluster",
            ]
        ) == 1

        assert int(
            profiles.loc[
                profiles["evening_share"].idxmax(),
                "cluster",
            ]
        ) == 2

        names = {
            0: "Movilidad urbana de corta distancia",
            1: "Movilidad intermedia con mayor uso eléctrico",
            2: "Movilidad extendida con mayor actividad vespertina",
        }

        actions = {
            0: "Evaluar disponibilidad de bicicletas en días laborales",
            1: "Evaluar disponibilidad eléctrica y recarga",
            2: "Evaluar capacidad vespertina y promociones por duración",
        }

        profiles["segment_code"] = profiles[
            "cluster"
        ].map(lambda value: f"B{value}")

        profiles["segment_name"] = profiles[
            "cluster"
        ].map(names)

        profiles["proposed_action"] = profiles[
            "cluster"
        ].map(actions)

        profiles["model_version"] = "bkm_v1"

        profiles.to_csv(
            OUT / "business_behavior_profiles.csv",
            index=False,
        )

        selection["selection_status"] = "finalized"
        selection["management_k_range"] = [3, 5]

        selection["final_segments"] = json.loads(
            profiles.to_json(orient="records")
        )

        selection["limitations"] = [
            "Low silhouette indicates overlapping patterns",
            "Segments describe trips, not individual riders",
            "Geodesic distance is not actual route length",
            "Observed bicycle use does not establish preferences",
            "Business actions require operational validation",
        ]

        write_json("selection_report.json", selection)

        validation = {
            "status": "passed",
            "assignment_statistics": stats,
            "model_prediction_mismatches": mismatch,
            "selected_k": k,
            "model_version": "bkm_v1",
            "reference_metrics": reference,
        }

        write_json(
            "scalable_validation.json",
            validation,
        )

        print("\n=== FINAL BUSINESS SEGMENTS ===")

        print(profiles[[
            "segment_code",
            "segment_name",
            "trips",
            "trips_pct",
        ]].to_string(index=False))

        print("\n[OK] Davies-Bouldin reference verified")
        print("[OK] Silhouette reference verified")
        print("[OK] Final selection registered")
        print("[OK] Scalable validation completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
