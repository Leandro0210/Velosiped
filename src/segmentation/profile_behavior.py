import json
from pathlib import Path

import pandas as pd

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.ml.clustering import BisectingKMeansModel

from prepare_features import create_spark, CONFIG


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "scalable"


def main():
    spark = create_spark("VelosipedBehaviorProfiles")

    try:
        report = json.loads(
            (OUT / "clustering_report.json")
            .read_text(encoding="utf-8")
        )

        experiments = {
            row["requested_k"]: row
            for row in report["results"]
        }

        source = spark.read.parquet(
            str(OUT / "features.parquet")
        )

        total = source.count()

        assert total == report["training_rows"]

        selected_k = CONFIG["selected_k"]

        profiles = []
        monthly_profiles = []
        hourly_profiles = []

        for k in CONFIG["profile_k_values"]:
            print(f"\n[PROFILE] Model k={k}")

            model = BisectingKMeansModel.load(
                str(OUT / "models" / f"k_{k}")
            )

            predictions = (
                model.transform(source)
                .select(
                    "ride_id",
                    "prediction",
                    "source_month",
                    "duration_min",
                    "distance_km",
                    "start_hour",
                    "is_weekend",
                    "member_casual",
                    "rideable_type",
                    "start_station_missing",
                    "end_station_missing",
                    "start_lat_num",
                    "start_lng_num",
                    "distance_missing",
                    "duration_missing",
                )
                .repartition(
                    CONFIG["training_partitions"],
                    "ride_id",
                )
                .persist(StorageLevel.DISK_ONLY)
            )

            try:
                assert predictions.count() == total

                grouped = (
                    predictions.groupBy("prediction")
                    .agg(
                        F.count("*").alias("trips"),

                        F.avg("duration_min")
                        .alias("mean_duration_min"),

                        F.percentile_approx(
                            "duration_min", 0.5, 10000
                        ).alias("median_duration_min"),

                        F.percentile_approx(
                            "duration_min", 0.95, 10000
                        ).alias("p95_duration_min"),

                        F.avg("distance_km")
                        .alias("mean_distance_km"),

                        F.percentile_approx(
                            "distance_km", 0.5, 10000
                        ).alias("median_distance_km"),

                        F.avg(
                            (
                                F.col("member_casual")
                                == "member"
                            ).cast("double")
                        ).alias("member_share"),

                        F.avg(
                            (
                                F.col("rideable_type")
                                == "electric_bike"
                            ).cast("double")
                        ).alias("electric_share"),

                        F.avg("is_weekend")
                        .alias("weekend_share"),

                        F.avg(
                            F.col("start_hour")
                            .between(7, 9)
                            .cast("double")
                        ).alias("morning_share"),

                        F.avg(
                            F.col("start_hour")
                            .between(16, 18)
                            .cast("double")
                        ).alias("evening_share"),

                        F.avg("start_station_missing")
                        .alias("missing_start_share"),

                        F.avg("end_station_missing")
                        .alias("missing_end_share"),

                        F.avg("distance_missing")
                        .alias("distance_missing_share"),

                        F.avg("duration_missing")
                        .alias("duration_missing_share"),

                        F.avg("start_lat_num")
                        .alias("mean_start_lat"),

                        F.avg("start_lng_num")
                        .alias("mean_start_lng"),
                    )
                    .orderBy("prediction")
                    .collect()
                )

                hourly = (
                    predictions
                    .groupBy("prediction", "start_hour")
                    .count()
                    .orderBy("prediction", "start_hour")
                    .collect()
                )

                monthly = (
                    predictions
                    .groupBy("prediction", "source_month")
                    .count()
                    .orderBy("prediction", "source_month")
                    .collect()
                )

                assert sum(r["count"] for r in hourly) == total
                assert sum(r["count"] for r in monthly) == total

                expected = {
                    r["cluster"]: r["size"]
                    for r in experiments[k]["cluster_sizes"]
                }

                actual = {
                    r["prediction"]: r["trips"]
                    for r in grouped
                }

                assert actual == expected, (
                    f"Saved model k={k} differs "
                    "from training report"
                )

                for row in grouped:
                    record = row.asDict()

                    cluster = record.pop("prediction")

                    hours = [
                        r for r in hourly
                        if r["prediction"] == cluster
                    ]

                    peak = max(
                        hours,
                        key=lambda r: (
                            r["count"],
                            -r["start_hour"],
                        ),
                    )

                    record.update({
                        "k": k,
                        "cluster": cluster,
                        "trips_pct": (
                            record["trips"] / total * 100
                        ),
                        "peak_hour": peak["start_hour"],
                        "peak_hour_trips": peak["count"],
                    })

                    profiles.append(record)

                for row in hourly:
                    hourly_profiles.append({
                        "k": k,
                        **row.asDict(),
                    })

                for row in monthly:
                    monthly_profiles.append({
                        "k": k,
                        **row.asDict(),
                    })

                if k == selected_k:
                    assignments_path = (
                        OUT / "behavior_assignments.parquet"
                    )

                    (
                        predictions.select(
                            "ride_id",
                            F.col("prediction")
                            .alias("behavior_cluster"),
                            F.lit(k).alias("model_k"),
                            F.lit("bkm_v1")
                            .alias("model_version"),
                        )
                        .write.mode("overwrite")
                        .parquet(str(assignments_path))
                    )

                    assigned = spark.read.parquet(
                        str(assignments_path)
                    )

                    verification = assigned.agg(
                        F.count("*").alias("rows"),
                        F.countDistinct("ride_id")
                        .alias("unique_rides"),
                        F.countDistinct("behavior_cluster")
                        .alias("clusters"),
                    ).first().asDict()

                    assert verification["rows"] == total
                    assert verification["unique_rides"] == total
                    assert verification["clusters"] == k

                    print(
                        "[OK] Behavior assignments verified"
                    )

                print(
                    f"[OK] Model k={k}: "
                    f"{total:,} trips reconciled"
                )

            finally:
                predictions.unpersist(blocking=True)

        results = pd.DataFrame(profiles)

        results.to_csv(
            OUT / "behavior_profiles.csv",
            index=False,
        )

        pd.DataFrame(hourly_profiles).to_csv(
            OUT / "behavior_hourly.csv",
            index=False,
        )

        pd.DataFrame(monthly_profiles).to_csv(
            OUT / "behavior_monthly.csv",
            index=False,
        )

        selection = {
            "algorithm": "BisectingKMeans",
            "selected_k": selected_k,
            "model_version": "bkm_v1",
            "training_rows": total,
            "profiled_models": CONFIG["profile_k_values"],
            "selection_status": "provisional",
            "best_silhouette_k": max(
                report["results"],
                key=lambda r: r["silhouette"],
            )["requested_k"],
            "best_davies_bouldin_k": min(
                report["results"],
                key=lambda r: r["davies_bouldin"],
            )["requested_k"],
            "selection_rationale": [
                "Balance between quality and complexity",
                "Best two metrics within k=3 to k=5",
                "Large and interpretable segments",
                "Lower fitting cost than k=8",
            ],
            "assignments_verification": verification,
            "profiles": profiles,
        }

        (OUT / "selection_report.json").write_text(
            json.dumps(
                selection,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        print("\n=== BEHAVIOR PROFILES ===")

        print(results[[
            "k",
            "cluster",
            "trips",
            "trips_pct",
            "median_duration_min",
            "median_distance_km",
            "member_share",
            "electric_share",
            "weekend_share",
            "peak_hour",
        ]].round(4).to_string(index=False))

        print("\n=== SELECTED MODEL ===")

        print(
            results[
                results["k"] == selected_k
            ].round(4).to_string(index=False)
        )

        print("\n[OK] Behavior profiles generated")
        print("[OK] All selected trips assigned")
        print("[OK] Selection report generated")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
