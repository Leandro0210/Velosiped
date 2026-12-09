"""Spark MLlib behavior discovery on a bounded 2024 sample; frozen full-year scoring."""
import argparse
import json
import os
import time
import uuid
from math import pi

from src.v2.bronze import atomic_json, create_spark
from src.v2.business_baseline import snapshot_ref, json_profile_values
from src.v2.preflight import ROOT

VERSION = "behavior_v2_v1"
FEATURES = ("log_duration", "log_distance", "hour_sin", "hour_cos", "weekend", "electric")
SEED = 42
K_VALUES = (2, 3, 4, 5, 6)
MIN_SHARE = 0.03
MAX_SAMPLE = 150000


def choose_model(rows):
    eligible = [r for r in rows if r["actual_clusters"] == r["k"]
                and r["validation_silhouette"] is not None
                and r["smallest_validation_share"] >= MIN_SHARE]
    if not eligible:
        raise ValueError("No candidate meets validation size and metric requirements")
    return max(eligible, key=lambda r: (r["validation_silhouette"], -r["k"]))


def reconcile_profiles(profiles, scored, total):
    if scored > total or scored < 0 or sum(p["trips"] for p in profiles) != scored:
        raise ValueError("Behavior population mismatch")
    if len({p["cluster"] for p in profiles}) != len(profiles):
        raise ValueError("Repeated cluster profile")
    for p in profiles:
        if p["trips"] <= 0 or any(not 0 <= p[c] <= p["trips"]
                                  for c in ("member_trips", "electric_trips", "weekend_trips")):
            raise ValueError("Invalid cluster counts")
    return {"eligible_trips": total, "scored_trips": scored,
            "excluded_trips": total - scored, "coverage": scored / total if total else None}


def load_year(spark, root, year):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    report = json.loads((root / "artifacts/v2/silver_report.json").read_text())
    source = snapshot_ref(report)
    business = json.loads((root / "artifacts/v2/business_report.json").read_text())
    spatial = json.loads((root / "artifacts/v2/spatial_report.json").read_text())
    if any(a["status"] != "passed" or a["source"] != source for a in (business, spatial)):
        raise ValueError("Prior reports differ from certified Silver")
    if os.environ.get("VELOSIPED_NATIVE_SILVER") != "1":
        raise ValueError("Native Compose override required")
    path = root / source["silver_path"]
    table = DeltaTable.forPath(spark, str(path))
    def verify():
        if table.detail().first()["id"] != source["silver_table_id"] or table.history(1).first()["version"] != source["silver_version"]:
            raise ValueError("Certified Silver snapshot changed")
    verify()
    df = (spark.read.format("delta").option("versionAsOf", source["silver_version"]).load(str(path))
          .filter(F.col("eligible_bicycle_kpi") & (F.col("start_year") == year)))
    annual = next(a for a in business["years"] if a["year"] == year)
    total = next(a["trips"] for a in annual["annual"] if a["group"] == "all")
    return df, source, total, verify


def prepare(df):
    from pyspark.sql import functions as F
    from pyspark.ml.feature import VectorAssembler
    # Distances are endpoint separation only. No station IDs or customer type as predictors.
    clean = (df.filter(F.col("duration_regular") & F.col("endpoint_distance_km").isNotNull()
                      & F.col("endpoint_distance_km").between(0, 100)
                      & F.col("start_hour").between(0, 23))
             .withColumn("log_duration", F.log1p(F.col("duration_minutes").cast("double")))
             .withColumn("log_distance", F.log1p("endpoint_distance_km"))
             .withColumn("hour_sin", F.sin(F.col("start_hour") * (2 * pi / 24)))
             .withColumn("hour_cos", F.cos(F.col("start_hour") * (2 * pi / 24)))
             .withColumn("weekend", F.col("is_weekend").cast("double"))
             .withColumn("electric", (F.col("vehicle_type") == "electric_bike").cast("double")))
    return VectorAssembler(inputCols=list(FEATURES), outputCol="raw_features").transform(clean)


def train(spark, root):
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    from pyspark.ml.feature import StandardScaler
    from pyspark.ml.clustering import BisectingKMeans
    from pyspark.ml.evaluation import ClusteringEvaluator
    df, source, total, verify = load_year(spark, root, 2024)
    # Stable disjoint hash buckets: about 1% train + 0.25% validation.
    sampled = prepare(df.withColumn("bucket", F.pmod(F.xxhash64("id_normalized", F.lit(SEED)), F.lit(10000)))
                      .filter(F.col("bucket") < 125))
    sample = sampled.select("bucket", "raw_features").persist(StorageLevel.MEMORY_AND_DISK)
    try:
        n = sample.count()
        if not 1000 <= n <= MAX_SAMPLE:
            raise ValueError(f"Unexpected sample size: {n}")
        raw_train = sample.filter(F.col("bucket") < 100)
        raw_valid = sample.filter(F.col("bucket") >= 100)
        scaler = StandardScaler(inputCol="raw_features", outputCol="features",
                                withStd=True, withMean=True).fit(raw_train)
        tr = scaler.transform(raw_train).select("features").repartition(8).persist(StorageLevel.MEMORY_AND_DISK)
        va = scaler.transform(raw_valid).select("features").repartition(8).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            nt, nv = tr.count(), va.count()
            if nt + nv != n or min(nt, nv) < 100:
                raise ValueError("Invalid disjoint sample")
            evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="prediction",
                                            metricName="silhouette", distanceMeasure="squaredEuclidean")
            results, models = [], {}
            for k in K_VALUES:
                started = time.monotonic()
                model = BisectingKMeans(k=k, seed=SEED, maxIter=15, featuresCol="features",
                                       predictionCol="prediction", distanceMeasure="euclidean").fit(tr)
                pred = model.transform(va).persist(StorageLevel.MEMORY_AND_DISK)
                try:
                    sizes = {int(r.prediction): r["count"] for r in pred.groupBy("prediction").count().collect()}
                    if sum(sizes.values()) != nv:
                        raise ValueError("Validation predictions do not reconcile")
                    actual = len(sizes)
                    silhouette = float(evaluator.evaluate(pred)) if 2 <= actual < nv else None
                    result = {"k": k, "actual_clusters": actual, "validation_silhouette": silhouette,
                              "smallest_validation_share": min(sizes.values()) / nv,
                              "largest_validation_share": max(sizes.values()) / nv,
                              "validation_cluster_sizes": sizes, "seconds": time.monotonic()-started}
                    results.append(result)
                    models[k] = model
                    print(json.dumps(result, allow_nan=False), flush=True)
                finally:
                    pred.unpersist()
            selected = choose_model(results)
            verify()
            # Native volume avoids Windows bind-mount Parquet write failures.
            rel = "data/v2/lakehouse/silver/behavior_models/" + uuid.uuid4().hex
            model_path = root / rel
            model_path.mkdir(parents=True, exist_ok=False)
            scaler.write().save(str(model_path / "scaler"))
            models[selected["k"]].write().save(str(model_path / "model"))
            verify()
            result = {"status": "passed", "version": VERSION, "source": source, "algorithm": "Spark MLlib BisectingKMeans",
                      "spark_version": spark.version, "spark_master": spark.sparkContext.master,
                      "features": list(FEATURES), "seed": SEED, "training_year": 2024,
                      "annual_bicycle_trips": total, "train_rows": nt, "validation_rows": nv,
                      "training_hash_buckets": [0,99], "validation_hash_buckets": [100,124],
                      "candidates": results, "selected": selected, "model_path": rel,
                      "selection": "maximum holdout squared-Euclidean silhouette, minimum 3% per cluster",
                      "scaler_mean": scaler.mean.toArray().tolist(), "scaler_std": scaler.std.toArray().tolist()}
            atomic_json(root / "artifacts/v2/behavior_training.json", result)
            print(json.dumps(result, indent=2, allow_nan=False), flush=True)
        finally:
            tr.unpersist()
            va.unpersist()
    finally:
        sample.unpersist()


def score(spark, root, year):
    from pyspark.sql import functions as F
    from pyspark.ml.feature import StandardScalerModel
    from pyspark.ml.clustering import BisectingKMeansModel
    df, source, total, verify = load_year(spark, root, year)
    training = json.loads((root / "artifacts/v2/behavior_training.json").read_text())
    if training["status"] != "passed" or training["version"] != VERSION or training["source"] != source or training["features"] != list(FEATURES):
        raise ValueError("Stale behavior model")
    path = root / training["model_path"]
    if path.parent != root / "data/v2/lakehouse/silver/behavior_models":
        raise ValueError("Unexpected native model path")
    scaler = StandardScalerModel.load(str(path / "scaler"))
    model = BisectingKMeansModel.load(str(path / "model"))
    predictions = model.transform(scaler.transform(prepare(df)))
    profiles = []
    for row in predictions.groupBy("prediction").agg(
        F.count("*").alias("trips"),
        F.count(F.when(F.col("customer_type") == "member", 1)).alias("member_trips"),
        F.count(F.when(F.col("vehicle_type") == "electric_bike", 1)).alias("electric_trips"),
        F.count(F.when(F.col("is_weekend"), 1)).alias("weekend_trips"),
        F.avg(F.col("duration_minutes").cast("double")).alias("duration_mean_minutes"),
        F.percentile_approx(F.col("duration_minutes").cast("double"), 0.5, 10000).alias("duration_median_minutes"),
        F.avg("endpoint_distance_km").alias("distance_mean_km"),
        F.percentile_approx("endpoint_distance_km", 0.5, 10000).alias("distance_median_km")
    ).collect():
        p = json_profile_values(row.asDict())
        p["cluster"] = p.pop("prediction")
        for field in ("member", "electric", "weekend"):
            p[field + "_share"] = p[field + "_trips"] / p["trips"]
        profiles.append(p)
    profiles.sort(key=lambda p: p["cluster"])
    scored = sum(p["trips"] for p in profiles)
    # Independent eligibility check plus total reconciliation.
    expected = df.agg(F.count("*").alias("total"),
        F.count(F.when(F.col("duration_regular") & F.col("endpoint_distance_km").between(0,100)
                      & F.col("start_hour").between(0,23), 1)).alias("scored")).first()
    if expected["total"] != total or expected["scored"] != scored:
        raise ValueError("Scored population differs from independent eligibility count")
    coverage = reconcile_profiles(profiles, scored, total)
    for p in profiles:
        p["trip_share"] = p["trips"] / scored
    verify()
    result = {"status": "passed", "version": VERSION, "source": source, "year": year,
              "model_path": training["model_path"], **coverage, "profiles": profiles}
    atomic_json(root / f"artifacts/v2/behavior_{year}.json", result)
    print(json.dumps(result, indent=2, allow_nan=False), flush=True)


def finalize(root):
    source = snapshot_ref(json.loads((root / "artifacts/v2/silver_report.json").read_text()))
    training = json.loads((root / "artifacts/v2/behavior_training.json").read_text())
    results = [json.loads((root / f"artifacts/v2/behavior_{y}.json").read_text()) for y in (2024,2025)]
    for year, a in zip((2024,2025), results):
        if (a["status"] != "passed" or a["version"] != VERSION or a["source"] != source
                or a["year"] != year or a["model_path"] != training["model_path"]):
            raise ValueError("Inconsistent scoring artifact")
        reconcile_profiles(a["profiles"], a["scored_trips"], a["eligible_trips"])
    report = {"status": "passed", "version": VERSION, "source": source, "training": training,
              "years": results, "limitations": ["Trip profiles, not individual customer segments.",
              "Training and validation use disjoint deterministic hash samples from 2024; 2025 full scoring uses frozen model.",
              "Excluded nonregular durations, missing distances and endpoint separation >100 km; volume KPIs unchanged.",
              "Customer category excluded from predictors and used only in profiling.",
              "No inferred trip purpose; endpoint distance is not route length."]}
    atomic_json(root / "artifacts/v2/behavior_report.json", report)
    print(json.dumps({"status": "passed", "selected": training["selected"], "years": results}, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--train", action="store_true")
    mode.add_argument("--year", type=int, choices=(2024,2025))
    mode.add_argument("--finalize", action="store_true")
    args = parser.parse_args()
    if args.finalize:
        finalize(ROOT)
        return
    spark = create_spark()
    try:
        spark.conf.set("spark.sql.shuffle.partitions", "32")
        if args.train:
            train(spark, ROOT)
        else:
            score(spark, ROOT, args.year)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
