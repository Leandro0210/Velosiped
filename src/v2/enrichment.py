"""Narrow Delta sidecars for certified spatial and behavioral assignments."""
import argparse
import json
import uuid
from collections import Counter
from hashlib import sha256
from pathlib import Path

from src.v2.bronze import create_spark, atomic_json
from src.v2.behavior import load_year, prepare
from src.v2.business_baseline import snapshot_ref
from src.v2.preflight import ROOT
from src.v2.spatial import GRID, WINDOW

VERSION = "segmentation_v2_v1"
BASE = Path("data/v2/lakehouse/silver/segmentation_v2")


def read_artifact(path):
    data = path.read_bytes()
    return json.loads(data), sha256(data).hexdigest()


def inputs(root):
    out = root / "artifacts/v2"
    silver = json.loads((out / "silver_report.json").read_text())
    source = snapshot_ref(silver)
    spatial, spatial_hash = read_artifact(out / "spatial_selection.json")
    behavior, behavior_hash = read_artifact(out / "behavior_report.json")
    training, training_hash = read_artifact(out / "behavior_training.json")
    factorial, _ = read_artifact(out / "factorial_report.json")
    for obj in (spatial, behavior, training, factorial):
        if obj["status"] != "passed" or obj["source"] != source:
            raise ValueError("Upstream report does not match certified Silver")
    if (spatial["decision"] != "coverage_and_concentration_met"
            or spatial["grid_degrees"] != GRID or spatial["window"] != WINDOW):
        raise ValueError("Spatial selection requires review or has incompatible grid")
    if (training["model_path"] != behavior["training"]["model_path"]
            or training["model_path"] != factorial["model_path"]
            or behavior["training"] != training):
        raise ValueError("Behavior training artifact mismatch")
    model_path = root / training["model_path"]
    if model_path.parent != root / "data/v2/lakehouse/silver/behavior_models":
        raise ValueError("Unexpected native model path")
    provenance = {"source": source, "spatial_sha256": spatial_hash,
                  "behavior_sha256": behavior_hash, "training_sha256": training_hash,
                  "model_path": training["model_path"]}
    return silver, spatial, behavior, training, provenance


def expected_for(spatial, behavior, year):
    sp = {int(p["cluster"]): p["trips"] for p in spatial["profiles"][str(year)]}
    coverage = next(c for c in spatial["coverage"] if c["year"] == year)
    if coverage["outside_or_invalid_trips"]:
        sp[-3] = coverage["outside_or_invalid_trips"]
    be = next(x for x in behavior["years"] if x["year"] == year)
    bp = {int(p["cluster"]): p["trips"] for p in be["profiles"]}
    total = be["eligible_trips"]
    excluded = be["excluded_trips"]
    if sum(sp.values()) != total or sum(bp.values()) + excluded != total:
        raise ValueError("Upstream segmentation totals disagree")
    return total, sp, bp, excluded


def reconcile(groups, expected):
    total, expected_spatial, expected_behavior, expected_excluded = expected
    spatial, behavior = Counter(), Counter()
    excluded = count = 0
    for g in groups:
        n = g["trips"]
        zone, cluster, status = g["spatial_cluster"], g["behavior_cluster"], g["behavior_status"]
        if type(n) is not int or n <= 0 or zone not in expected_spatial:
            raise ValueError("Missing or invalid spatial assignment")
        if status == "scored" and cluster in expected_behavior:
            behavior[cluster] += n
        elif status == "excluded_features" and cluster is None:
            excluded += n
        else:
            raise ValueError("Missing or invalid behavioral assignment")
        spatial[zone] += n
        count += n
    if (count != total or dict(spatial) != expected_spatial
            or dict(behavior) != expected_behavior or excluded != expected_excluded):
        raise ValueError("DQ09: segmentation totals do not reconcile")
    return {"rows": count, "spatial_counts": {str(k):v for k,v in spatial.items()},
            "behavior_counts": {str(k):v for k,v in behavior.items()},
            "behavior_excluded": excluded, "dq09_invalid_assignments": 0}


def run_year(spark, root, year):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    from pyspark.ml.feature import StandardScalerModel
    from pyspark.ml.clustering import BisectingKMeansModel

    silver, spatial, behavior, training, provenance = inputs(root)
    df, source, total, verify = load_year(spark, root, year)
    expected = expected_for(spatial, behavior, year)
    if source != provenance["source"] or total != expected[0]:
        raise ValueError("Unexpected eligible population")
    rows = [(r["lat_i"],r["lng_i"],r["cluster"]) for r in spatial["assignments_2024"]]
    if len({(a,b) for a,b,c in rows}) != len(rows):
        raise ValueError("Repeated spatial key")
    if not rows or any(c < -1 or c >= spatial["selected"]["clusters"] for a,b,c in rows):
        raise ValueError("Invalid spatial lookup")
    lookup = spark.createDataFrame(rows, "lat_i int, lng_i int, spatial_cluster int")
    inside = F.coalesce(~F.col("dq07_invalid_start_coords") &
                         F.col("start_lat_num").between(WINDOW["lat_min"],WINDOW["lat_max"]) &
                         F.col("start_lng_num").between(WINDOW["lng_min"],WINDOW["lng_max"]), F.lit(False))
    located = (df.withColumn("lat_i", F.floor(F.round(F.col("start_lat_num") / GRID, 9)).cast("int"))
               .withColumn("lng_i", F.floor(F.round(F.col("start_lng_num") / GRID, 9)).cast("int"))
               .join(F.broadcast(lookup), ["lat_i","lng_i"], "left")
               .withColumn("spatial_cluster", F.when(~inside, F.lit(-3))
                           .otherwise(F.coalesce(F.col("spatial_cluster"), F.lit(-2)))))
    good = F.coalesce(F.col("duration_regular") & F.col("endpoint_distance_km").between(0,100)
                      & F.col("start_hour").between(0,23), F.lit(False))
    model_path = root / training["model_path"]
    scaler = StandardScalerModel.load(str(model_path / "scaler"))
    model = BisectingKMeansModel.load(str(model_path / "model"))
    keys = ["id_normalized","start_year","source_month","spatial_cluster"]
    scored = (model.transform(scaler.transform(prepare(located)))
              .select(*keys, F.col("prediction").cast("int").alias("behavior_cluster"),
                      F.lit("scored").alias("behavior_status")))
    excluded = (located.filter(~good).select(*keys, F.lit(None).cast("int").alias("behavior_cluster"),
                                            F.lit("excluded_features").alias("behavior_status")))
    assignments = scored.unionByName(excluded)
    # Fresh immutable output on each run. Failed outputs remain for inspection.
    rel = BASE / str(year) / uuid.uuid4().hex
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    print(f"[INFO] Writing native sidecar: {rel.as_posix()}", flush=True)
    assignments.write.format("delta").mode("errorifexists").save(str(path))
    table = DeltaTable.forPath(spark, str(path))
    version = table.history(1).first()["version"]
    table_id = table.detail().first()["id"]
    stored = spark.read.format("delta").option("versionAsOf", version).load(str(path))
    # Exact cardinality and membership, not just matching aggregate totals.
    ids = stored.agg(F.count("*").alias("rows"),
                     F.countDistinct("id_normalized").alias("unique_ids"),
                     F.count(F.when(F.col("id_normalized").isNull() | (F.col("id_normalized") == "")
                                    | ~F.col("start_year").eqNullSafe(F.lit(year)), 1)).alias("invalid")).first()
    if ids["rows"] != total or ids["unique_ids"] != total or ids["invalid"]:
        raise ValueError("DQ09: sidecar keys are not unique and valid")
    # Source uniqueness is certified; equal sizes plus empty difference prove set equality.
    if stored.select("id_normalized","start_year","source_month").join(
            df.select("id_normalized","start_year","source_month"),
            ["id_normalized","start_year","source_month"],"left_anti").limit(1).count():
        raise ValueError("DQ09: sidecar contains keys outside source")
    groups = [r.asDict() for r in stored.groupBy("spatial_cluster","behavior_cluster","behavior_status")
              .agg(F.count("*").alias("trips")).collect()]
    summary = reconcile(groups, expected)
    verify()
    if table.history(1).first()["version"] != version:
        raise ValueError("Sidecar changed during validation")
    result = {"status":"passed","version":VERSION,"year":year,**provenance,**summary,
              "unique_ids":ids["unique_ids"],"exact_source_membership_verified":True,
              "path":rel.as_posix(),"delta_table_id":table_id,"delta_version":version,
              "joint_profiles":groups}
    atomic_json(root / f"artifacts/v2/enrichment_{year}.json",result)
    print(json.dumps(result,indent=2,allow_nan=False),flush=True)


def finalize(spark, root):
    from delta.tables import DeltaTable
    silver, spatial, behavior, training, provenance = inputs(root)
    results = []
    for year in (2024,2025):
        a = json.loads((root/f"artifacts/v2/enrichment_{year}.json").read_text())
        if (a["status"]!="passed" or a["version"]!=VERSION or a["year"]!=year
                or any(a[k]!=v for k,v in provenance.items()) or not a["exact_source_membership_verified"]
                or a["unique_ids"]!=a["rows"]):
            raise ValueError("Stale or uncertified sidecar")
        rel = Path(a["path"])
        if rel.parent != BASE / str(year):
            raise ValueError("Invalid sidecar path")
        table = DeltaTable.forPath(spark,str(root/rel))
        if (table.detail().first()["id"]!=a["delta_table_id"]
                or table.history(1).first()["version"]!=a["delta_version"]):
            raise ValueError("Sidecar snapshot changed")
        checks = reconcile(a["joint_profiles"],expected_for(spatial,behavior,year))
        if any(a[k]!=v for k,v in checks.items()):
            raise ValueError("Sidecar receipt mismatch")
        results.append(a)
    source = provenance["source"]
    base = DeltaTable.forPath(spark,str(root/source["silver_path"]))
    if base.detail().first()["id"]!=source["silver_table_id"] or base.history(1).first()["version"]!=source["silver_version"]:
        raise ValueError("Silver source changed")
    n = sum(a["rows"] for a in results)
    if n != silver["quality"]["eligible_bicycle_kpi"]:
        raise ValueError("Overall eligible count mismatch")
    report = {"status":"passed","version":VERSION,**provenance,"years":results,
              "silver_rows":silver["rows"],"assigned_bicycle_rows":n,
              "not_applicable_noneligible_rows":silver["rows"]-n,
              "behavior_excluded":sum(a["behavior_excluded"] for a in results),
              "dq09_invalid_assignments":0,
              "dq09_scope":"all eligible bicycle trips; explicit exclusions permitted; noneligible Silver rows not applicable",
              "logical_join":"union certified annual sidecars, left join Silver by id_normalized and start_year",
              "limitations":["No mutation of base Silver; DQ09 is certified in separate sidecars.",
                             "Spatial -2 is new cell, -1 noise, -3 outside/invalid; not missing assignment.",
                             "Behavior excluded_features is intentional, not a prediction.",
                             "Exact membership verified per year; disjoint years and certified Silver uniqueness imply global uniqueness."]}
    atomic_json(root/"artifacts/v2/enrichment_report.json",report)
    print(json.dumps(report,indent=2,allow_nan=False),flush=True)


def main():
    import os
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--year",type=int,choices=(2024,2025))
    mode.add_argument("--finalize",action="store_true")
    args=parser.parse_args()
    if os.environ.get("VELOSIPED_NATIVE_SILVER")!="1":
        raise ValueError("Native Compose override required")
    spark=create_spark()
    try:
        spark.conf.set("spark.sql.shuffle.partitions","128")
        spark.conf.set("spark.sql.files.maxPartitionBytes",str(32*1024*1024))
        if args.finalize:
            finalize(spark,ROOT)
        else:
            run_year(spark,ROOT,args.year)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
