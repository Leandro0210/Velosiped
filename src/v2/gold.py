"""Certified aggregate fact and conformed dimensions for bicycle BI."""
import argparse
import json
import os
import uuid
from collections import Counter
from datetime import date, timedelta
from math import isclose
from pathlib import Path

from src.v2.bronze import atomic_json, create_spark
from src.v2.behavior import load_year
from src.v2.business_baseline import snapshot_ref, json_profile_values
from src.v2.enrichment import read_artifact, inputs as enrichment_inputs
from src.v2.preflight import ROOT

VERSION = "gold_v2_v1"
BASE = Path("data/v2/lakehouse/gold/v2")
GRAIN = ("date_key", "hour_key", "customer_key", "vehicle_key", "zone_key", "behavior_key")
MEASURES = ("trips", "duration_valid_n", "duration_sum_minutes", "distance_valid_n",
            "distance_sum_km", "quality_issue_n", "both_stations_n", "invalid_assignment_n")


def dimensions():
    rows = []
    d = date(2024, 1, 1)
    while d < date(2026, 1, 1):
        m = d.month
        season = "winter" if m in (12,1,2) else "spring" if m <= 5 else "summer" if m <= 8 else "autumn"
        rows.append((int(d.strftime("%Y%m%d")), d.isoformat(), d.year, m, d.isoweekday(),
                     d.isoweekday() >= 6, season, d.year + int(m == 12)))
        d += timedelta(days=1)
    return {
        "dim_date": ("date_key int, calendar_date string, year int, month int, weekday_iso int, is_weekend boolean, season string, season_year int", rows),
        "dim_hour": ("hour_key int, hour_label string", [(h, f"{h:02d}:00") for h in range(24)]),
        "dim_customer": ("customer_key string, customer_label string", [("member","Miembro"),("casual","Ocasional")]),
        "dim_vehicle": ("vehicle_key string, vehicle_label string", [("classic_bike","Clasica"),("electric_bike","Electrica")]),
        "dim_zone": ("zone_key int, zone_label string", [(-3,"Fuera de ventana"),(-2,"Celda nueva"),(-1,"Ruido"),(0,"Zona 0"),(1,"Zona 1"),(2,"Zona 2")]),
        "dim_behavior": ("behavior_key int, behavior_label string", [(-1,"Excluido por variables"),(0,"Movilidad corta"),(1,"Movilidad extendida")])
    }


def expected_margins(business, enrichment, year):
    annual = next(r for r in business["years"] if r["year"] == year)
    side = next(r for r in enrichment["years"] if r["year"] == year)
    daily = {(int(d["date"].replace("-","")), d["group"]): d["trips"]
             for d in annual["daily"] if d["group"] != "all" and d["trips"]}
    joint = {(g["spatial_cluster"], -1 if g["behavior_cluster"] is None else g["behavior_cluster"]): g["trips"]
             for g in side["joint_profiles"]}
    total = next(r["trips"] for r in annual["annual"] if r["group"] == "all")
    if sum(daily.values()) != total or sum(joint.values()) != total or side["rows"] != total:
        raise ValueError("Upstream gold margins disagree")
    return total, daily, joint


def validate_margins(actual_total, daily, joint, expected):
    total, exp_daily, exp_joint = expected
    if actual_total != total or daily != exp_daily or joint != exp_joint:
        raise ValueError("Gold daily/customer or spatial/behavior reconciliation failed")


def load_reports(root):
    out = root / "artifacts/v2"
    silver, spatial, behavior, training, provenance = enrichment_inputs(root)
    enrichment, eh = read_artifact(out / "enrichment_report.json")
    business, bh = read_artifact(out / "business_report.json")
    if (enrichment["status"] != "passed" or enrichment["dq09_invalid_assignments"] != 0
            or any(enrichment.get(k) != v for k,v in provenance.items())
            or business["status"] != "passed" or business["source"] != provenance["source"]):
        raise ValueError("Uncertified upstream Gold inputs")
    if spatial["selected"]["method"] != "KMeans" or spatial["selected"]["clusters"] != 3 or training["selected"]["k"] != 2:
        raise ValueError("Dimension definitions require review for changed models")
    return business, enrichment, {"source":provenance["source"],"enrichment_sha256":eh,"business_sha256":bh}


def table_receipt(spark, path, rel):
    from delta.tables import DeltaTable
    t = DeltaTable.forPath(spark, str(path))
    detail = t.detail().first()
    return {"path":rel.as_posix(),"delta_table_id":detail["id"],
            "delta_version":t.history(1).first()["version"],"active_bytes":detail["sizeInBytes"],
            "active_files":detail["numFiles"]}


def read_certified(spark, root, receipt):
    from delta.tables import DeltaTable
    path = root / receipt["path"]
    t = DeltaTable.forPath(spark, str(path))
    if t.detail().first()["id"] != receipt["delta_table_id"] or t.history(1).first()["version"] != receipt["delta_version"]:
        raise ValueError("Delta snapshot differs from receipt")
    return spark.read.format("delta").option("versionAsOf",receipt["delta_version"]).load(str(path))


def validate_fact(fact, business, enrichment, year):
    from pyspark.sql import functions as F
    expected = expected_margins(business,enrichment,year)
    dim_values = {spec.split()[0]: [r[0] for r in rows] for spec,rows in dimensions().values()}
    bad = F.lit(False)
    for k in GRAIN:
        bad = bad | ~F.coalesce(F.col(k).isin(*dim_values[k]),F.lit(False))
    for n in ("duration_valid_n","distance_valid_n","quality_issue_n","both_stations_n"):
        bad = bad | F.col(n).isNull() | (F.col(n)<0) | (F.col(n)>F.col("trips"))
    bad = bad | F.col("trips").isNull() | (F.col("trips")<=0) | (F.col("invalid_assignment_n")!=0) | F.col("invalid_assignment_n").isNull()
    for m in ("duration_sum_minutes","distance_sum_km"):
        bad = bad | F.col(m).isNull() | F.isnan(m) | (F.col(m)<0) | (F.abs(F.col(m))==float("inf"))
    bad = bad | (F.floor(F.col("date_key")/10000)!=year)
    summary = fact.agg(F.count("*").alias("fact_rows"),
                       F.countDistinct(F.struct(*GRAIN)).alias("unique_grains"),
                       F.count(F.when(bad,1)).alias("invalid_grains"),
                       *[F.sum(c).alias(c) for c in MEASURES]).first().asDict()
    if summary["fact_rows"] != summary["unique_grains"] or summary["invalid_grains"]:
        raise ValueError("Fact grain, foreign keys or measures invalid")
    daily={(r.date_key,r.customer_key):r["trips"] for r in fact.groupBy("date_key","customer_key").agg(F.sum("trips").alias("trips")).collect()}
    joint={(r.zone_key,r.behavior_key):r["trips"] for r in fact.groupBy("zone_key","behavior_key").agg(F.sum("trips").alias("trips")).collect()}
    validate_margins(summary["trips"],daily,joint,expected)
    annual=next(r for r in business["years"] if r["year"]==year)
    actual=fact.rollup("customer_key").agg(*[F.sum(c).alias(c) for c in MEASURES],
        F.sum(F.when(F.col("vehicle_key")=="electric_bike",F.col("trips")).otherwise(0)).alias("electric_trips")).collect()
    for r in actual:
        g=r.customer_key or "all"
        p=next(x for x in annual["profiles"] if x["group"]==g)
        a=next(x for x in annual["annual"] if x["group"]==g)
        for k in ("trips","duration_valid_n","distance_valid_n","quality_issue_n","both_stations_n"):
            if r[k]!=p[k]:
                raise ValueError("Gold measure mismatch: "+g+"/"+k)
        if r["electric_trips"]!=a["electric_trips"]:
            raise ValueError("Gold electric count mismatch")
        if p["duration_valid_n"] and not isclose(float(r["duration_sum_minutes"])/p["duration_valid_n"],
                                                  p["duration_mean_minutes"],rel_tol=1e-8,abs_tol=1e-8):
            raise ValueError("Gold duration average mismatch")
    return json_profile_values(summary)


def run_year(spark,root,year):
    from pyspark.sql import functions as F
    business,enrichment,provenance=load_reports(root)
    df,source,total,verify=load_year(spark,root,year)
    if source!=provenance["source"]:
        raise ValueError("Unexpected Silver source")
    receipt=next(r for r in enrichment["years"] if r["year"]==year)
    side=read_certified(spark,root,receipt)
    cols=["id_normalized","start_year","source_month"]
    joined=df.join(side,cols,"left")
    duration=F.when(F.col("duration_regular"),F.col("duration_minutes").cast("double"))
    distance=F.col("endpoint_distance_km")
    shaped=(joined.withColumn("date_key",F.date_format("start_date","yyyyMMdd").cast("int"))
            .withColumn("hour_key",F.col("start_hour").cast("int"))
            .withColumn("customer_key",F.col("customer_type"))
            .withColumn("vehicle_key",F.col("vehicle_type"))
            .withColumn("zone_key",F.col("spatial_cluster"))
            .withColumn("behavior_key",F.coalesce(F.col("behavior_cluster"),F.lit(-1))))
    invalid=F.col("spatial_cluster").isNull() | ~F.coalesce(
        ((F.col("behavior_status")=="scored") & F.col("behavior_cluster").isin(0,1)) |
        ((F.col("behavior_status")=="excluded_features") & F.col("behavior_cluster").isNull()),F.lit(False))
    fact=shaped.groupBy(*GRAIN).agg(
        F.count("*").alias("trips"),
        F.count(duration).alias("duration_valid_n"),
        F.coalesce(F.sum(duration),F.lit(0.0)).alias("duration_sum_minutes"),
        F.count(distance).alias("distance_valid_n"),
        F.coalesce(F.sum(distance),F.lit(0.0)).alias("distance_sum_km"),
        F.count(F.when(F.col("has_quality_issue"),1)).alias("quality_issue_n"),
        F.count(F.when(~F.col("dq05_missing_start_station") & ~F.col("dq06_missing_end_station"),1)).alias("both_stations_n"),
        F.count(F.when(invalid,1)).alias("invalid_assignment_n"))
    rel=BASE/"fact_mobility"/str(year)/uuid.uuid4().hex
    path=root/rel
    path.parent.mkdir(parents=True,exist_ok=True)
    fact.write.format("delta").mode("errorifexists").save(str(path))
    stored=table_receipt(spark,path,rel)
    summary=validate_fact(read_certified(spark,root,stored),business,enrichment,year)
    if summary["trips"]!=total:
        raise ValueError("Gold total differs from Silver")
    verify()
    read_certified(spark,root,receipt)
    result={"status":"passed","version":VERSION,"year":year,**provenance,**stored,"summary":summary}
    atomic_json(root/f"artifacts/v2/gold_{year}.json",result)
    print(json.dumps(result,indent=2,allow_nan=False),flush=True)


def finalize(spark,root):
    business,enrichment,provenance=load_reports(root)
    receipts=[]
    for year in (2024,2025):
        a=json.loads((root/f"artifacts/v2/gold_{year}.json").read_text())
        if (a["status"]!="passed" or a["version"]!=VERSION or a["year"]!=year
                or any(a[k]!=v for k,v in provenance.items())
                or Path(a["path"]).parent!=BASE/"fact_mobility"/str(year)):
            raise ValueError("Stale annual Gold receipt")
        summary=validate_fact(read_certified(spark,root,a),business,enrichment,year)
        for k,v in summary.items():
            old=a["summary"][k]
            if (not isclose(v,old,rel_tol=1e-10,abs_tol=1e-8) if isinstance(v,float) else v!=old):
                raise ValueError("Annual Gold receipt mismatch")
        receipts.append(a)
    # Recheck Silver and sidecar versions before publishing the star.
    for a in enrichment["years"]:
        read_certified(spark,root,a)
    from delta.tables import DeltaTable
    src=provenance["source"]
    silver=DeltaTable.forPath(spark,str(root/src["silver_path"]))
    if silver.detail().first()["id"]!=src["silver_table_id"] or silver.history(1).first()["version"]!=src["silver_version"]:
        raise ValueError("Silver changed")
    dims={}
    run=BASE/"dimensions"/uuid.uuid4().hex
    for name,(schema,rows) in dimensions().items():
        rel=run/name
        path=root/rel
        path.parent.mkdir(parents=True,exist_ok=True)
        original=spark.createDataFrame(rows,schema)
        original.coalesce(1).write.format("delta").mode("errorifexists").save(str(path))
        receipt=table_receipt(spark,path,rel)
        actual=read_certified(spark,root,receipt)
        key=original.columns[0]
        count=actual.count()
        if count!=len(rows) or actual.select(key).distinct().count()!=count or original.exceptAll(actual).limit(1).count():
            raise ValueError("Dimension reconciliation failed: "+name)
        dims[name]={**receipt,"rows":count,"key":key}
    total=sum(a["summary"]["trips"] for a in receipts)
    if total!=enrichment["assigned_bicycle_rows"]:
        raise ValueError("Gold global volume mismatch")
    result={"status":"passed","version":VERSION,**provenance,"fact_grain":list(GRAIN),
            "fact_tables":receipts,"dimensions":dims,"represented_trips":total,
            "fact_rows":sum(a["summary"]["fact_rows"] for a in receipts),
            "measures":list(MEASURES),"storage_backend":"docker_named_volume",
            "limitations":["Aggregated fact, not individual trip detail; Silver retains detail.",
                           "Counts and sums additive; means use valid denominators.",
                           "No scooters, no revenue or unique customer count.",
                           "Static versioned dimensions; no invented historical station changes.",
                           "Station-level facts and OLAP are separate next steps."]}
    atomic_json(root/"artifacts/v2/gold_report.json",result)
    print(json.dumps(result,indent=2,allow_nan=False),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--year",type=int,choices=(2024,2025))
    mode.add_argument("--finalize",action="store_true")
    args=parser.parse_args()
    if os.environ.get("VELOSIPED_NATIVE_GOLD")!="1" or not os.path.ismount(ROOT/"data/v2/lakehouse/gold"):
        raise ValueError("Use updated native Compose override")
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
