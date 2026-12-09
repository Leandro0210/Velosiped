"""Station cohort balances by start month; not observed inventory or real-time flow."""
import argparse
import json
import os
import uuid
from pathlib import Path

from src.v2.bronze import atomic_json,create_spark
from src.v2.behavior import load_year
from src.v2.enrichment import read_artifact
from src.v2.gold import BASE,load_reports,read_certified,table_receipt
from src.v2.preflight import ROOT

VERSION="station_cohort_v1"
UNKNOWN="__unknown__"


def reconcile(months,expected):
    actual={r["start_month"]:(r["departures"],r["arrivals"]) for r in months}
    if len(actual)!=len(months) or actual!={m:(n,n) for m,n in expected.items()}:
        raise ValueError("Station cohort event totals do not reconcile")
    for r in months:
        for kind in ("departures","arrivals"):
            if not 0<=r["unknown_"+kind]<=r[kind]:
                raise ValueError("Invalid station coverage")


def run_year(spark,root,year):
    from pyspark.sql import functions as F
    business,enrichment,provenance=load_reports(root)
    gold,digest=read_artifact(root/"artifacts/v2/gold_report.json")
    if gold["status"]!="passed" or any(gold[k]!=v for k,v in provenance.items()):
        raise ValueError("Uncertified Gold")
    df,source,total,verify=load_year(spark,root,year)
    if source!=provenance["source"]:
        raise ValueError("Silver source mismatch")
    # One departure and one arrival per trip, both attributed to its start-month cohort.
    def endpoint(prefix,event,flag):
        return F.struct(F.when(F.col(flag),F.lit(UNKNOWN))
                        .otherwise(F.concat(F.lit("id:"),F.trim(prefix+"_station_id"))).alias("station_key"),
                        F.when(~F.col(flag) & (F.length(F.trim(prefix+"_station_name"))>0),
                               F.trim(prefix+"_station_name")).alias("observed_name"),
                        F.lit(event).alias("event"))
    events=(df.select("start_month",F.explode(F.array(
        endpoint("start","departure","dq05_missing_start_station"),
        endpoint("end","arrival","dq06_missing_end_station"))).alias("e"))
        .select("start_month","e.*"))
    fact=(events.groupBy("start_month","station_key").agg(
        F.count(F.when(F.col("event")=="departure",1)).alias("departures"),
        F.count(F.when(F.col("event")=="arrival",1)).alias("arrivals"),
        F.max("observed_name").alias("observed_name"),
        F.countDistinct("observed_name").alias("distinct_observed_names"))
        .withColumn("net_flow",F.col("arrivals")-F.col("departures")))
    rel=BASE/"fact_station_cohort"/str(year)/uuid.uuid4().hex
    path=root/rel
    path.parent.mkdir(parents=True,exist_ok=True)
    fact.write.format("delta").mode("errorifexists").save(str(path))
    receipt=table_receipt(spark,path,rel)
    stored=read_certified(spark,root,receipt)
    summary=stored.agg(F.count("*").alias("rows"),
        F.countDistinct(F.struct("start_month","station_key")).alias("unique_grains"),
        F.count(F.when(F.col("station_key").isNull() | (F.col("departures")<0) |
        (F.col("arrivals")<0) | (F.col("net_flow")!=F.col("arrivals")-F.col("departures")),1)).alias("invalid")).first()
    if summary["rows"]!=summary["unique_grains"] or summary["invalid"]:
        raise ValueError("Invalid station fact grain")
    months=[r.asDict() for r in stored.groupBy("start_month").agg(
        F.sum("departures").alias("departures"),F.sum("arrivals").alias("arrivals"),
        F.sum(F.when(F.col("station_key")==UNKNOWN,F.col("departures")).otherwise(0)).alias("unknown_departures"),
        F.sum(F.when(F.col("station_key")==UNKNOWN,F.col("arrivals")).otherwise(0)).alias("unknown_arrivals")).orderBy("start_month").collect()]
    annual=next(a for a in business["years"] if a["year"]==year)
    expected={m["month"]:m["trips"] for m in annual["monthly"] if m["group"]=="all"}
    reconcile(months,expected)
    raw=df.groupBy("start_month").agg(F.count(F.when(F.col("dq05_missing_start_station"),1)).alias("unknown_departures"),
                                     F.count(F.when(F.col("dq06_missing_end_station"),1)).alias("unknown_arrivals")).collect()
    if {r["start_month"]:(r["unknown_departures"],r["unknown_arrivals"]) for r in raw}!={
        r["start_month"]:(r["unknown_departures"],r["unknown_arrivals"]) for r in months}:
        raise ValueError("Station missingness does not match Silver")
    network=stored.filter(F.col("station_key")!=UNKNOWN).groupBy("station_key").agg(
        F.max("observed_name").alias("observed_name"),F.sum("departures").alias("departures"),
        F.sum("arrivals").alias("arrivals")).withColumn("net_flow",F.col("arrivals")-F.col("departures"))
    top={}
    for name,order in (("departures",F.desc("departures")),("net_outflow",F.asc("net_flow")),("net_inflow",F.desc("net_flow"))):
        top[name]=[r.asDict() for r in network.orderBy(order,F.asc("station_key")).limit(15).collect()]
    verify()
    read_certified(spark,root,receipt)
    report={"status":"passed","version":VERSION,"year":year,"source":source,"gold_sha256":digest,
            **receipt,"fact_rows":summary["rows"],"represented_trips":total,"months":months,
            "known_station_ids":network.count(),"top":top,
            "limitations":["Both events assigned to trip start-month cohort; not actual end-event calendar flow.",
                           "Missing station IDs retained in unknown bucket; not inferred from coordinates.",
                           "Observed name is lexicographic maximum among nonblank observed names, not an authoritative station name.",
                           "Net arrivals minus departures is descriptive; no inventory, capacity or shortage inference."]}
    atomic_json(root/f"artifacts/v2/stations_{year}.json",report)
    print(json.dumps(report,indent=2,allow_nan=False),flush=True)


def finalize(spark,root):
    business,enrichment,provenance=load_reports(root)
    gold,digest=read_artifact(root/"artifacts/v2/gold_report.json")
    if gold["status"]!="passed" or any(gold[k]!=v for k,v in provenance.items()):
        raise ValueError("Uncertified Gold")
    reports=[]
    for year in (2024,2025):
        a=json.loads((root/f"artifacts/v2/stations_{year}.json").read_text())
        if (a["status"]!="passed" or a["version"]!=VERSION or a["year"]!=year
                or a["source"]!=provenance["source"] or a["gold_sha256"]!=digest
                or Path(a["path"]).parent!=BASE/"fact_station_cohort"/str(year)):
            raise ValueError("Stale station report")
        read_certified(spark,root,a)
        annual=next(b for b in business["years"] if b["year"]==year)
        expected={m["month"]:m["trips"] for m in annual["monthly"] if m["group"]=="all"}
        reconcile(a["months"],expected)
        if a["represented_trips"]!=sum(expected.values()):
            raise ValueError("Station receipt mismatch")
        reports.append(a)
    n=sum(a["represented_trips"] for a in reports)
    if n!=gold["represented_trips"]:
        raise ValueError("Station total mismatch")
    report={"status":"passed","version":VERSION,"source":provenance["source"],"gold_sha256":digest,
            "represented_trips":n,"events":2*n,"years":reports}
    atomic_json(root/"artifacts/v2/stations_report.json",report)
    print(json.dumps({"status":"passed","represented_trips":n,"events":2*n,
        "years":[{"year":a["year"],"fact_rows":a["fact_rows"],"known_station_ids":a["known_station_ids"],
                  "unknown_departures":sum(m["unknown_departures"] for m in a["months"]),
                  "unknown_arrivals":sum(m["unknown_arrivals"] for m in a["months"])} for a in reports]},indent=2),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--year",type=int,choices=(2024,2025))
    mode.add_argument("--finalize",action="store_true")
    args=parser.parse_args()
    if os.environ.get("VELOSIPED_NATIVE_GOLD")!="1":
        raise ValueError("Native Compose override required")
    spark=create_spark()
    try:
        spark.conf.set("spark.sql.shuffle.partitions","64")
        if args.finalize:
            finalize(spark,ROOT)
        else:
            run_year(spark,ROOT,args.year)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
