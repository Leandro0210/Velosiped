"""SQL OLAP over certified Gold, with independently reconciled results."""
import json
import os
import time
from collections import Counter
from math import isclose

from src.v2.bronze import atomic_json, create_spark
from src.v2.business_baseline import json_profile_values
from src.v2.enrichment import read_artifact
from src.v2.gold import GRAIN, MEASURES, VERSION as GOLD_VERSION, load_reports, read_certified
from src.v2.preflight import ROOT

VERSION = "olap_v2_v1"
SUMS = """SUM(trips) AS trips,
SUM(duration_valid_n) AS duration_valid_n,
SUM(duration_sum_minutes) AS duration_sum_minutes,
SUM(distance_valid_n) AS distance_valid_n,
SUM(distance_sum_km) AS distance_sum_km,
SUM(quality_issue_n) AS quality_issue_n,
SUM(both_stations_n) AS both_stations_n,
SUM(CASE WHEN vehicle_key='electric_bike' THEN trips ELSE 0 END) AS electric_trips"""

QUERIES = {
    "01_rollup_time": f"""SELECT year, month, GROUPING_ID(year,month) AS level, {SUMS}
        FROM mobility GROUP BY ROLLUP(year,month) ORDER BY year,month""",
    "02_cube_customer_zone": f"""SELECT year,customer_key,zone_key,
        GROUPING_ID(year,customer_key,zone_key) AS level, {SUMS}
        FROM mobility GROUP BY year,CUBE(customer_key,zone_key)
        ORDER BY year,level,customer_key,zone_key""",
    "03_slice_electric": f"""SELECT year,customer_key,{SUMS} FROM mobility
        WHERE vehicle_key='electric_bike' GROUP BY year,customer_key ORDER BY year,customer_key""",
    "04_dice_weekend_casual": f"""SELECT year,month,zone_key,behavior_key,{SUMS}
        FROM mobility WHERE is_weekend AND customer_key='casual'
        GROUP BY year,month,zone_key,behavior_key ORDER BY year,month,zone_key,behavior_key""",
    "05_drilldown_hour": f"""SELECT year,is_weekend,customer_key,hour_key,{SUMS}
        FROM mobility GROUP BY year,is_weekend,customer_key,hour_key
        ORDER BY year,is_weekend,customer_key,hour_key""",
    "06_grouping_sets_behavior": f"""SELECT year,behavior_key,vehicle_key,
        GROUPING_ID(year,behavior_key,vehicle_key) AS level,{SUMS}
        FROM mobility GROUP BY year,GROUPING SETS ((behavior_key,vehicle_key),(behavior_key),())
        ORDER BY year,level,behavior_key,vehicle_key""",
    "07_seasonality": f"""SELECT season_year,season,customer_key,{SUMS}
        FROM mobility GROUP BY season_year,season,customer_key ORDER BY season_year,season,customer_key""",
    "08_pivot_customer": """SELECT year,month,member,casual FROM
        (SELECT year,month,customer_key,trips FROM mobility)
        PIVOT (SUM(trips) FOR customer_key IN ('member' AS member,'casual' AS casual))
        ORDER BY year,month"""
}


def metrics(r):
    def ratio(n,d):
        return n/d if d else None
    return {**r,"duration_mean_minutes":ratio(r["duration_sum_minutes"],r["duration_valid_n"]),
            "distance_mean_km":ratio(r["distance_sum_km"],r["distance_valid_n"]),
            "electric_share":ratio(r["electric_trips"],r["trips"]),
            "quality_issue_share":ratio(r["quality_issue_n"],r["trips"]),
            "both_stations_share":ratio(r["both_stations_n"],r["trips"])}


def validate_results(results,business,enrichment):
    annual = {}
    monthly = {}
    hour = {}
    seasonal = {}
    electric = {}
    weekend_casual = {}
    for y in business["years"]:
        yr=y["year"]
        annual[yr]=next(a["trips"] for a in y["annual"] if a["group"]=="all")
        for a in y["annual"]:
            if a["group"]!="all":
                electric[(yr,a["group"])]=a["electric_trips"]
        for a in y["monthly"]:
            if a["group"]!="all":
                monthly[(yr,int(a["month"][-2:]),a["group"])]=a["trips"]
        for a in y["hourly"]:
            if a["group"]!="all" and a["trips"]:
                hour[(yr,a["day_type"]=="weekend",a["group"],a["hour"])]=a["trips"]
        weekend_casual[yr]=next(a["trips"] for a in y["day_type"]
                               if a["group"]=="casual" and a["day_type"]=="weekend")
    for a in business["seasons"]:
        if a["group"]!="all" and a["trips"]:
            seasonal[(a["season_year"],a["season"],a["group"])]=a["trips"]
    roll=results["01_rollup_time"]
    if {r["year"]:r["trips"] for r in roll if r["level"]==1}!=annual:
        raise ValueError("ROLLUP annual mismatch")
    if [r["trips"] for r in roll if r["level"]==3]!=[sum(annual.values())]:
        raise ValueError("ROLLUP total mismatch")
    if {(r["year"],r["month"]):r["trips"] for r in roll if r["level"]==0}!={
            (y,m):sum(monthly[y,m,c] for c in ("member","casual")) for y in annual for m in range(1,13)}:
        raise ValueError("ROLLUP monthly mismatch")
    cube=results["02_cube_customer_zone"]
    zones=Counter()
    for r in cube:
        if r["level"]==0:
            zones[r["year"],r["zone_key"]]+=r["trips"]
    expected_zones={(a["year"],int(k)):v for a in enrichment["years"] for k,v in a["spatial_counts"].items()}
    if dict(zones)!=expected_zones or {r["year"]:r["trips"] for r in cube if r["level"]==3}!=annual:
        raise ValueError("CUBE mismatch")
    if {(r["year"],r["customer_key"]):r["trips"] for r in results["03_slice_electric"]}!=electric:
        raise ValueError("SLICE mismatch")
    dice=Counter()
    for r in results["04_dice_weekend_casual"]:
        dice[r["year"]]+=r["trips"]
    if dict(dice)!=weekend_casual:
        raise ValueError("DICE mismatch")
    if {(r["year"],r["is_weekend"],r["customer_key"],r["hour_key"]):r["trips"]
            for r in results["05_drilldown_hour"]}!=hour:
        raise ValueError("DRILLDOWN mismatch")
    grouped=results["06_grouping_sets_behavior"]
    expected_behavior={(a["year"],int(k)):v for a in enrichment["years"] for k,v in a["behavior_counts"].items()}
    expected_behavior.update({(a["year"],-1):a["behavior_excluded"] for a in enrichment["years"]})
    if {(r["year"],r["behavior_key"]):r["trips"] for r in grouped if r["level"]==1}!=expected_behavior:
        raise ValueError("GROUPING SETS mismatch")
    if {r["year"]:r["trips"] for r in grouped if r["level"]==3}!=annual:
        raise ValueError("GROUPING SETS totals mismatch")
    if {(r["season_year"],r["season"],r["customer_key"]):r["trips"] for r in results["07_seasonality"]}!=seasonal:
        raise ValueError("Seasonal mismatch")
    pivot={(r["year"],r["month"],c):r[c] or 0 for r in results["08_pivot_customer"] for c in ("member","casual")}
    if pivot!=monthly:
        raise ValueError("PIVOT mismatch")
    return len(QUERIES)


def run(spark,root):
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    out=root/"artifacts/v2"
    business,enrichment,provenance=load_reports(root)
    gold,digest=read_artifact(out/"gold_report.json")
    if (gold["status"]!="passed" or gold["version"]!=GOLD_VERSION
            or any(gold[k]!=v for k,v in provenance.items())
            or gold["fact_grain"]!=list(GRAIN) or gold["measures"]!=list(MEASURES)):
        raise ValueError("Uncertified Gold input")
    facts=[read_certified(spark,root,r) for r in gold["fact_tables"]]
    joined=facts[0].unionByName(facts[1])
    for name,receipt in gold["dimensions"].items():
        dim=read_certified(spark,root,receipt)
        joined=joined.join(F.broadcast(dim),receipt["key"],"inner")
    joined=joined.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        summary=joined.agg(F.count("*").alias("rows"),F.sum("trips").alias("trips")).first()
        if summary["rows"]!=gold["fact_rows"] or summary["trips"]!=gold["represented_trips"]:
            raise ValueError("Star join cardinality mismatch")
        joined.createOrReplaceTempView("mobility")
        results,timings={},{}
        for name,sql in QUERIES.items():
            start=time.perf_counter()
            rows=[json_profile_values(r.asDict()) for r in spark.sql(sql).limit(10001).collect()]
            if len(rows)>10000:
                raise ValueError("Unbounded OLAP result")
            if name!="08_pivot_customer":
                rows=[metrics(r) for r in rows]
            results[name]=rows
            timings[name]={"rows":len(rows),"seconds":time.perf_counter()-start}
            print(f"[OK] {name}: {len(rows)} rows; {timings[name]['seconds']:.3f}s",flush=True)
        verified=validate_results(results,business,enrichment)
        # Preserve exact additive totals for the dashboard; prejoined fact exported later.
        for r in gold["fact_tables"]+list(gold["dimensions"].values()):
            read_certified(spark,root,r)
        report={"status":"passed","version":VERSION,"source":provenance["source"],
                "gold_sha256":digest,"queries_verified":verified,"represented_trips":summary["trips"],
                "fact_rows":summary["rows"],"execution":timings,"queries":results,
                "sql":QUERIES,"limitations":["Timings measured on cached local Spark star; no distributed benchmark.",
                "ROLLUP/CUBE subtotal rows overlap leaf rows; do not sum all levels.",
                "Means calculated with valid denominators; seasonal boundary winters are partial."]}
        atomic_json(out/"olap_report.json",report)
        print(json.dumps({k:v for k,v in report.items() if k not in ("queries","sql")},indent=2),flush=True)
    finally:
        joined.unpersist()


def main():
    if os.environ.get("VELOSIPED_NATIVE_GOLD")!="1":
        raise ValueError("Native Compose override required")
    spark=create_spark()
    try:
        spark.conf.set("spark.sql.shuffle.partitions","32")
        run(spark,ROOT)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
