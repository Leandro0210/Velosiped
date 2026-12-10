"""Export a portable offline executive dashboard from certified Gold."""
import json
import os
import tempfile
from collections import Counter
from hashlib import sha256
from math import isclose
from pathlib import Path

from src.v2.bronze import atomic_json, create_spark
from src.v2.business_baseline import json_profile_values
from src.v2.enrichment import read_artifact
from src.v2.gold import MEASURES, load_reports, read_certified
from src.v2.preflight import ROOT
from src.v2.spatial import GRID, check_cells, cell_key, frozen_profile

VERSION = "dashboard_v2_v3"
KEYS = ("year","month","is_weekend","hour_key","customer_key","vehicle_key","zone_key","behavior_key")
MAX_ROWS = 100000


def safe_json(data):
    return json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",",":")).replace("&","\\u0026").replace("<","\\u003c").replace(">","\\u003e")


def validate_cube(rows, gold, business):
    keys=set()
    totals=Counter()
    months=Counter()
    for row in rows:
        key=tuple(row[k] for k in KEYS)
        if key in keys or row["trips"]<=0 or row["invalid_assignment_n"]!=0:
            raise ValueError("Invalid dashboard grain")
        keys.add(key)
        for k in MEASURES:
            totals[row["year"],k]+=row[k]
        months[row["year"],row["month"],row["customer_key"]]+=row["trips"]
    if len(rows)>MAX_ROWS:
        raise ValueError("Dashboard cube exceeds safety bound")
    for fact in gold["fact_tables"]:
        for k in MEASURES:
            if not isclose(totals[fact["year"],k],fact["summary"][k],rel_tol=1e-9,abs_tol=1e-6):
                raise ValueError("Dashboard measure mismatch: "+k)
    expected={(a["year"],int(m["month"][-2:]),m["group"]):m["trips"] for a in business["years"]
              for m in a["monthly"] if m["group"]!="all" and m["trips"]}
    if dict(months)!=expected or sum(months.values())!=gold["represented_trips"]:
        raise ValueError("Dashboard monthly totals do not reconcile")
    return sum(months.values())


def validate_weekly(weekly, rows):
    expected, actual = Counter(), Counter()
    keys = set()
    for r in rows:
        expected[r["year"], r["is_weekend"], r["hour_key"], r["customer_key"]] += r["trips"]
    for r in weekly:
        key = (r["year"], r["weekday_iso"], r["hour_key"], r["customer_key"])
        if key in keys or r["weekday_iso"] not in range(1,8) or r["trips"] <= 0:
            raise ValueError("Invalid weekly behavior reference")
        keys.add(key)
        actual[r["year"], r["weekday_iso"] >= 6, r["hour_key"], r["customer_key"]] += r["trips"]
    if actual != expected:
        raise ValueError("Weekly behavior margins do not reconcile")


def validate_behavior_reference(behavior, enrichment, rows, source):
    if behavior["status"] != "passed" or behavior["source"] != source:
        raise ValueError("Behavior source mismatch")
    counts = Counter()
    for r in rows:
        counts[r["year"],r["behavior_key"]] += r["trips"]
    expected = {}
    for year in (2024,2025):
        a = next(x for x in behavior["years"] if x["year"] == year)
        b = next(x for x in enrichment["years"] if x["year"] == year)
        if a["source"] != source or a["status"] != "passed":
            raise ValueError("Annual behavior certificate mismatch")
        profiles = {str(p["cluster"]):p["trips"] for p in a["profiles"]}
        if profiles != b["behavior_counts"] or a["excluded_trips"] != b["behavior_excluded"]:
            raise ValueError("Behavior profile counts mismatch")
        expected.update({(year,int(k)):n for k,n in profiles.items()})
        expected[year,-1] = a["excluded_trips"]
    if dict(counts) != {k:v for k,v in expected.items() if v}:
        raise ValueError("Behavior reference differs from cube")


def atomic_text(path, value):
    fd,name=tempfile.mkstemp(dir=path.parent,suffix=".tmp")
    try:
        with os.fdopen(fd,"w",encoding="utf-8",newline="\n") as out:
            out.write(value)
        os.replace(name,path)
    finally:
        Path(name).unlink(missing_ok=True)


def run(spark,root):
    from pyspark.sql import functions as F
    from plotly.offline import get_plotlyjs
    out=root/"artifacts/v2"
    business,enrichment,provenance=load_reports(root)
    gold,gh=read_artifact(out/"gold_report.json")
    olap,oh=read_artifact(out/"olap_report.json")
    stations,sh=read_artifact(out/"stations_report.json")
    spatial,sp=read_artifact(out/"spatial_selection.json")
    factorial,fh=read_artifact(out/"factorial_report.json")
    silver,silh=read_artifact(out/"silver_report.json")
    bronze,brh=read_artifact(out/"bronze_report.json")
    source=provenance["source"]
    if (gold["status"]!="passed" or any(gold[k]!=v for k,v in provenance.items())
            or any(a["status"]!="passed" or a["source"]!=source or a["gold_sha256"]!=gh for a in (olap,stations))
            or olap["queries_verified"]!=8 or stations["events"]!=2*gold["represented_trips"]
            or any(a["status"]!="passed" or a["source"]!=source for a in (spatial,factorial))
            or bronze["delta_table_id"]!=source["bronze_table_id"] or bronze["delta_version"]!=source["bronze_version"]):
        raise ValueError("Dashboard upstream certificates mismatch")
    facts=[read_certified(spark,root,r) for r in gold["fact_tables"]]
    fact=facts[0].unionByName(facts[1])
    date=read_certified(spark,root,gold["dimensions"]["dim_date"])
    for receipt in gold["dimensions"].values():
        read_certified(spark,root,receipt)
    cube=(fact.join(F.broadcast(date.select("date_key","year","month","is_weekend")),"date_key","inner")
          .groupBy(*KEYS).agg(*[F.sum(k).alias(k) for k in MEASURES]))
    rows=[json_profile_values(r.asDict()) for r in cube.limit(MAX_ROWS+1).collect()]
    total=validate_cube(rows,gold,business)
    weekly=[r.asDict() for r in fact.join(F.broadcast(date.select("date_key","year","weekday_iso")),"date_key","inner")
            .groupBy("year","weekday_iso","hour_key","customer_key").agg(F.sum("trips").alias("trips"))
            .orderBy("year","weekday_iso","hour_key","customer_key").collect()]
    validate_weekly(weekly,rows)
    behavior,bh=read_artifact(out/"behavior_report.json")
    validate_behavior_reference(behavior,enrichment,rows,source)
    mapping={cell_key(r):r["cluster"] for r in spatial["assignments_2024"]}
    cells={}
    for year in (2024,2025):
        obj,_=read_artifact(out/f"spatial_cells_{year}.json")
        if obj["source"]!=source or obj["status"]!="passed" or obj["year"]!=year or obj["grid_degrees"]!=GRID:
            raise ValueError("Spatial cell snapshot mismatch")
        check_cells(obj["cells"],obj["inside_trips"])
        if frozen_profile(obj["cells"],mapping)!=spatial["profiles"][str(year)]:
            raise ValueError("Spatial dashboard profiles mismatch")
        cells[str(year)]=[[(r["lng_i"]+.5)*GRID,(r["lat_i"]+.5)*GRID,mapping.get(cell_key(r),-2),r["trips"]]
                          for r in obj["cells"]]
    for receipt in gold["fact_tables"]+list(gold["dimensions"].values())+stations["years"]:
        read_certified(spark,root,receipt)
    reference,refh=read_artifact(out/"spatial_report.json")
    if reference["status"]!="passed" or reference["source"]!=source:
        raise ValueError("Spatial experiment report mismatch")
    comparison=[]
    for name in ("KMeans","DBSCAN","OPTICS"):
        item=reference["reference_models"][name]["metrics"]
        comparison.append({"label":name,"silhouette":item["silhouette_nonnoise"],"dominance":item["largest_cluster_trip_share"]})
    item=spatial["selected"]
    comparison.append({"label":"KMeans K=3","silhouette":item["silhouette_nonnoise"],"dominance":item["largest_cluster_trip_share"]})
    data={"weekly_behavior":weekly,"behavior_reference":{"years":behavior["years"],"training":{k:behavior["training"][k] for k in ("algorithm","features","train_rows","validation_rows","candidates","selected")}},"spatial":{"reference":comparison},"columns":list(KEYS+MEASURES),"rows":[[r[k] for k in KEYS+MEASURES] for r in sorted(rows,key=lambda r:tuple(r[k] for k in KEYS))],
          "cells":cells,"stations":[{k:a[k] for k in ("year","known_station_ids","represented_trips","months","top")} for a in stations["years"]],
          "annual":[{"year":a["year"],"annual":a["annual"],"day_type":a["day_type"],"profiles":a["profiles"]} for a in business["years"]],
          "seasons":business["seasons"],"yoy":business["yoy"],
          "factorial":{"mca":factorial["mca"]["eigenvalues"],"mfa":factorial["mfa"]["group_contributions"]},
          "audit":{"bronze_rows":bronze["rows"],"silver_rows":silver["rows"],"quarantine":silver["quarantine_rows"],
                   "bicycles":total,"gold_rows":gold["fact_rows"],"dq09":enrichment["dq09_invalid_assignments"],
                   "olap":olap["execution"],"source":source}}
    template=(root/"src/v2/dashboard_template.html").read_text(encoding="utf-8")
    if template.count("<!--PLOTLY-->")!=1 or template.count("<!--DATA-->")!=1:
        raise ValueError("Invalid dashboard template")
    bundle=get_plotlyjs().replace("</script","<\\/script")
    html=template.replace("<!--PLOTLY-->",bundle).replace("<!--DATA-->",safe_json(data))
    dest=out/"velosiped_v2_dashboard.html"
    atomic_text(dest,html)
    digest=sha256(dest.read_bytes()).hexdigest()
    report={"status":"passed","version":VERSION,"source":source,"represented_trips":total,"cube_rows":len(rows),
            "gold_rows":gold["fact_rows"],"weekly_behavior_rows":len(weekly),"behavior_reference_verified":True,"html_path":str(dest.relative_to(root).as_posix()),"html_bytes":dest.stat().st_size,
            "html_sha256":digest,"input_sha256":{"gold":gh,"olap":oh,"stations":sh,"spatial":sp,"spatial_experiments":refh,"behavior":bh,"factorial":fh,"silver":silh,"bronze":brh},
            "limitations":["Dashboard monthly/hour/day type cube; no individual trips or station-level cross filters.",
                           "Station, map, weekly behavior and percentile/profile reference panels are annual, independent of global filters.",
                           "Recommendations are proposed pilots, not proven outcomes.",
                           "Browser interaction requires manual smoke test."]}
    atomic_json(out/"dashboard_report.json",report)
    print(json.dumps(report,indent=2,allow_nan=False),flush=True)


def main():
    if os.environ.get("VELOSIPED_NATIVE_GOLD")!="1":
        raise ValueError("Use both Compose files")
    spark=create_spark()
    try:
        spark.conf.set("spark.sql.shuffle.partitions","32")
        run(spark,ROOT)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
