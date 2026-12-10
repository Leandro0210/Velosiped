"""Read-only end-to-end certification and behavior-first presentation evidence."""
import json
import os
import re
from collections import Counter
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path

from src.v2.bronze import atomic_json, create_spark, load_manifest, verify_source
from src.v2.bronze_resume import table_state, load_receipt
from src.v2.dashboard import KEYS, VERSION as DASHBOARD_VERSION, validate_cube, validate_weekly, validate_behavior_reference
from src.v2.enrichment import read_artifact
from src.v2.gold import MEASURES, load_reports, read_certified
from src.v2.preflight import ROOT, CONFIG

VERSION = "final_audit_v1"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def weekday_counts(year):
    d = date(year,1,1)
    n = Counter()
    while d.year == year:
        n[d.isoweekday()] += 1
        d += timedelta(days=1)
    return n


def weekly_peaks(weekly, year, customer):
    groups = Counter()
    for r in weekly:
        if r["year"] == year and r["customer_key"] == customer:
            groups[r["weekday_iso"],r["hour_key"]] += r["trips"]
    days = weekday_counts(year)
    ranked = sorted(({"weekday_iso":w,"hour":h,"trips":n,"calendar_days":days[w],
                      "trips_per_day":n/days[w]} for (w,h),n in groups.items()),
                    key=lambda x:(-x["trips_per_day"],x["weekday_iso"],x["hour"]))
    return ranked[:5]


def evidence(data, business, factorial):
    comparisons = []
    for a in business["years"]:
        y=a["year"]
        for c in ("member","casual"):
            annual=next(p for p in a["annual"] if p["group"]==c)
            profile=next(p for p in a["profiles"] if p["group"]==c)
            days={p["day_type"]:p for p in a["day_type"] if p["group"]==c}
            months=[p for p in a["monthly"] if p["group"]==c]
            peak=max(months,key=lambda p:p["trips_per_day"])
            comparisons.append({"year":y,"customer":c,"annual":annual,"profile":profile,
                                "day_type":days,"peak_month_daily_rate":peak,
                                "weekly_peak_slots":weekly_peaks(data["weekly_behavior"],y,c)})
    axes={}
    for axis in range(3):
        rows=factorial["mca"]["categories_detail"]
        axes[str(axis+1)]=sorted([{"variable":x["variable"],"category":x["category"],
            "coordinate":x["coordinates"][axis],"contribution_pct":x["contribution_pct"][axis]}
            for x in rows],key=lambda x:-x["contribution_pct"])[:6]
    return {"customer_comparisons":comparisons,"behavior_profiles":data["behavior_reference"],
            "mca_top_categories":axes,"mfa_group_contributions":factorial["mfa"]["group_contributions"],
            "limitations":["Peak slots ranked by calendar-day rate, not absolute count.",
                           "No individual IDs, trip purpose, causal effects, retention or revenue."]}


def read_payload(root, report):
    path=root/"artifacts/v2/velosiped_v2_dashboard.html"
    require(report["status"]=="passed" and report["version"]==DASHBOARD_VERSION and
            report["html_path"]==path.relative_to(root).as_posix(),"Unexpected dashboard certificate")
    raw=path.read_bytes()
    require(len(raw)==report["html_bytes"] and sha256(raw).hexdigest()==report["html_sha256"],
            "Dashboard bytes/hash mismatch")
    match=re.search(rb'<script type="application/json" id="payload">(.*?)</script>',raw,re.S)
    require(match is not None,"Missing embedded dashboard data")
    data=json.loads(match.group(1))
    require(data["columns"]==list(KEYS+MEASURES),"Unexpected dashboard columns")
    require(len(data["rows"])==report["cube_rows"] and
            all(len(r)==len(data["columns"]) for r in data["rows"]) and
            len(data["weekly_behavior"])==report["weekly_behavior_rows"],"Dashboard payload shape mismatch")
    return data


def run(spark,root):
    out=root/"artifacts/v2"
    config=json.loads((root/"config/v2/dataset.json").read_text())
    business,enrichment,provenance=load_reports(root)
    source=provenance["source"]
    names={"gold":"gold_report","olap":"olap_report","stations":"stations_report","spatial":"spatial_selection",
           "spatial_experiments":"spatial_report","behavior":"behavior_report","factorial":"factorial_report",
           "silver":"silver_report","bronze":"bronze_report"}
    dashboard,_=read_artifact(out/"dashboard_report.json")
    reports={}
    require(set(dashboard["input_sha256"])==set(names),"Unexpected dashboard dependency set")
    for key,name in names.items():
        obj,digest=read_artifact(out/(name+".json"))
        require(digest==dashboard["input_sha256"][key],"Stale dashboard dependency: "+key)
        require(obj["status"] in ("passed","passed_with_quarantine"),"Failed report: "+key)
        if key not in ("silver","bronze"):
            require(obj["source"]==source,"Source mismatch: "+key)
        reports[key]=obj
    bronze,silver,gold=reports["bronze"],reports["silver"],reports["gold"]
    raw=root/"data/v2/raw"
    records=load_manifest(config,raw)
    state=table_state(spark,root/"data/v2/lakehouse/bronze/trips_raw")
    require(state["table_id"]==source["bronze_table_id"] and state["version"]==source["bronze_version"],
            "Bronze snapshot changed")
    for record in records:
        verify_source(raw,record)
        require(load_receipt(out,record,state) is not None,"Stale Bronze receipt: "+record["month"])
    require(sum(r["rows"] for r in records)==bronze["rows"],"Raw population mismatch")
    print("[OK] 24 original ZIP/CSV hashes and Bronze receipts",flush=True)
    from delta.tables import DeltaTable
    base=DeltaTable.forPath(spark,str(root/source["silver_path"]))
    require(base.detail().first()["id"]==source["silver_table_id"] and
            base.history(1).first()["version"]==source["silver_version"],"Silver snapshot changed")
    q=bronze["id_conflicts"]
    quarantine=DeltaTable.forPath(spark,str(root/q["quarantine_table"]))
    require(quarantine.history(1).first()["version"]==q["quarantine_delta_version"] and
            quarantine.toDF().count()==q["quarantine_rows"],"Quarantine changed")
    require(bronze["rows"]-q["quarantine_rows"]==silver["rows"]==silver["unique_ids"] and
            silver["missing_ids"]==0,"Bronze/Silver reconciliation")
    require(silver["quality"]["eligible_bicycle_kpi"]==enrichment["assigned_bicycle_rows"]==
            gold["represented_trips"]==dashboard["represented_trips"],"Business population mismatch")
    require(enrichment["dq09_invalid_assignments"]==0 and reports["olap"]["queries_verified"]==8 and
            reports["stations"]["events"]==2*gold["represented_trips"],"Downstream reconciliation")
    receipts=enrichment["years"]+gold["fact_tables"]+list(gold["dimensions"].values())+reports["stations"]["years"]
    for receipt in receipts:
        read_certified(spark,root,receipt)
    model=root/reports["behavior"]["training"]["model_path"]
    from pyspark.ml.feature import StandardScalerModel
    from pyspark.ml.clustering import BisectingKMeansModel
    scaler=StandardScalerModel.load(str(model/"scaler"))
    bkm=BisectingKMeansModel.load(str(model/"model"))
    require(len(scaler.mean)==len(reports["behavior"]["training"]["features"]) and
            len(bkm.clusterCenters())==reports["behavior"]["training"]["selected"]["k"],"Model artifact mismatch")
    print(f"[OK] {len(receipts)} downstream Delta snapshots, Silver, quarantine and model load",flush=True)
    data=read_payload(root,dashboard)
    rows=[dict(zip(data["columns"],r)) for r in data["rows"]]
    require(validate_cube(rows,gold,business)==gold["represented_trips"],"Dashboard total mismatch")
    validate_weekly(data["weekly_behavior"],rows)
    validate_behavior_reference(reports["behavior"],enrichment,rows,source)
    require(data["behavior_reference"]["years"]==reports["behavior"]["years"],"Embedded behavior reference mismatch")
    require(dashboard["source"]==source and dashboard["behavior_reference_verified"],"Dashboard source mismatch")
    facts=evidence(data,business,reports["factorial"])
    atomic_json(out/"presentation_evidence.json",facts)
    result={"status":"passed","version":VERSION,"source":source,"months_verified":len(records),
            "raw_files_hashed":2*len(records),"bronze_rows":bronze["rows"],"silver_rows":silver["rows"],
            "quarantine_rows":q["quarantine_rows"],"bicycle_trips":gold["represented_trips"],
            "gold_fact_rows":gold["fact_rows"],"downstream_delta_snapshots":len(receipts),
            "olap_queries":reports["olap"]["queries_verified"],"station_events":reports["stations"]["events"],
            "dashboard_cube_rows":len(rows),"weekly_behavior_rows":len(data["weekly_behavior"]),
            "dashboard_sha256":dashboard["html_sha256"],
            "presentation_evidence":"artifacts/v2/presentation_evidence.json",
            "limitations":["Rechecks raw hashes, receipts, snapshot identities and versions and embedded aggregates; not a full pipeline replay.",
                           "Does not hash each active Delta parquet file or certify restore.",
                           "Browser smoke test of current HTML and backup/restore are separate.",
                           "Rubric coverage and academic deliverables require manual review."]}
    atomic_json(out/"final_audit.json",result)
    print(json.dumps(result,indent=2,allow_nan=False),flush=True)
    print("=== BEHAVIOR PRESENTATION EVIDENCE ===",flush=True)
    for a in facts["customer_comparisons"]:
        print(json.dumps({"year":a["year"],"customer":a["customer"],"peak_month":a["peak_month_daily_rate"],
                          "weekly_peak_slots":a["weekly_peak_slots"][:2]},allow_nan=False),flush=True)
    print(json.dumps({"mca_top_categories":facts["mca_top_categories"],
                      "mfa_group_contributions":facts["mfa_group_contributions"]},indent=2,allow_nan=False),flush=True)


def main():
    require(os.environ.get("VELOSIPED_NATIVE_SILVER")=="1" and os.environ.get("VELOSIPED_NATIVE_GOLD")=="1",
            "Use both Compose files")
    spark=create_spark()
    try:
        run(spark,ROOT)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
