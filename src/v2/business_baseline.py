"""Read-only business analysis of the certified Silver bicycle population."""
import argparse
import calendar
import json
import os
from collections import Counter, defaultdict
from datetime import date, timedelta
from decimal import Decimal
from math import isfinite

from src.v2.bronze import atomic_json, create_spark
from src.v2.preflight import CONFIG, ROOT

GROUPS = ("all", "member", "casual")
VEHICLES = ("classic_bike", "electric_bike")
VERSION = "business_baseline_v1"


def dates_of(year):
    first = date(year, 1, 1)
    return [first + timedelta(days=i) for i in range(366 if calendar.isleap(year) else 365)]


def ratio(n, d):
    return n / d if d else None


def summarize_activity(rows, year):
    """Aggregate a bounded daily/hour/customer/vehicle cube, never raw trips."""
    daily, hourly, monthly = Counter(), Counter(), Counter()
    electric, by_type, stats = Counter(), Counter(), Counter()
    all_days = dates_of(year)
    allowed = set(all_days)
    for row in rows:
        d = date.fromisoformat(str(row["start_date"]))
        c, v, h, n = (row[k] for k in ("customer_type", "vehicle_type", "start_hour", "trips"))
        if d not in allowed or c not in GROUPS[1:] or v not in VEHICLES or not 0 <= h <= 23 or n <= 0:
            raise ValueError("Unexpected cube row")
        day_type = "weekend" if d.weekday() >= 5 else "weekday"
        for group in ("all", c):
            daily[(d, group)] += n
            hourly[(group, day_type, h)] += n
            monthly[(d.month, group)] += n
            by_type[(group, day_type)] += n
            stats[(group, "trips")] += n
            if v == "electric_bike":
                electric[(d.month, group)] += n
                stats[(group, "electric_trips")] += n
    day_counts = Counter("weekend" if d.weekday() >= 5 else "weekday" for d in all_days)
    result = {"year": year, "annual": [], "monthly": [], "daily": [], "hourly": [], "day_type": []}
    for group in GROUPS:
        total = stats[(group, "trips")]
        electric_total = stats[(group, "electric_trips")]
        observed_days = sum(daily[(d, group)] > 0 for d in all_days)
        result["annual"].append({"group": group, "trips": total, "calendar_days": len(all_days),
                                 "days_with_trips": observed_days, "trips_per_day": ratio(total, len(all_days)),
                                 "electric_trips": electric_total, "electric_share": ratio(electric_total, total)})
        for month in range(1, 13):
            days = calendar.monthrange(year, month)[1]
            n = monthly[(month, group)]
            e = electric[(month, group)]
            rate = ratio(n, days)
            result["monthly"].append({"month": f"{year}{month:02d}", "group": group,
                                      "trips": n, "calendar_days": days,
                                      "days_with_trips": sum(daily[(d, group)] > 0 for d in all_days if d.month == month),
                                      "trips_per_day": rate, "electric_trips": e,
                                      "electric_share": ratio(e, n),
                                      "seasonal_index": ratio(rate, ratio(total, len(all_days)))})
        for d in all_days:
            result["daily"].append({"date": d.isoformat(), "group": group, "trips": daily[(d, group)]})
        for kind in ("weekday", "weekend"):
            n = by_type[(group, kind)]
            result["day_type"].append({"group": group, "day_type": kind, "trips": n,
                                       "calendar_days": day_counts[kind],
                                       "trips_per_day": ratio(n, day_counts[kind]),
                                       "share_of_group": ratio(n, total)})
            for h in range(24):
                count = hourly[(group, kind, h)]
                result["hourly"].append({"group": group, "day_type": kind, "hour": h,
                                         "trips": count, "share_within_day_type": ratio(count, n),
                                         "trips_per_day": ratio(count, day_counts[kind])})
    if sum(r["trips"] for r in result["annual"] if r["group"] != "all") != stats[("all", "trips")]:
        raise ValueError("Customer groups failed reconciliation")
    return result


def season_key(month):
    y, m = int(month[:4]), int(month[4:])
    if m in (12, 1, 2):
        return ("winter", y + (m == 12))
    return ("spring" if m <= 5 else "summer" if m <= 8 else "autumn", y)


def compare_years(results, report):
    years = sorted(r["year"] for r in results)
    if len(years) != 2 or years[1] != years[0] + 1 or len(results) != 2:
        raise ValueError("Expected two consecutive annual results")
    expected = report["quality"]["eligible_bicycle_kpi"]
    for r in results:
        if r["source"] != snapshot_ref(report):
            raise ValueError("Stale or mismatched annual source")
        for group in GROUPS:
            annual = next(a for a in r["annual"] if a["group"] == group)
            if sum(m["trips"] for m in r["monthly"] if m["group"] == group) != annual["trips"]:
                raise ValueError("Monthly reconciliation failed")
            if sum(d["trips"] for d in r["daily"] if d["group"] == group) != annual["trips"]:
                raise ValueError("Daily reconciliation failed")
            if sum(h["trips"] for h in r["hourly"] if h["group"] == group) != annual["trips"]:
                raise ValueError("Hourly reconciliation failed")
    if sum(a["trips"] for r in results for a in r["annual"] if a["group"] == "all") != expected:
        raise ValueError("Two-year bicycle total differs from certified Silver")
    months = [m for r in results for m in r["monthly"]]
    groups = defaultdict(list)
    for row in months:
        groups[(*season_key(row["month"]), row["group"])].append(row)
    seasons = []
    for (season, year, group), items in sorted(groups.items()):
        n = sum(m["trips"] for m in items)
        days = sum(m["calendar_days"] for m in items)
        seasons.append({"season": season, "season_year": year, "group": group,
                        "months": sorted(m["month"] for m in items), "complete": len(items) == 3,
                        "trips": n, "calendar_days": days, "trips_per_day": ratio(n, days)})
    a, b = sorted(results, key=lambda r: r["year"])
    comparisons = []
    for group in GROUPS:
        for period in ["annual"] + [f"{m:02d}" for m in range(1, 13)]:
            if period == "annual":
                old, new = (next(x for x in r["annual"] if x["group"] == group) for r in (a, b))
            else:
                old, new = (next(x for x in r["monthly"] if x["group"] == group
                                 and x["month"].endswith(period)) for r in (a, b))
            base, current = old["trips_per_day"], new["trips_per_day"]
            change = ratio(current, base)
            comparisons.append({"group": group, "period": period, "base_year": years[0],
                                "current_year": years[1], "base_trips": old["trips"], "current_trips": new["trips"],
                                "base_trips_per_day": base, "current_trips_per_day": current,
                                "change_pct_daily_rate": (change - 1) * 100 if change is not None else None})
    return {"status": "passed", "analysis_version": VERSION, "source": snapshot_ref(report),
            "eligible_bicycle_trips": expected, "years": results, "seasons": seasons, "yoy": comparisons,
            "limitations": ["Trips, not unique customers.",
                            "Calendar-day denominators, including zero observed trips; external completeness unverified.",
                            "Weekdays are Monday-Friday, not adjusted for holidays.",
                            "Partial meteorological winters explicitly flagged; no full winter comparison if incomplete.",
                            "Duration uses local civil timestamps, regular positive values <=1440 minutes.",
                            "Endpoint separation is not actual traveled distance.",
                            "No causal, revenue, retention or individual conversion claims."]}


def snapshot_ref(report):
    if report["status"] != "passed" or report["storage_backend"] != "docker_named_volume":
        raise ValueError("Expected certified native Silver")
    if report["rows"] != report["unique_ids"] or report["missing_ids"]:
        raise ValueError("Silver identifier contract failed")
    if report["silver_path"] not in ("data/v2/lakehouse/silver/trips_base",
                                     "data/v2/lakehouse/silver/trips_base_recovery"):
        raise ValueError("Unexpected Silver path")
    return {k: report[k] for k in ("silver_table_id", "silver_version", "silver_path",
                                    "storage_backend", "rule_version", "bronze_table_id", "bronze_version")}


def json_profile_values(value):
    """Convert Spark decimal metrics at the export boundary, preserving exact counts."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Non-finite decimal metric")
        value = float(value)
    if isinstance(value, float) and not isfinite(value):
        raise ValueError("Non-finite numeric metric")
    if isinstance(value, dict):
        return {k: json_profile_values(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_profile_values(v) for v in value]
    return value


def annual_profile(df):
    from pyspark.sql import functions as F
    duration = F.when(F.col("duration_regular"), F.col("duration_minutes"))
    distance = F.col("endpoint_distance_km")
    # Grouping sets: exact denominators, approximate percentiles, no raw rows collected.
    grouped = df.rollup("customer_type").agg(
        F.count("*").alias("trips"),
        F.count(duration).alias("duration_valid_n"),
        F.avg(duration).alias("duration_mean_minutes"),
        F.percentile_approx(duration, [0.25, 0.5, 0.75, 0.9], 10000).alias("duration_p25_p50_p75_p90"),
        F.count(F.when(duration > 30, 1)).alias("duration_over_30_n"),
        F.count(F.when(duration > 45, 1)).alias("duration_over_45_n"),
        F.count(distance).alias("distance_valid_n"),
        F.percentile_approx(distance, [0.25, 0.5, 0.75, 0.9], 10000).alias("distance_p25_p50_p75_p90"),
        F.count(F.when(F.col("has_quality_issue"), 1)).alias("quality_issue_n"),
        F.count(F.when(~F.col("dq05_missing_start_station") & ~F.col("dq06_missing_end_station"), 1))
         .alias("both_stations_n"))
    result = []
    for row in grouped.collect():
        r = row.asDict()
        r["group"] = r.pop("customer_type") or "all"
        r["duration_over_30_share"] = ratio(r["duration_over_30_n"], r["duration_valid_n"])
        r["duration_over_45_share"] = ratio(r["duration_over_45_n"], r["duration_valid_n"])
        r["duration_coverage"] = ratio(r["duration_valid_n"], r["trips"])
        r["distance_coverage"] = ratio(r["distance_valid_n"], r["trips"])
        result.append(json_profile_values(r))
    return sorted(result, key=lambda r: r["group"])


def run_year(spark, report, year, root):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    source = snapshot_ref(report)
    path = root / source["silver_path"]
    if os.environ.get("VELOSIPED_NATIVE_SILVER") != "1" or not (path.parent / ".native_migration.json").is_file():
        raise ValueError("Use both Compose files with initialized native volume")
    table = DeltaTable.forPath(spark, str(path))
    def verify_snapshot():
        if table.detail().first()["id"] != source["silver_table_id"] or table.history(1).first()["version"] != source["silver_version"]:
            raise ValueError("Silver snapshot differs from certified report")
    verify_snapshot()
    df = (spark.read.format("delta").option("versionAsOf", source["silver_version"]).load(str(path))
          .filter(F.col("eligible_bicycle_kpi") & (F.col("start_year") == year)))
    # Source month may differ from start month; filter by actual year.
    cube = df.groupBy("start_date", "customer_type", "vehicle_type", "start_hour").agg(F.count("*").alias("trips"))
    rows = cube.collect()
    result = summarize_activity((r.asDict() for r in rows), year)
    print(f"[OK] {year}: {len(rows)} aggregate cells", flush=True)
    result["profiles"] = annual_profile(df)
    result["source"] = source
    result["analysis_version"] = VERSION
    for a in result["annual"]:
        p = next(p for p in result["profiles"] if p["group"] == a["group"])
        if p["trips"] != a["trips"]:
            raise ValueError("Profile counts differ from activity cube")
    verify_snapshot()
    atomic_json(root / f"artifacts/v2/business_{year}.json", result)
    print(json.dumps({"year": year, "annual": result["annual"], "profiles": result["profiles"]}, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--year", type=int)
    mode.add_argument("--finalize", action="store_true")
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text())
    report = json.loads((ROOT / "artifacts/v2/silver_report.json").read_text())
    years = config["target_years"]
    if args.finalize:
        results = [json.loads((ROOT / f"artifacts/v2/business_{y}.json").read_text()) for y in years]
        if any(r.get("analysis_version") != VERSION for r in results) or sorted(r["year"] for r in results) != sorted(years):
            raise ValueError("Unexpected annual artifact versions or scope")
        result = compare_years(results, report)
        atomic_json(ROOT / "artifacts/v2/business_report.json", result)
        print(json.dumps({"status": result["status"], "eligible_bicycle_trips": result["eligible_bicycle_trips"],
                          "annual": [{"year": r["year"], "groups": r["annual"], "profiles": r["profiles"],
                                      "day_type": r["day_type"]} for r in results],
                          "yoy": [r for r in result["yoy"] if r["period"] == "annual"],
                          "seasons": [r for r in result["seasons"] if r["group"] == "all"]}, indent=2), flush=True)
    else:
        if args.year not in years:
            raise ValueError("Year outside configured scope")
        spark = create_spark()
        try:
            spark.conf.set("spark.sql.shuffle.partitions", "64")
            run_year(spark, report, args.year, ROOT)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
