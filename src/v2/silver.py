"""Silver base: preserve non-conflicting trips, derive typed features and quality flags."""
import argparse
import json
import os
from collections import Counter

from src.v2.bronze import create_spark, atomic_json
from src.v2.bronze_resume import table_state
from src.v2.preflight import CONFIG, ROOT, months_for

VERSION = "silver_base_v1"
FLAGS = ("dq02_invalid_timestamp", "dq03_nonpositive_duration", "dq04_long_duration",
         "dq05_missing_start_station", "dq06_missing_end_station",
         "dq07_invalid_start_coords", "dq08_invalid_end_coords", "dq10_unknown_category")


def expected_counts(report):
    if report["status"] not in ("passed", "passed_with_quarantine"):
        raise ValueError("Bronze is not certified")
    removed = report["id_conflicts"]["quarantine_by_source_month"]
    counts = {m["month"]: m["rows"] - removed.get(m["month"], 0) for m in report["monthly"]}
    if (len(counts) != len(report["months"]) or set(counts) != set(report["months"])
            or any(v < 0 for v in counts.values()) or set(removed) - set(counts)
            or sum(removed.values()) != report["id_conflicts"]["quarantine_rows"]
            or sum(counts.values()) != report["id_conflicts"]["silver_candidate_rows"]
            or sum(counts.values()) + sum(removed.values()) != report["rows"]):
        raise ValueError("Bronze/quarantine reconciliation mismatch")
    return counts


def validate_counts(actual, expected):
    if actual != expected:
        raise ValueError(f"Silver monthly counts mismatch: {actual} vs {expected}")


def transform(df, config):
    from pyspark.sql import functions as F
    df = (df.withColumn("id_normalized", F.trim("ride_id"))
          .withColumn("start_ts", F.expr("try_cast(started_at as timestamp_ntz)"))
          .withColumn("end_ts", F.expr("try_cast(ended_at as timestamp_ntz)"))
          .withColumn("start_date", F.to_date("start_ts"))
          .withColumn("start_month", F.date_format("start_ts", "yyyyMM"))
          .withColumn("start_year", F.year("start_ts"))
          .withColumn("start_hour", F.hour("start_ts"))
          .withColumn("weekday_iso", ((F.dayofweek("start_ts") + 5) % 7 + 1).cast("int"))
          .withColumn("is_weekend", F.col("weekday_iso").isin(6, 7))
          .withColumn("duration_minutes", F.expr(
              "timestampdiff(MICROSECOND, start_ts, end_ts) / 60000000.0"))
          .withColumn("customer_type", F.trim("member_casual"))
          .withColumn("vehicle_type", F.trim("rideable_type"))
          .withColumn("is_bicycle", F.coalesce(F.col("vehicle_type").isin(*config["bike_types"]), F.lit(False)))
          .withColumn("is_scooter", F.coalesce(F.col("vehicle_type") == "electric_scooter", F.lit(False))))
    m = F.month("start_ts")
    df = (df.withColumn("season", F.when(m.isin(12, 1, 2), "winter")
                        .when(m.isin(3, 4, 5), "spring").when(m.isin(6, 7, 8), "summer")
                        .when(m.isin(9, 10, 11), "autumn"))
          .withColumn("season_year", F.when(m == 12, F.col("start_year") + 1)
                      .otherwise(F.col("start_year")))
          .withColumn("source_month_mismatch", F.coalesce(F.col("start_month") != F.col("source_month"), F.lit(False)))
          .withColumn("in_analysis_scope", F.coalesce(F.col("start_year").isin(*config["target_years"]), F.lit(False))))
    for c in ("start_lat", "start_lng", "end_lat", "end_lng"):
        df = df.withColumn(c + "_num", F.expr(f"try_cast({c} as double)"))
    def valid_coord(lat, lng):
        return F.coalesce((~F.isnan(lat)) & (~F.isnan(lng))
                          & F.col(lat).between(-90, 90) & F.col(lng).between(-180, 180), F.lit(False))
    def absent(c):
        return F.col(c).isNull() | (F.trim(c) == "")
    valid_start = valid_coord("start_lat_num", "start_lng_num")
    valid_end = valid_coord("end_lat_num", "end_lng_num")
    df = (df.withColumn(FLAGS[0], F.col("start_ts").isNull() | F.col("end_ts").isNull())
          .withColumn(FLAGS[1], F.coalesce(F.col("duration_minutes") <= 0, F.lit(False)))
          .withColumn(FLAGS[2], F.coalesce(F.col("duration_minutes") > 1440, F.lit(False)))
          .withColumn(FLAGS[3], absent("start_station_id"))
          .withColumn(FLAGS[4], absent("end_station_id"))
          .withColumn(FLAGS[5], ~valid_start)
          .withColumn(FLAGS[6], ~valid_end)
          .withColumn(FLAGS[7], ~(F.coalesce(F.col("customer_type").isin(*config["customer_types"]), F.lit(False))
                                & (F.col("is_bicycle") | F.col("is_scooter")))))
    a = (F.pow(F.sin(F.radians(F.col("end_lat_num") - F.col("start_lat_num")) / 2), 2)
         + F.cos(F.radians("start_lat_num")) * F.cos(F.radians("end_lat_num"))
         * F.pow(F.sin(F.radians(F.col("end_lng_num") - F.col("start_lng_num")) / 2), 2))
    distance = 6371.0088 * 2 * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))))
    any_flag = F.lit(False)
    for flag in FLAGS:
        any_flag = any_flag | F.col(flag)
    return (df.withColumn("endpoint_distance_km", F.when(valid_start & valid_end, distance))
            .withColumn("duration_regular", F.coalesce(F.col("duration_minutes").between(0, 1440)
                        & (F.col("duration_minutes") > 0), F.lit(False)))
            .withColumn("has_quality_issue", any_flag)
            .withColumn("eligible_bicycle_kpi", F.col("is_bicycle") & F.col("in_analysis_scope")
                        & ~F.col(FLAGS[7]) & F.col("start_ts").isNotNull())
            .withColumn("silver_rule_version", F.lit(VERSION)))


def month_counts(df):
    return {r.source_month: r["count"] for r in df.groupBy("source_month").count().collect()}


def load_inputs(spark, config, root):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    report = json.loads((root / "artifacts/v2/bronze_report.json").read_text())
    expected = expected_counts(report)
    if report["months"] != months_for(config["target_years"]):
        raise ValueError("Unexpected certified scope")
    bronze_path = root / "data/v2/lakehouse/bronze/trips_raw"
    state = table_state(spark, bronze_path)
    if state["table_id"] != report["delta_table_id"] or state["version"] != report["delta_version"]:
        raise ValueError("Bronze changed since certification")
    bronze = spark.read.format("delta").option("versionAsOf", state["version"]).load(str(bronze_path))
    qpath = root / "data/v2/lakehouse/silver/quarantine_ride_id_conflicts"
    qversion = report["id_conflicts"]["quarantine_delta_version"]
    if DeltaTable.forPath(spark, str(qpath)).history(1).first()["version"] != qversion:
        raise ValueError("Quarantine changed since certification")
    q = spark.read.format("delta").option("versionAsOf", qversion).load(str(qpath))
    if q.count() != report["id_conflicts"]["quarantine_rows"] or q.filter(
            ~F.col("bronze_table_id").eqNullSafe(F.lit(state["table_id"]))
            | ~F.col("bronze_version").eqNullSafe(F.lit(state["version"]))).limit(1).count():
        raise ValueError("Quarantine provenance mismatch")
    keys = q.select("id_normalized").distinct()
    if keys.count() != report["id_conflicts"]["repeated_ids"]:
        raise ValueError("Quarantine key count mismatch")
    return bronze, keys, expected, state


def select_months(expected, year=None, months=None):
    if months is not None:
        if not months or len(months) > 3 or len(set(months)) != len(months):
            raise ValueError("Choose one to three distinct source months")
        if not set(months).issubset(expected):
            raise ValueError("Month outside certified scope")
        return {m: expected[m] for m in sorted(months)}
    selected = {m: n for m, n in expected.items() if m.startswith(str(year))}
    if not selected:
        raise ValueError("Year outside configured scope")
    return selected


def choose_output(primary_exists, primary_delta, recovery_exists, recovery_delta):
    """Never overwrite or remove files left by an uncommitted initial write."""
    if primary_delta and recovery_delta:
        raise ValueError("Two valid Silver tables exist; review before continuing")
    if recovery_delta:
        return "trips_base_recovery"
    if primary_delta or not primary_exists:
        if recovery_exists:
            raise ValueError("Incomplete recovery path exists; inspect before continuing")
        return "trips_base"
    if recovery_exists:
        raise ValueError("Both Silver paths are incomplete; inspect before continuing")
    return "trips_base_recovery"


def run(spark, config, root, year=None, months=None):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    base = root / "data/v2/lakehouse/silver"
    native = os.environ.get("VELOSIPED_NATIVE_SILVER") == "1"
    if native and not (base / ".native_migration.json").is_file():
        raise ValueError("Native Silver volume not initialized; run silver_native first")
    bronze, keys, expected, state = load_inputs(spark, config, root)
    primary, recovery = base / "trips_base", base / "trips_base_recovery"
    path = base / choose_output(primary.exists(), DeltaTable.isDeltaTable(spark, str(primary)),
                                recovery.exists(), DeltaTable.isDeltaTable(spark, str(recovery)))
    path.parent.mkdir(parents=True, exist_ok=True)
    exists = DeltaTable.isDeltaTable(spark, str(path))
    print(f"[INFO] Silver output: {path}; committed={exists}", flush=True)
    if year is not None or months is not None:
        selected = select_months(expected, year, months)
        existing = month_counts(spark.read.format("delta").load(str(path))) if exists else {}
        if set(existing) - set(expected) or any(existing[m] != expected[m] for m in existing):
            raise ValueError("Existing Silver partition counts differ")
        pending = sorted(set(selected) - set(existing))
        if pending:
            print(f"[INFO] Pending source months: {pending}", flush=True)
            clean = (bronze.filter(F.col("source_month").isin(*pending))
                     .withColumn("id_normalized", F.trim("ride_id"))
                     .join(F.broadcast(keys), "id_normalized", "left_anti"))
            data = (transform(clean, config)
                    .withColumn("bronze_table_id", F.lit(state["table_id"]))
                    .withColumn("bronze_version", F.lit(state["version"]).cast("long")))
            data.write.format("delta").partitionBy("source_month").mode(
                "append" if exists else "errorifexists").save(str(path))
        else:
            print("[RESUME] All requested partitions already committed", flush=True)
        actual = month_counts(spark.read.format("delta").load(str(path)).filter(F.col("source_month").isin(*selected)))
        validate_counts(actual, selected)
        print(json.dumps({"status": "batch_prepared", "source_year": year,
                          "rows": sum(actual.values()), "months": actual,
                          "silver_path": str(path.relative_to(root))}, indent=2), flush=True)
        return
    if not exists:
        raise ValueError("Prepare both years first")
    table = DeltaTable.forPath(spark, str(path))
    version = table.history(1).first()["version"]
    silver = spark.read.format("delta").option("versionAsOf", version).load(str(path))
    validate_counts(month_counts(silver), expected)
    if silver.filter(~F.col("bronze_table_id").eqNullSafe(F.lit(state["table_id"]))
                     | ~F.col("bronze_version").eqNullSafe(F.lit(state["version"]))
                     | ~F.col("silver_rule_version").eqNullSafe(F.lit(VERSION))).limit(1).count():
        raise ValueError("Silver source or rules version mismatch")
    if silver.join(F.broadcast(keys), "id_normalized", "inner").limit(1).count():
        raise ValueError("Quarantined identifier found in Silver")
    ids = silver.agg(F.count("*").alias("rows"), F.countDistinct("id_normalized").alias("unique_ids"),
                     F.count(F.when(F.col("id_normalized").isNull() | (F.col("id_normalized") == ""), 1))
                     .alias("missing_ids")).first().asDict()
    if ids["rows"] != sum(expected.values()) or ids["rows"] != ids["unique_ids"] or ids["missing_ids"]:
        raise ValueError(f"Silver ID reconciliation failed: {ids}")
    fields = list(FLAGS) + ["has_quality_issue", "eligible_bicycle_kpi", "is_bicycle", "is_scooter",
                            "duration_regular", "source_month_mismatch", "in_analysis_scope"]
    quality = silver.agg(*[F.count(F.when(F.col(c), 1)).alias(c) for c in fields]).first().asDict()
    if quality[FLAGS[7]]:
        raise ValueError("Unknown categories require review before publication")
    summary = {"status": "passed", "rule_version": VERSION, **ids,
               "bronze_version": state["version"], "bronze_table_id": state["table_id"],
               "silver_version": version, "silver_table_id": table.detail().first()["id"],
               "silver_path": str(path.relative_to(root)),
               "storage_backend": "docker_named_volume" if native else "host_bind_mount",
               "monthly": expected, "quality": quality, "quarantine_rows": bronze_count_excluded(root),
               "segmentation_rule_dq09": "pending_enrichment",
               "duration_basis": "local civil time; DST ambiguity not resolved",
               "distance_basis": "Haversine endpoint separation, not route length"}
    if table.history(1).first()["version"] != version:
        raise ValueError("Concurrent Silver modification")
    atomic_json(root / "artifacts/v2/silver_report.json", summary)
    print(json.dumps(summary, indent=2), flush=True)


def bronze_count_excluded(root):
    return json.loads((root / "artifacts/v2/bronze_report.json").read_text())["id_conflicts"]["quarantine_rows"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--year", type=int)
    scope.add_argument("--months", nargs="+", metavar="YYYYMM")
    scope.add_argument("--finalize", action="store_true")
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text())
    spark = create_spark()
    try:
        spark.conf.set("spark.sql.shuffle.partitions", "128" if args.finalize else "32")
        spark.conf.set("spark.sql.files.maxPartitionBytes", str(32 * 1024 * 1024))
        run(spark, config, ROOT, args.year, args.months)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
