"""Immutable monthly Bronze partitions with source reconciliation."""
import argparse
import calendar
import json
import os
import tempfile
import time
from collections import Counter
from pathlib import Path

from src.v2.preflight import CONFIG, ROOT, months_for
from src.v2.ingest_batch import validate_month
from src.v2.ingest_month import sha256, require_space
from src.v2.calendar_audit import audit_calendar


def load_manifest(config, raw):
    manifest = json.loads((raw / "manifest.json").read_text(encoding="utf-8"))
    months = months_for(config["target_years"])
    records = manifest["files"]
    if (manifest["status"] != "ingestion_complete" or manifest["months"] != months
            or manifest["months_verified"] != len(months)
            or [r["month"] for r in records] != months):
        raise ValueError("Incomplete or unordered target manifest")
    customers, bikes = Counter(), Counter()
    for record in records:
        validate_month(record, record["month"], config["expected_columns"])
        customers.update(record["customer_counts"])
        bikes.update(record["bike_counts"])
    checks = {"rows": sum(r["rows"] for r in records),
              "zip_bytes": sum(r["zip_bytes"] for r in records),
              "csv_bytes": sum(r["csv_bytes"] for r in records),
              "monthly_trips": {r["month"]: r["rows"] for r in records},
              "customer_counts": dict(customers), "bike_counts": dict(bikes)}
    for key, value in checks.items():
        if manifest[key] != value:
            raise ValueError(f"Global manifest mismatch: {key}")
    return records


def verify_source(raw, record):
    month = record["month"]
    directory = raw / month
    if directory.is_symlink():
        raise ValueError("Refusing symlinked source directory")
    local = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    if {k: v for k, v in record.items() if k != "action"} != local:
        raise ValueError(f"Monthly manifest mismatch: {month}")
    for kind in ("zip", "csv"):
        path = directory / f"{month}-divvy-tripdata.{kind}"
        if (path.is_symlink() or not path.is_file() or
                path.stat().st_size != record[f"{kind}_bytes"] or
                sha256(path) != record[f"{kind}_sha256"]):
            raise ValueError(f"Source size or hash mismatch: {path}")
    return directory / f"{month}-divvy-tripdata.csv"


def create_spark():
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.appName("VelosipedV2Bronze")
               .master("local[2]")
               .config("spark.driver.memory", "3g")
               .config("spark.sql.shuffle.partitions", "32")
               .config("spark.databricks.delta.snapshotPartitions", "4")
               .config("spark.sql.session.timeZone", "America/Chicago")
               .config("spark.sql.csv.parser.columnPruning.enabled", "false")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.ui.enabled", "false"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_source(spark, path, record, columns):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType
    schema = StructType([StructField(c, StringType(), True) for c in record["columns"]])
    return (spark.read.option("header", "true").option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
            .schema(schema).csv(str(path)).select(*columns)
            .withColumn("source_month", F.lit(record["month"]))
            .withColumn("source_file", F.lit(path.name))
            .withColumn("source_sha256", F.lit(record["csv_sha256"])))


def category_counts(df, field):
    from pyspark.sql import functions as F
    value = F.trim(F.col(field))
    return {r.category: r["count"] for r in df.select(
        F.when(value.isNull() | (value == ""), "__missing__")
        .otherwise(value).alias("category")).groupBy("category").count().collect()}


def month_stats(df, month):
    from pyspark.sql import functions as F
    # Source timestamps are local civil time, not explicit UTC offsets.
    start = F.expr("try_cast(started_at as timestamp_ntz)")
    end = F.expr("try_cast(ended_at as timestamp_ntz)")
    same_month = F.date_format(start, "yyyyMM") == month
    row = df.agg(
        F.count("*").alias("rows"),
        F.countDistinct(F.trim("ride_id")).alias("unique_ids"),
        F.count(F.when(F.col("ride_id").isNull() | (F.trim("ride_id") == ""), 1)).alias("missing_ids"),
        F.count(F.when(start.isNull(), 1)).alias("invalid_start"),
        F.count(F.when(end.isNull(), 1)).alias("invalid_end"),
        F.count(F.when(start.isNotNull() & ~same_month, 1)).alias("start_outside_source_month"),
        F.countDistinct(F.when(same_month, F.to_date(start))).alias("observed_start_days"),
        F.min(start).cast("string").alias("min_start"),
        F.max(start).cast("string").alias("max_start"),
    ).first().asDict()
    row["calendar_days"] = calendar.monthrange(int(month[:4]), int(month[4:]))[1]
    row["customer_counts"] = category_counts(df, "member_casual")
    row["bike_counts"] = category_counts(df, "rideable_type")
    return row


def validate_stats(stats, record):
    for key in ("rows", "customer_counts", "bike_counts"):
        if stats[key] != record[key]:
            raise ValueError(f"Bronze mismatch {record['month']}: {key}")
    if stats["missing_ids"] or stats["unique_ids"] != stats["rows"]:
        raise ValueError(f"Missing or duplicate ride IDs: {record['month']}")


def coverage_complete(stats):
    return (stats["invalid_start"] == 0 and stats["start_outside_source_month"] == 0
            and stats["observed_start_days"] == stats["calendar_days"])


def atomic_json(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(report, out, indent=2, allow_nan=False)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def run(spark, config, root, pilot=None, prepare=None):
    from src.v2.bronze_resume import load_receipt, save_receipt, table_state
    from delta.tables import DeltaTable
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    raw = root / "data/v2/raw"
    destination = root / "data/v2/lakehouse/bronze/trips_raw"
    out = root / "artifacts/v2"
    for path in (raw, destination, out):
        if not path.resolve().is_relative_to(root.resolve()) or any(
            p.is_symlink() for p in (path, *path.parents) if p != root and root in p.parents
        ):
            raise ValueError(f"Unsafe V2 path: {path}")
    records = load_manifest(config, raw)
    if pilot:
        records = [r for r in records if r["month"] == pilot]
        if not records:
            raise ValueError("Pilot month outside scope")
    if prepare is not None:
        if not prepare or len(set(prepare)) != len(prepare) or not set(prepare).issubset(
                {r["month"] for r in records}):
            raise ValueError("Invalid preparation scope")
        records = [r for r in records if r["month"] in prepare]
    columns = config["expected_columns"]
    compare_columns = columns + ["source_month", "source_file", "source_sha256"]
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() and not DeltaTable.isDeltaTable(spark, str(destination)):
        raise ValueError("Bronze path exists but is not a Delta table")
    reports = []
    for record in records:
        started = time.monotonic()
        month = record["month"]
        path = verify_source(raw, record)
        if prepare is not None and DeltaTable.isDeltaTable(spark, str(destination)):
            state = table_state(spark, destination)
            receipt = load_receipt(out, record, state)
            if receipt is not None:
                reports.append(receipt["stats"])
                print(f"[RESUME] {month}: verified receipt at version {receipt['version']}", flush=True)
                continue
        require_space(destination.parent, record["csv_bytes"] * 3)
        source = read_source(spark, path, record, columns).persist(StorageLevel.DISK_ONLY)
        try:
            expected = month_stats(source, month)
            validate_stats(expected, record)
            exists = DeltaTable.isDeltaTable(spark, str(destination))
            already = exists and spark.read.format("delta").load(str(destination)).filter(
                F.col("source_month") == month).limit(1).count() > 0
            if not already:
                writer = (source.withColumn("ingested_at", F.current_timestamp())
                          .write.format("delta").partitionBy("source_month"))
                writer.mode("append" if exists else "errorifexists").save(str(destination))
            actual = spark.read.format("delta").load(str(destination)).filter(F.col("source_month") == month)
            observed = month_stats(actual, month)
            validate_stats(observed, record)
            if observed != expected:
                raise ValueError(f"Source/Delta statistics differ: {month}")
            # Equal counts plus empty multiset difference proves raw field preservation.
            if source.select(*compare_columns).exceptAll(actual.select(*compare_columns)).limit(1).count():
                raise ValueError(f"Raw field mismatch: {month}")
            if actual.filter(F.col("ingested_at").isNull()).limit(1).count():
                raise ValueError(f"Missing ingestion timestamp: {month}")
            reports.append({"month": month, **observed, "source_sha256": record["csv_sha256"],
                            "action": "verified_existing" if already else "appended",
                            "elapsed_seconds": round(time.monotonic() - started, 3)})
            if prepare is not None:
                save_receipt(out, record, reports[-1], table_state(spark, destination))
            print(f"[OK] {month}: {observed['rows']} rows; {reports[-1]['elapsed_seconds']}s", flush=True)
        finally:
            source.unpersist(blocking=True)
    if prepare is not None:
        print(json.dumps({"status": "prepared", "months": [r["month"] for r in records],
                          "rows": sum(r["rows"] for r in reports)}, indent=2), flush=True)
        return
    bronze = spark.read.format("delta").load(str(destination))
    scope = [r["month"] for r in records]
    if pilot:
        bronze = bronze.filter(F.col("source_month") == pilot)
    monthly = {r.source_month: r["count"] for r in bronze.groupBy("source_month").count().collect()}
    if monthly != {r["month"]: r["rows"] for r in records}:
        raise ValueError("Bronze scope or monthly count mismatch")
    ids = bronze.agg(F.count("*").alias("rows"),
                     F.countDistinct(F.trim("ride_id")).alias("unique_ids")).first().asDict()
    if ids["rows"] != ids["unique_ids"]:
        raise ValueError(f"Cross-month duplicate identifiers: {ids}")
    detail = DeltaTable.forPath(spark, str(destination)).detail().first().asDict()
    if detail["partitionColumns"] != ["source_month"]:
        raise ValueError("Unexpected Bronze partition contract")
    calendar_report = audit_calendar(bronze, scope)
    if calendar_report["rows"] != ids["rows"]:
        raise ValueError("Calendar audit reconciliation failed")
    report = {"status": "passed", "scope": "pilot" if pilot else "target",
              "months": scope, **ids, "duplicate_ids_verified": True,
              "timestamp_coverage_verified": all(coverage_complete(r) for r in reports),
              "invalid_end_total": sum(r["invalid_end"] for r in reports),
              "calendar_audit": calendar_report,
              "customer_counts": category_counts(bronze, "member_casual"),
              "bike_counts": category_counts(bronze, "rideable_type"),
              "monthly": reports, "table_active_bytes": detail["sizeInBytes"],
              "table_active_files": detail["numFiles"], "spark_version": spark.version}
    atomic_json(out / (f"bronze_pilot_{pilot}.json" if pilot else "bronze_report.json"), report)
    print(json.dumps(report, indent=2), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--pilot", metavar="YYYYMM")
    scope.add_argument("--full", action="store_true")
    scope.add_argument("--prepare", nargs="+", metavar="YYYYMM")
    scope.add_argument("--finalize", action="store_true")
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    spark = create_spark()
    try:
        if args.finalize:
            from src.v2.bronze_resume import finalize
            spark.conf.set("spark.sql.shuffle.partitions", "128")
            finalize(spark, config, ROOT)
        else:
            run(spark, config, ROOT, args.pilot, args.prepare)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
