"""Durable month receipts; final global audit in a fresh Spark process."""
import json
from collections import Counter


def table_state(spark, destination):
    from delta.tables import DeltaTable
    table = DeltaTable.forPath(spark, str(destination))
    detail = table.detail().first().asDict()
    history = [r.asDict(recursive=True) for r in
               table.history().select("version", "operation", "operationParameters").collect()]
    if not history or detail["partitionColumns"] != ["source_month"]:
        raise ValueError("Unexpected Delta table history or partitions")
    return {"table_id": detail["id"], "version": max(r["version"] for r in history),
            "history": history, "bytes": detail["sizeInBytes"], "files": detail["numFiles"]}


def append_only_since(state, version):
    if type(version) is not int or not 0 <= version <= state["version"]:
        return False
    history = [r for r in state["history"] if r["version"] > version]
    if sorted(r["version"] for r in history) != list(range(version + 1, state["version"] + 1)):
        return False
    return all(r["operation"] == "WRITE"
               and (r["operationParameters"] or {}).get("mode", "").lower() == "append"
               for r in history)


def receipt_path(out, month):
    return out / "bronze_receipts" / f"{month}.json"


def validate_receipt(receipt, record, state):
    from src.v2.bronze import validate_stats
    if (receipt["format_version"] != 1 or receipt["table_id"] != state["table_id"]
            or receipt["source_sha256"] != record["csv_sha256"]
            or receipt["stats"]["month"] != record["month"]
            or receipt["stats"]["source_sha256"] != record["csv_sha256"]
            or not append_only_since(state, receipt["version"])):
        raise ValueError("Receipt does not certify this source and Delta history")
    validate_stats(receipt["stats"], record)


def load_receipt(out, record, state):
    path = receipt_path(out, record["month"])
    if not path.is_file():
        return None
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
        validate_receipt(receipt, record, state)
        return receipt
    except (ValueError, KeyError, TypeError):
        return None  # Revalidate original fields, never trust a stale receipt.


def save_receipt(out, record, stats, state):
    from src.v2.bronze import atomic_json
    receipt = {"format_version": 1, "table_id": state["table_id"],
               "version": state["version"], "source_sha256": record["csv_sha256"],
               "stats": stats}
    validate_receipt(receipt, record, state)
    atomic_json(receipt_path(out, record["month"]), receipt)


def finalize(spark, config, root):
    from pyspark.sql import functions as F
    from src.v2.bronze import (load_manifest, verify_source, atomic_json,
                               category_counts, coverage_complete)
    from src.v2.calendar_audit import audit_calendar
    from src.v2.id_conflicts import audit_and_quarantine
    raw = root / "data/v2/raw"
    out = root / "artifacts/v2"
    destination = root / "data/v2/lakehouse/bronze/trips_raw"
    records = load_manifest(config, raw)
    state = table_state(spark, destination)
    reports = []
    for record in records:
        verify_source(raw, record)
        receipt = load_receipt(out, record, state)
        if receipt is None:
            raise ValueError(f"Missing/stale monthly receipt: {record['month']}; rerun --prepare")
        reports.append(receipt["stats"])
    bronze = (spark.read.format("delta").option("versionAsOf", state["version"])
              .load(str(destination)))
    # A receipt proves full row equality at its snapshot. Append-only history
    # and unchanged per-month counts prove no subsequent change to that month.
    actual = {r.source_month: r["count"] for r in bronze.groupBy("source_month").count().collect()}
    expected = {r["month"]: r["rows"] for r in records}
    if actual != expected:
        raise ValueError(f"Unexpected partition counts: {actual}")
    provenance = {(r.source_month, r.source_file, r.source_sha256): r["count"]
                  for r in bronze.groupBy("source_month", "source_file", "source_sha256").count().collect()}
    expected_provenance = {(r["month"], f"{r['month']}-divvy-tripdata.csv", r["csv_sha256"]): r["rows"]
                           for r in records}
    if provenance != expected_provenance:
        raise ValueError("Bronze provenance mismatch")
    print("[OK] 24 receipts, hashes, monthly counts and provenance verified", flush=True)
    ids = bronze.agg(F.count("*").alias("rows"),
                     F.countDistinct(F.trim("ride_id")).alias("unique_ids"),
                     F.count(F.when(F.col("ride_id").isNull() | (F.trim("ride_id") == ""), 1))
                     .alias("missing_ids")).first().asDict()
    if ids["rows"] != sum(expected.values()) or ids["missing_ids"] or ids["unique_ids"] > ids["rows"]:
        raise ValueError(f"Global identifier reconciliation failed: {ids}")
    conflicts = audit_and_quarantine(spark, bronze, config["expected_columns"], ids,
                                     root / "data/v2/lakehouse/silver/quarantine_ride_id_conflicts",
                                     state)
    print(f"[OK] Global ID audit: {ids['unique_ids']} distinct; "
          f"{conflicts['quarantine_rows']} rows quarantined", flush=True)
    customers, bikes = Counter(), Counter()
    for record in records:
        customers.update(record["customer_counts"])
        bikes.update(record["bike_counts"])
    customer_counts = category_counts(bronze, "member_casual")
    bike_counts = category_counts(bronze, "rideable_type")
    if customer_counts != dict(customers) or bike_counts != dict(bikes):
        raise ValueError("Global category reconciliation failed")
    months = list(expected)
    calendar_report = audit_calendar(bronze, months)
    if calendar_report["rows"] != ids["rows"]:
        raise ValueError("Calendar reconciliation failed")
    if table_state(spark, destination)["version"] != state["version"]:
        raise ValueError("Concurrent Delta modification detected")
    report = {"status": "passed_with_quarantine" if conflicts["quarantine_rows"] else "passed",
              "scope": "target", "months": months, **ids,
              "bronze_global_ids_unique": ids["rows"] == ids["unique_ids"],
              "id_conflicts": conflicts,
              "duplicate_ids_verified": True, "monthly_receipts_verified": len(reports),
              "delta_table_id": state["table_id"], "delta_version": state["version"],
              "timestamp_coverage_verified": all(coverage_complete(r) for r in reports),
              "invalid_end_total": sum(r["invalid_end"] for r in reports),
              "calendar_audit": calendar_report, "customer_counts": customer_counts,
              "bike_counts": bike_counts, "monthly": reports,
              "table_active_bytes": state["bytes"], "table_active_files": state["files"],
              "spark_version": spark.version}
    atomic_json(out / "bronze_report.json", report)
    print(json.dumps(report, indent=2), flush=True)
    return report
