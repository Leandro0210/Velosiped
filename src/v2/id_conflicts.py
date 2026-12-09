"""Preserve every repeated-ID variant; no arbitrary winner."""
from collections import Counter


def summarize_groups(groups, ids):
    counts = Counter()
    month_pairs = Counter()
    affected = extra = conflicting_ids = identical_ids = 0
    seen = set()
    for row in groups:
        key = row["id_normalized"]
        n, variants = row["rows"], row["variants"]
        if not key or key in seen or not 1 <= variants <= n or n < 2:
            raise ValueError("Invalid duplicate group")
        seen.add(key)
        affected += n
        extra += n - 1
        if variants > 1:
            conflicting_ids += 1
        else:
            identical_ids += 1
        counts[str(variants)] += 1
        month_pairs[",".join(sorted(row["months"]))] += 1
    if ids["missing_ids"] or extra != ids["rows"] - ids["unique_ids"]:
        raise ValueError("Repeated-ID excess does not reconcile")
    clean = ids["rows"] - affected
    if clean < 0 or clean != ids["unique_ids"] - len(seen):
        raise ValueError("Candidate population does not reconcile")
    return {
        "policy": "quarantine_all_rows_of_repeated_ids_v1",
        "repeated_ids": len(seen), "conflicting_ids": conflicting_ids,
        "identical_only_ids": identical_ids, "excess_rows": extra,
        "quarantine_rows": affected, "silver_candidate_rows": clean,
        "ids_by_variant_count": dict(counts),
        "ids_by_source_month_combination": dict(month_pairs),
    }


def audit_and_quarantine(spark, bronze, raw_columns, ids, destination, state):
    from delta.tables import DeltaTable
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    normalized = bronze.withColumn("id_normalized", F.trim("ride_id"))
    # Bound the exceptional population collected to the driver.
    repeated = (normalized.groupBy("id_normalized").count()
                .filter(F.col("count") > 1).limit(10001).collect()
                if ids["rows"] != ids["unique_ids"] else [])
    if len(repeated) > 10000:
        raise ValueError("More than 10,000 repeated IDs; distributed quarantine review required")
    keys = spark.createDataFrame([(r.id_normalized,) for r in repeated], "id_normalized string")
    affected = normalized.join(F.broadcast(keys), "id_normalized", "inner")
    affected = affected.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        groups = (affected.groupBy("id_normalized")
                  .agg(F.count("*").alias("rows"),
                       F.countDistinct(F.struct(*raw_columns)).alias("variants"),
                       F.collect_set("source_month").alias("months")).collect())
        summary = summarize_groups([r.asDict() for r in groups], ids)
        monthly = {r.source_month: r["count"] for r in
                   affected.groupBy("source_month").count().collect()}
        if sum(monthly.values()) != summary["quarantine_rows"]:
            raise ValueError("Quarantine monthly counts mismatch")
        quarantine = (affected.withColumn("quarantine_reason", F.lit("repeated_ride_id"))
                      .withColumn("bronze_table_id", F.lit(state["table_id"]))
                      .withColumn("bronze_version", F.lit(state["version"]).cast("long")))
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            if not DeltaTable.isDeltaTable(spark, str(destination)):
                raise ValueError("Quarantine path is not Delta")
        else:
            quarantine.write.format("delta").mode("errorifexists").save(str(destination))
        stored = spark.read.format("delta").load(str(destination))
        if set(stored.columns) != set(quarantine.columns):
            raise ValueError("Quarantine schema mismatch")
        if stored.count() != summary["quarantine_rows"]:
            raise ValueError("Quarantine count mismatch")
        if quarantine.select(*stored.columns).exceptAll(stored).limit(1).count():
            raise ValueError("Quarantine content mismatch; no overwrite performed")
        summary["quarantine_by_source_month"] = monthly
        summary["quarantine_table"] = "data/v2/lakehouse/silver/quarantine_ride_id_conflicts"
        summary["quarantine_delta_version"] = DeltaTable.forPath(
            spark, str(destination)).history(1).first()["version"]
        return summary
    finally:
        affected.unpersist()
