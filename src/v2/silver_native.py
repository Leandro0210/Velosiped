"""Migrate certified/committed Silver tables to native persistent Docker storage."""
import json
import os
import shutil
import tempfile
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

from src.v2.bronze import create_spark, atomic_json
from src.v2.ingest_month import sha256
from src.v2.preflight import ROOT
from src.v2.silver import expected_counts, month_counts

TABLE_NAMES = ("quarantine_ride_id_conflicts", "trips_base", "trips_base_recovery")
MIN_FREE_BYTES = 5 * 1024**3


def relative_active_file(uri, source):
    parsed = urlparse(uri)
    if parsed.scheme != "file" or parsed.netloc not in ("", "localhost"):
        raise ValueError(f"Unexpected Delta file URI: {uri}")
    # url2pathname handles Windows drive letters and POSIX paths, decoding once.
    path = Path(url2pathname(parsed.path))
    relative = path.relative_to(source)
    if ".." in relative.parts or path.is_symlink() or not path.is_file():
        raise ValueError(f"Unsafe or missing active file: {uri}")
    return relative


def copy_verified(source, target):
    if source.is_symlink() or not source.is_file():
        raise ValueError(f"Not a regular source file: {source}")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)
    if source.stat().st_size != target.stat().st_size or sha256(source) != sha256(target):
        raise ValueError(f"Copy checksum mismatch: {source}")


def describe(spark, path):
    from delta.tables import DeltaTable
    table = DeltaTable.forPath(spark, str(path))
    version = table.history(1).first()["version"]
    identity = table.detail().first()["id"]
    history = table.history().select("version", "operation", "operationParameters").collect()
    if sorted(r.version for r in history) != list(range(version + 1)):
        raise ValueError("Incomplete source transaction history")
    if any(r.version > 0 and (r.operation != "WRITE" or
           (r.operationParameters or {}).get("mode", "").lower() != "append") for r in history):
        raise ValueError("Migration supports append-only tables")
    df = spark.read.format("delta").option("versionAsOf", version).load(str(path))
    return {"id": identity, "version": version, "months": month_counts(df)}, df


def migrate_table(spark, source, target, info, df):
    # Only committed active data files; aborted Parquet writes are not copied.
    relative_files = sorted({relative_active_file(uri, source) for uri in df.inputFiles()})
    if not relative_files and sum(info["months"].values()):
        raise ValueError("Missing active files")
    log = source / "_delta_log"
    logs = [p.relative_to(source) for p in log.rglob("*") if p.is_file()]
    files = sorted(set(relative_files + logs))
    if target.exists():
        actual, _ = describe(spark, target)
        if actual != info:
            raise ValueError(f"Destination already exists with different snapshot: {target}")
        for relative in files:
            if sha256(source / relative) != sha256(target / relative):
                raise ValueError(f"Existing copy differs: {relative}")
        return len(files)
    stage = Path(tempfile.mkdtemp(prefix=".migration-", dir=target.parent))
    for relative in files:
        copy_verified(source / relative, stage / relative)
    actual, _ = describe(spark, stage)
    if actual != info:
        raise ValueError("Migrated snapshot does not reconcile")
    os.rename(stage, target)
    return len(files)


def run(spark, source, target, report):
    from delta.tables import DeltaTable
    from src.v2.silver import load_inputs
    from src.v2.preflight import CONFIG
    if os.environ.get("VELOSIPED_NATIVE_SILVER") != "1":
        raise ValueError("Use compose.v2.native.yaml together with compose.v2.yaml")
    if not os.path.ismount(target) or not os.path.ismount(source):
        raise ValueError("Expected separate host and native volume mount points")
    marker = target / ".native_migration.json"
    if marker.exists():
        saved = json.loads(marker.read_text())
        if saved["bronze_table_id"] != report["delta_table_id"] or saved["bronze_version"] != report["delta_version"]:
            raise ValueError("Migration belongs to another Bronze snapshot")
        for name, info in saved["tables"].items():
            current, _ = describe(spark, target / name)
            if current["id"] != info["id"] or current["version"] < info["version"]:
                raise ValueError("Native table identity/version mismatch")
        load_inputs(spark, json.loads(CONFIG.read_text()), ROOT)
        print(json.dumps(saved, indent=2), flush=True)
        return
    free = shutil.disk_usage(target).free
    print(f"[INFO] Native volume free bytes: {free}", flush=True)
    if free < MIN_FREE_BYTES:
        raise ValueError("Less than 5 GiB free on Docker storage")
    expected = expected_counts(report)
    valid = [name for name in TABLE_NAMES if DeltaTable.isDeltaTable(spark, str(source / name))]
    if TABLE_NAMES[0] not in valid or len(valid) != 2:
        raise ValueError(f"Expected quarantine and one committed Silver table: {valid}")
    result = {"status": "native_migration_passed",
              "bronze_table_id": report["delta_table_id"],
              "bronze_version": report["delta_version"], "tables": {}}
    for name in valid:
        info, df = describe(spark, source / name)
        if name == TABLE_NAMES[0]:
            if (info["version"] != report["id_conflicts"]["quarantine_delta_version"]
                    or info["months"] != report["id_conflicts"]["quarantine_by_source_month"]):
                raise ValueError("Unexpected quarantine snapshot")
        elif not info["months"] or any(expected.get(m) != n for m, n in info["months"].items()):
            raise ValueError("Unexpected committed Silver partition counts")
        files = migrate_table(spark, source / name, target / name, info, df)
        result["tables"][name] = {**info, "verified_files": files}
        print(f"[OK] {name}: {sum(info['months'].values())} rows; {files} verified files", flush=True)
    # Revalidate quarantine provenance and Bronze version with the new mount.
    load_inputs(spark, json.loads(CONFIG.read_text()), ROOT)
    atomic_json(marker, result)
    print(json.dumps(result, indent=2), flush=True)


def main():
    if os.environ.get("VELOSIPED_NATIVE_SILVER") != "1":
        raise ValueError("Native compose override required")
    report = json.loads((ROOT / "artifacts/v2/bronze_report.json").read_text())
    spark = create_spark()
    try:
        run(spark, Path("/silver-host"), ROOT / "data/v2/lakehouse/silver", report)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
