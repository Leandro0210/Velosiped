import hashlib
import json
from pathlib import Path

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
OUT = ROOT / "artifacts" / "lakehouse"

CONFIG = json.loads(
    (ROOT / "config" / "lakehouse.json")
    .read_text(encoding="utf-8")
)

ORIGINAL_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
]


def create_delta_spark(name):
    spark = (
        SparkSession.builder
        .appName(name)
        .master(CONFIG["spark_master"])
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config(
            "spark.sql.shuffle.partitions",
            str(CONFIG["shuffle_partitions"])
        )
        .config(
            "spark.databricks.delta.snapshotPartitions",
            str(CONFIG["delta_snapshot_partitions"])
        )
        .config(
            "spark.sql.session.timeZone",
            CONFIG["timezone"]
        )
        .config(
            "spark.sql.csv.parser.columnPruning.enabled",
            "false"
        )
        .config(
            "spark.ui.enabled",
            "false"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


def table_path(name):
    return ROOT / CONFIG["tables"][name]


def sha256_file(path):
    digest = hashlib.sha256()

    with path.open("rb") as file:
        while True:
            block = file.read(1024 * 1024)

            if not block:
                break

            digest.update(block)

    return digest.hexdigest()


def save_json(name, content):
    OUT.mkdir(
        parents=True,
        exist_ok=True
    )

    destination = OUT / name

    destination.write_text(
        json.dumps(
            content,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
            default=str
        ),
        encoding="utf-8"
    )

    return destination
