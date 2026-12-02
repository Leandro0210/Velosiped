import hashlib
import json
import time

from datetime import datetime, timezone

import pandas as pd

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from export_dashboard_data import (
    ROOT,
    OUT,
    TOTAL,
    create_delta_spark,
    table_path
)


DIMENSIONS = [
    "start_date",
    "zona",
    "segmento_comportamiento",
    "bicicleta",
    "cliente"
]


def sha256(path):
    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def main():
    started = time.perf_counter()

    OUT.mkdir(parents=True, exist_ok=True)

    metadata = json.loads(
        (OUT / "dashboard_data_report.json")
        .read_text(encoding="utf-8")
    )

    assert metadata["status"] == "passed"

    demand_path = OUT / "demand.parquet"

    demand_digest = sha256(demand_path)

    reference = next(
        item for item in metadata["files"]
        if item["file"] == "demand.parquet"
    )

    assert demand_digest == reference["sha256"]

    compaction = json.loads(
        (
            ROOT / "artifacts/lakehouse/compaction_report.json"
        ).read_text(encoding="utf-8")
    )

    assert compaction["status"] == "passed"

    silver_version = compaction["version_after"]

    assert silver_version == 1

    spark = create_delta_spark(
        "VelosipedDashboardSpatialExport"
    )

    try:
        path = table_path("silver")

        delta = DeltaTable.forPath(spark, str(path))

        assert int(
            delta.history(1)
            .select("version").first()[0]
        ) == silver_version

        silver = (
            spark.read.format("delta")
            .option("versionAsOf", silver_version)
            .load(str(path))
            .select(
                *DIMENSIONS,
                "start_lat_num",
                "start_lng_num"
            )
        )

        cube = (
            silver.withColumn(
                "grid_lat_index",
                F.floor(
                    F.col("start_lat_num") * 200
                ).cast("int")
            )
            .withColumn(
                "grid_lng_index",
                F.floor(
                    F.col("start_lng_num") * 200
                ).cast("int")
            )
            .groupBy(
                *DIMENSIONS,
                "grid_lat_index",
                "grid_lng_index"
            )
            .agg(
                F.count("*").alias("trips")
            )
            .toPandas()
        )

        assert cube[DIMENSIONS].notna().all().all()

        assert cube[[
            "grid_lat_index",
            "grid_lng_index"
        ]].notna().all().all()

        assert cube["trips"].sum() == TOTAL

        cube["start_date"] = pd.to_datetime(
            cube["start_date"]
        )

        cube["latitude"] = (
            cube["grid_lat_index"] / 200 + 0.0025
        )

        cube["longitude"] = (
            cube["grid_lng_index"] / 200 + 0.0025
        )

        cell_keys = [
            "grid_lat_index",
            "grid_lng_index"
        ]

        cells = cube[cell_keys].drop_duplicates()

        assert len(cells) == 1498

        assert (
            cube.groupby(cell_keys)["zona"]
            .nunique() == 1
        ).all()

        assert not cube.duplicated(
            DIMENSIONS + cell_keys
        ).any()

        print("[OK] 1498 spatial cells preserved")

        # Validate all available dashboard filter combinations
        # against the previously exported Gold dataset.
        demand = pd.read_parquet(demand_path)

        demand["start_date"] = pd.to_datetime(
            demand["start_date"]
        )

        expected = (
            demand.groupby(
                DIMENSIONS,
                dropna=False
            )["trips"]
            .sum()
            .sort_index()
        )

        actual = (
            cube.groupby(
                DIMENSIONS,
                dropna=False
            )["trips"]
            .sum()
            .sort_index()
        )

        pd.testing.assert_series_equal(
            expected,
            actual,
            check_dtype=False
        )

        zone_totals = (
            cube.groupby("zona")["trips"]
            .sum().to_dict()
        )

        assert zone_totals == {
            "C0": 1012,
            "C1": 1216,
            "C2": 62830,
            "C3": 1128557,
            "C4": 3031,
            "Movilidad dispersa": 356055
        }

        print("[OK] All spatial filter combinations reconciled")

        destination = OUT / "spatial.parquet"

        cube.to_parquet(
            destination,
            engine="pyarrow",
            compression="snappy",
            index=False
        )

        restored = pd.read_parquet(destination)

        pd.testing.assert_frame_equal(
            cube,
            restored,
            check_dtype=False
        )

        assert int(
            delta.history(1)
            .select("version").first()[0]
        ) == silver_version

        report = {
            "status": "passed",
            "generated_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "source_table": "silver",
            "source_delta_version": silver_version,
            "spatial_model": "OPTICS",
            "spatial_model_version": "optics_v1",
            "grid_size_degrees": 0.005,
            "spatial_cells": len(cells),
            "represented_trips": TOTAL,
            "aggregated_rows": len(cube),
            "validated_filter_combinations": len(expected),
            "filter_combination_mismatches": 0,
            "zone_totals": {
                key: int(value)
                for key, value in zone_totals.items()
            },
            "demand_sha256": demand_digest,
            "file": destination.name,
            "bytes": destination.stat().st_size,
            "sha256": sha256(destination),
            "delta_tables_modified": False,
            "elapsed_seconds": time.perf_counter() - started
        }

        (OUT / "spatial_data_report.json").write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False
            ),
            encoding="utf-8"
        )

        print(json.dumps(report, indent=2))
        print("[OK] Spatial consumption layer validated")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
