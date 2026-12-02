import json
import hashlib
import sys
import time

from pathlib import Path
from datetime import datetime, timezone

import pandas as pd

from delta.tables import DeltaTable

ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0, str(ROOT / "src/lakehouse")
)

from common import (
    create_delta_spark,
    table_path
)

CONFIG = json.loads(
    (ROOT / "config/dashboard.json")
    .read_text(encoding="utf-8")
)

OUT = ROOT / "artifacts/dashboard"

TOTAL = CONFIG["expected_trips"]

KPI_COLUMNS = {
    "KPI01": "trips",
    "KPI02": "electric_trips",
    "KPI03": "member_trips",
    "KPI04": "c3_trips",
    "KPI05": "dispersed_trips",
    "KPI06": "evening_trips",
    "KPI07": "distance_missing_trips",
    "KPI08": "complete_station_trips",
    "KPI09": "long_trips"
}

TABLES = {
    "gold_segment": {
        "filename": "demand.parquet",
        "expected_rows": CONFIG["expected_segment_rows"]
    },
    "gold_kpis": {
        "filename": "reference_kpis.parquet",
        "expected_rows": CONFIG["expected_kpi_rows"]
    },
    "gold_quality": {
        "filename": "quality.parquet",
        "expected_rows": CONFIG["expected_quality_rows"]
    }
}


def read_snapshot(spark, name):
    path = table_path(name)

    delta = DeltaTable.forPath(
        spark, str(path)
    )

    history = delta.history(1).first().asDict()

    version = int(history["version"])

    assert version == CONFIG["reference_gold_version"]

    frame = (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(path))
        .toPandas()
    )

    assert len(frame) == TABLES[name]["expected_rows"]

    assert set(frame["source_silver_version"]) == {0}

    return frame, version


def validate_demand(demand, kpis):
    assert demand["trips"].sum() == TOTAL

    dates = pd.to_datetime(demand["start_date"])

    assert dates.min().strftime("%Y-%m-%d") == (
        CONFIG["expected_calendar_start"]
    )

    assert dates.max().strftime("%Y-%m-%d") == (
        CONFIG["expected_calendar_end"]
    )

    dimensions = [
        "source_month",
        "start_date",
        "start_hour",
        "horario",
        "tipo_dia",
        "zona",
        "segmento_comportamiento",
        "cliente",
        "bicicleta",
        "behavior_model_version",
        "spatial_model_version"
    ]

    assert demand[dimensions].notna().all().all()

    assert not demand.duplicated(
        dimensions
    ).any()

    assert (demand["trips"] > 0).all()

    for column in KPI_COLUMNS.values():
        assert (demand[column] >= 0).all()
        assert (demand[column] <= demand["trips"]).all()

    validations = []

    for row in kpis.itertuples(index=False):
        selected = (
            demand
            if row.source_month == "ALL"
            else demand.loc[
                demand["source_month"] == row.source_month
            ]
        )

        numerator = int(
            selected[KPI_COLUMNS[row.kpi_id]].sum()
        )

        denominator = int(
            selected["trips"].sum()
        )

        assert numerator == row.numerator
        assert denominator == row.denominator

        value = (
            numerator
            if row.metric_type == "count"
            else 100 * numerator / denominator
        )

        assert abs(float(value) - float(row.value)) <= 1e-9

        validations.append({
            "source_month": row.source_month,
            "kpi_id": row.kpi_id,
            "numerator": numerator,
            "denominator": denominator,
            "value": value,
            "status": "passed"
        })

    assert len(validations) == 36

    calendar_months = (
        demand.assign(
            calendar_month=dates.dt.strftime("%Y%m")
        )
        .groupby("calendar_month")["trips"]
        .sum()
        .to_dict()
    )

    assert calendar_months == {
        "202503": 11,
        "202504": 371376,
        "202505": 502615,
        "202506": 678699
    }

    return validations, {
        key: int(value)
        for key, value in calendar_months.items()
    }


def main():
    started = time.perf_counter()

    OUT.mkdir(parents=True, exist_ok=True)

    spark = create_delta_spark(
        "VelosipedDashboardExport"
    )

    try:
        frames = {}
        versions = {}

        for name in TABLES:
            frame, version = read_snapshot(
                spark, name
            )

            frames[name] = frame
            versions[name] = version

            print(
                f"[OK] {name}: {len(frame)} rows"
            )

        demand = frames["gold_segment"]
        kpis = frames["gold_kpis"]
        quality = frames["gold_quality"]

        validations, calendar_months = validate_demand(
            demand, kpis
        )

        assert quality.loc[
            quality["rule_id"] == "DQ_ANY",
            "affected_rows"
        ].sum() == 506884

        assert len(quality) == 33

        manifest = []

        for name, info in TABLES.items():
            destination = OUT / info["filename"]

            frames[name].to_parquet(
                destination,
                engine="pyarrow",
                compression="snappy",
                index=False
            )

            restored = pd.read_parquet(destination)

            pd.testing.assert_frame_equal(
                frames[name],
                restored,
                check_dtype=False
            )

            manifest.append({
                "file": destination.name,
                "source_table": name,
                "delta_version": versions[name],
                "rows": len(restored),
                "bytes": destination.stat().st_size,
                "sha256": hashlib.sha256(
                    destination.read_bytes()
                ).hexdigest()
            })

            print(
                "[OK] Parquet verified:",
                destination.name
            )

        pd.DataFrame(validations).to_csv(
            OUT / "dashboard_kpi_validation.csv",
            index=False
        )

        for name, version in versions.items():
            latest = int(
                DeltaTable.forPath(
                    spark,
                    str(table_path(name))
                ).history(1)
                .select("version")
                .first()[0]
            )

            assert latest == version

        report = {
            "status": "passed",
            "application": CONFIG["application"],
            "provider": CONFIG["provider"],
            "city": CONFIG["city"],
            "timezone": CONFIG["timezone"],
            "generated_at_utc": datetime.now(
                timezone.utc
            ).isoformat(),
            "source_period": "202504-202506",
            "calendar_start": CONFIG[
                "expected_calendar_start"
            ],
            "calendar_end": CONFIG[
                "expected_calendar_end"
            ],
            "represented_trips": TOTAL,
            "aggregated_rows": len(demand),
            "compression_factor": TOTAL / len(demand),
            "row_reduction_pct": (
                100 * (1 - len(demand) / TOTAL)
            ),
            "source_versions": versions,
            "calendar_months": calendar_months,
            "validated_kpis": len(validations),
            "kpi_mismatches": 0,
            "quality_rows": len(quality),
            "delta_tables_modified": False,
            "files": manifest,
            "elapsed_seconds": time.perf_counter() - started
        }

        (OUT / "dashboard_data_report.json").write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False
            ),
            encoding="utf-8"
        )

        print(json.dumps(report, indent=2))
        print("[OK] Dashboard consumption layer validated")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
