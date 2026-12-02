import os
import json
import hashlib

from pathlib import Path

import pandas as pd


DATA_DIR = Path(
    os.environ.get(
        "VELOSIPED_DATA_DIR",
        "artifacts/dashboard"
    )
)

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

FILTER_COLUMNS = [
    "zona",
    "segmento_comportamiento",
    "bicicleta",
    "cliente"
]


def read_manifest():
    return (
        DATA_DIR / "dashboard_data_report.json"
    ).read_bytes()


def load_bundle(manifest_bytes):
    report = json.loads(manifest_bytes)

    if report["status"] != "passed":
        raise ValueError("Dashboard export not validated")

    frames = {}

    for item in report["files"]:
        path = DATA_DIR / item["file"]

        digest = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

        if digest != item["sha256"]:
            raise ValueError(
                f"Invalid data hash: {path.name}"
            )

        frame = pd.read_parquet(path)

        if len(frame) != item["rows"]:
            raise ValueError(
                f"Invalid row count: {path.name}"
            )

        frames[item["file"]] = frame

    demand = frames["demand.parquet"]

    demand["start_date"] = pd.to_datetime(
        demand["start_date"]
    ).dt.normalize()

    assert demand["trips"].sum() == (
        report["represented_trips"]
    )

    return (
        demand,
        frames["reference_kpis.parquet"],
        frames["quality.parquet"],
        report
    )


def filter_demand(frame, start, end, filters):
    selected = frame.loc[
        frame["start_date"].between(
            pd.Timestamp(start),
            pd.Timestamp(end)
        )
    ]

    for column in FILTER_COLUMNS:
        if column in filters:
            selected = selected.loc[
                selected[column].isin(filters[column])
            ]

    return selected.copy()


def calculate_kpis(frame, reference):
    total = int(frame["trips"].sum())

    definitions = reference.loc[
        reference["source_month"] == "ALL"
    ].sort_values("kpi_id")

    result = []

    for row in definitions.itertuples(index=False):
        numerator = int(
            frame[KPI_COLUMNS[row.kpi_id]].sum()
        )

        value = (
            numerator
            if row.metric_type == "count"
            else (
                100 * numerator / total
                if total > 0
                else None
            )
        )

        result.append({
            "kpi_id": row.kpi_id,
            "name": row.name,
            "numerator": numerator,
            "denominator": total,
            "metric_type": row.metric_type,
            "unit": row.unit,
            "formula": row.formula,
            "value": value
        })

    return pd.DataFrame(result)


def aggregate_demand(frame, dimensions):
    columns = [
        "trips",
        "electric_trips",
        "member_trips",
        "quality_affected_trips",
        "duration_sum_min",
        "distance_sum_km",
        "duration_valid_trips",
        "distance_valid_trips"
    ]

    result = (
        frame.groupby(
            dimensions,
            observed=True,
            dropna=False
        )[columns]
        .sum()
        .reset_index()
    )

    result["mean_duration_min"] = (
        result["duration_sum_min"].astype(float)
        / result["duration_valid_trips"].where(
            result["duration_valid_trips"] > 0
        )
    )

    result["mean_distance_km"] = (
        result["distance_sum_km"].astype(float)
        / result["distance_valid_trips"].where(
            result["distance_valid_trips"] > 0
        )
    )

    return result


def format_number(value, decimals=0):
    if value is None or pd.isna(value):
        return "N/D"

    return (
        f"{value:,.{decimals}f}"
        .replace(",", "_")
        .replace(".", ",")
        .replace("_", ".")
    )
