import json

import numpy as np
import pandas as pd

from run_olap import (
    ROOT,
    OUT,
    TOTAL,
    create_delta_spark,
)

from build_dimensions import lakehouse_path
from delta.tables import DeltaTable


MEASURES = [
    "trips",
    "electric_trips",
    "member_trips",
    "quality_affected_trips",
    "duration_sum_min",
    "distance_sum_km",
    "duration_valid_trips",
    "distance_valid_trips"
]


def aggregate(frame, keys):
    if keys:
        result = (
            frame.groupby(keys, dropna=False)[MEASURES]
            .sum()
            .reset_index()
        )
    else:
        result = pd.DataFrame([
            frame[MEASURES].sum()
        ])

    result["mean_duration_min"] = (
        result["duration_sum_min"].astype(float)
        / result["duration_valid_trips"].replace(0, np.nan)
    )

    result["mean_distance_km"] = (
        result["distance_sum_km"].astype(float)
        / result["distance_valid_trips"].replace(0, np.nan)
    )

    result["valid_distance_trips"] = (
        result["distance_valid_trips"]
    )

    return result


def hierarchy(frame, keys, levels):
    results = []

    for size, level in levels:
        result = aggregate(frame, keys[:size])

        for key in keys[size:]:
            result[key] = None

        result["aggregation_level"] = level

        results.append(result)

    return pd.concat(results, ignore_index=True)


def compare(filename, expected, keys):
    actual = pd.read_csv(
        OUT / filename,
        dtype={"anio_mes": str, "fecha": str}
    )

    expected = expected[actual.columns].copy()

    assert len(actual) == len(expected)

    numeric_keys = {"anio", "trimestre", "hora"}

    for key in keys:
        for frame in [actual, expected]:
            if key in numeric_keys:
                frame[key] = pd.to_numeric(
                    frame[key]
                ).astype(float)
            else:
                frame[key] = frame[key].astype("string")

    actual = actual.sort_values(
        keys
    ).reset_index(drop=True)

    expected = expected.sort_values(
        keys
    ).reset_index(drop=True)

    pd.testing.assert_frame_equal(
        actual[keys],
        expected[keys],
        check_dtype=False
    )

    max_mean_error = 0.0

    for column in actual.columns:
        if column in keys:
            continue

        if column.startswith("mean_"):
            left = actual[column].astype(float).to_numpy()
            right = expected[column].astype(float).to_numpy()

            np.testing.assert_allclose(
                left,
                right,
                rtol=0,
                atol=1e-6,
                equal_nan=True
            )

            differences = np.abs(left - right)
            finite = differences[np.isfinite(differences)]

            if len(finite):
                max_mean_error = max(
                    max_mean_error,
                    float(finite.max())
                )

        else:
            np.testing.assert_array_equal(
                actual[column].to_numpy(),
                expected[column].to_numpy()
            )

    print(
        f"[OK] {filename}: {len(actual)} rows "
        "validated independently"
    )

    return {
        "query": filename,
        "rows": len(actual),
        "mismatched_rows": 0,
        "maximum_mean_absolute_error": max_mean_error
    }


def main():
    spark = create_delta_spark(
        "VelosipedIndependentOLAPValidation"
    )

    try:
        path = lakehouse_path("gold_segment")

        delta = DeltaTable.forPath(
            spark, str(path)
        )

        version = int(
            delta.history(1)
            .select("version").first()[0]
        )

        assert version == 0

        gold = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(str(path))
            .toPandas()
        )

        assert len(gold) == 60570
        assert gold["trips"].sum() == TOTAL

        dates = pd.to_datetime(gold["start_date"])

        gold["fecha"] = dates.dt.strftime("%Y-%m-%d")
        gold["anio"] = dates.dt.year
        gold["trimestre"] = dates.dt.quarter
        gold["anio_mes"] = dates.dt.strftime("%Y%m")
        gold["hora"] = gold["start_hour"]

        gold["rideable_type"] = gold["bicicleta"].map({
            "Electrica": "electric_bike",
            "Clasica": "classic_bike"
        })

        assert gold["rideable_type"].notna().all()

        validations = []

        rollup_keys = [
            "anio", "trimestre", "anio_mes"
        ]

        rollup = hierarchy(
            gold,
            rollup_keys,
            [
                (3, "month"),
                (2, "quarter"),
                (1, "year"),
                (0, "total")
            ]
        )

        validations.append(compare(
            "01_rollup.csv",
            rollup,
            rollup_keys + ["aggregation_level"]
        ))

        june = gold.loc[
            gold["anio_mes"] == "202506"
        ].copy()

        assert june["trips"].sum() == 678699

        drill_keys = ["fecha", "hora"]

        drilldown = hierarchy(
            june,
            drill_keys,
            [
                (2, "hour"),
                (1, "day"),
                (0, "month")
            ]
        )

        validations.append(compare(
            "02_drilldown.csv",
            drilldown,
            drill_keys + ["aggregation_level"]
        ))

        hourly_keys = ["hora", "horario"]

        hourly = aggregate(june, hourly_keys)

        c3_hourly = (
            june.loc[june["zona"] == "C3"]
            .groupby(hourly_keys)["trips"]
            .sum()
            .rename("c3_trips")
            .reset_index()
        )

        hourly = hourly.merge(
            c3_hourly,
            on=hourly_keys,
            how="left",
            validate="one_to_one"
        )

        hourly["c3_trips"] = (
            hourly["c3_trips"].fillna(0)
        )

        validations.append(compare(
            "03_hourly_demand.csv",
            hourly,
            hourly_keys
        ))

        c3 = june.loc[june["zona"] == "C3"]

        assert c3["trips"].sum() == 502105

        slice_keys = [
            "zona",
            "segmento_comportamiento",
            "horario",
            "tipo_dia"
        ]

        sliced = aggregate(c3, slice_keys)

        validations.append(compare(
            "04_slice.csv",
            sliced,
            slice_keys
        ))

        selected = c3.loc[
            c3["segmento_comportamiento"].isin(
                ["B0", "B2"]
            )
            & c3["hora"].isin([16, 17, 18])
            & (c3["tipo_dia"] == "Laboral")
            & c3["rideable_type"].isin([
                "classic_bike",
                "electric_bike"
            ])
        ]

        assert selected["trips"].sum() == 91985

        dice_keys = [
            "zona",
            "segmento_comportamiento",
            "hora",
            "tipo_dia",
            "rideable_type",
            "cliente"
        ]

        diced = aggregate(selected, dice_keys)

        validations.append(compare(
            "05_dice.csv",
            diced,
            dice_keys
        ))

        total_rows = sum(
            result["rows"]
            for result in validations
        )

        assert total_rows == 837

        assert int(
            delta.history(1)
            .select("version").first()[0]
        ) == version

        pd.DataFrame(validations).to_csv(
            OUT / "olap_independent_validation.csv",
            index=False
        )

        report = {
            "status": "passed",
            "reference_table": "gold_segment",
            "reference_delta_version": version,
            "reference_rows": len(gold),
            "represented_trips": TOTAL,
            "validation_engine": "Pandas",
            "queries_validated": len(validations),
            "rows_validated": total_rows,
            "mismatched_rows": 0,
            "exact_count_validation": True,
            "mean_absolute_tolerance": 1e-6,
            "results": validations,
            "gold_modified": False
        }

        (OUT / "olap_independent_validation.json").write_text(
            json.dumps(report, indent=4, allow_nan=False),
            encoding="utf-8"
        )

        print(json.dumps(report, indent=2))
        print("[OK] Independent OLAP validation completed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
