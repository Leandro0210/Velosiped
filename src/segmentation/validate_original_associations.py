import json
from pathlib import Path

import numpy as np
import pandas as pd

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

from prepare_features import create_spark


ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
OUT = ROOT / "artifacts" / "factorial"


def main():
    spark = create_spark(
        "VelosipedOriginalAssociationValidation"
    )

    try:
        manifest = json.loads(
            (RAW / "manifest.json").read_text()
        )

        columns = manifest["files"][0]["columns"]

        schema = StructType([
            StructField(c, StringType(), True)
            for c in columns
        ])

        paths = [
            str(RAW / item["csv_file"])
            for item in manifest["files"]
        ]

        raw = (
            spark.read
            .option("header", "true")
            .option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .schema(schema)
            .csv(paths)
        )

        df = (
            raw.withColumn(
                "duration",
                (
                    F.expr(
                        "try_cast(ended_at as timestamp)"
                    ).cast("double")
                    - F.expr(
                        "try_cast(started_at as timestamp)"
                    ).cast("double")
                ) / 60,
            )
        )

        for c in [
            "start_lat",
            "start_lng",
            "end_lat",
            "end_lng",
        ]:
            df = df.withColumn(
                f"{c}_num",
                F.expr(f"try_cast({c} as double)"),
            )

        lat1 = F.radians("start_lat_num")
        lat2 = F.radians("end_lat_num")

        dl = lat2 - lat1

        dn = F.radians(
            F.col("end_lng_num")
            - F.col("start_lng_num")
        )

        a = (
            F.sin(dl / 2) ** 2
            + F.cos(lat1)
            * F.cos(lat2)
            * F.sin(dn / 2) ** 2
        )

        a = F.greatest(
            F.lit(0.0),
            F.least(F.lit(1.0), a),
        )

        valid = (
            F.col("start_lat_num").between(-90, 90)
            & F.col("end_lat_num").between(-90, 90)
            & F.col("start_lng_num").between(-180, 180)
            & F.col("end_lng_num").between(-180, 180)
        )

        # Independent Haversine form using atan2.
        distance = F.when(
            valid,
            2 * 6371.0088
            * F.atan2(
                F.sqrt(a),
                F.sqrt(1 - a),
            ),
        )

        df = df.withColumn(
            "distance", distance
        )

        grid = pd.read_csv(
            ROOT / "artifacts"
            / "spatial" / "spatial_clusters.csv"
        )

        zones = spark.createDataFrame(
            [
                (
                    int(round(r.latitude * 200)),
                    int(round(r.longitude * 200)),
                    int(r.optics_cluster),
                )
                for r in grid.itertuples()
            ],
            "grid_lat long, grid_lng long, zone int",
        )

        df = (
            df.withColumn(
                "grid_lat",
                F.floor(
                    F.col("start_lat_num") * 200
                ).cast("long"),
            )
            .withColumn(
                "grid_lng",
                F.floor(
                    F.col("start_lng_num") * 200
                ).cast("long"),
            )
            .join(
                F.broadcast(zones),
                on=["grid_lat", "grid_lng"],
                how="left",
            )
        )

        duration = F.col("duration")
        distance = F.col("distance")

        start_present = (
            F.col("start_station_id").isNotNull()
            & (
                F.trim("start_station_id") != ""
            )
        )

        end_present = (
            F.col("end_station_id").isNotNull()
            & (
                F.trim("end_station_id") != ""
            )
        )

        conditions = {
            ("duracion", "Menos de 5 min"):
                (duration > 0) & (duration < 5),

            ("duracion", "15 a menos de 30 min"):
                (duration >= 15) & (duration < 30),

            ("duracion", "30 min o mas"):
                duration >= 30,

            ("distancia", "Menos de 1 km"):
                distance < 1,

            ("distancia", "3 a menos de 5 km"):
                (distance >= 3) & (distance < 5),

            ("distancia", "5 km o mas"):
                distance >= 5,

            ("distancia", "Desconocida"):
                distance.isNull(),

            ("cliente", "Ocasional"):
                F.col("member_casual") == "casual",

            ("bicicleta", "Clasica"):
                F.col("rideable_type") == "classic_bike",

            ("bicicleta", "Electrica"):
                F.col("rideable_type") == "electric_bike",

            ("estaciones", "Solo origen"):
                start_present & ~end_present,

            ("estaciones", "Ninguna registrada"):
                ~start_present & ~end_present,

            ("zona", "C2"):
                F.col("zone") == 2,
        }

        pairs = [
            (
                ("duracion", "30 min o mas"),
                ("distancia", "5 km o mas"),
            ),
            (
                ("duracion", "Menos de 5 min"),
                ("distancia", "Menos de 1 km"),
            ),
            (
                ("duracion", "15 a menos de 30 min"),
                ("distancia", "3 a menos de 5 km"),
            ),
            (
                ("cliente", "Ocasional"),
                ("duracion", "30 min o mas"),
            ),
            (
                ("bicicleta", "Clasica"),
                ("duracion", "30 min o mas"),
            ),
            (
                ("duracion", "30 min o mas"),
                ("distancia", "Desconocida"),
            ),
            (
                ("distancia", "Desconocida"),
                ("estaciones", "Solo origen"),
            ),
            (
                ("duracion", "Menos de 5 min"),
                ("zona", "C2"),
            ),
            (
                ("bicicleta", "Electrica"),
                ("estaciones", "Ninguna registrada"),
            ),
        ]

        expressions = [
            F.count("*").alias("total"),
            F.countDistinct("ride_id").alias(
                "unique_rides"
            ),
            F.count(
                F.when(F.col("zone").isNull(), 1)
            ).alias("missing_zone"),
        ]

        def count_condition(condition, name):
            return F.count(
                F.when(condition, 1)
            ).alias(name)

        for i, (left, right) in enumerate(pairs):
            A = conditions[left]
            B = conditions[right]

            expressions.extend([
                count_condition(A, f"a_{i}"),
                count_condition(B, f"b_{i}"),
                count_condition(A & B, f"ab_{i}"),
            ])

        result = df.agg(
            *expressions
        ).first().asDict()

        total = result["total"]

        expected_total = json.loads(
            (OUT / "factorial_data_report.json")
            .read_text()
        )["source_trips"]

        assert total == expected_total
        assert result["unique_rides"] == total
        assert result["missing_zone"] == 0

        reference = pd.read_csv(
            OUT / "category_associations.csv",
            dtype={
                "category_a": str,
                "category_b": str,
            },
        )

        frequencies = pd.read_csv(
            OUT / "category_frequencies.csv",
            dtype={"category": str},
        ).set_index(
            ["variable", "category"]
        )["trips"]

        validations = []

        for i, (left, right) in enumerate(pairs):
            a = result[f"a_{i}"]
            b = result[f"b_{i}"]
            ab = result[f"ab_{i}"]

            assert a == int(frequencies.loc[left])
            assert b == int(frequencies.loc[right])

            expected_independent = a * b / total

            lift = ab / expected_independent

            direct = (
                (reference["variable_a"] == left[0])
                & (reference["category_a"] == left[1])
                & (reference["variable_b"] == right[0])
                & (reference["category_b"] == right[1])
            )

            reverse = (
                (reference["variable_a"] == right[0])
                & (reference["category_a"] == right[1])
                & (reference["variable_b"] == left[0])
                & (reference["category_b"] == left[1])
            )

            match = reference[direct | reverse]

            assert len(match) == 1

            row = match.iloc[0]

            assert ab == int(
                row["observed_trips"]
            )

            np.testing.assert_allclose(
                lift,
                row["lift"],
                rtol=1e-9,
                atol=1e-10,
            )

            validations.append({
                "variable_a": left[0],
                "category_a": left[1],
                "variable_b": right[0],
                "category_b": right[1],
                "raw_observed_trips": ab,
                "factorial_observed_trips": int(
                    row["observed_trips"]
                ),
                "raw_lift": lift,
                "factorial_lift": float(
                    row["lift"]
                ),
                "count_difference": (
                    ab - int(row["observed_trips"])
                ),
                "status": "passed",
            })

        output = pd.DataFrame(validations)

        output.to_csv(
            OUT / "original_association_validation.csv",
            index=False,
        )

        report = {
            "status": "passed",
            "source": "Original Divvy CSV files",
            "source_trips": total,
            "validated_associations": len(validations),
            "count_mismatches": int(
                (output["count_difference"] != 0).sum()
            ),
            "validation": validations,
        }

        (OUT / "original_association_validation.json").write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        print("\n=== ORIGINAL ASSOCIATION VALIDATION ===")
        print(output.round(6).to_string(index=False))

        print("\n[OK] Original dataset reconciled")
        print("[OK] Nine associations independently verified")
        print("[OK] All observed counts match")
        print("[OK] All lift values match")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
