import json
import time

from datetime import date
from collections import defaultdict

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from build_dimensions import (
    OUT,
    TOTAL,
    create_delta_spark,
    table_path,
    save_report,
)

from build_facts import (
    attach_segment,
    validate_foreign_keys,
    read_dimensions,
)


EFFECTIVE_DATE = date(2025, 7, 1)

SEGMENT_CODE = "B1"

NEW_NAME = (
    "Movilidad intermedia con predominio electrico"
)


def read_version(spark, name, version):
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(str(table_path(name)))
    )


def latest_version(spark, name):
    return int(
        DeltaTable.forPath(
            spark,
            str(table_path(name))
        ).history(1).select("version").first()[0]
    )


def assert_same_rows(expected, actual):
    assert set(expected.columns) == set(actual.columns)

    actual = actual.select(*expected.columns)

    assert expected.exceptAll(actual).count() == 0
    assert actual.exceptAll(expected).count() == 0


def calculate_profile(facts, old_key):
    result = (
        facts.filter(
            F.col("segmento_comportamiento_sk") == old_key
        )
        .agg(
            F.sum("trip_count").alias("trips"),
            F.sum(
                F.when(
                    F.col("rideable_type") == "electric_bike",
                    1
                ).otherwise(0)
            ).alias("electric_trips"),
            F.avg("duration_min").alias("mean_duration_min"),
            F.avg("distance_km").alias("mean_distance_km"),
            F.max(F.to_date("start_ts")).alias("latest_trip_date")
        ).first().asDict()
    )

    result["electric_share"] = (
        result["electric_trips"] / result["trips"]
    )

    assert result["trips"] == 373229

    assert result["electric_trips"] == 267307

    assert result["electric_share"] > 0.5

    assert result["latest_trip_date"] < EFFECTIVE_DATE

    return result


def historical_report(spark, facts, segments):
    facts.createOrReplaceTempView("scd_facts")

    segments.createOrReplaceTempView("scd_segments")

    return spark.sql("""
        SELECT
            f.source_month,
            z.codigo_segmento AS zona,
            b.codigo_segmento AS segmento,
            b.nombre_segmento AS nombre_segmento,
            b.version_definicion AS version_definicion,
            b.segmento_sk AS segmento_sk,
            SUM(f.trip_count) AS trips,
            SUM(
                CAST(
                    ROUND(f.duration_min, 6)
                    AS DECIMAL(20,6)
                )
            ) AS duration_sum_min,
            SUM(
                CAST(
                    ROUND(f.distance_km, 6)
                    AS DECIMAL(20,6)
                )
            ) AS distance_sum_km,
            COUNT(f.distance_km) AS valid_distance_trips

        FROM scd_facts f

        INNER JOIN scd_segments z
            ON f.segmento_espacial_sk = z.segmento_sk
            AND z.tipo_segmento = 'espacial'

        INNER JOIN scd_segments b
            ON f.segmento_comportamiento_sk = b.segmento_sk
            AND b.tipo_segmento = 'comportamiento'

        GROUP BY
            f.source_month,
            z.codigo_segmento,
            b.codigo_segmento,
            b.nombre_segmento,
            b.version_definicion,
            b.segmento_sk

        ORDER BY
            f.source_month,
            zona,
            segmento,
            version_definicion
    """)


def validate_intervals(segments):
    groups = defaultdict(list)

    rows = segments.collect()

    assert len(rows) == 10

    assert len({
        row.segmento_sk for row in rows
    }) == 10

    for row in rows:
        key = (
            row.tipo_segmento,
            row.codigo_segmento
        )

        groups[key].append(row)

    assert len(groups) == 9

    for key, versions in groups.items():
        versions.sort(
            key=lambda row: row.vigente_desde
        )

        assert sum(
            bool(row.es_actual)
            for row in versions
        ) == 1, key

        assert [
            row.version_definicion
            for row in versions
        ] == list(
            range(1, len(versions) + 1)
        ), key

        for i, row in enumerate(versions):
            is_last = i == len(versions) - 1

            assert row.es_actual == is_last

            if is_last:
                assert row.vigente_hasta is None

            else:
                following = versions[i + 1]

                assert (
                    row.vigente_desde
                    < row.vigente_hasta
                )

                assert (
                    row.vigente_hasta
                    == following.vigente_desde
                )

    return {
        "rows": len(rows),
        "logical_segments": len(groups),
        "current_versions": 9,
        "historical_versions": 1,
        "overlapping_intervals": 0,
        "invalid_intervals": 0,
    }


def validate_fact_validity(facts, segments):
    results = {}

    for kind, fk in [
        ("espacial", "segmento_espacial_sk"),
        ("comportamiento", "segmento_comportamiento_sk"),
    ]:
        lookup = segments.filter(
            F.col("tipo_segmento") == kind
        ).select(
            F.col("segmento_sk").alias(fk),
            "vigente_desde",
            "vigente_hasta"
        )

        joined = (
            facts.select(fk, "start_ts")
            .join(
                F.broadcast(lookup),
                on=fk,
                how="left"
            )
            .withColumn(
                "trip_date",
                F.to_date("start_ts")
            )
        )

        invalid = joined.filter(
            F.col("vigente_desde").isNull()
            | F.col("trip_date").isNull()
            | (F.col("trip_date") < F.col("vigente_desde"))
            | (
                F.col("vigente_hasta").isNotNull()
                & (
                    F.col("trip_date")
                    >= F.col("vigente_hasta")
                )
            )
        ).count()

        assert invalid == 0, (kind, invalid)

        results[kind] = invalid

    return results


def test_boundary(spark, segments, old_key, new_key):
    fixture = spark.createDataFrame(
        [
            ("before", SEGMENT_CODE, "bkm_v1", date(2025, 6, 30)),
            ("boundary", SEGMENT_CODE, "bkm_v1", date(2025, 7, 1)),
            ("after", SEGMENT_CODE, "bkm_v1", date(2025, 7, 2)),
        ],
        """
        test_case string,
        segmento_comportamiento string,
        behavior_model_version string,
        start_date date
        """
    )

    resolved = attach_segment(
        fixture,
        segments,
        "comportamiento",
        "segmento_comportamiento",
        "behavior_model_version",
        "segmento_comportamiento_sk"
    )

    result = {
        row.test_case: row.segmento_comportamiento_sk
        for row in resolved.collect()
    }

    assert resolved.count() == 3

    assert result == {
        "before": old_key,
        "boundary": new_key,
        "after": new_key,
    }

    resolved.orderBy("start_date").toPandas().to_csv(
        OUT / "scd_boundary_test.csv",
        index=False
    )

    return result


def main():
    started = time.perf_counter()

    spark = create_delta_spark("VelosipedSCD2")

    try:
        OUT.mkdir(parents=True, exist_ok=True)

        fact_report = json.loads(
            (OUT / "facts_report.json")
            .read_text(encoding="utf-8")
        )

        assert fact_report["status"] == "passed"

        fact_version = fact_report["fact_delta_version"]

        assert latest_version(
            spark, "fact_viajes"
        ) == fact_version

        facts = read_version(
            spark, "fact_viajes", fact_version
        )

        dimensions, versions = read_dimensions(spark)

        baseline_version = versions["dim_segmento"]

        baseline = dimensions["dim_segmento"]

        assert baseline.count() == 9

        old = baseline.filter(
            (F.col("tipo_segmento") == "comportamiento")
            & (F.col("codigo_segmento") == SEGMENT_CODE)
            & F.col("es_actual")
        ).collect()

        assert len(old) == 1

        old = old[0]

        old_key = old.segmento_sk

        assert old_key == 8

        new_key = int(
            baseline.agg(
                F.max("segmento_sk")
            ).first()[0]
        ) + 1

        assert new_key == 10

        profile = calculate_profile(
            facts, old_key
        )

        print("[OK] B1 profile recalculated")

        before = historical_report(
            spark, facts, baseline
        )

        # Materialize the baseline before modifying the dimension.
        before_rows = before.collect()

        assert sum(
            row.trips for row in before_rows
        ) == TOTAL

        before = spark.createDataFrame(
            before_rows,
            schema=before.schema
        )

        old_closed = old.asDict()

        old_closed["vigente_hasta"] = EFFECTIVE_DATE
        old_closed["es_actual"] = False

        new_definition = old.asDict()

        new_definition.update({
            "segmento_sk": new_key,
            "nombre_segmento": NEW_NAME,
            "version_definicion": 2,
            "vigente_desde": EFFECTIVE_DATE,
            "vigente_hasta": None,
            "es_actual": True,
        })

        expected_rows = [
            old_closed
            if row.segmento_sk == old_key
            else row.asDict()
            for row in baseline.collect()
        ]

        expected_rows.append(new_definition)

        expected = spark.createDataFrame(
            expected_rows,
            schema=baseline.schema
        )

        delta = DeltaTable.forPath(
            spark,
            str(table_path("dim_segmento"))
        )

        current_version = latest_version(
            spark, "dim_segmento"
        )

        if current_version == baseline_version:

            new_frame = spark.createDataFrame(
                [new_definition],
                schema=baseline.schema
            )

            staged = (
                new_frame.withColumn(
                    "_merge_key",
                    F.lit(old_key).cast("long")
                )
                .unionByName(
                    new_frame.withColumn(
                        "_merge_key",
                        F.lit(None).cast("long")
                    )
                )
            )

            (
                delta.alias("t")
                .merge(
                    staged.alias("s"),
                    "t.segmento_sk = s._merge_key"
                )
                .whenMatchedUpdate(
                    condition=(
                        "t.es_actual = true "
                        "AND t.version_definicion = 1"
                    ),
                    set={
                        "vigente_hasta": "s.vigente_desde",
                        "es_actual": "false",
                    }
                )
                .whenNotMatchedInsert(
                    condition="s._merge_key IS NULL",
                    values={
                        name: f"s.{name}"
                        for name in baseline.columns
                    }
                )
                .execute()
            )

            action = "scd2_merge"

        elif current_version == baseline_version + 1:

            action = "validated_existing_scd2"

        else:
            raise RuntimeError(
                f"Unexpected dimension version: {current_version}"
            )

        final_version = latest_version(
            spark, "dim_segmento"
        )

        assert final_version == baseline_version + 1

        current = (
            spark.read.format("delta")
            .load(str(table_path("dim_segmento")))
        )

        assert_same_rows(expected, current)

        intervals = validate_intervals(current)

        print("[OK] SCD2 dimension validated")

        dimensions["dim_segmento"] = current

        fk_violations = validate_foreign_keys(
            facts, dimensions
        )

        validity = validate_fact_validity(
            facts, current
        )

        after = historical_report(
            spark, facts, current
        )

        after_rows = after.collect()

        after = spark.createDataFrame(
            after_rows,
            schema=after.schema
        )

        assert_same_rows(before, after)

        assert sum(
            row.trips for row in after_rows
        ) == TOTAL

        assert facts.filter(
            F.col("segmento_comportamiento_sk") == old_key
        ).count() == 373229

        assert facts.filter(
            F.col("segmento_comportamiento_sk") == new_key
        ).count() == 0

        assert latest_version(
            spark, "fact_viajes"
        ) == fact_version

        boundary = test_boundary(
            spark,
            current,
            old_key,
            new_key
        )

        order = [
            "source_month",
            "zona",
            "segmento",
            "version_definicion"
        ]

        before.orderBy(*order).toPandas().to_csv(
            OUT / "scd_history_before.csv",
            index=False
        )

        after.orderBy(*order).toPandas().to_csv(
            OUT / "scd_history_after.csv",
            index=False
        )

        current.orderBy("segmento_sk").toPandas().to_csv(
            OUT / "dim_segmento_scd.csv",
            index=False
        )

        history = delta.history(1).first().asDict(
            recursive=True
        )

        assert history["operation"] == "MERGE"

        metrics = history["operationMetrics"]

        assert int(metrics["numTargetRowsUpdated"]) == 1

        assert int(metrics["numTargetRowsInserted"]) == 1

        report = {
            "status": "passed",
            "action": action,
            "experiment": "Controlled segment definition evolution",
            "segment_code": SEGMENT_CODE,
            "effective_date": str(EFFECTIVE_DATE),
            "old_surrogate_key": old_key,
            "new_surrogate_key": new_key,
            "old_definition": old.nombre_segmento,
            "new_definition": NEW_NAME,
            "profile_recalculation": profile,
            "model_retrained": False,
            "model_version": "bkm_v1",
            "dimension_version_before": baseline_version,
            "dimension_version_after": final_version,
            "dimension_validation": intervals,
            "foreign_key_violations": fk_violations,
            "invalid_fact_validity_intervals": validity,
            "historical_trips_before": TOTAL,
            "historical_trips_after": TOTAL,
            "historical_report_rows": len(before_rows),
            "historical_report_mismatches": 0,
            "historical_b1_trips": 373229,
            "new_definition_assigned_trips": 0,
            "historical_report_preserved": True,
            "fact_delta_version_before": fact_version,
            "fact_delta_version_after": fact_version,
            "fact_table_modified": False,
            "synthetic_facts_persisted": False,
            "boundary_test_cases": boundary,
            "merge_history": history,
            "elapsed_seconds": time.perf_counter() - started,
        }

        save_report(
            "scd_report.json",
            report
        )

        print("\n=== SCD TYPE 2 REPORT ===")

        print(json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            default=str
        ))

        current.orderBy(
            "segmento_sk"
        ).show(truncate=False)

        print("[OK] Historical report preserved")
        print("[OK] All historical trips preserved")
        print("[OK] SCD2 effective date boundaries verified")
        print("[OK] Fact table remained unchanged")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
