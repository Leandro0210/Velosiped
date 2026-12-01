import json

import pandas as pd

from pyspark.sql import functions as F

from run_olap import (
    CONFIG,
    OUT,
    create_delta_spark,
    create_analytical_view,
    execute_query,
    latest_version,
    snapshot,
)

from build_dimensions import load_silver


def validate_balance(frame, balance_column):
    assert frame["estacion_sk"].is_unique

    assert (frame["departures"] >= 0).all()
    assert (frame["arrivals"] >= 0).all()

    assert (
        frame["total_events"]
        == frame["departures"] + frame["arrivals"]
    ).all()

    assert (
        frame[balance_column]
        == frame["arrivals"] - frame["departures"]
    ).all()

    assert len(
        frame.loc[frame["estacion_sk"] == 0]
    ) == 1


def totals(frame):
    unknown = frame.loc[
        frame["estacion_sk"] == 0
    ]

    known = frame.loc[
        frame["estacion_sk"] != 0
    ]

    return {
        "station_rows": len(frame),
        "known_stations": len(known),
        "departures": int(frame["departures"].sum()),
        "arrivals": int(frame["arrivals"].sum()),
        "unknown_departures": int(
            unknown["departures"].sum()
        ),
        "unknown_arrivals": int(
            unknown["arrivals"].sum()
        ),
        "known_departures": int(
            known["departures"].sum()
        ),
        "known_arrivals": int(
            known["arrivals"].sum()
        )
    }


def reference_events(departures, arrivals):
    outgoing = departures.select(
        F.col("start_station_id").alias("station_id"),
        F.lit(1).alias("departures"),
        F.lit(0).alias("arrivals")
    )

    incoming = arrivals.select(
        F.col("end_station_id").alias("station_id"),
        F.lit(0).alias("departures"),
        F.lit(1).alias("arrivals")
    )

    return (
        outgoing.unionByName(incoming)
        .groupBy("station_id")
        .agg(
            F.sum("departures").alias("departures"),
            F.sum("arrivals").alias("arrivals")
        )
        .toPandas()
    )


def verify_against_silver(actual, reference):
    columns = [
        "station_id",
        "departures",
        "arrivals"
    ]

    left = actual[columns].copy()
    right = reference[columns].copy()

    for frame in [left, right]:
        frame["station_id"] = (
            frame["station_id"]
            .astype("string")
            .fillna("__UNKNOWN_STATION__")
        )

        assert frame["station_id"].is_unique

    left = left.sort_values(
        "station_id"
    ).reset_index(drop=True)

    right = right.sort_values(
        "station_id"
    ).reset_index(drop=True)

    pd.testing.assert_frame_equal(
        left, right,
        check_dtype=False
    )

    return {
        "rows_compared": len(left),
        "mismatched_rows": 0
    }


def event_window(column):
    timestamp = F.col(column)

    return (
        (F.date_format(timestamp, "yyyyMM") == "202506")
        & F.dayofweek(timestamp).between(2, 6)
        & F.hour(timestamp).isin([16, 17, 18])
    )


def main():
    spark = create_delta_spark(
        "VelosipedStationOperations"
    )

    analytical = None

    try:
        analytical, versions, _ = (
            create_analytical_view(spark)
        )

        station = snapshot(
            spark,
            "dim_estacion",
            versions["dim_estacion"]
        )

        station.createOrReplaceTempView(
            "olap_station_dimension"
        )

        facts = snapshot(
            spark,
            "fact_viajes",
            versions["fact_viajes"]
        ).select(
            "estacion_origen_sk",
            "estacion_destino_sk",
            "start_ts",
            "end_ts",
            "trip_count"
        )

        facts.createOrReplaceTempView(
            "olap_fact_events"
        )

        cohort, execution_06 = execute_query(
            spark,
            "06_dice_stations.sql"
        )

        network, execution_07 = execute_query(
            spark,
            "07_station_temporal_balance.sql"
        )

        validate_balance(
            cohort, "cohort_net_flow"
        )

        validate_balance(
            network, "net_flow"
        )

        cohort_totals = totals(cohort)
        network_totals = totals(network)

        assert cohort_totals["departures"] == 91985
        assert cohort_totals["arrivals"] == 91985
        assert cohort["total_events"].sum() == 183970

        assert cohort["cohort_net_flow"].sum() == 0

        silver = load_silver(spark)

        selected = silver.filter(
            (
                F.date_format(
                    "start_date", "yyyyMM"
                ) == "202506"
            )
            & (F.col("zona") == "C3")
            & F.col(
                "segmento_comportamiento"
            ).isin(["B0", "B2"])
            & F.col("start_hour").isin([16, 17, 18])
            & (F.col("tipo_dia") == "Laboral")
            & F.col("rideable_type").isin([
                "classic_bike",
                "electric_bike"
            ])
        )

        cohort_reference = reference_events(
            selected, selected
        )

        cohort_validation = verify_against_silver(
            cohort, cohort_reference
        )

        network_reference = reference_events(
            silver.filter(event_window("start_ts")),
            silver.filter(event_window("end_ts"))
        )

        network_validation = verify_against_silver(
            network, network_reference
        )

        print("[OK] Station counts reconciled with Silver")

        known_cohort = cohort.loc[
            cohort["estacion_sk"] != 0
        ].copy()

        known_network = network.loc[
            network["estacion_sk"] != 0
        ].copy()

        n = CONFIG["top_stations"]

        candidates = (
            known_cohort.loc[
                known_cohort["departures"] > 0
            ]
            .sort_values(
                ["departures", "estacion_sk"],
                ascending=[False, True]
            )
            .head(n)
            .merge(
                known_network[[
                    "estacion_sk",
                    "departures",
                    "arrivals",
                    "net_flow"
                ]].rename(columns={
                    "departures": "network_departures",
                    "arrivals": "network_arrivals",
                    "net_flow": "network_net_flow"
                }),
                on="estacion_sk",
                how="left",
                validate="one_to_one"
            )
        )

        assert len(candidates) == n

        assert candidates[
            "network_departures"
        ].notna().all()

        assert (
            candidates["network_departures"]
            >= candidates["departures"]
        ).all()

        candidates["priority_rank"] = range(
            1, len(candidates) + 1
        )

        candidates["operational_review"] = (
            candidates["network_net_flow"].map(
                lambda flow:
                "Review potential replenishment"
                if flow < 0
                else (
                    "Review potential collection"
                    if flow > 0
                    else "Monitor observed flow"
                )
            )
        )

        candidates["inventory_verification_required"] = True

        candidates.to_csv(
            OUT / "station_priority_candidates.csv",
            index=False
        )

        outflow = (
            known_network.loc[
                known_network["net_flow"] < 0
            ]
            .sort_values(
                ["net_flow", "estacion_sk"],
                ascending=[True, True]
            )
            .head(n)
        )

        inflow = (
            known_network.loc[
                known_network["net_flow"] > 0
            ]
            .sort_values(
                ["net_flow", "estacion_sk"],
                ascending=[False, True]
            )
            .head(n)
        )

        outflow.to_csv(
            OUT / "station_top_net_outflow.csv",
            index=False
        )

        inflow.to_csv(
            OUT / "station_top_net_inflow.csv",
            index=False
        )

        for name, version in versions.items():
            assert latest_version(
                spark, name
            ) == version

        executions = [
            execution_06,
            execution_07
        ]

        pd.DataFrame(executions).to_csv(
            OUT / "station_query_executions.csv",
            index=False
        )

        report = {
            "status": "passed",
            "source_versions": versions,
            "cohort_trips": 91985,
            "cohort_events": 183970,
            "cohort_statistics": cohort_totals,
            "network_statistics": network_totals,
            "cohort_silver_validation": cohort_validation,
            "network_silver_validation": network_validation,
            "priority_candidates": len(candidates),
            "candidate_departures": int(
                candidates["departures"].sum()
            ),
            "top_outflow_stations": len(outflow),
            "top_inflow_stations": len(inflow),
            "queries_executed": len(executions),
            "ranking_method": "Observed Dice departures",
            "network_event_time_basis": (
                "Actual departure and arrival timestamps"
            ),
            "inventory_available": False,
            "confirmed_stockout": False,
            "redistribution_benefit_verified": False,
            "delta_tables_modified": False,
            "executions": executions
        }

        (OUT / "station_analysis_report.json").write_text(
            json.dumps(
                report,
                indent=4,
                allow_nan=False
            ),
            encoding="utf-8"
        )

        print(json.dumps(report, indent=2))

        print("\n=== PRIORITY STATIONS ===")

        print(candidates[[
            "priority_rank",
            "station_id",
            "station_name",
            "departures",
            "network_net_flow"
        ]].to_string(index=False))

        print("[OK] Station analysis completed")
        print("[OK] No Delta tables modified")

    finally:
        if analytical is not None:
            analytical.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
