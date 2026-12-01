import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "artifacts" / "business"
EVIDENCE = ROOT / "docs" / "evidence"
SOURCE = EVIDENCE / "factorial" / "factorial_profiles.csv"

CONFIG = json.loads(
    (ROOT / "config" / "business_intelligence.json")
    .read_text(encoding="utf-8")
)


def read_json(path):
    return json.loads(
        path.read_text(encoding="utf-8")
    )


def save_json(path, content):
    path.write_text(
        json.dumps(
            content,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )


def count_trips(df):
    return int(df["count"].sum())


def filter_profiles(df, filters):
    mask = pd.Series(True, index=df.index)

    for column, values in filters.items():
        assert column in df.columns, column

        assert set(values).issubset(
            set(df[column].unique())
        ), (column, values)

        mask &= df[column].isin(values)

    return mask


def prioritize(table, weights):
    assert np.isclose(sum(weights.values()), 1)
    assert all(value >= 0 for value in weights.values())

    result = table.copy()

    largest = (
        result.groupby("domain")["target_trips"]
        .transform("max")
    )

    result["reach_normalized"] = (
        result["target_trips"] / largest
    )

    result["urgency_normalized"] = (
        result["urgency"] / 5
    )

    result["feasibility_normalized"] = (
        result["feasibility"] / 5
    )

    result["risk_inverse_normalized"] = (
        (6 - result["risk_score"]) / 5
    )

    result["priority_score"] = 100 * (
        weights["reach"]
        * result["reach_normalized"]
        + weights["urgency"]
        * result["urgency_normalized"]
        + weights["feasibility"]
        * result["feasibility_normalized"]
        + weights["risk_inverse"]
        * result["risk_inverse_normalized"]
    )

    result = result.sort_values(
        ["domain", "priority_score", "id"],
        ascending=[True, False, True],
    ).reset_index(drop=True)

    result["priority_rank"] = (
        result.groupby("domain").cumcount() + 1
    )

    return result


def cross_segment_analysis(profiles, total):
    cross = (
        profiles.groupby(
            ["zona", "segmento_comportamiento"]
        )["count"]
        .sum()
        .unstack(fill_value=0)
    )

    zones = [
        "C0", "C1", "C2", "C3", "C4",
        "Movilidad dispersa",
    ]

    segments = ["B0", "B1", "B2"]

    cross = cross.reindex(
        index=zones,
        columns=segments,
        fill_value=0,
    )

    assert cross.shape == (6, 3)
    assert int(cross.to_numpy().sum()) == total

    cross.index.name = "zona"

    cross.to_csv(
        OUT / "zone_behavior_matrix.csv"
    )

    within_zone = cross.div(
        cross.sum(axis=1),
        axis=0,
    ) * 100

    within_zone.to_csv(
        OUT / "zone_behavior_pct.csv"
    )

    within_segment = cross.div(
        cross.sum(axis=0),
        axis=1,
    ) * 100

    within_segment.to_csv(
        OUT / "behavior_zone_pct.csv"
    )

    assert np.allclose(
        within_zone.sum(axis=1), 100
    )

    assert np.allclose(
        within_segment.sum(axis=0), 100
    )

    joint = (
        profiles.groupby([
            "zona",
            "segmento_comportamiento",
            "horario",
            "tipo_dia",
            "mes",
        ])["count"]
        .sum()
        .reset_index(name="trips")
    )

    assert int(joint["trips"].sum()) == total

    joint.to_csv(
        OUT / "integrated_demand.csv",
        index=False,
    )

    return cross


def build_recommendations(profiles, total):
    recommendations = []
    scenarios = []
    breakdowns = []
    masks = {}

    for item in CONFIG["recommendations"]:
        rid = item["id"]

        for field in [
            "urgency", "feasibility", "risk_score"
        ]:
            assert 1 <= item[field] <= 5

        assert rid not in masks

        mask = filter_profiles(
            profiles, item["filters"]
        )

        masks[rid] = mask

        selected = profiles.loc[mask]

        target = count_trips(selected)

        assert 0 < target <= total

        row = {
            key: value
            for key, value in item.items()
            if key not in [
                "filters", "scenario_rates", "evidence"
            ]
        }

        row["filters"] = json.dumps(
            item["filters"],
            ensure_ascii=False,
        )

        row["evidence"] = ", ".join(
            item["evidence"]
        )

        row["target_trips"] = target

        row["target_pct"] = (
            target / total * 100
        )

        recommendations.append(row)

        for label, rate in zip(
            ["Conservador", "Base", "Optimista"],
            item["scenario_rates"],
        ):
            assert 0 <= rate <= 1

            scenarios.append({
                "id": rid,
                "scenario": label,
                "target_trips": target,
                "assumed_improvement_rate": rate,
                "estimated_affected_equivalents": (
                    int(target * rate + 0.5)
                ),
                "unit": item["scenario_unit"],
                "result_type": "hypothetical",
                "realized_benefit_verified": False,
            })

        for dimension in [
            "zona",
            "segmento_comportamiento",
            "horario",
            "tipo_dia",
            "mes",
        ]:
            grouped = selected.groupby(
                dimension
            )["count"].sum()

            assert int(grouped.sum()) == target

            for category, trips in grouped.items():
                breakdowns.append({
                    "id": rid,
                    "dimension": dimension,
                    "category": str(category),
                    "trips": int(trips),
                    "share_of_target": (
                        float(trips / target)
                    ),
                })

    recommendations = pd.DataFrame(
        recommendations
    )

    priorities = prioritize(
        recommendations,
        CONFIG["priority_weights"],
    )

    priorities.to_csv(
        OUT / "recommendation_priorities.csv",
        index=False,
    )

    pd.DataFrame(scenarios).to_csv(
        OUT / "impact_scenarios.csv",
        index=False,
    )

    pd.DataFrame(breakdowns).to_csv(
        OUT / "recommendation_breakdowns.csv",
        index=False,
    )

    # Recommendations can overlap.
    # Never add their target counts as unique rides.
    ids = list(masks)

    overlap = pd.DataFrame(
        index=ids,
        columns=ids,
        dtype="int64",
    )

    union = pd.Series(
        False, index=profiles.index
    )

    for a in ids:
        union |= masks[a]

        for b in ids:
            overlap.loc[a, b] = count_trips(
                profiles.loc[masks[a] & masks[b]]
            )

    overlap = overlap.astype("int64")

    overlap.index.name = "recommendation"

    overlap.to_csv(
        OUT / "recommendation_overlap.csv"
    )

    unique_target_trips = count_trips(
        profiles.loc[union]
    )

    assert unique_target_trips <= total

    assert np.array_equal(
        overlap.to_numpy(),
        overlap.to_numpy().T,
    )

    target_counts = (
        priorities.set_index("id")
        ["target_trips"].loc[ids]
    )

    np.testing.assert_array_equal(
        np.diag(overlap),
        target_counts.to_numpy(),
    )

    return priorities, unique_target_trips


def sensitivity_analysis(priorities):
    schemes = {
        "Original": CONFIG["priority_weights"],
        "Mayor alcance": {
            "reach": 0.60,
            "urgency": 0.20,
            "feasibility": 0.10,
            "risk_inverse": 0.10,
        },
        "Mayor factibilidad": {
            "reach": 0.20,
            "urgency": 0.20,
            "feasibility": 0.50,
            "risk_inverse": 0.10,
        },
        "Menor riesgo": {
            "reach": 0.20,
            "urgency": 0.20,
            "feasibility": 0.20,
            "risk_inverse": 0.40,
        },
    }

    results = []

    for name, weights in schemes.items():
        ranked = prioritize(
            priorities, weights
        )

        for row in ranked.itertuples():
            results.append({
                "weighting_scheme": name,
                "id": row.id,
                "domain": row.domain,
                "priority_score": row.priority_score,
                "priority_rank": row.priority_rank,
            })

    result = pd.DataFrame(results)

    result.to_csv(
        OUT / "priority_sensitivity.csv",
        index=False,
    )

    return result


def build_kpis(profiles, total):
    definitions = [
        (
            "KPI01", "Viajes registrados",
            {}, "count", "viajes",
            "Volumen de demanda observada"
        ),
        (
            "KPI02", "Participacion electrica",
            {"bicicleta": ["Electrica"]},
            "pct", "%",
            "Planificacion de flota"
        ),
        (
            "KPI03", "Participacion de miembros",
            {"cliente": ["Miembro"]},
            "pct", "%",
            "Composicion comercial"
        ),
        (
            "KPI04", "Demanda en zona C3",
            {"zona": ["C3"]},
            "pct", "%",
            "Concentracion espacial"
        ),
        (
            "KPI05", "Movilidad dispersa",
            {"zona": ["Movilidad dispersa"]},
            "pct", "%",
            "Evaluacion territorial"
        ),
        (
            "KPI06", "Demanda vespertina",
            {"horario": ["Tarde"]},
            "pct", "%",
            "Planificacion horaria"
        ),
        (
            "KPI07", "Distancia desconocida",
            {"distancia": ["Desconocida"]},
            "pct", "%",
            "Calidad de datos"
        ),
        (
            "KPI08", "Registro completo de estaciones",
            {"estaciones": ["Ambas registradas"]},
            "pct", "%",
            "Completitud del registro"
        ),
        (
            "KPI09", "Viajes de 30 minutos o mas",
            {"duracion": ["30 min o mas"]},
            "pct", "%",
            "Analisis comercial"
        ),
    ]

    rows = []

    for code, name, filters, metric, unit, use in definitions:
        numerator = count_trips(
            profiles.loc[
                filter_profiles(profiles, filters)
            ]
        )

        value = (
            numerator
            if metric == "count"
            else numerator / total * 100
        )

        rows.append({
            "kpi_id": code,
            "name": name,
            "numerator": numerator,
            "denominator": total,
            "metric_type": metric,
            "value": float(value),
            "unit": unit,
            "formula": (
                "numerator"
                if metric == "count"
                else "100 * numerator / denominator"
            ),
            "filters": json.dumps(
                filters, ensure_ascii=False
            ),
            "source": str(SOURCE.relative_to(ROOT)),
            "period_start": CONFIG[
                "analysis_period"
            ]["start"],
            "period_end": CONFIG[
                "analysis_period"
            ]["end"],
            "business_use": use,
        })

    kpis = pd.DataFrame(rows)

    kpis.to_csv(
        OUT / "business_kpis.csv",
        index=False,
    )

    return kpis


def main():
    OUT.mkdir(parents=True, exist_ok=True)

    profiles = pd.read_csv(
        SOURCE,
        dtype={"mes": str},
    )

    data = read_json(
        EVIDENCE / "factorial"
        / "factorial_data_report.json"
    )

    validation = read_json(
        EVIDENCE / "factorial"
        / "factorial_validation.json"
    )

    original = read_json(
        EVIDENCE / "factorial"
        / "original_association_validation.json"
    )

    total = count_trips(profiles)

    assert total == data["source_trips"]
    assert total == validation["represented_trips"]
    assert total == original["source_trips"]

    assert validation["status"] == "passed"
    assert original["status"] == "passed"
    assert original["count_mismatches"] == 0

    assert len(profiles) == data["aggregated_profiles"]

    variables = (
        data["active_variables"]
        + data["supplementary_variables"]
    )

    assert profiles[variables].notna().all().all()

    assert not profiles.duplicated(
        variables
    ).any()

    assert (profiles["count"] > 0).all()

    assert profiles.groupby(
        "zona"
    )["count"].sum().to_dict() == data[
        "spatial_totals"
    ]

    assert profiles.groupby(
        "segmento_comportamiento"
    )["count"].sum().to_dict() == data[
        "behavior_totals"
    ]

    cross = cross_segment_analysis(
        profiles, total
    )

    priorities, unique_target_trips = (
        build_recommendations(profiles, total)
    )

    sensitivity = sensitivity_analysis(
        priorities
    )

    kpis = build_kpis(profiles, total)

    targets = priorities.set_index(
        "id"
    )["target_trips"]

    # Reconcile key populations with independent evidence.
    associations = pd.read_csv(
        EVIDENCE / "factorial"
        / "original_association_validation.csv"
    )

    commercial = associations[
        (
            associations["category_a"] == "Ocasional"
        )
        & (
            associations["category_b"] == "30 min o mas"
        )
    ]

    assert len(commercial) == 1

    assert int(targets.loc["R03"]) == int(
        commercial["raw_observed_trips"].iloc[0]
    )

    assert int(targets.loc["R04"]) == data[
        "spatial_totals"
    ]["Movilidad dispersa"]

    assert int(targets.loc["R05"]) == 1828

    report = {
        "status": "passed",
        "source": str(SOURCE.relative_to(ROOT)),
        "source_sha256": hashlib.sha256(
            SOURCE.read_bytes()
        ).hexdigest(),
        "represented_trips": total,
        "aggregated_profiles": len(profiles),
        "spatial_segments": len(cross.index),
        "behavior_segments": len(cross.columns),
        "possible_segment_combinations": 18,
        "observed_segment_combinations": int(
            (cross.to_numpy() > 0).sum()
        ),
        "recommendations": len(priorities),
        "scenarios": 15,
        "kpis": len(kpis),
        "priority_schemes": int(
            sensitivity["weighting_scheme"].nunique()
        ),
        "unique_target_trips": unique_target_trips,
        "unique_target_pct": (
            unique_target_trips / total * 100
        ),
        "summed_target_trips_with_overlaps": int(
            priorities["target_trips"].sum()
        ),
        "priority_weights": CONFIG["priority_weights"],
        "realized_business_benefits_verified": False,
        "limitations": [
            "Historical completed trips only",
            "No observed unmet demand",
            "No inventory or battery telemetry",
            "No revenue or operational cost data",
            "Priority scores contain managerial assumptions",
            "Impact scenarios are hypothetical",
            "Target populations overlap",
        ],
    }

    save_json(
        OUT / "business_report.json",
        report,
    )

    print("\n=== ZONE AND BEHAVIOR MATRIX ===")
    print(cross.to_string())

    print("\n=== RECOMMENDATION PRIORITIES ===")
    print(
        priorities[[
            "id",
            "domain",
            "target_trips",
            "target_pct",
            "priority_score",
            "priority_rank",
        ]].round(4).to_string(index=False)
    )

    print("\n=== PRIORITY SENSITIVITY ===")
    print(
        sensitivity.round(4).to_string(index=False)
    )

    print("\n=== BUSINESS KPIS ===")
    print(
        kpis[[
            "kpi_id",
            "name",
            "numerator",
            "value",
            "unit",
        ]].round(4).to_string(index=False)
    )

    print("\n=== BUSINESS REPORT ===")
    print(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        )
    )

    print("\n[OK] All source trips reconciled")
    print("[OK] Integrated segment matrix generated")
    print("[OK] Recommendation populations validated")
    print("[OK] Overlapping populations identified")
    print("[OK] Impact scenarios generated")
    print("[OK] Priority sensitivity completed")
    print("[OK] Business KPIs generated")


if __name__ == "__main__":
    main()
