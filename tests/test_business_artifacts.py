import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/business"
SOURCE = (
    ROOT / "docs/evidence/factorial"
    / "factorial_profiles.csv"
)


def load(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)


@pytest.fixture(scope="module")
def profiles():
    return pd.read_csv(
        SOURCE,
        dtype={"mes": str},
    )


@pytest.fixture(scope="module")
def report():
    return json.loads(
        (OUT / "business_report.json")
        .read_text(encoding="utf-8")
    )


@pytest.fixture(scope="module")
def priorities():
    return load(
        "recommendation_priorities.csv"
    ).set_index("id")


@pytest.fixture(scope="module")
def masks(profiles):
    # Independent definitions of target populations.
    p = profiles

    return {
        "R01": (
            (p["zona"] == "C3")
            & (p["horario"] == "Tarde")
        ),
        "R02": (
            (p["segmento_comportamiento"] == "B1")
            & (p["bicicleta"] == "Electrica")
        ),
        "R03": (
            (p["cliente"] == "Ocasional")
            & (p["duracion"] == "30 min o mas")
        ),
        "R04": (
            p["zona"] == "Movilidad dispersa"
        ),
        "R05": (
            p["distancia"] == "Desconocida"
        ),
    }


def test_business_source_integrity(profiles, report):
    assert report["status"] == "passed"

    assert profiles["count"].sum() == 1552701

    assert report["represented_trips"] == (
        profiles["count"].sum()
    )

    assert len(profiles) == (
        report["aggregated_profiles"]
    )

    digest = hashlib.sha256(
        SOURCE.read_bytes()
    ).hexdigest()

    assert digest == report["source_sha256"]

    assert not report[
        "realized_business_benefits_verified"
    ]


def test_integrated_segment_matrix(profiles, report):
    actual = load(
        "zone_behavior_matrix.csv",
        index_col=0,
    )

    expected = profiles.pivot_table(
        index="zona",
        columns="segmento_comportamiento",
        values="count",
        aggfunc="sum",
        fill_value=0,
    ).reindex(
        index=actual.index,
        columns=actual.columns,
    )

    np.testing.assert_array_equal(
        actual.to_numpy(),
        expected.to_numpy(),
    )

    assert actual.shape == (6, 3)

    assert actual.to_numpy().sum() == (
        report["represented_trips"]
    )

    assert (actual.to_numpy() > 0).sum() == 16

    assert report[
        "observed_segment_combinations"
    ] == 16

    assert actual.loc["C0", "B1"] == 0
    assert actual.loc["C2", "B1"] == 0

    shares = load(
        "zone_behavior_pct.csv",
        index_col=0,
    )

    np.testing.assert_allclose(
        shares.to_numpy(),
        actual.div(
            actual.sum(axis=1),
            axis=0,
        ).to_numpy() * 100,
    )

    segment_shares = load(
        "behavior_zone_pct.csv",
        index_col=0,
    )

    np.testing.assert_allclose(
        segment_shares.to_numpy(),
        actual.div(
            actual.sum(axis=0),
            axis=1,
        ).to_numpy() * 100,
    )


def test_temporal_demand(profiles, report):
    dimensions = [
        "zona",
        "segmento_comportamiento",
        "horario",
        "tipo_dia",
        "mes",
    ]

    actual = load(
        "integrated_demand.csv",
        dtype={"mes": str},
    )

    expected = profiles.groupby(
        dimensions
    )["count"].sum().sort_index()

    pd.testing.assert_series_equal(
        actual.set_index(
            dimensions
        )["trips"].sort_index(),
        expected,
        check_names=False,
        check_dtype=False,
    )

    assert actual["trips"].sum() == (
        report["represented_trips"]
    )

    assert actual.groupby("mes")[
        "trips"
    ].sum().to_dict() == {
        "202504": 371341,
        "202505": 502456,
        "202506": 678904,
    }


def test_recommendation_populations(
    profiles, priorities, masks, report
):
    assert len(priorities) == 5

    for rid, mask in masks.items():
        expected = int(
            profiles.loc[mask, "count"].sum()
        )

        assert priorities.loc[
            rid, "target_trips"
        ] == expected

        assert priorities.loc[
            rid, "target_pct"
        ] == pytest.approx(
            expected
            / report["represented_trips"] * 100
        )

    assert priorities.loc[
        "R01", "target_trips"
    ] == 327461

    assert priorities.loc[
        "R02", "target_trips"
    ] == 267307

    assert priorities.loc[
        "R03", "target_trips"
    ] == 96153

    assert priorities.loc[
        "R04", "target_trips"
    ] == 356055

    assert priorities.loc[
        "R05", "target_trips"
    ] == 1828


def test_recommendation_breakdowns(
    profiles, masks, priorities
):
    actual = load(
        "recommendation_breakdowns.csv",
        dtype={"category": str},
    )

    dimensions = [
        "zona",
        "segmento_comportamiento",
        "horario",
        "tipo_dia",
        "mes",
    ]

    for rid, mask in masks.items():
        for dimension in dimensions:
            expected = profiles.loc[
                mask
            ].groupby(
                dimension
            )["count"].sum()

            expected.index = (
                expected.index.astype(str)
            )

            group = actual[
                (actual["id"] == rid)
                & (actual["dimension"] == dimension)
            ]

            assert group["category"].is_unique

            pd.testing.assert_series_equal(
                group.set_index(
                    "category"
                )["trips"].sort_index(),
                expected.sort_index(),
                check_names=False,
                check_dtype=False,
            )

            target = priorities.loc[
                rid, "target_trips"
            ]

            assert group["trips"].sum() == target

            np.testing.assert_allclose(
                group["share_of_target"],
                group["trips"] / target,
            )


def test_priority_scores(priorities, report):
    weights = report["priority_weights"]

    assert sum(weights.values()) == pytest.approx(1)

    for _, group in priorities.groupby("domain"):
        reach = (
            group["target_trips"]
            / group["target_trips"].max()
        )

        urgency = group["urgency"] / 5

        feasibility = group["feasibility"] / 5

        risk_inverse = (
            (6 - group["risk_score"]) / 5
        )

        expected = 100 * (
            weights["reach"] * reach
            + weights["urgency"] * urgency
            + weights["feasibility"] * feasibility
            + weights["risk_inverse"] * risk_inverse
        )

        np.testing.assert_allclose(
            group["priority_score"],
            expected,
        )

        assert group[
            "priority_score"
        ].between(0, 100).all()

        ordered = group.sort_values(
            "priority_rank"
        )

        assert ordered[
            "priority_score"
        ].is_monotonic_decreasing

        assert ordered[
            "priority_rank"
        ].tolist() == list(
            range(1, len(group) + 1)
        )


def test_priority_sensitivity(priorities):
    sensitivity = load(
        "priority_sensitivity.csv"
    )

    assert len(sensitivity) == 20

    schemes = {
        "Original": [0.4, 0.3, 0.2, 0.1],
        "Mayor alcance": [0.6, 0.2, 0.1, 0.1],
        "Mayor factibilidad": [0.2, 0.2, 0.5, 0.1],
        "Menor riesgo": [0.2, 0.2, 0.2, 0.4],
    }

    for scheme, weights in schemes.items():
        actual = sensitivity[
            sensitivity["weighting_scheme"] == scheme
        ].set_index("id")

        assert set(actual.index) == set(
            priorities.index
        )

        for _, group in priorities.groupby("domain"):
            expected = 100 * (
                weights[0]
                * group["target_trips"]
                / group["target_trips"].max()
                + weights[1] * group["urgency"] / 5
                + weights[2] * group["feasibility"] / 5
                + weights[3]
                * (6 - group["risk_score"]) / 5
            )

            np.testing.assert_allclose(
                actual.loc[
                    group.index,
                    "priority_score"
                ],
                expected,
            )

    assert (
        sensitivity.loc[
            sensitivity["id"] == "R01",
            "priority_rank"
        ] == 1
    ).all()


def test_hypothetical_impact_scenarios(priorities):
    scenarios = load(
        "impact_scenarios.csv"
    )

    assert len(scenarios) == 15

    assert set(scenarios["result_type"]) == {
        "hypothetical"
    }

    assert not scenarios[
        "realized_benefit_verified"
    ].any()

    for rid, group in scenarios.groupby("id"):
        assert len(group) == 3

        rates = sorted(
            group["assumed_improvement_rate"]
        )

        expected_rates = (
            [0.10, 0.25, 0.50]
            if rid == "R05"
            else [0.01, 0.03, 0.05]
        )

        np.testing.assert_allclose(
            rates,
            expected_rates,
        )

        target = priorities.loc[
            rid, "target_trips"
        ]

        assert (group["target_trips"] == target).all()

        expected = np.floor(
            target
            * group["assumed_improvement_rate"]
            + 0.5
        )

        np.testing.assert_array_equal(
            group["estimated_affected_equivalents"],
            expected.astype(int),
        )


def test_population_overlap(
    profiles, masks, priorities, report
):
    overlap = load(
        "recommendation_overlap.csv",
        index_col=0,
    )

    union = np.logical_or.reduce([
        mask.to_numpy()
        for mask in masks.values()
    ])

    expected_union = profiles.loc[
        union, "count"
    ].sum()

    assert expected_union == (
        report["unique_target_trips"]
    )

    assert expected_union == 839072

    assert report[
        "summed_target_trips_with_overlaps"
    ] == priorities["target_trips"].sum()

    for a, mask_a in masks.items():
        for b, mask_b in masks.items():
            expected = profiles.loc[
                mask_a & mask_b,
                "count"
            ].sum()

            assert overlap.loc[a, b] == expected

    assert overlap.loc["R02", "R04"] == 129724

    assert overlap.loc["R01", "R04"] == 0


def test_business_kpis(report):
    kpis = load(
        "business_kpis.csv"
    ).set_index("kpi_id")

    assert len(kpis) == 9

    expected = {
        "KPI01": 1552701,
        "KPI02": 973858,
        "KPI03": 968755,
        "KPI04": 1128557,
        "KPI05": 356055,
        "KPI06": 439115,
        "KPI07": 1828,
        "KPI08": 1045853,
        "KPI09": 148363,
    }

    total = report["represented_trips"]

    for code, numerator in expected.items():
        row = kpis.loc[code]

        assert row["numerator"] == numerator
        assert row["denominator"] == total

        value = (
            numerator
            if code == "KPI01"
            else numerator / total * 100
        )

        assert row["value"] == pytest.approx(value)

        assert row["period_start"] == "2025-04-01"
        assert row["period_end"] == "2025-06-30"

        assert (ROOT / row["source"]).is_file()

        assert row["formula"]
        assert row["business_use"]


def test_action_plan(priorities):
    plan = load(
        "business_action_plan.csv"
    ).set_index("id")

    assert len(plan) == 5

    assert set(plan.index) == set(
        priorities.index
    )

    assert set(plan["status"]) == {
        "proposed_pilot"
    }

    assert not plan["benefit_verified"].any()

    required = [
        "owner",
        "horizon",
        "action",
        "benefit",
        "risk",
        "kpi",
        "kpi_formula",
        "success",
        "guardrail",
        "additional_data",
        "validation",
    ]

    assert plan[required].notna().all().all()

    for field in required:
        assert (
            plan[field].astype(str).str.len() > 0
        ).all()

    np.testing.assert_array_equal(
        plan.loc[
            priorities.index,
            "target_trips"
        ],
        priorities["target_trips"],
    )


def test_business_notebook_and_figures():
    notebook = json.loads(
        (
            OUT
            / "05_business_intelligence.executed.ipynb"
        ).read_text(encoding="utf-8")
    )

    cells = [
        c for c in notebook["cells"]
        if c["cell_type"] == "code"
    ]

    assert cells

    for cell in cells:
        assert cell["execution_count"] is not None

        assert all(
            output["output_type"] != "error"
            for output in cell["outputs"]
        )

    figures = list(
        (OUT / "figures").glob("*.png")
    )

    assert len(figures) == 8

    for figure in figures:
        with figure.open("rb") as file:
            assert file.read(8) == bytes.fromhex("89504e470d0a1a0a")

    html = (
        OUT
        / "05_business_intelligence.executed.html"
    )

    assert html.exists()
    assert html.stat().st_size > 0
