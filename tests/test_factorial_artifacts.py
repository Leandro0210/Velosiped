import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts" / "factorial"


def read_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )


def read_csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)


@pytest.fixture(scope="module")
def data():
    return read_json("factorial_data_report.json")


@pytest.fixture(scope="module")
def report():
    return read_json("factorial_report.json")


@pytest.fixture(scope="module")
def validation():
    return read_json("factorial_validation.json")


@pytest.fixture(scope="module")
def profiles():
    return read_csv(
        "factorial_profiles.csv",
        dtype={"mes": str},
    )


def test_factorial_data_integrity(data, profiles):
    total = data["source_trips"]

    assert profiles["count"].sum() == total
    assert (profiles["count"] > 0).all()

    assert len(profiles) == data["aggregated_profiles"]

    variables = (
        data["active_variables"]
        + data["supplementary_variables"]
    )

    assert profiles[variables].notna().all().all()

    assert not profiles.duplicated(
        variables
    ).any()

    assert data["represented_trips"] == total

    assert data["verification"]["unique_rides"] == total
    assert data["verification"]["missing_behavior"] == 0
    assert data["verification"]["missing_spatial"] == 0


def test_segment_reconciliation(data, profiles):
    behavior = profiles.groupby(
        "segmento_comportamiento"
    )["count"].sum().to_dict()

    spatial = profiles.groupby(
        "zona"
    )["count"].sum().to_dict()

    assert behavior == data["behavior_totals"]
    assert spatial == data["spatial_totals"]

    assert len(behavior) == 3
    assert len(spatial) == 6

    assert "Movilidad dispersa" in spatial


def test_category_frequencies(data, profiles):
    frequencies = read_csv(
        "category_frequencies.csv",
        dtype={"category": str},
    )

    for variable, group in frequencies.groupby(
        "variable"
    ):
        assert group["trips"].sum() == data[
            "source_trips"
        ]

        assert group["share"].sum() == pytest.approx(
            1.0
        )

        expected = profiles.groupby(
            variable
        )["count"].sum()

        expected.index = expected.index.astype(str)

        actual = group.set_index("category")["trips"]

        pd.testing.assert_series_equal(
            actual.sort_index(),
            expected.sort_index(),
            check_names=False,
            check_dtype=False,
        )

    active = frequencies[
        ~frequencies["supplementary"]
    ]

    assert active["variable"].nunique() == 9
    assert len(active) == 33

    rare = active[active["rare"]]

    assert len(rare) == 4

    assert (
        rare["share"] < 0.01
    ).all()


def test_mca_eigenvalues(report):
    eigen = read_csv("mca_eigenvalues.csv")

    q = report["mca"]["variables"]
    j = report["mca"]["categories"]

    assert len(eigen) == j - q

    assert (eigen["eigenvalue"] > 0).all()

    assert eigen[
        "eigenvalue"
    ].is_monotonic_decreasing

    assert eigen["eigenvalue"].sum() == pytest.approx(
        (j - q) / q
    )

    assert eigen["inertia_pct"].sum() == pytest.approx(
        100
    )

    assert eigen["cumulative_pct"].iloc[-1] == pytest.approx(
        100
    )

    expected = eigen["eigenvalue"] > 1 / q

    assert np.array_equal(
        expected,
        eigen["above_average_inertia"],
    )


def test_mca_contributions_and_cos2(report):
    categories = read_csv(
        "mca_categories.csv"
    )

    dimensions = report["mca"][
        "dimensions_reported"
    ]

    assert len(categories) == report["mca"][
        "categories"
    ]

    cos_columns = []

    for j in range(1, dimensions + 1):
        contribution = categories[
            f"contrib_{j}_pct"
        ]

        assert (contribution >= 0).all()

        assert contribution.sum() == pytest.approx(
            100
        )

        cos_column = f"cos2_{j}"
        cos_columns.append(cos_column)

        assert categories[
            cos_column
        ].between(0, 1 + 1e-8).all()

    assert (
        categories[cos_columns].sum(axis=1)
        <= 1 + 1e-8
    ).all()


def test_mfa_group_weights():
    weights = read_csv(
        "mfa_group_weights.csv"
    )

    assert len(weights) == 3
    assert (weights["first_eigenvalue"] > 0).all()

    np.testing.assert_allclose(
        weights["metric_weight"],
        1 / weights["first_eigenvalue"],
    )

    np.testing.assert_allclose(
        weights["matrix_multiplier"],
        1 / np.sqrt(weights["first_eigenvalue"]),
    )

    np.testing.assert_allclose(
        weights["normalized_first_eigenvalue"],
        1,
    )


def test_mfa_eigenvalues_and_contributions():
    eigen = read_csv("mfa_eigenvalues.csv")

    weights = read_csv(
        "mfa_group_weights.csv"
    )

    groups = read_csv(
        "mfa_group_contributions.csv"
    )

    assert (eigen["eigenvalue"] > 0).all()

    assert eigen["eigenvalue"].sum() == pytest.approx(
        weights["normalized_inertia"].sum()
    )

    assert eigen["inertia_pct"].sum() == pytest.approx(
        100
    )

    assert len(groups) == 3

    values = groups.drop(
        columns="group"
    ).to_numpy()

    assert (values >= 0).all()

    np.testing.assert_allclose(
        values.sum(axis=0),
        100,
    )


def test_rv_matrix():
    rv = read_csv(
        "mfa_rv_matrix.csv",
        index_col=0,
    )

    assert rv.shape == (3, 3)

    assert rv.index.tolist() == rv.columns.tolist()

    assert np.isfinite(rv.to_numpy()).all()

    np.testing.assert_allclose(
        rv.to_numpy(),
        rv.to_numpy().T,
    )

    np.testing.assert_allclose(
        np.diag(rv),
        1,
    )

    assert (rv.to_numpy() >= 0).all()

    assert (
        rv.to_numpy() <= 1 + 1e-10
    ).all()


def test_independent_mathematical_validation(validation):
    assert validation["status"] == "passed"

    for error in validation[
        "full_weighted_svd_validation"
    ].values():
        assert np.isfinite(error)
        assert 0 <= error < 1e-7

    fixture = validation[
        "expanded_fixture_validation"
    ]

    assert fixture["fixture_profiles"] == 150

    assert (
        fixture["expanded_rows"]
        >= fixture["fixture_profiles"]
    )

    for key in [
        "mca_max_error",
        "mfa_max_error",
        "rv_max_error",
    ]:
        assert np.isfinite(fixture[key])
        assert 0 <= fixture[key] < 1e-8


def test_rare_category_sensitivity(data, validation):
    sensitivity = validation[
        "rare_category_sensitivity"
    ]

    assert not sensitivity[
        "production_dataset_modified"
    ]

    assert sensitivity["original_trips"] == data[
        "source_trips"
    ]

    assert sensitivity["rare_categories"] == 4

    assert (
        sensitivity["diagnostic_trips"]
        + sensitivity["excluded_trips"]
        == sensitivity["original_trips"]
    )

    assert sensitivity[
        "excluded_pct"
    ] == pytest.approx(
        sensitivity["excluded_trips"]
        / sensitivity["original_trips"] * 100
    )

    for method in ["mca", "mfa"]:
        result = sensitivity["methods"][method]

        correlations = np.array(
            result["same_axis_abs_correlations"]
        )

        similarities = np.array(
            result["first_three_subspace_similarities"]
        )

        assert len(correlations) == 5
        assert len(similarities) == 3

        assert (
            correlations <= 1 + 1e-8
        ).all()

        # Project-specific empirical stability criterion.
        assert (correlations[:3] >= 0.99).all()
        assert (similarities >= 0.99).all()

        saved = read_csv(
            f"{method}_rare_axis_correlations.csv",
            index_col=0,
        )

        np.testing.assert_allclose(
            np.abs(np.diag(saved)),
            correlations,
        )


def test_original_association_validation(data):
    report = read_json(
        "original_association_validation.json"
    )

    associations = read_csv(
        "original_association_validation.csv"
    )

    assert report["status"] == "passed"
    assert report["source_trips"] == data["source_trips"]
    assert report["validated_associations"] == 9
    assert report["count_mismatches"] == 0

    assert len(associations) == 9

    assert (
        associations["status"] == "passed"
    ).all()

    assert (
        associations["count_difference"] == 0
    ).all()

    np.testing.assert_array_equal(
        associations["raw_observed_trips"],
        associations["factorial_observed_trips"],
    )

    np.testing.assert_allclose(
        associations["raw_lift"],
        associations["factorial_lift"],
        rtol=1e-9,
    )


def test_factorial_coordinates(data, validation):
    assert validation["coordinate_validation"][
        "mca_principal_coordinates_verified"
    ]

    for method in ["mca", "mfa"]:
        table = read_csv(
            f"{method}_barycentric_coordinates.csv"
        )

        assert len(table) == 36

        assert (
            table["role"] == "active"
        ).sum() == 33

        supplementary = table[
            table["role"] == "supplementary"
        ]

        assert len(supplementary) == 3

        assert supplementary["trips"].sum() == data[
            "source_trips"
        ]

        dimensions = [
            f"dim_{j}"
            for j in range(1, 6)
        ]

        assert np.isfinite(
            table[dimensions].to_numpy()
        ).all()

        center = np.average(
            supplementary[dimensions],
            axis=0,
            weights=supplementary["trips"],
        )

        np.testing.assert_allclose(
            center,
            0,
            atol=1e-9,
        )

    principal = read_csv(
        "mca_categories.csv"
    )

    common = read_csv(
        "mca_barycentric_coordinates.csv"
    )

    active = common[
        common["role"] == "active"
    ]

    eigen = read_csv(
        "mca_eigenvalues.csv"
    )["eigenvalue"].to_numpy()[:5]

    np.testing.assert_allclose(
        active[dimensions].to_numpy()
        / np.sqrt(eigen),
        principal[dimensions].to_numpy(),
        rtol=1e-7,
        atol=1e-9,
    )


def test_axis_comparison_and_interpretation():
    corr = read_csv(
        "mca_mfa_axis_correlations.csv",
        index_col=0,
    )

    assert corr.shape == (5, 5)

    assert np.isfinite(
        corr.to_numpy()
    ).all()

    assert (
        np.abs(corr.to_numpy()) <= 1 + 1e-8
    ).all()

    interpretations = read_csv(
        "factorial_axis_interpretations.csv"
    )

    assert len(interpretations) == 6

    assert interpretations[
        ["method", "dimension"]
    ].duplicated().sum() == 0

    for method, group in interpretations.groupby(
        "method"
    ):
        assert sorted(group["dimension"]) == [1, 2, 3]

        assert group["theme"].notna().all()

    poles = read_csv(
        "factorial_axis_poles.csv",
        dtype={"category": str},
    )

    for _, group in poles.groupby(
        ["method", "dimension"]
    ):
        assert set(group["pole"]) == {
            "positivo", "negativo"
        }

        positive = group[
            group["pole"] == "positivo"
        ]

        negative = group[
            group["pole"] == "negativo"
        ]

        assert (positive["coordinate"] > 0).all()
        assert (negative["coordinate"] < 0).all()

        assert (
            group["contribution_pct"] >= 0
        ).all()


def test_factorial_business_profiles(data):
    profiles = read_csv(
        "factorial_business_profiles.csv"
    )

    assert profiles["segment_code"].nunique() == 3

    assert profiles["segment_name"].nunique() == 3

    assert profiles["segment_share"].between(
        0, 1
    ).all()

    assert profiles["global_share"].between(
        0, 1
    ).all()

    for (segment, variable), group in profiles.groupby(
        ["segment_code", "variable"]
    ):
        assert group["trips"].sum() == data[
            "behavior_totals"
        ][segment]

        assert group["segment_share"].sum() == pytest.approx(
            1
        )

    np.testing.assert_allclose(
        profiles["lift"],
        profiles["segment_share"]
        / profiles["global_share"],
    )


def test_notebook_figures_and_html():
    notebook = read_json(
        "04_factorial_analysis.executed.ipynb"
    )

    code_cells = [
        cell for cell in notebook["cells"]
        if cell["cell_type"] == "code"
    ]

    assert code_cells

    for cell in code_cells:
        assert cell["execution_count"] is not None

        assert all(
            output["output_type"] != "error"
            for output in cell["outputs"]
        )

    figures = list(
        (OUT / "figures").glob("*.png")
    )

    assert len(figures) == 12

    for figure in figures:
        with figure.open("rb") as file:
            assert file.read(8) == b"\x89PNG\r\n\x1a\n"

    html = OUT / "04_factorial_analysis.executed.html"

    assert html.exists()
    assert html.stat().st_size > 0
