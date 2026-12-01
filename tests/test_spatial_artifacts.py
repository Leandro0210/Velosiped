import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from sklearn.cluster import DBSCAN
from sklearn.metrics import adjusted_rand_score


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts" / "spatial"


@pytest.fixture(scope="module")
def report():
    return json.loads(
        (OUT / "spatial_report.json").read_text()
    )


@pytest.fixture(scope="module")
def diagnostics():
    return json.loads(
        (OUT / "spatial_diagnostics.json").read_text()
    )


@pytest.fixture(scope="module")
def cells():
    return pd.read_csv(
        OUT / "spatial_candidate_clusters.csv"
    )


def test_spatial_integrity(report, cells):
    assert len(cells) == report["total_cells"]
    assert cells["cell_id"].is_unique
    assert (cells["count"] > 0).all()

    assert not cells.duplicated(
        ["latitude", "longitude"]
    ).any()

    assert np.isfinite(
        cells[["x_km", "y_km"]].to_numpy()
    ).all()


def test_trip_reconciliation(report, cells):
    eda = json.loads(
        (
            ROOT / "artifacts" / "eda"
            / "eda_report.json"
        ).read_text()
    )

    assert cells["count"].sum() == report["represented_trips"]

    assert (
        report["represented_trips"]
        + report["outside_spatial_window"]
        == eda["total_trips"]
    )


def test_experiment_counts(report, diagnostics):
    assert len(report["kmeans_experiments"]) == 11
    assert len(report["dbscan_sensitivity"]) == 9
    assert len(report["optics_sensitivity"]) == 9

    assert diagnostics[
        "additional_dbscan_experiments"
    ] == 30


def test_kmeans_selection(report, cells):
    best = report["comparison"]["K-Means"]

    assert best["silhouette"] == pytest.approx(
        max(
            row["silhouette"]
            for row in report["kmeans_experiments"]
        )
    )

    assert cells["kmeans_cluster"].nunique() == best["k"]
    assert (cells["kmeans_cluster"] >= 0).all()


def test_dbscan_candidate(diagnostics):
    best = diagnostics["dbscan_candidate"]

    assert best is not None
    assert best["clusters"] >= 2
    assert best["noise_trips_pct"] <= 30
    assert best["largest_cluster_trips_pct"] <= 95

    experiments = pd.read_csv(
        OUT / "dbscan_extended_search.csv"
    )

    eligible = experiments[
        (experiments["clusters"] >= 2)
        & (experiments["noise_trips_pct"] <= 30)
        & (experiments["largest_cluster_trips_pct"] <= 95)
        & experiments["silhouette"].notna()
    ].sort_values(
        [
            "silhouette",
            "noise_trips_pct",
            "davies_bouldin"
        ],
        ascending=[False, True, True]
    )

    assert len(eligible) == diagnostics[
        "eligible_configurations"
    ]

    assert best["epsilon_km"] == pytest.approx(
        eligible.iloc[0]["epsilon_km"]
    )

    assert best["min_samples"] == eligible.iloc[0][
        "min_samples"
    ]


def test_dbscan_reproducibility(diagnostics, cells):
    best = diagnostics["dbscan_candidate"]

    labels = DBSCAN(
        eps=float(best["epsilon_km"]),
        min_samples=int(best["min_samples"])
    ).fit_predict(
        cells[["x_km", "y_km"]].to_numpy()
    )

    expected = cells[
        "dbscan_candidate_cluster"
    ].to_numpy()

    assert adjusted_rand_score(
        labels, expected
    ) == pytest.approx(1.0)

    assert np.array_equal(
        labels == -1, expected == -1
    )


def test_noise_metrics(report, diagnostics, cells):
    models = [
        (
            "kmeans_cluster",
            report["comparison"]["K-Means"]
        ),
        (
            "dbscan_cluster",
            report["comparison"]["DBSCAN"]
        ),
        (
            "optics_cluster",
            report["comparison"]["OPTICS"]
        ),
        (
            "dbscan_candidate_cluster",
            diagnostics["dbscan_candidate"]
        ),
    ]

    for col, metrics in models:
        mask = cells[col] == -1

        assert mask.sum() == metrics["noise_cells"]

        assert cells.loc[
            mask, "count"
        ].sum() == metrics["noise_trips"]

        assert cells.loc[
            ~mask, col
        ].nunique() == metrics["clusters"]


def test_optics_reachability(cells):
    reach = pd.read_csv(
        OUT / "optics_reachability.csv"
    )

    assert reach["cell_id"].is_unique
    assert len(reach) == len(cells)

    assert reach["order"].tolist() == list(
        range(len(cells))
    )

    merged = cells.merge(
        reach,
        on="cell_id",
        validate="one_to_one"
    )

    assert len(merged) == len(cells)

    assert np.array_equal(
        merged["optics_cluster"],
        merged["cluster"]
    )

    assert (reach["reachability_km"] >= 0).all()
    assert np.isfinite(
        reach["reachability_km"]
    ).any()


def test_density_profiles(report):
    density = pd.read_csv(
        OUT / "optics_density_profiles.csv"
    )

    assert density["trips"].sum() == report[
        "represented_trips"
    ]

    assert density["cells"].sum() == report[
        "total_cells"
    ]

    assert density[
        "median_core_distance_km"
    ].nunique() > 1


def test_overlap(report):
    overlap = pd.read_csv(
        OUT / "optics_kmeans_overlap.csv",
        index_col=0
    )

    assert overlap.to_numpy().sum() == report[
        "represented_trips"
    ]


def test_business_profiles(report):
    profiles = pd.read_csv(
        OUT / "business_spatial_profiles.csv"
    )

    assert profiles["segment_name"].is_unique
    assert profiles["proposed_action"].notna().all()

    assert -1 in profiles["optics_cluster"].values

    assert profiles["trips"].sum() == report[
        "represented_trips"
    ]


def test_geometry():
    geometry = pd.read_csv(
        OUT / "cluster_geometry.csv"
    )

    assert not geometry.empty
    assert (geometry["occupancy_ratio"] > 0).all()
    assert (geometry["occupancy_ratio"] <= 1).all()

    assert (
        geometry["occupied_area_km2"]
        <= geometry["convex_hull_area_km2"] + 1e-7
    ).all()


def test_common_subset_metrics():
    metrics = pd.read_csv(
        OUT / "common_subset_metrics.csv"
    )

    assert len(metrics) == 4
    assert metrics["common_cells"].nunique() == 1
    assert metrics["common_cells"].iloc[0] > 0

    valid = metrics["silhouette"].dropna()

    assert valid.between(-1, 1).all()


def test_notebook_execution():
    nb = json.loads(
        (
            OUT / "02_spatial_clustering.executed.ipynb"
        ).read_text(encoding="utf-8")
    )

    code_cells = [
        cell for cell in nb["cells"]
        if cell["cell_type"] == "code"
    ]

    assert code_cells

    for cell in code_cells:
        assert cell["execution_count"] is not None

        assert all(
            output["output_type"] != "error"
            for output in cell["outputs"]
        )


def test_spatial_figures_and_html():
    figures = list(
        (OUT / "figures").glob("*.png")
    )

    assert len(figures) == 9

    for figure in figures:
        with figure.open("rb") as file:
            assert file.read(8) == b"\x89PNG\r\n\x1a\n"

    html = OUT / "02_spatial_clustering.executed.html"

    assert html.exists()
    assert html.stat().st_size > 0
