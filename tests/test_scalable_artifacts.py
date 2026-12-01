import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts" / "scalable"


def read_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )


def test_feature_integrity():
    report = read_json("feature_report.json")

    eda = json.loads(
        (
            ROOT / "artifacts/eda/eda_report.json"
        ).read_text()
    )

    total = eda["total_trips"]

    assert report["source_trips"] == total
    assert report["feature_rows"] == total
    assert report["feature_dimensions"] == 12

    verification = report["verification"]

    assert verification["rows"] == total
    assert verification["unique_rides"] == total
    assert verification["invalid_dimensions"] == 0
    assert verification["invalid_vectors"] == 0

    assert len(report["scaler_mean"]) == 8
    assert len(report["scaler_std"]) == 8

    assert np.isfinite(report["scaler_mean"]).all()
    assert np.isfinite(report["scaler_std"]).all()

    assert (np.array(report["scaler_std"]) > 0).all()


def test_full_dataset_training():
    report = read_json("clustering_report.json")
    feature = read_json("feature_report.json")

    total = feature["feature_rows"]

    assert report["algorithm"] == "BisectingKMeans"
    assert report["training_rows"] == total
    assert report["partitions"] == 16

    assert [
        row["requested_k"]
        for row in report["results"]
    ] == list(range(2, 9))

    for row in report["results"]:
        assert row["training_rows"] == total

        assert (
            row["requested_k"]
            == row["actual_clusters"]
        )

        assert -1 <= row["silhouette"] <= 1
        assert row["davies_bouldin"] >= 0
        assert row["wcss"] >= 0
        assert row["fit_seconds"] > 0

        assert sum(
            item["size"]
            for item in row["cluster_sizes"]
        ) == total

        assert (
            OUT / "models"
            / f"k_{row['requested_k']}"
        ).is_dir()


def test_model_selection():
    training = read_json("clustering_report.json")
    selected = read_json("selection_report.json")

    assert selected["selection_status"] == "finalized"
    assert selected["selected_k"] == 3
    assert selected["model_version"] == "bkm_v1"

    candidates = [
        row for row in training["results"]
        if 3 <= row["requested_k"] <= 5
    ]

    assert max(
        candidates,
        key=lambda row: row["silhouette"]
    )["requested_k"] == selected["selected_k"]

    assert min(
        candidates,
        key=lambda row: row["davies_bouldin"]
    )["requested_k"] == selected["selected_k"]

    assert selected["best_silhouette_k"] == max(
        training["results"],
        key=lambda row: row["silhouette"]
    )["requested_k"]

    assert selected["best_davies_bouldin_k"] == min(
        training["results"],
        key=lambda row: row["davies_bouldin"]
    )["requested_k"]


def test_behavior_profiles():
    training = read_json("clustering_report.json")

    profiles = pd.read_csv(
        OUT / "behavior_profiles.csv"
    )

    for k, group in profiles.groupby("k"):
        expected = next(
            row for row in training["results"]
            if row["requested_k"] == k
        )

        assert len(group) == k

        assert (
            group["trips"].sum()
            == training["training_rows"]
        )

        assert group["trips_pct"].sum() == pytest.approx(100)

        assert dict(
            zip(group["cluster"], group["trips"])
        ) == {
            item["cluster"]: item["size"]
            for item in expected["cluster_sizes"]
        }

    for column in [
        "member_share",
        "electric_share",
        "weekend_share",
        "morning_share",
        "evening_share",
        "distance_missing_share",
        "duration_missing_share",
    ]:
        assert profiles[column].between(0, 1).all()


def test_temporal_reconciliation():
    profiles = pd.read_csv(
        OUT / "behavior_profiles.csv"
    )

    expected = profiles.set_index(
        ["k", "cluster"]
    )["trips"].sort_index()

    for filename in [
        "behavior_hourly.csv",
        "behavior_monthly.csv",
    ]:
        temporal = pd.read_csv(OUT / filename)

        actual = temporal.groupby(
            ["k", "prediction"]
        )["count"].sum().sort_index()

        actual.index = actual.index.set_names(
            ["k", "cluster"]
        )

        pd.testing.assert_series_equal(
            actual,
            expected,
            check_names=False,
            check_dtype=False,
        )


def test_benchmark():
    report = read_json("benchmark_report.json")

    runs = pd.read_csv(OUT / "benchmark_runs.csv")
    summary = pd.read_csv(
        OUT / "scalability_summary.csv"
    )

    assert len(runs) == 15
    assert report["completed_runs"] == 15

    assert sorted(
        runs["fraction"].unique().tolist()
    ) == [0.1, 0.25, 0.5, 0.75, 1.0]

    assert (runs["fit_seconds"] > 0).all()
    assert (runs["actual_k"] == 3).all()
    assert (runs["partitions"] == 16).all()

    for fraction, group in runs.groupby("fraction"):
        assert len(group) == 3
        assert group["rows"].nunique() == 1
        assert sorted(group["repetition"]) == [1, 2, 3]

        expected = summary[
            summary["fraction"] == fraction
        ].iloc[0]

        assert expected["median_seconds"] == pytest.approx(
            group["fit_seconds"].median()
        )

        assert expected["rows"] == group["rows"].iloc[0]

    assert summary["rows"].is_monotonic_increasing

    assert (
        summary["rows"].iloc[-1]
        == report["total_dataset_rows"]
    )

    slope = np.polyfit(
        np.log(summary["rows"]),
        np.log(summary["median_seconds"]),
        1
    )[0]

    assert slope == pytest.approx(
        report["empirical_log_log_slope"]
    )


def test_behavior_assignments():
    report = read_json("scalable_validation.json")
    training = read_json("clustering_report.json")

    stats = report["assignment_statistics"]

    assert report["status"] == "passed"
    assert report["model_prediction_mismatches"] == 0

    assert stats["rows"] == training["training_rows"]
    assert stats["unique_rides"] == stats["rows"]
    assert stats["null_labels"] == 0
    assert stats["clusters"] == 3

    profiles = pd.read_csv(
        OUT / "business_behavior_profiles.csv"
    )

    assert profiles["segment_code"].tolist() == [
        "B0", "B1", "B2"
    ]

    assert profiles["segment_name"].is_unique
    assert profiles["proposed_action"].notna().all()

    assert profiles["trips"].sum() == stats["rows"]

    assert (
        OUT / "behavior_assignments.parquet"
    ).is_dir()


def test_metric_reference():
    reference = read_json(
        "scalable_validation.json"
    )["reference_metrics"]

    assert reference["sample_rows"] == 2000
    assert reference["sample_clusters"] == 3

    for name in [
        "davies_bouldin",
        "silhouette",
    ]:
        assert reference[f"{name}_spark"] == pytest.approx(
            reference[f"{name}_sklearn"],
            rel=1e-7,
            abs=1e-9,
        )


def test_notebook_execution():
    notebook = read_json(
        "03_scalable_clustering.executed.ipynb"
    )

    cells = [
        cell for cell in notebook["cells"]
        if cell["cell_type"] == "code"
    ]

    assert cells

    for cell in cells:
        assert cell["execution_count"] is not None

        assert all(
            output["output_type"] != "error"
            for output in cell["outputs"]
        )


def test_figures_and_html():
    figures = list(
        (OUT / "figures").glob("*.png")
    )

    assert len(figures) == 7

    for figure in figures:
        with figure.open("rb") as file:
            assert file.read(8) == b"\x89PNG\r\n\x1a\n"

    html = OUT / "03_scalable_clustering.executed.html"

    assert html.exists()
    assert html.stat().st_size > 0
