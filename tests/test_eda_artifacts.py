import hashlib
import json

from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
EDA = ROOT / "artifacts" / "eda"


@pytest.fixture(scope="module")
def report():
    return json.loads(
        (EDA / "eda_report.json").read_text(
            encoding="utf-8"
        )
    )


def test_dataset_integrity(report):
    assert report["total_trips"] > 0
    assert len(report["original_columns"]) == 13

    config = json.loads(
        (ROOT / "config" / "dataset.json").read_text(
            encoding="utf-8"
        )
    )

    assert [
        item["month"]
        for item in report["source_files"]
    ] == config["months"]

    for item in report["source_files"]:
        for kind in ("csv", "zip"):
            path = RAW / item[f"{kind}_file"]

            assert path.exists()
            assert path.stat().st_size == item[f"{kind}_bytes"]

            with path.open("rb") as file:
                digest = hashlib.file_digest(
                    file, "sha256"
                ).hexdigest()

            assert digest == item[f"{kind}_sha256"]


def test_aggregations(report):
    total = report["total_trips"]

    for key in (
        "monthly_trips",
        "hourly_trips",
        "customer_types",
        "bicycle_types",
    ):
        assert sum(
            row["count"] for row in report[key]
        ) == total


def test_ride_identifiers(report):
    ids = report["ride_identifiers"]

    assert ids["non_null_ids"] == report["total_trips"]

    assert (
        ids["unique_ids"]
        + report["duplicate_ride_ids"]
        == ids["non_null_ids"]
    )

    assert report["duplicate_ride_ids"] == 0


def test_missing_values(report):
    total = report["total_trips"]

    for item in report["missing_values"]:
        assert 0 <= item["null_count"] <= total

        expected = (
            item["null_count"] / total * 100
        )

        assert item["null_percentage"] == pytest.approx(
            expected, abs=0.0001
        )


def test_duration_distribution(report):
    stats = report["duration_statistics"]

    assert sum(
        item["count"]
        for item in report["duration_bins"]
    ) == stats["count"]

    assert (
        stats["min"]
        <= stats["p25"]
        <= stats["median"]
        <= stats["p75"]
        <= stats["p95"]
        <= stats["p99"]
        <= stats["max"]
    )


def test_spatial_reconciliation(report):
    assert sum(
        item["count"]
        for item in report["spatial_grid"]
    ) == report["spatial_window_trips"]

    assert (
        report["spatial_window_trips"]
        + report["spatial_outside_window"]
        == report["total_trips"]
    )


def test_notebook_execution():
    notebook = json.loads(
        (EDA / "01_eda.executed.ipynb").read_text(
            encoding="utf-8"
        )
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


def test_generated_figures():
    figures = list(
        (EDA / "figures").glob("*.png")
    )

    assert len(figures) == 8

    for figure in figures:
        assert figure.stat().st_size > 0

        with figure.open("rb") as file:
            assert file.read(8) == b"\x89PNG\r\n\x1a\n"


def test_html_report():
    path = EDA / "01_eda.executed.html"

    assert path.exists()
    assert path.stat().st_size > 0
