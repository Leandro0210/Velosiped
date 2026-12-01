import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from sklearn.cluster import DBSCAN
from sklearn.neighbors import NearestNeighbors

from spatial_clustering import (
    evaluate,
    fit_model,
    save_figure,
)


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "artifacts" / "spatial"


def main():
    report = json.loads(
        (OUTPUT / "spatial_report.json")
        .read_text(encoding="utf-8")
    )

    cells = pd.read_csv(
        OUTPUT / "spatial_clusters.csv"
    )

    X = cells[["x_km", "y_km"]].to_numpy()
    weights = cells["count"].to_numpy()

    total = int(weights.sum())

    assert total == report["represented_trips"]
    assert cells["cell_id"].is_unique

    print("\n=== DBSCAN ORIGINAL EXPERIMENTS ===")

    original = pd.DataFrame(
        report["dbscan_sensitivity"]
    )

    print(original[[
        "min_samples",
        "epsilon_km",
        "clusters",
        "noise_cells_pct",
        "noise_trips_pct",
        "silhouette",
        "davies_bouldin",
    ]].round(4).to_string(index=False))

    # Additional parameter search.
    # Distances are expressed in kilometers.
    eps_values = [
        0.45, 0.55, 0.65, 0.75, 0.85,
        0.95, 1.05, 1.15, 1.25, 1.35,
    ]

    min_samples_values = [5, 8, 12]

    results = []
    all_labels = {}

    for m in min_samples_values:
        for eps in eps_values:
            model = DBSCAN(
                eps=eps,
                min_samples=m,
                metric="euclidean",
            )

            labels, elapsed = fit_model(model, X)

            row = evaluate(X, labels, weights)

            assigned = labels != -1

            cluster_trips = [
                int(weights[labels == label].sum())
                for label in np.unique(labels[assigned])
            ]

            largest_pct = (
                max(cluster_trips) / total * 100
                if cluster_trips else 0.0
            )

            row.update({
                "min_samples": m,
                "epsilon_km": eps,
                "fit_seconds": elapsed,
                "largest_cluster_trips_pct": largest_pct,
            })

            results.append(row)
            all_labels[(m, eps)] = labels

    experiments = pd.DataFrame(results)

    experiments.to_csv(
        OUTPUT / "dbscan_extended_search.csv",
        index=False,
    )

    print("\n=== EXTENDED DBSCAN SEARCH ===")

    print(experiments[[
        "min_samples",
        "epsilon_km",
        "clusters",
        "noise_cells_pct",
        "noise_trips_pct",
        "largest_cluster_trips_pct",
        "silhouette",
        "davies_bouldin",
    ]].round(4).to_string(index=False))

    # Explicit business-oriented screening criteria.
    # These thresholds are project design assumptions,
    # not universal clustering standards.
    eligible = experiments[
        (experiments["clusters"] >= 2)
        & (experiments["noise_trips_pct"] <= 30)
        & (
            experiments["largest_cluster_trips_pct"]
            <= 95
        )
        & experiments["silhouette"].notna()
    ].sort_values(
        [
            "silhouette",
            "noise_trips_pct",
            "davies_bouldin",
        ],
        ascending=[False, True, True],
    )

    candidate = None
    candidate_profiles = []

    if not eligible.empty:
        best = eligible.iloc[0]

        key = (
            int(best["min_samples"]),
            float(best["epsilon_km"]),
        )

        candidate = best.to_dict()
        labels = all_labels[key]

        cells["dbscan_candidate_cluster"] = labels

        cells.to_csv(
            OUTPUT / "spatial_candidate_clusters.csv",
            index=False,
        )

        for label in np.unique(labels):
            mask = labels == label

            candidate_profiles.append({
                "cluster": int(label),
                "cells": int(mask.sum()),
                "trips": int(weights[mask].sum()),
                "trips_pct": float(
                    weights[mask].sum() / total * 100
                ),
            })

        print("\n=== DBSCAN CANDIDATE ===")

        print(best.to_string())

        print("\n=== CANDIDATE PROFILES ===")

        print(pd.DataFrame(
            candidate_profiles
        ).round(4).to_string(index=False))

        fig, ax = plt.subplots(figsize=(9, 9))

        for label in np.unique(labels):
            mask = labels == label

            ax.scatter(
                X[mask, 0],
                X[mask, 1],
                s=16,
                color="gray" if label == -1 else None,
                label=(
                    "Ruido" if label == -1
                    else f"Cluster {label}"
                ),
            )

        ax.set_aspect("equal")
        ax.set_title(
            f"DBSCAN candidato: eps={key[1]} km, "
            f"minPts={key[0]}"
        )
        ax.set_xlabel("Este/Oeste (km)")
        ax.set_ylabel("Norte/Sur (km)")

        save_figure(
            fig, "07_dbscan_candidate.png"
        )

        assert sum(
            row["trips"]
            for row in candidate_profiles
        ) == total

    else:
        print(
            "\n[INFO] No candidate satisfies "
            "all business screening criteria."
        )

    # Visualize parameter sensitivity.
    fig, axes = plt.subplots(
        1, 3, figsize=(16, 5)
    )

    for m, group in experiments.groupby("min_samples"):
        axes[0].plot(
            group["epsilon_km"],
            group["clusters"],
            marker="o",
            label=f"minPts={m}",
        )

        axes[1].plot(
            group["epsilon_km"],
            group["noise_trips_pct"],
            marker="o",
            label=f"minPts={m}",
        )

        axes[2].plot(
            group["epsilon_km"],
            group["largest_cluster_trips_pct"],
            marker="o",
            label=f"minPts={m}",
        )

    titles = [
        "Número de clusters",
        "Viajes asociados al ruido (%)",
        "Viajes en el cluster mayor (%)",
    ]

    for ax, title in zip(axes, titles):
        ax.set_title(title)
        ax.set_xlabel("Epsilon (km)")
        ax.legend()

    save_figure(
        fig, "08_dbscan_extended_sensitivity.png"
    )

    print("\n=== OPTICS ORIGINAL EXPERIMENTS ===")

    optics = pd.DataFrame(
        report["optics_sensitivity"]
    )

    print(optics[[
        "min_samples",
        "xi",
        "clusters",
        "noise_cells_pct",
        "noise_trips_pct",
        "silhouette",
        "davies_bouldin",
    ]].round(4).to_string(index=False))

    # Quantitative density diagnostics.
    reach = pd.read_csv(
        OUTPUT / "optics_reachability.csv"
    )

    reach["reachability_km"] = reach[
        "reachability_km"
    ].replace([np.inf, -np.inf], np.nan)

    assert reach["cell_id"].is_unique

    merged = cells.merge(
        reach[["cell_id", "reachability_km"]],
        on="cell_id",
        how="inner",
        validate="one_to_one",
    )

    assert len(merged) == len(cells)

    m = int(
        report["comparison"]["OPTICS"]["min_samples"]
    )

    neighbors = NearestNeighbors(
        n_neighbors=m
    ).fit(X)

    distances, _ = neighbors.kneighbors(X)

    core_distances = pd.DataFrame({
        "cell_id": cells["cell_id"],
        "core_distance_km": distances[:, -1],
    })

    merged = merged.merge(
        core_distances,
        on="cell_id",
        validate="one_to_one",
    )

    density = merged.groupby(
        "optics_cluster"
    ).agg(
        cells=("cell_id", "size"),
        trips=("count", "sum"),
        median_reachability_km=(
            "reachability_km", "median"
        ),
        median_core_distance_km=(
            "core_distance_km", "median"
        ),
        median_trips_per_cell=("count", "median"),
    ).reset_index()

    density["mean_trips_per_cell"] = (
        density["trips"] / density["cells"]
    )

    density["trips_pct"] = (
        density["trips"] / total * 100
    )

    density.to_csv(
        OUTPUT / "optics_density_profiles.csv",
        index=False,
    )

    print("\n=== OPTICS DENSITY PROFILES ===")

    print(density.round(4).to_string(index=False))

    fig, axes = plt.subplots(
        1, 2, figsize=(13, 5)
    )

    names = [
        "Ruido" if c == -1 else f"C{c}"
        for c in density["optics_cluster"]
    ]

    axes[0].bar(
        names,
        density["median_reachability_km"],
        color="teal",
    )

    axes[0].set_title("Alcanzabilidad mediana")
    axes[0].set_ylabel("Kilómetros")

    axes[1].bar(
        names,
        density["mean_trips_per_cell"],
        color="darkorange",
    )

    axes[1].set_title("Demanda media por celda")
    axes[1].set_ylabel("Viajes por celda")

    save_figure(
        fig, "09_optics_density_profiles.png"
    )

    # Compare how K-Means divides density-based zones.
    overlap = pd.crosstab(
        cells["optics_cluster"],
        cells["kmeans_cluster"],
        values=cells["count"],
        aggfunc="sum",
    ).fillna(0).astype(int)

    overlap.to_csv(
        OUTPUT / "optics_kmeans_overlap.csv"
    )

    assert overlap.to_numpy().sum() == total

    print("\n=== OPTICS VS K-MEANS: TRIP OVERLAP ===")
    print(overlap.to_string())

    assert density["trips"].sum() == total
    assert density["cells"].sum() == len(cells)

    diagnostics = {
        "total_cells": len(cells),
        "represented_trips": total,
        "additional_dbscan_experiments": len(results),
        "selection_criteria": {
            "minimum_clusters": 2,
            "maximum_noise_trips_pct": 30,
            "maximum_largest_cluster_trips_pct": 95,
            "ranking": [
                "silhouette_desc",
                "noise_trips_pct_asc",
                "davies_bouldin_asc",
            ],
        },
        "eligible_configurations": len(eligible),
        "dbscan_candidate": candidate,
        "candidate_profiles": candidate_profiles,
        "optics_density_profiles": json.loads(
            density.to_json(orient="records")
        ),
    }

    (OUTPUT / "spatial_diagnostics.json").write_text(
        json.dumps(
            diagnostics,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print("\n[OK] Spatial diagnostics completed")
    print("[OK] All trips reconciled")
    print("[OK] Diagnostic report generated")


if __name__ == "__main__":
    main()
