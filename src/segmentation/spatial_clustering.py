import json
import time

from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import sklearn

from sklearn.cluster import KMeans, DBSCAN, OPTICS
from sklearn.metrics import (
    silhouette_score,
    davies_bouldin_score,
    adjusted_rand_score,
)
from sklearn.neighbors import NearestNeighbors
from threadpoolctl import threadpool_limits


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "artifacts" / "spatial"
FIGURES = OUTPUT / "figures"

CONFIG = json.loads(
    (ROOT / "config" / "spatial_clustering.json")
    .read_text(encoding="utf-8")
)


def save_figure(fig, filename):
    fig.tight_layout()
    fig.savefig(
        FIGURES / filename,
        dpi=180,
        bbox_inches="tight",
    )
    plt.close(fig)


def project_coordinates(latitude, longitude):
    radius = CONFIG["earth_radius_km"]
    lat0 = np.radians(CONFIG["reference_latitude"])
    lon0 = np.radians(CONFIG["reference_longitude"])

    lat = np.radians(latitude)
    lon = np.radians(longitude)

    x = radius * (lon - lon0) * np.cos(lat0)
    y = radius * (lat - lat0)

    return np.column_stack([x, y])


def evaluate(X, labels, weights):
    mask = labels != -1
    clusters = len(np.unique(labels[mask]))
    noise_cells = int((~mask).sum())
    noise_trips = int(weights[~mask].sum())

    result = {
        "clusters": clusters,
        "cells": len(labels),
        "noise_cells": noise_cells,
        "noise_trips": noise_trips,
        "noise_cells_pct": float(
            noise_cells / len(labels) * 100
        ),
        "noise_trips_pct": float(
            noise_trips / weights.sum() * 100
        ),
        "silhouette": None,
        "davies_bouldin": None,
    }

    if 2 <= clusters < int(mask.sum()):
        result["silhouette"] = float(
            silhouette_score(X[mask], labels[mask])
        )

        result["davies_bouldin"] = float(
            davies_bouldin_score(X[mask], labels[mask])
        )

    return result


def k_distance(X, min_samples):
    model = NearestNeighbors(
        n_neighbors=min_samples,
        metric="euclidean",
    )

    model.fit(X)

    distances, _ = model.kneighbors(X)

    return np.sort(distances[:, -1])


def find_knee(distances):
    x = np.linspace(0, 1, len(distances))
    span = distances[-1] - distances[0]

    if span <= 0:
        return len(distances) // 2

    y = (distances - distances[0]) / span

    # Distance below the normalized diagonal.
    return int(np.argmax(x - y))


def fit_model(model, X):
    start = time.perf_counter()

    with threadpool_limits(limits=2):
        labels = model.fit_predict(X)

    elapsed = time.perf_counter() - start

    return labels, elapsed


def main():
    FIGURES.mkdir(parents=True, exist_ok=True)

    plt.style.use("seaborn-v0_8-whitegrid")

    report = json.loads(
        (ROOT / "artifacts" / "eda" / "eda_report.json")
        .read_text(encoding="utf-8")
    )

    df = pd.DataFrame(report["spatial_grid"])

    df = df.sort_values(
        ["latitude", "longitude"]
    ).reset_index(drop=True)

    df["cell_id"] = np.arange(len(df))

    assert not df.empty
    assert (df["count"] > 0).all()

    assert (
        df["count"].sum()
        == report["spatial_window_trips"]
    )

    # EDA coordinates identify the lower cell corner.
    # Use the geographic center of each cell.
    half_cell = CONFIG["grid_size_degrees"] / 2

    df["center_lat"] = df["latitude"] + half_cell
    df["center_lng"] = df["longitude"] + half_cell

    X = project_coordinates(
        df["center_lat"].to_numpy(),
        df["center_lng"].to_numpy(),
    )

    weights = df["count"].to_numpy()

    df["x_km"] = X[:, 0]
    df["y_km"] = X[:, 1]

    print(f"[INFO] Spatial cells: {len(df):,}")
    print(f"[INFO] Represented trips: {weights.sum():,}")

    # ----------------------------------------
    # 1. K-MEANS: model selection
    # ----------------------------------------

    km_results = []
    km_labels = {}

    for k in CONFIG["kmeans"]["k_values"]:
        model = KMeans(
            n_clusters=k,
            n_init=CONFIG["kmeans"]["n_init"],
            random_state=CONFIG["random_seed"],
        )

        labels, elapsed = fit_model(model, X)

        metrics = evaluate(X, labels, weights)

        metrics.update({
            "k": k,
            "inertia": float(model.inertia_),
            "fit_seconds": elapsed,
        })

        km_results.append(metrics)
        km_labels[k] = labels

    best_km = max(
        km_results,
        key=lambda row: row["silhouette"]
        if row["silhouette"] is not None
        else -np.inf,
    )

    best_k = best_km["k"]

    df["kmeans_cluster"] = km_labels[best_k]

    print(f"\n[OK] Selected K-Means k: {best_k}")

    fig, axes = plt.subplots(
        1, 2, figsize=(12, 5)
    )

    axes[0].plot(
        [r["k"] for r in km_results],
        [r["inertia"] for r in km_results],
        marker="o",
    )

    axes[0].set_title("K-Means: método del codo")
    axes[0].set_xlabel("Número de clusters")
    axes[0].set_ylabel("Inercia (km²)")

    axes[1].plot(
        [r["k"] for r in km_results],
        [r["silhouette"] for r in km_results],
        marker="o",
    )

    axes[1].axvline(
        best_k,
        color="orange",
        linestyle="--",
    )

    axes[1].set_title("Selección mediante Silhouette")
    axes[1].set_xlabel("Número de clusters")

    save_figure(fig, "01_kmeans_selection.png")

    # ----------------------------------------
    # 2. DBSCAN: k-distance and sensitivity
    # ----------------------------------------

    db_results = []
    db_reference = None
    db_reference_labels = None

    fig, ax = plt.subplots(figsize=(11, 5))

    for m in CONFIG["dbscan"]["min_samples_values"]:
        distances = k_distance(X, m)
        knee = find_knee(distances)

        epsilon = max(
            float(distances[knee]),
            1e-6,
        )

        ax.plot(
            distances,
            label=f"minPts={m}",
        )

        ax.scatter(
            knee,
            epsilon,
            s=45,
        )

        for factor in CONFIG["dbscan"]["epsilon_factors"]:
            eps = epsilon * factor

            model = DBSCAN(
                eps=eps,
                min_samples=m,
                metric="euclidean",
            )

            labels, elapsed = fit_model(model, X)

            metrics = evaluate(X, labels, weights)

            metrics.update({
                "min_samples": m,
                "epsilon_km": eps,
                "knee_epsilon_km": epsilon,
                "knee_index": knee,
                "epsilon_factor": factor,
                "fit_seconds": elapsed,
            })

            db_results.append(metrics)

            if (
                m == CONFIG["dbscan"]["reference_min_samples"]
                and factor == 1.0
            ):
                db_reference = metrics
                db_reference_labels = labels

    assert db_reference_labels is not None

    df["dbscan_cluster"] = db_reference_labels

    ax.set_title("DBSCAN: gráfico k-distancia")
    ax.set_xlabel("Celdas ordenadas")
    ax.set_ylabel("Distancia al vecino (km)")
    ax.legend()

    save_figure(fig, "02_dbscan_k_distance.png")

    print("\n[OK] DBSCAN reference:")
    print(json.dumps(db_reference, indent=2))

    # ----------------------------------------
    # 3. OPTICS: reachability and sensitivity
    # ----------------------------------------

    optics_results = []
    optics_reference = None
    optics_reference_labels = None
    optics_reference_model = None

    for m in CONFIG["optics"]["min_samples_values"]:
        for xi in CONFIG["optics"]["xi_values"]:
            model = OPTICS(
                min_samples=m,
                xi=xi,
                min_cluster_size=(
                    CONFIG["optics"]["min_cluster_size"]
                ),
                cluster_method="xi",
                metric="euclidean",
                n_jobs=1,
            )

            labels, elapsed = fit_model(model, X)

            metrics = evaluate(X, labels, weights)

            metrics.update({
                "min_samples": m,
                "xi": xi,
                "min_cluster_size": (
                    CONFIG["optics"]["min_cluster_size"]
                ),
                "fit_seconds": elapsed,
            })

            optics_results.append(metrics)

            if (
                m == CONFIG["optics"]["reference_min_samples"]
                and xi == CONFIG["optics"]["reference_xi"]
            ):
                optics_reference = metrics
                optics_reference_labels = labels
                optics_reference_model = model

    assert optics_reference_labels is not None

    df["optics_cluster"] = optics_reference_labels

    ordering = optics_reference_model.ordering_

    reachability = (
        optics_reference_model.reachability_[ordering]
    )

    ordered_labels = optics_reference_labels[ordering]

    positions = np.arange(len(ordering))

    fig, ax = plt.subplots(figsize=(13, 5))

    for label in np.unique(ordered_labels):
        mask = (
            (ordered_labels == label)
            & np.isfinite(reachability)
        )

        ax.scatter(
            positions[mask],
            reachability[mask],
            s=9,
            color="gray" if label == -1 else None,
            label=(
                "Ruido" if label == -1
                else f"Cluster {label}"
            ),
        )

    ax.set_title("OPTICS: gráfico de alcanzabilidad")
    ax.set_xlabel("Orden de procesamiento OPTICS")
    ax.set_ylabel("Distancia de alcanzabilidad (km)")

    save_figure(fig, "03_optics_reachability.png")

    pd.DataFrame({
        "order": positions,
        "cell_id": df["cell_id"].to_numpy()[ordering],
        "reachability_km": reachability,
        "cluster": ordered_labels,
    }).to_csv(
        OUTPUT / "optics_reachability.csv",
        index=False,
    )

    print("\n[OK] OPTICS reference:")
    print(json.dumps(optics_reference, indent=2))

    # ----------------------------------------
    # 4. Spatial comparison
    # ----------------------------------------

    models = {
        "K-Means": df["kmeans_cluster"].to_numpy(),
        "DBSCAN": db_reference_labels,
        "OPTICS": optics_reference_labels,
    }

    fig, axes = plt.subplots(
        1, 3, figsize=(18, 8),
        sharex=True, sharey=True,
    )

    for ax, (name, labels) in zip(
        axes, models.items()
    ):
        for label in np.unique(labels):
            mask = labels == label

            ax.scatter(
                X[mask, 0],
                X[mask, 1],
                s=12,
                alpha=0.8,
                color="gray" if label == -1 else None,
            )

        ax.set_title(name)
        ax.set_xlabel("Este / Oeste (km)")
        ax.set_aspect("equal")

    axes[0].set_ylabel("Norte / Sur (km)")

    save_figure(fig, "04_spatial_comparison.png")

    # ----------------------------------------
    # 5. Parameter sensitivity
    # ----------------------------------------

    db_df = pd.DataFrame(db_results)
    opt_df = pd.DataFrame(optics_results)
    km_df = pd.DataFrame(km_results)

    db_df.to_csv(
        OUTPUT / "dbscan_sensitivity.csv",
        index=False,
    )

    opt_df.to_csv(
        OUTPUT / "optics_sensitivity.csv",
        index=False,
    )

    km_df.to_csv(
        OUTPUT / "kmeans_experiments.csv",
        index=False,
    )

    fig, axes = plt.subplots(
        2, 2, figsize=(12, 9)
    )

    for m, group in db_df.groupby("min_samples"):
        axes[0, 0].plot(
            group["epsilon_factor"],
            group["clusters"],
            marker="o",
            label=f"minPts={m}",
        )

        axes[0, 1].plot(
            group["epsilon_factor"],
            group["noise_cells_pct"],
            marker="o",
            label=f"minPts={m}",
        )

    for m, group in opt_df.groupby("min_samples"):
        axes[1, 0].plot(
            group["xi"],
            group["clusters"],
            marker="o",
            label=f"minPts={m}",
        )

        axes[1, 1].plot(
            group["xi"],
            group["noise_cells_pct"],
            marker="o",
            label=f"minPts={m}",
        )

    titles = [
        "DBSCAN: número de clusters",
        "DBSCAN: ruido (%)",
        "OPTICS: número de clusters",
        "OPTICS: ruido (%)",
    ]

    for i, ax in enumerate(axes.flat):
        ax.set_title(titles[i])

        ax.set_xlabel(
            "Factor de epsilon" if i < 2 else "Xi"
        )

        ax.legend()

    save_figure(fig, "05_parameter_sensitivity.png")

    # ----------------------------------------
    # 6. Business profiles
    # ----------------------------------------

    profiles = []

    for name, labels in models.items():
        for label in np.unique(labels):
            mask = labels == label

            trips = int(weights[mask].sum())

            profiles.append({
                "model": name,
                "cluster": int(label),
                "is_noise": bool(label == -1),
                "cells": int(mask.sum()),
                "trips": trips,
                "trips_pct": float(
                    trips / weights.sum() * 100
                ),
                "trips_per_cell": float(
                    trips / mask.sum()
                ),
                "weighted_latitude": float(
                    np.average(
                        df.loc[mask, "center_lat"],
                        weights=weights[mask],
                    )
                ),
                "weighted_longitude": float(
                    np.average(
                        df.loc[mask, "center_lng"],
                        weights=weights[mask],
                    )
                ),
            })

    profiles_df = pd.DataFrame(profiles)

    profiles_df.to_csv(
        OUTPUT / "cluster_profiles.csv",
        index=False,
    )

    fig, axes = plt.subplots(
        1, 3, figsize=(18, 5)
    )

    for ax, name in zip(axes, models):
        group = profiles_df[
            profiles_df["model"] == name
        ]

        labels = [
            "Ruido" if label == -1 else str(label)
            for label in group["cluster"]
        ]

        ax.bar(
            labels,
            group["trips_pct"],
            color=[
                "gray" if label == -1 else "teal"
                for label in group["cluster"]
            ],
        )

        ax.set_title(name)
        ax.set_xlabel("Cluster")
        ax.set_ylabel("Viajes representados (%)")
        ax.tick_params(axis="x", rotation=45)

    save_figure(fig, "06_cluster_demand.png")

    # ----------------------------------------
    # 7. Results and reconciliation
    # ----------------------------------------

    df.to_csv(
        OUTPUT / "spatial_clusters.csv",
        index=False,
    )

    comparison = {
        "K-Means": best_km,
        "DBSCAN": db_reference,
        "OPTICS": optics_reference,
    }

    for name in models:
        group = profiles_df[
            profiles_df["model"] == name
        ]

        assert group["trips"].sum() == weights.sum()
        assert group["cells"].sum() == len(df)

    agreement = {
        "kmeans_dbscan_ari": float(
            adjusted_rand_score(
                models["K-Means"],
                models["DBSCAN"],
            )
        ),
        "kmeans_optics_ari": float(
            adjusted_rand_score(
                models["K-Means"],
                models["OPTICS"],
            )
        ),
        "dbscan_optics_ari": float(
            adjusted_rand_score(
                models["DBSCAN"],
                models["OPTICS"],
            )
        ),
    }

    result = {
        "unit_of_analysis": "occupied_grid_cell",
        "distance_unit": "km",
        "grid_size_degrees": (
            CONFIG["grid_size_degrees"]
        ),
        "total_cells": len(df),
        "represented_trips": int(weights.sum()),
        "outside_spatial_window": (
            report["spatial_outside_window"]
        ),
        "random_seed": CONFIG["random_seed"],
        "sklearn_version": sklearn.__version__,
        "source_files": report["source_files"],
        "configuration": CONFIG,
        "comparison": comparison,
        "model_agreement": agreement,
        "kmeans_experiments": km_results,
        "dbscan_sensitivity": db_results,
        "optics_sensitivity": optics_results,
        "profiles": profiles,
    }

    (OUTPUT / "spatial_report.json").write_text(
        json.dumps(
            result,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )

    print("\n=== MODEL COMPARISON ===")

    summary = pd.DataFrame(comparison).T

    print(
        summary[[
            "clusters",
            "noise_cells",
            "noise_cells_pct",
            "noise_trips_pct",
            "silhouette",
            "davies_bouldin",
            "fit_seconds",
        ]].to_string()
    )

    print("\n=== CLUSTER PROFILES ===")

    print(
        profiles_df[[
            "model",
            "cluster",
            "cells",
            "trips",
            "trips_pct",
        ]].to_string(index=False)
    )

    print("\n[OK] All spatial cells reconciled")
    print("[OK] All represented trips reconciled")
    print("[OK] Spatial clustering completed")


if __name__ == "__main__":
    main()
