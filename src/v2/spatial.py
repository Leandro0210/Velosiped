"""Spatial discovery on aggregated origin cells, with frozen 2025 coverage evaluation."""
import argparse
import json
import os
import time
from collections import defaultdict
from math import cos, radians

from src.v2.bronze import atomic_json, create_spark
from src.v2.business_baseline import snapshot_ref
from src.v2.preflight import ROOT

VERSION = "spatial_v2_v1"
GRID = 0.005
# Broad analytical window, not a municipal boundary or service-area claim.
WINDOW = {"lat_min": 41.5, "lat_max": 42.2, "lng_min": -88.1, "lng_max": -87.3}
MAX_CELLS = 10000
NEW_CELL = -2
NOISE = -1


def cell_key(row):
    return (row["lat_i"], row["lng_i"])


def check_cells(rows, expected):
    keys = set()
    total = 0
    for row in rows:
        key = cell_key(row)
        n = row["trips"]
        if key in keys or n <= 0 or not 0 <= row["member_trips"] <= n or not 0 <= row["electric_trips"] <= n:
            raise ValueError("Invalid spatial cell")
        keys.add(key)
        total += n
    if len(keys) > MAX_CELLS or total != expected:
        raise ValueError("Cell counts do not reconcile or exceed bound")
    return total


def frozen_profile(rows, mapping):
    groups = defaultdict(lambda: {"cells": 0, "trips": 0, "member_trips": 0, "electric_trips": 0})
    for row in rows:
        label = mapping.get(cell_key(row), NEW_CELL)
        g = groups[label]
        g["cells"] += 1
        for key in ("trips", "member_trips", "electric_trips"):
            g[key] += row[key]
    total = sum(r["trips"] for r in rows)
    return [{"cluster": int(label), **g, "trip_share": g["trips"] / total if total else None,
             "member_share": g["member_trips"] / g["trips"],
             "electric_share": g["electric_trips"] / g["trips"]}
            for label, g in sorted(groups.items())]


def extract(spark, root, year):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    report = json.loads((root / "artifacts/v2/silver_report.json").read_text())
    source = snapshot_ref(report)
    business = json.loads((root / "artifacts/v2/business_report.json").read_text())
    if business["status"] != "passed" or business["source"] != source:
        raise ValueError("Business baseline not certified against Silver")
    if os.environ.get("VELOSIPED_NATIVE_SILVER") != "1":
        raise ValueError("Native Compose override required")
    path = root / source["silver_path"]
    table = DeltaTable.forPath(spark, str(path))
    def verify():
        if table.detail().first()["id"] != source["silver_table_id"] or table.history(1).first()["version"] != source["silver_version"]:
            raise ValueError("Silver snapshot changed")
    verify()
    df = (spark.read.format("delta").option("versionAsOf", source["silver_version"]).load(str(path))
          .filter(F.col("eligible_bicycle_kpi") & (F.col("start_year") == year)))
    inside = F.coalesce(~F.col("dq07_invalid_start_coords") &
                        F.col("start_lat_num").between(WINDOW["lat_min"], WINDOW["lat_max"]) &
                        F.col("start_lng_num").between(WINDOW["lng_min"], WINDOW["lng_max"]), F.lit(False))
    coverage = df.agg(F.count("*").alias("total"),
                      F.count(F.when(inside, 1)).alias("inside")).first().asDict()
    annual = next(r for r in business["years"] if r["year"] == year)
    expected = next(r["trips"] for r in annual["annual"] if r["group"] == "all")
    if coverage["total"] != expected:
        raise ValueError("Spatial population differs from business baseline")
    # Integer lattice indices; round at 9 decimals before floor to stabilize floating boundary math.
    cells = (df.filter(inside)
             .withColumn("lat_i", F.floor(F.round(F.col("start_lat_num") / GRID, 9)).cast("int"))
             .withColumn("lng_i", F.floor(F.round(F.col("start_lng_num") / GRID, 9)).cast("int"))
             .groupBy("lat_i", "lng_i").agg(
                 F.count("*").alias("trips"),
                 F.count(F.when(F.col("customer_type") == "member", 1)).alias("member_trips"),
                 F.count(F.when(F.col("vehicle_type") == "electric_bike", 1)).alias("electric_trips")))
    rows = sorted([r.asDict() for r in cells.limit(MAX_CELLS + 1).collect()], key=cell_key)
    check_cells(rows, coverage["inside"])
    verify()
    result = {"status": "passed", "version": VERSION, "source": source, "year": year,
              "grid_degrees": GRID, "window": WINDOW, "total_trips": expected,
              "inside_trips": coverage["inside"], "outside_or_invalid_trips": expected - coverage["inside"],
              "cells": rows}
    atomic_json(root / f"artifacts/v2/spatial_cells_{year}.json", result)
    print(json.dumps({k: v for k, v in result.items() if k != "cells"} |
                     {"cell_count": len(rows)}, indent=2), flush=True)


def fit(root):
    import numpy as np
    from sklearn.cluster import DBSCAN, KMeans, OPTICS
    from sklearn.metrics import silhouette_score, davies_bouldin_score, adjusted_rand_score
    from sklearn.neighbors import NearestNeighbors
    from threadpoolctl import threadpool_limits
    import sklearn
    from matplotlib import use
    use("Agg")
    import matplotlib.pyplot as plt

    source = snapshot_ref(json.loads((root / "artifacts/v2/silver_report.json").read_text()))
    a, b = [json.loads((root / f"artifacts/v2/spatial_cells_{y}.json").read_text()) for y in (2024, 2025)]
    for d, year in ((a, 2024), (b, 2025)):
        if d["status"] != "passed" or d["version"] != VERSION or d["year"] != year or d["source"] != source or d["window"] != WINDOW or d["grid_degrees"] != GRID:
            raise ValueError("Incompatible spatial extraction")
        check_cells(d["cells"], d["inside_trips"])
        if d["inside_trips"] + d["outside_or_invalid_trips"] != d["total_trips"]:
            raise ValueError("Spatial coverage mismatch")
    rows = a["cells"]
    if len(rows) < 13:
        raise ValueError("Insufficient 2024 cells")
    coords = np.array([[(r["lng_i"] + 0.5) * GRID, (r["lat_i"] + 0.5) * GRID] for r in rows])
    X = np.column_stack(((coords[:, 0] + 87.63) * 111.195 * cos(radians(41.88)),
                         (coords[:, 1] - 41.88) * 111.195))
    weights = np.array([r["trips"] for r in rows], dtype=np.int64)
    candidates = []
    selected = {}

    def evaluate(method, params, model):
        start = time.perf_counter()
        with threadpool_limits(limits=2):
            labels = model.fit_predict(X)
            mask = labels >= 0
            k = len(set(labels[mask]))
            sil = db = None
            if 2 <= k < int(mask.sum()):
                sil = float(silhouette_score(X[mask], labels[mask]))
                db = float(davies_bouldin_score(X[mask], labels[mask]))
        sizes = [int(weights[labels == label].sum()) for label in set(labels) if label >= 0]
        metrics = {"method": method, "parameters": params, "clusters": k,
                   "noise_cells": int((~mask).sum()),
                   "noise_trips": int(weights[~mask].sum()),
                   "noise_trip_share": float(weights[~mask].sum() / weights.sum()),
                   "largest_cluster_trip_share": max(sizes, default=0) / int(weights.sum()),
                   "silhouette_nonnoise": sil, "davies_bouldin_nonnoise": db,
                   "fit_and_score_seconds": time.perf_counter() - start}
        candidates.append(metrics)
        return metrics, labels, model

    km = [evaluate("KMeans", {"k": k}, KMeans(n_clusters=k, n_init=20, random_state=42))
          for k in range(2, 13)]
    selected["KMeans"] = max(km, key=lambda x: x[0]["silhouette_nonnoise"] if x[0]["silhouette_nonnoise"] is not None else -2)
    for m in (5, 8, 12):
        d, _ = NearestNeighbors(n_neighbors=m).fit(X).kneighbors(X)
        sorted_d = np.sort(d[:, -1])
        span = sorted_d[-1] - sorted_d[0]
        knee = int(np.argmax(np.linspace(0, 1, len(sorted_d)) - (sorted_d - sorted_d[0]) / span)) if span > 0 else len(sorted_d)//2
        base = max(float(sorted_d[knee]), 1e-6)
        for factor in (0.75, 1.0, 1.25):
            eps = base * factor
            candidate = evaluate("DBSCAN", {"min_samples": m, "eps_km": eps, "epsilon_factor": factor, "knee_eps_km": base},
                                 DBSCAN(eps=eps, min_samples=m))
            if m == 8 and factor == 1.0:
                selected["DBSCAN"] = candidate
        for xi in (0.03, 0.05, 0.10):
            candidate = evaluate("OPTICS", {"min_samples": m, "xi": xi, "min_cluster_size": 0.02},
                                 OPTICS(min_samples=m, xi=xi, min_cluster_size=0.02, n_jobs=1))
            if m == 8 and xi == 0.05:
                selected["OPTICS"] = candidate
    output = {"status": "passed", "version": VERSION, "source": source, "sklearn_version": sklearn.__version__,
              "grid_degrees": GRID, "window": WINDOW, "discovery_year": 2024, "evaluation_year": 2025,
              "coverage": [{k: d[k] for k in ("year", "total_trips", "inside_trips", "outside_or_invalid_trips")}
                           | {"cell_count": len(d["cells"])} for d in (a, b)],
              "candidates": candidates, "reference_models": {},
              "assignment": "frozen_2024_cell_lookup; -1 noise; -2 new 2025 cell; outside window reported separately",
              "limitations": ["Unweighted cell geometry, trip counts used for profiling only.",
                              "Silhouette and DB exclude noise, so compare alongside coverage and concentration.",
                              "Window is an analytical bounding box, not official city boundary.",
                              "2025 lookup measures coverage and distribution shift, not independent predictive accuracy."]}
    assignments = [{"lat_i": r["lat_i"], "lng_i": r["lng_i"]} for r in rows]
    fig, axes = plt.subplots(1, 3, figsize=(15, 6), sharex=True, sharey=True)
    for ax, (name, (metrics, labels, model)) in zip(axes, selected.items()):
        mapping = {cell_key(r): int(label) for r, label in zip(rows, labels)}
        profiles = {"2024": frozen_profile(rows, mapping), "2025": frozen_profile(b["cells"], mapping)}
        for year, data in (("2024", a), ("2025", b)):
            if sum(g["trips"] for g in profiles[year]) != data["inside_trips"]:
                raise ValueError("Frozen profile reconciliation failed")
        output["reference_models"][name] = {"metrics": metrics, "profiles": profiles}
        for item, label in zip(assignments, labels):
            item[name] = int(label)
        for label in sorted(set(labels)):
            mask = labels == label
            ax.scatter(coords[mask, 0], coords[mask, 1], s=7, alpha=0.65,
                       color="gray" if label == -1 else None)
        ax.set_title(name)
        ax.set_xlabel("Longitud")
        ax.set_aspect(1 / cos(radians(41.88)))
    axes[0].set_ylabel("Latitud")
    fig.suptitle("Segmentación espacial 2024 — gris: ruido")
    fig.tight_layout()
    fig.savefig(root / "artifacts/v2/spatial_comparison.png", dpi=160)
    plt.close(fig)
    output["reference_label_agreement_2024_ari"] = {
        f"{x}_vs_{y}": float(adjusted_rand_score(selected[x][1], selected[y][1]))
        for x, y in (("KMeans", "DBSCAN"), ("KMeans", "OPTICS"), ("DBSCAN", "OPTICS"))}
    output["assignments_2024"] = assignments
    atomic_json(root / "artifacts/v2/spatial_report.json", output)
    print(json.dumps({k: v for k, v in output.items() if k not in ("assignments_2024", "candidates")}, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--year", type=int, choices=(2024, 2025))
    mode.add_argument("--fit", action="store_true")
    args = parser.parse_args()
    if args.fit:
        fit(ROOT)
    else:
        spark = create_spark()
        try:
            spark.conf.set("spark.sql.shuffle.partitions", "64")
            extract(spark, ROOT, args.year)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
