"""Review spatial candidates with explicit operational constraints before enrichment."""
import json
from math import cos, isfinite, radians

from src.v2.bronze import atomic_json
from src.v2.business_baseline import snapshot_ref
from src.v2.preflight import ROOT
from src.v2.spatial import GRID, WINDOW, VERSION as SPATIAL_VERSION, check_cells, cell_key, frozen_profile

VERSION = "spatial_selection_v1"
MAX_NOISE_SHARE = .05
MAX_DOMINANT_SHARE = .80


def choose(candidates):
    valid = [r for r in candidates if r["clusters"] >= 2
             and r["silhouette_nonnoise"] is not None
             and isfinite(r["silhouette_nonnoise"])
             and 0 <= r["noise_trip_share"] <= MAX_NOISE_SHARE
             and 0 < r["largest_cluster_trip_share"] <= 1]
    if not valid:
        raise ValueError("No spatial configuration meets minimum coverage")
    balanced = [r for r in valid if r["largest_cluster_trip_share"] <= MAX_DOMINANT_SHARE]
    if balanced:
        ranked = sorted(balanced, key=lambda r: (-r["silhouette_nonnoise"], r["largest_cluster_trip_share"],
                                                r["noise_trip_share"], r["clusters"], r["method"]))
        return ranked[0], "coverage_and_concentration_met"
    # No hidden relaxation: return an explicitly provisional compromise.
    ranked = sorted(valid, key=lambda r: (r["largest_cluster_trip_share"], -r["silhouette_nonnoise"],
                                         r["noise_trip_share"], r["clusters"], r["method"]))
    return ranked[0], "concentration_target_not_met_review_required"


def run(root):
    import numpy as np
    import sklearn
    from sklearn.cluster import KMeans, DBSCAN, OPTICS
    from sklearn.metrics import silhouette_score, davies_bouldin_score
    from threadpoolctl import threadpool_limits
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out = root / "artifacts/v2"
    source = snapshot_ref(json.loads((out / "silver_report.json").read_text()))
    report = json.loads((out / "spatial_report.json").read_text())
    if (report["status"] != "passed" or report["source"] != source or report["version"] != SPATIAL_VERSION
            or report["sklearn_version"] != sklearn.__version__ or report["grid_degrees"] != GRID
            or report["window"] != WINDOW or len(report["candidates"]) != 29):
        raise ValueError("Unexpected spatial report or dependency version")
    datasets = {}
    for year in (2024, 2025):
        d = json.loads((out / f"spatial_cells_{year}.json").read_text())
        if (d["status"] != "passed" or d["source"] != source or d["year"] != year
                or d["version"] != SPATIAL_VERSION or d["grid_degrees"] != GRID or d["window"] != WINDOW):
            raise ValueError("Unexpected spatial cell artifact")
        check_cells(d["cells"], d["inside_trips"])
        if d["inside_trips"] + d["outside_or_invalid_trips"] != d["total_trips"]:
            raise ValueError("Spatial total mismatch")
        datasets[year] = d
    candidate, decision = choose(report["candidates"])
    rows = datasets[2024]["cells"]
    coords = np.array([[(r["lng_i"]+.5)*GRID, (r["lat_i"]+.5)*GRID] for r in rows])
    X = np.column_stack(((coords[:,0]+87.63)*111.195*cos(radians(41.88)),
                         (coords[:,1]-41.88)*111.195))
    p, name = candidate["parameters"], candidate["method"]
    if name == "KMeans":
        model = KMeans(n_clusters=p["k"], n_init=20, random_state=42)
    elif name == "DBSCAN":
        model = DBSCAN(eps=p["eps_km"], min_samples=p["min_samples"])
    elif name == "OPTICS":
        model = OPTICS(min_samples=p["min_samples"], xi=p["xi"],
                       min_cluster_size=p["min_cluster_size"], n_jobs=1)
    else:
        raise ValueError("Unknown candidate")
    with threadpool_limits(limits=2):
        labels = model.fit_predict(X)
        mask = labels >= 0
        sil = silhouette_score(X[mask], labels[mask])
        db = davies_bouldin_score(X[mask], labels[mask])
    mapping = {cell_key(r): int(label) for r,label in zip(rows, labels)}
    profiles = {str(y): frozen_profile(d["cells"], mapping) for y,d in datasets.items()}
    p24 = profiles["2024"]
    sizes = [p["trip_share"] for p in p24 if p["cluster"] >= 0]
    noise = next((p["trip_share"] for p in p24 if p["cluster"] == -1),0)
    if (len(sizes) != candidate["clusters"] or not np.isclose(noise,candidate["noise_trip_share"])
            or not np.isclose(max(sizes),candidate["largest_cluster_trip_share"])
            or not np.isclose(sil,candidate["silhouette_nonnoise"])
            or not np.isclose(db,candidate["davies_bouldin_nonnoise"])):
        raise ValueError("Refitted candidate does not reproduce reported metrics")
    for y,d in datasets.items():
        if sum(p["trips"] for p in profiles[str(y)]) != d["inside_trips"]:
            raise ValueError("Selected profile reconciliation failed")
    # Reproducible map of the proposed segmentation; larger markers indicate more trips.
    fig,ax = plt.subplots(figsize=(9,8))
    weights = np.array([r["trips"] for r in rows])
    for label in sorted(set(labels)):
        m = labels == label
        ax.scatter(coords[m,0],coords[m,1],s=4+5*np.log1p(weights[m]),
                   alpha=.6,label="Ruido" if label==-1 else "Zona "+str(label))
    ax.set_aspect(1/cos(radians(41.88)))
    ax.set_xlabel("Longitud")
    ax.set_ylabel("Latitud")
    ax.set_title("Propuesta territorial 2024 — "+name)
    ax.legend(loc="best",fontsize=7)
    fig.tight_layout()
    fig.savefig(out/"spatial_selected.png",dpi=160)
    plt.close(fig)
    result = {"status":"passed","version":VERSION,"source":source,"decision":decision,
              "selection_scope":"2024_only","thresholds":{"max_noise_trip_share":MAX_NOISE_SHARE,
              "max_dominant_trip_share":MAX_DOMINANT_SHARE},"selected":candidate,
              "smallest_cluster_trip_share_2024":min(sizes),
              "profiles":profiles,
              "coverage":report["coverage"],"grid_degrees":GRID,"window":WINDOW,
              "assignments_2024":[{"lat_i":r["lat_i"],"lng_i":r["lng_i"],"cluster":int(l)}
                                  for r,l in zip(rows,labels)],
              "all_candidates":report["candidates"],
              "limitations":["Thresholds are analytical policy, not a service standard.",
                             "Silhouette and Davies-Bouldin computed on nonnoise cells.",
                             "2025 is a frozen cell lookup; -2 new cell, -1 noise.",
                             "No travel routes, capacity, shortages or municipal boundary inferred.",
                             "No automatic production enrichment; review selected map and profiles first."]}
    atomic_json(out/"spatial_selection.json",result)
    print("=== 29 SPATIAL CONFIGURATIONS (2024) ===",flush=True)
    for c in report["candidates"]:
        print(json.dumps({k:c[k] for k in ("method","parameters","clusters","silhouette_nonnoise",
                    "noise_trip_share","largest_cluster_trip_share")},allow_nan=False))
    print(json.dumps({k:v for k,v in result.items() if k not in ("assignments_2024","all_candidates")},
                     indent=2,allow_nan=False),flush=True)


if __name__=="__main__":
    run(ROOT)
