from pathlib import Path
import nbformat as nbf

ROOT = Path(__file__).resolve().parents[2]

nb = nbf.v4.new_notebook()
md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell

nb.cells = [
    md("""# VELOSIPED
## 02 — Clustering espacial de movilidad urbana

**Ingeniería de Datos a Gran Escala**

Fuente: Divvy, Chicago.
Periodo: abril a junio de 2025.

### Objetivo

Comparar K-Means, DBSCAN y OPTICS para descubrir
agrupaciones espaciales y oportunidades de negocio.

La unidad de análisis es la celda geográfica ocupada.
La cantidad de viajes se utiliza para evaluar el impacto
de cada agrupación, no como peso de entrenamiento.
"""),

    code("""
import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from IPython.display import display, Image
from scipy.spatial import ConvexHull
from sklearn.metrics import (
    silhouette_score,
    davies_bouldin_score,
)

ROOT = Path.cwd()

if not (ROOT / "config" / "dataset.json").exists():
    ROOT = ROOT.parent

assert (ROOT / "config" / "dataset.json").exists()

OUT = ROOT / "artifacts" / "spatial"

def run_script(path):
    subprocess.run(
        [sys.executable, str(ROOT / path)],
        cwd=ROOT,
        check=True
    )

if not (
    ROOT / "artifacts" / "eda" / "eda_report.json"
).exists():
    run_script("src/ingestion/download_data.py")
    run_script("src/preprocessing/explore_data.py")

run_script("src/segmentation/spatial_clustering.py")
run_script("src/segmentation/spatial_diagnostics.py")

report = json.loads(
    (OUT / "spatial_report.json").read_text()
)

diag = json.loads(
    (OUT / "spatial_diagnostics.json").read_text()
)

cells = pd.read_csv(
    OUT / "spatial_candidate_clusters.csv"
)

def figure(name):
    display(Image(
        filename=str(OUT / "figures" / name)
    ))

assert cells["cell_id"].is_unique
assert len(cells) == report["total_cells"]
assert cells["count"].sum() == report["represented_trips"]

print("Celdas:", len(cells))
print("Viajes:", cells["count"].sum())
print("Semilla:", report["random_seed"])
print("Scikit-learn:", report["sklearn_version"])
"""),

    md("""## 1. Preparación espacial

Se utilizan celdas de 0,005 grados y sus centros
geográficos, proyectados aproximadamente a kilómetros.

La distancia euclidiana local evita tratar los grados
de latitud y longitud como unidades equivalentes.

La agregación permite representar todos los viajes
sin entrenar OPTICS directamente sobre cada registro.

Limitación: la resolución de la cuadrícula afecta
las distancias y los resultados de los algoritmos.
"""),

    md("""## 2. K-Means

Se evalúan once valores de K mediante inercia,
Silhouette y Davies-Bouldin.

La selección principal maximiza Silhouette.
El gráfico del codo proporciona evidencia complementaria.

K-Means sirve como referencia de partición territorial,
pero favorece agrupaciones compactas alrededor
de centroides.
"""),

    code("""
km = pd.read_csv(OUT / "kmeans_experiments.csv")

display(km.round(4))

figure("01_kmeans_selection.png")

print(
    "K seleccionado:",
    report["comparison"]["K-Means"]["k"]
)
"""),

    md("""## 3. DBSCAN: selección inicial

El gráfico k-distancia ordena las distancias al vecino
correspondiente a minPts, incluyendo el propio punto.

Se utiliza la máxima separación respecto de la diagonal
normalizada como heurística para identificar el codo.

El radio obtenido es una referencia experimental,
no una garantía de optimalidad.
"""),

    code("""
db = pd.read_csv(OUT / "dbscan_sensitivity.csv")

display(db.round(4))

figure("02_dbscan_k_distance.png")

print(
    "Configuración de referencia:",
    report["comparison"]["DBSCAN"]
)
"""),

    md("""## 4. DBSCAN: sensibilidad ampliada

Se evalúan 30 configuraciones adicionales.

Criterios de selección definidos para Velosiped:

- Al menos dos clusters.
- Como máximo 30% de viajes asociados al ruido.
- Como máximo 95% de viajes en el cluster dominante.
- Priorizar Silhouette entre configuraciones elegibles.

Los límites son decisiones de diseño del proyecto
y no estándares universales.
"""),

    code("""
extended = pd.read_csv(
    OUT / "dbscan_extended_search.csv"
)

display(extended.round(4))

display(pd.DataFrame(
    [diag["dbscan_candidate"]]
).round(4))

print(
    "Configuraciones elegibles:",
    diag["eligible_configurations"]
)

figure("07_dbscan_candidate.png")
figure("08_dbscan_extended_sensitivity.png")
"""),

    md("""## 5. OPTICS: densidades variables

OPTICS genera un ordenamiento espacial y distancias
de alcanzabilidad.

Los valles del gráfico pueden representar regiones
densas, mientras que los incrementos de distancia
pueden indicar transiciones entre agrupaciones.

La extracción de clusters utiliza el método Xi.
"""),

    code("""
optics = pd.read_csv(
    OUT / "optics_sensitivity.csv"
)

display(optics.round(4))

figure("03_optics_reachability.png")
figure("05_parameter_sensitivity.png")
"""),

    code("""
density = pd.read_csv(
    OUT / "optics_density_profiles.csv"
)

display(density.round(4))

figure("09_optics_density_profiles.png")

clusters = density[
    density["optics_cluster"] != -1
]

print(
    "Distancia núcleo mediana mínima:",
    clusters["median_core_distance_km"].min()
)

print(
    "Distancia núcleo mediana máxima:",
    clusters["median_core_distance_km"].max()
)

ratio = (
    clusters["mean_trips_per_cell"].max()
    / clusters["mean_trips_per_cell"].min()
)

print(f"Relación máxima de intensidad: {ratio:.2f}")
"""),

    md("""## 6. Comparación global

Silhouette y Davies-Bouldin se calculan excluyendo
el ruido de cada modelo de densidad.

Por ello, se consideran conjuntamente cobertura,
fragmentación, distribución de viajes y métricas.
"""),

    code("""
comparison = pd.DataFrame({
    **report["comparison"],
    "DBSCAN candidato": diag["dbscan_candidate"]
}).T

display(comparison[[
    "clusters",
    "noise_cells_pct",
    "noise_trips_pct",
    "silhouette",
    "davies_bouldin",
    "fit_seconds"
]].round(4))

figure("04_spatial_comparison.png")
figure("06_cluster_demand.png")

print("ARI entre particiones:")
display(pd.DataFrame(
    [report["model_agreement"]]
))
"""),

    md("""### Comparación sobre celdas comunes

Se agrega una comparación complementaria sobre
el subconjunto que todos los modelos clasificaron.

Esto reduce la diferencia de cobertura, aunque
el subconjunto sigue siendo selectivo y no representa
necesariamente toda la ciudad.
"""),

    code("""
models = {
    "K-Means": "kmeans_cluster",
    "DBSCAN inicial": "dbscan_cluster",
    "DBSCAN candidato": "dbscan_candidate_cluster",
    "OPTICS": "optics_cluster"
}

common = np.ones(len(cells), dtype=bool)

for col in models.values():
    common &= cells[col].to_numpy() != -1

X = cells[["x_km", "y_km"]].to_numpy()

rows = []

for name, col in models.items():
    labels = cells.loc[common, col].to_numpy()
    k = len(np.unique(labels))

    row = {
        "model": name,
        "common_cells": int(common.sum()),
        "clusters": k,
        "silhouette": None,
        "davies_bouldin": None
    }

    if 2 <= k < common.sum():
        row["silhouette"] = silhouette_score(
            X[common], labels
        )

        row["davies_bouldin"] = davies_bouldin_score(
            X[common], labels
        )

    rows.append(row)

common_metrics = pd.DataFrame(rows)

display(common_metrics.round(4))

common_metrics.to_csv(
    OUT / "common_subset_metrics.csv",
    index=False
)

print(
    "Cobertura común de viajes:",
    cells.loc[common, "count"].sum()
    / cells["count"].sum()
)
"""),

    md("""## 7. Diferencias geométricas

K-Means establece fronteras según centroides.
Los modelos de densidad pueden conservar formas
espaciales más irregulares.

Se estudia la coincidencia de agrupaciones y se
calcula la ocupación de su envolvente convexa.

Una ocupación pequeña indica huecos, dispersión
o una forma irregular. Por sí sola, no demuestra
que una agrupación sea incorrecta.
"""),

    code("""
overlap = pd.read_csv(
    OUT / "optics_kmeans_overlap.csv",
    index_col=0
)

display(overlap)

assert overlap.to_numpy().sum() == cells["count"].sum()

cfg = report["configuration"]
delta = np.radians(cfg["grid_size_degrees"])
radius = cfg["earth_radius_km"]

width = (
    radius * delta
    * np.cos(np.radians(cfg["reference_latitude"]))
)

height = radius * delta

offsets = np.array([
    [-width / 2, -height / 2],
    [-width / 2, height / 2],
    [width / 2, -height / 2],
    [width / 2, height / 2],
])

geometry = []

for name, col in models.items():
    for label, group in cells.groupby(col):
        if label == -1:
            continue

        coords = group[
            ["x_km", "y_km"]
        ].to_numpy()

        corners = (
            coords[:, None, :] + offsets[None, :, :]
        ).reshape(-1, 2)

        hull_area = ConvexHull(corners).volume
        occupied_area = len(group) * width * height

        geometry.append({
            "model": name,
            "cluster": int(label),
            "cells": len(group),
            "trips": int(group["count"].sum()),
            "occupied_area_km2": occupied_area,
            "convex_hull_area_km2": hull_area,
            "occupancy_ratio": min(
                1.0, occupied_area / hull_area
            )
        })

geometry = pd.DataFrame(geometry)

display(geometry.round(4))

geometry.to_csv(
    OUT / "cluster_geometry.csv",
    index=False
)
"""),

    md("""## 8. Perfiles de negocio

Se utiliza OPTICS como propuesta principal
para explorar núcleos de movilidad.

Los nombres describen intensidad de demanda y
no identifican barrios oficiales ni usuarios individuales.
"""),

    code("""
names = {
    -1: "Movilidad dispersa",
    0: "Núcleo de baja actividad A",
    1: "Núcleo de baja actividad B",
    2: "Núcleo secundario de demanda",
    3: "Núcleo de demanda intensiva",
    4: "Núcleo de demanda moderada-baja"
}

actions = {
    -1: "Investigar cobertura y demanda dispersa",
    0: "Evaluar cobertura y costos",
    1: "Investigar oportunidades locales",
    2: "Evaluar refuerzo de capacidad",
    3: "Priorizar disponibilidad y redistribución",
    4: "Monitorear utilización"
}

profiles = density.copy()

profiles["segment_name"] = (
    profiles["optics_cluster"].map(names)
)

profiles["proposed_action"] = (
    profiles["optics_cluster"].map(actions)
)

assert profiles["segment_name"].notna().all()
assert profiles["proposed_action"].notna().all()

assert profiles["trips"].sum() == report["represented_trips"]

display(profiles.round(4))

profiles.to_csv(
    OUT / "business_spatial_profiles.csv",
    index=False
)
"""),

    md("""## 9. Conclusiones

- K-Means obtiene el mayor Silhouette en la comparación
  original, pero divide el territorio en dos macrozonas.
- DBSCAN es muy sensible al radio de búsqueda.
- El DBSCAN inicial concentra casi toda la demanda
  en un único cluster.
- El candidato distingue más regiones, aunque presenta
  fragmentación y un Silhouette bajo.
- OPTICS permite identificar núcleos con diferentes
  distancias núcleo e intensidades de demanda.
- El ruido representa información territorial útil.
- Ningún viaje se elimina por su etiqueta espacial.
- La recomendación de OPTICS es exploratoria y
  no implica superioridad universal.
- Las métricas y decisiones deben interpretarse
  considerando la resolución geográfica seleccionada.

### Siguiente etapa

Clustering escalable mediante Spark MLlib.
"""),

    code("""
assert len(km) == 11
assert len(db) == 9
assert len(extended) == 30
assert len(optics) == 9

assert len(list(
    (OUT / "figures").glob("*.png")
)) == 9

print("Experimentos:", (
    len(km) + len(db) + len(extended) + len(optics)
))

print("[OK] Velosiped spatial notebook completed")
"""),
]

nb.metadata = {
    "kernelspec": {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3"
    },
    "language_info": {
        "name": "python"
    }
}

destination = ROOT / "notebooks" / "02_spatial_clustering.ipynb"

nbf.write(nb, destination)

print(f"[OK] Notebook generated: {destination}")
