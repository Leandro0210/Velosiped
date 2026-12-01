from pathlib import Path

import nbformat as nbf


ROOT = Path(__file__).resolve().parents[2]

nb = nbf.v4.new_notebook()
md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell

nb.cells = [
    md("""# VELOSIPED
## 03 — Clustering escalable con Spark MLlib

**Ingeniería de Datos a Gran Escala**

Fuente: Divvy, Chicago.
Periodo: abril a junio de 2025.

### Objetivo

Descubrir patrones de comportamiento sobre todos
los viajes mediante Bisecting K-Means y evaluar
la calidad, interpretabilidad y escalabilidad del modelo.
"""),

    code("""
import json
import os
import subprocess
import sys

from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from IPython.display import display

ROOT = Path.cwd()

if not (ROOT / "config" / "dataset.json").exists():
    ROOT = ROOT.parent

assert (ROOT / "config" / "dataset.json").exists()

OUT = ROOT / "artifacts" / "scalable"
FIGURES = OUT / "figures"

FIGURES.mkdir(parents=True, exist_ok=True)

config = json.loads(
    (ROOT / "config" / "scalable_clustering.json")
    .read_text()
)

def run_python(script):
    subprocess.run(
        [sys.executable, str(ROOT / script)],
        cwd=ROOT,
        check=True
    )

def run_spark(script):
    subprocess.run(
        [
            "spark-submit",
            "--driver-memory",
            config["driver_memory"],
            str(ROOT / script)
        ],
        cwd=ROOT,
        check=True
    )

required = [
    "feature_report.json",
    "clustering_report.json",
    "selection_report.json",
    "benchmark_report.json",
    "scalable_validation.json",
    "business_behavior_profiles.csv",
    "benchmark_runs.csv",
    "scalability_summary.csv",
    "behavior_hourly.csv",
    "behavior_monthly.csv",
    "model_comparison.csv",
]

force = os.environ.get(
    "VELOSIPED_REBUILD_SCALABLE"
) == "1"

if force or not all(
    (OUT / name).exists() for name in required
):
    if not (ROOT / "data/raw/manifest.json").exists():
        run_python("src/ingestion/download_data.py")

    if not (
        ROOT / "artifacts/eda/eda_report.json"
    ).exists():
        run_python("src/preprocessing/explore_data.py")

    for script in [
        "prepare_features.py",
        "scalable_clustering.py",
        "profile_behavior.py",
        "benchmark_scalability.py",
        "validate_scalable.py",
    ]:
        run_spark("src/segmentation/" + script)

def load_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )

feature = load_json("feature_report.json")
training = load_json("clustering_report.json")
selection = load_json("selection_report.json")
benchmark = load_json("benchmark_report.json")
validation = load_json("scalable_validation.json")

assert validation["status"] == "passed"
assert selection["selection_status"] == "finalized"

total = training["training_rows"]

plt.style.use("seaborn-v0_8-whitegrid")

plt.rcParams.update({
    "figure.figsize": (11, 5),
    "figure.dpi": 120,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.titleweight": "bold",
    "font.size": 11,
})

PRIMARY = "#147D78"
COLORS = ["#147D78", "#D6A44F", "#5285B4"]

def finish(name):
    plt.tight_layout()
    plt.savefig(
        FIGURES / name,
        dpi=180,
        bbox_inches="tight"
    )
    plt.show()
    plt.close()

print("Viajes:", total)
print("Spark:", training["spark_version"])
print("Configuración:", training["spark_master"])
print("Semilla:", config["random_seed"])
"""),

    md("""## 1. Ingeniería de características

Se utilizan ocho características continuas
estandarizadas y cuatro indicadores binarios.

Las variables temporales se representan de forma
cíclica mediante seno y coseno.

La distancia geográfica se calcula mediante Haversine
y no equivale a la distancia real de la ruta.

Las medianas se utilizan para imputar información
inválida. Los percentiles 99 aproximados limitan
las variables extremas del modelo.

Los registros originales se conservan.
"""),

    code("""
display(pd.DataFrame({
    "feature": (
        feature["continuous_features"]
        + feature["binary_features"]
    ),
    "transformation": (
        ["StandardScaler"] * 8
        + ["Binary 0/1"] * 4
    )
}))

display(pd.DataFrame(
    [feature["quality"]]
).T.rename(columns={0: "value"}))

display(pd.DataFrame([
    feature["imputation"] | feature["caps"]
]).T)

assert feature["feature_rows"] == total

assert feature["verification"]["invalid_vectors"] == 0

assert feature["verification"]["invalid_dimensions"] == 0

print("Dimensiones:", feature["feature_dimensions"])
print("[OK] Todos los viajes conservados")
"""),

    md("""## 2. Bisecting K-Means

Es un algoritmo jerárquico divisivo que comienza
con una agrupación y realiza divisiones sucesivas.

Se evalúan siete configuraciones de K, utilizando
el dataset completo en cada entrenamiento.

Silhouette utiliza distancia euclidiana cuadrática.
Davies-Bouldin utiliza distancia euclidiana.
"""),

    code("""
models = pd.read_csv(OUT / "model_comparison.csv")

display(models.round(4))

fig, axes = plt.subplots(1, 2, figsize=(13, 5))

for ax, metric, title in [
    (
        axes[0],
        "silhouette",
        "Silhouette — mayor es mejor"
    ),
    (
        axes[1],
        "davies_bouldin",
        "Davies-Bouldin — menor es mejor"
    ),
]:
    ax.plot(
        models["requested_k"],
        models[metric],
        marker="o",
        color=PRIMARY,
        linewidth=2.5
    )

    ax.axvline(
        selection["selected_k"],
        color=COLORS[1],
        linestyle="--",
        label="Modelo seleccionado"
    )

    ax.set_title(title)
    ax.set_xlabel("Número de clusters")
    ax.legend()

finish("01_model_metrics.png")
"""),

    code("""
fig, ax = plt.subplots()

ax.plot(
    models["requested_k"],
    models["wcss"],
    marker="o",
    color=PRIMARY
)

ax.set_title("Dispersión interna según K")
ax.set_xlabel("Número de clusters")
ax.set_ylabel("WCSS")

finish("02_wcss.png")
"""),

    code("""
fig, ax = plt.subplots()

bars = ax.bar(
    models["requested_k"],
    models["fit_seconds"],
    color=PRIMARY
)

ax.bar_label(
    bars,
    labels=[
        f"{v:.1f}"
        for v in models["fit_seconds"]
    ],
    padding=3
)

ax.set_ylim(
    0,
    models["fit_seconds"].max() * 1.15
)

ax.set_title("Costo de entrenamiento según K")
ax.set_xlabel("Número de clusters")
ax.set_ylabel("Segundos")

finish("03_model_training_time.png")
"""),

    md("""## 3. Selección del modelo

Las métricas no coinciden sobre el mejor K.

K=2 maximiza Silhouette, mientras que K=8
minimiza Davies-Bouldin.

Se considera un rango gerencial de tres a cinco
segmentos como decisión de diseño del proyecto.

K=3 obtiene las mejores dos métricas dentro
de ese rango y permite distinguir perfiles de
corta, intermedia y mayor extensión.

Los valores bajos de Silhouette indican patrones
solapados. El modelo no demuestra la existencia
de grupos naturales perfectamente separados.
"""),

    code("""
profiles = pd.read_csv(
    OUT / "business_behavior_profiles.csv"
)

display(profiles[[
    "segment_code",
    "segment_name",
    "trips",
    "trips_pct",
    "proposed_action"
]])

assert profiles["trips"].sum() == total

print("K seleccionado:", selection["selected_k"])
print("Versión:", selection["model_version"])
"""),

    md("""## 4. Perfiles de comportamiento

La interpretación utiliza las variables observadas
originalmente, sin sustituirlas por las versiones
transformadas para el entrenamiento.

Las distancias faltantes no participan en los
agregados de distancia observada.

Los segmentos describen viajes y no personas
individuales, ocupaciones o motivos de viaje.
"""),

    code("""
fig, axes = plt.subplots(
    2, 3, figsize=(15, 9)
)

metrics = [
    ("median_duration_min", "Duración mediana (min)", False),
    ("median_distance_km", "Distancia mediana (km)", False),
    ("member_share", "Miembros (%)", True),
    ("electric_share", "Bicicletas eléctricas (%)", True),
    ("weekend_share", "Fines de semana (%)", True),
    ("evening_share", "Horario vespertino (%)", True),
]

for ax, (metric, title, percentage) in zip(
    axes.flat, metrics
):
    values = profiles[metric] * (
        100 if percentage else 1
    )

    bars = ax.bar(
        profiles["segment_code"],
        values,
        color=COLORS
    )

    ax.bar_label(
        bars,
        labels=[f"{v:.2f}" for v in values],
        padding=4
    )

    ax.set_ylim(0, values.max() * 1.18)
    ax.set_title(title)

finish("04_behavior_profiles.png")
"""),

    code("""
hourly = pd.read_csv(
    OUT / "behavior_hourly.csv"
)

hourly = hourly[
    hourly["k"] == selection["selected_k"]
].copy()

fig, ax = plt.subplots()

for cluster, group in hourly.groupby("prediction"):
    values = group.set_index(
        "start_hour"
    )["count"].reindex(
        range(24), fill_value=0
    )

    share = values / values.sum() * 100

    ax.plot(
        share.index,
        share,
        marker="o",
        label=f"B{cluster}",
        color=COLORS[int(cluster)]
    )

ax.set_title("Distribución horaria por segmento")
ax.set_xlabel("Hora local de Chicago")
ax.set_ylabel("Viajes dentro del segmento (%)")
ax.set_xticks(range(24))
ax.legend()

finish("05_hourly_profiles.png")

monthly = pd.read_csv(
    OUT / "behavior_monthly.csv"
)

display(
    monthly[
        monthly["k"] == selection["selected_k"]
    ].pivot(
        index="source_month",
        columns="prediction",
        values="count"
    )
)
"""),

    md("""## 5. Escalabilidad

Se utilizan subconjuntos anidados y reproducibles,
seleccionados mediante hash de ride_id.

Se mantienen constantes el modelo, el entorno,
los hilos, las particiones y la memoria JVM.

Se realizan tres mediciones por volumen después
de un calentamiento inicial.

La medición incluye únicamente estimator.fit().
No mide el tiempo del pipeline completo.
"""),

    code("""
runs = pd.read_csv(
    OUT / "benchmark_runs.csv"
)

scale = pd.read_csv(
    OUT / "scalability_summary.csv"
)

display(scale.round(4))

assert len(runs) == 15

fig, ax = plt.subplots()

x = scale["rows"] / 1_000_000

median = scale["median_seconds"]

ax.plot(
    x,
    median,
    color=PRIMARY,
    marker="o",
    linewidth=2.5,
    label="Mediana observada"
)

ax.fill_between(
    x,
    scale["min_seconds"],
    scale["max_seconds"],
    alpha=0.18,
    color=PRIMARY,
    label="Mínimo - máximo"
)

ax.plot(
    x,
    scale["linear_reference_seconds"],
    color=COLORS[1],
    linestyle="--",
    label="Referencia lineal"
)

ax.set_title("Escalabilidad según volumen")
ax.set_xlabel("Millones de viajes")
ax.set_ylabel("Tiempo de entrenamiento (s)")
ax.legend()

finish("06_scalability.png")

print(
    "Pendiente empírica log-log:",
    benchmark["empirical_log_log_slope"]
)

print(
    "Crecimiento del volumen:",
    scale["data_growth_factor"].iloc[-1]
)

print(
    "Crecimiento del tiempo:",
    scale["time_growth_factor"].iloc[-1]
)
"""),

    code("""
fig, ax = plt.subplots()

bars = ax.bar(
    [f"{v:.0%}" for v in scale["fraction"]],
    scale["median_rows_per_second"],
    color=PRIMARY
)

ax.bar_label(
    bars,
    labels=[
        f"{v:,.0f}"
        for v in scale["median_rows_per_second"]
    ],
    padding=4
)

ax.set_ylim(
    0,
    scale["median_rows_per_second"].max() * 1.15
)

ax.set_title("Capacidad de procesamiento")
ax.set_xlabel("Proporción del dataset")
ax.set_ylabel("Viajes por segundo")

finish("07_throughput.png")
"""),

    md("""## 6. Validación independiente

Se comparan las métricas calculadas mediante
Spark con las implementaciones de Scikit-learn
sobre los mismos 2.000 vectores y etiquetas.

Esta prueba verifica la implementación de las
métricas y no sustituye su evaluación original
sobre el dataset completo.

También se verifica la correspondencia exacta
entre las asignaciones y el modelo guardado.
"""),

    code("""
display(pd.DataFrame(
    [validation["reference_metrics"]]
).T.rename(columns={0: "value"}))

assert validation["model_prediction_mismatches"] == 0

assert validation[
    "assignment_statistics"
]["unique_rides"] == total

print("[OK] Validación independiente aprobada")
"""),

    md("""## 7. Conclusiones

- Se entrenaron siete configuraciones de Bisecting
  K-Means sobre todos los viajes.
- K=3 se seleccionó como compromiso entre calidad,
  granularidad y complejidad gerencial.
- Los perfiles se diferencian por duración, distancia,
  uso de bicicletas y comportamiento temporal.
- Los resultados de Silhouette muestran solapamiento.
- El crecimiento temporal observado fue sublineal
  dentro del rango experimental.
- La pendiente empírica no representa la complejidad
  matemática formal del algoritmo.
- Spark funciona en modo local, por lo que no se
  ha demostrado escalabilidad horizontal multinodo.
- Las recomendaciones operativas son propuestas
  que requieren validación posterior.

### Siguiente etapa

Análisis de Correspondencias Múltiples (ACM)
y Análisis Factorial Múltiple (AFM).
"""),

    code("""
assert len(models) == 7
assert (models["training_rows"] == total).all()
assert len(profiles) == 3
assert len(runs) == 15
assert len(list(FIGURES.glob("*.png"))) == 7

print("[OK] Velosiped scalable notebook completed")
"""),
]

nb.metadata = {
    "kernelspec": {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3",
    },
    "language_info": {
        "name": "python",
    },
}

destination = (
    ROOT / "notebooks" / "03_scalable_clustering.ipynb"
)

nbf.write(nb, destination)

print(f"[OK] Notebook generated: {destination}")
