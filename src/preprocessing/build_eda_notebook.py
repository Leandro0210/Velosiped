from pathlib import Path

import nbformat as nbf


ROOT = Path(__file__).resolve().parents[2]
notebook = nbf.v4.new_notebook()

md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell

notebook.cells = [
    md("""# VELOSIPED
## 01 — Análisis exploratorio de movilidad urbana

**Ingeniería de Datos a Gran Escala**

Fuente: Divvy, Chicago.
Periodo: abril, mayo y junio de 2025.

### Objetivo

Identificar patrones de demanda, características de los viajes
y problemas de calidad antes de aplicar los modelos de segmentación.

Los datos fueron procesados completamente mediante Apache Spark.
Este notebook consume los resultados agregados del pipeline EDA.

Fuente oficial: https://divvybikes.com/system-data
"""),

    code("""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from matplotlib.colors import LogNorm

ROOT = Path.cwd()

if not (ROOT / "config" / "dataset.json").exists():
    ROOT = ROOT.parent

REPORT = ROOT / "artifacts" / "eda" / "eda_report.json"
FIGURES = ROOT / "artifacts" / "eda" / "figures"

FIGURES.mkdir(parents=True, exist_ok=True)

report = json.loads(REPORT.read_text(encoding="utf-8"))

total = report["total_trips"]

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
SECONDARY = "#E3A857"
DARK = "#263238"

def finish(name):
    plt.tight_layout()
    plt.savefig(
        FIGURES / name,
        dpi=180,
        bbox_inches="tight"
    )
    plt.show()
    plt.close()

print(f"Viajes analizados: {total:,}")
print(f"Spark: {report['spark_version']}")
print(f"Variables: {len(report['original_columns'])}")
"""),

    md("""## 1. Integridad y consistencia

Se verifica la reconciliación de los agregados con el número
total de registros procesados.
"""),

    code("""
monthly = pd.DataFrame(report["monthly_trips"])
hourly = pd.DataFrame(report["hourly_trips"])
customers = pd.DataFrame(report["customer_types"])
bicycles = pd.DataFrame(report["bicycle_types"])
missing = pd.DataFrame(report["missing_values"])
quality = report["quality"]

assert monthly["count"].sum() == total
assert hourly["count"].sum() == total
assert customers["count"].sum() == total
assert bicycles["count"].sum() == total

assert (
    report["ride_identifiers"]["unique_ids"]
    + report["duplicate_ride_ids"]
    == report["ride_identifiers"]["non_null_ids"]
)

print("Validaciones de consistencia: OK")

pd.DataFrame(report["source_files"])[
    ["month", "csv_file", "csv_bytes", "csv_sha256"]
]
"""),

    md("""## 2. Evolución mensual de la demanda

Permite identificar cambios en el volumen de viajes.
Un aumento mensual no demuestra por sí mismo estacionalidad.
"""),

    code("""
labels = pd.to_datetime(
    monthly["source_month"], format="%Y%m"
).dt.strftime("%m/%Y")

fig, ax = plt.subplots()

bars = ax.bar(
    labels, monthly["count"],
    color=PRIMARY, width=0.55
)

ax.bar_label(
    bars,
    labels=[f"{v:,}" for v in monthly["count"]],
    padding=4
)

ax.set_ylim(0, monthly["count"].max() * 1.15)
ax.set_title("Volumen mensual de viajes")
ax.set_ylabel("Viajes")
ax.ticklabel_format(axis="y", style="plain")

finish("01_monthly_trips.png")

growth = (
    monthly["count"].iloc[-1]
    / monthly["count"].iloc[0] - 1
) * 100

print(f"Variación entre primer y último mes: {growth:.2f}%")
"""),

    md("""## 3. Composición de clientes y bicicletas

Se analizan las categorías originales de Divvy.
Los registros identifican viajes, no clientes individuales.
"""),

    code("""
fig, ax = plt.subplots(figsize=(8, 5))

ax.pie(
    customers["count"],
    labels=customers["member_casual"].replace({
        "member": "Miembros",
        "casual": "Ocasionales"
    }),
    autopct="%1.2f%%",
    startangle=90,
    colors=[PRIMARY, SECONDARY],
    wedgeprops={"width": 0.42, "edgecolor": "white"}
)

ax.set_title("Distribución de viajes por tipo de cliente")
finish("02_customer_types.png")
"""),

    code("""
fig, ax = plt.subplots(figsize=(8, 5))

ax.pie(
    bicycles["count"],
    labels=bicycles["rideable_type"].replace({
        "electric_bike": "Eléctrica",
        "classic_bike": "Clásica"
    }),
    autopct="%1.2f%%",
    startangle=90,
    colors=[PRIMARY, SECONDARY],
    wedgeprops={"width": 0.42, "edgecolor": "white"}
)

ax.set_title("Distribución de viajes por bicicleta")
finish("03_bicycle_types.png")
"""),

    md("""## 4. Demanda por hora

Se utiliza la hora local de Chicago.
El patrón horario puede orientar decisiones de redistribución
y disponibilidad de bicicletas.
"""),

    code("""
fig, ax = plt.subplots()

ax.plot(
    hourly["start_hour"],
    hourly["count"],
    marker="o", color=PRIMARY,
    linewidth=2.5
)

ax.fill_between(
    hourly["start_hour"],
    hourly["count"],
    color=PRIMARY, alpha=0.12
)

peak = hourly.loc[hourly["count"].idxmax()]

ax.scatter(
    peak["start_hour"], peak["count"],
    color=SECONDARY, s=110, zorder=4
)

ax.set_xticks(range(24))
ax.set_xlabel("Hora de inicio")
ax.set_ylabel("Viajes")
ax.set_title("Patrones horarios de demanda")

finish("04_hourly_demand.png")

print(
    f"Hora de mayor demanda: "
    f"{int(peak['start_hour']):02d}:00"
)
"""),

    md("""## 5. Calidad y completitud

Los valores faltantes no implican necesariamente
que un viaje sea inválido.

Los registros sin estación pueden conservar información
temporal, geográfica y de comportamiento.
"""),

    code("""
missing_plot = missing[
    missing["null_count"] > 0
].sort_values("null_percentage")

fig, ax = plt.subplots()

bars = ax.barh(
    missing_plot["column"],
    missing_plot["null_percentage"],
    color=SECONDARY
)

ax.bar_label(
    bars,
    labels=[
        f"{v:.2f}%"
        for v in missing_plot["null_percentage"]
    ],
    padding=4
)

ax.set_xlim(
    0, missing_plot["null_percentage"].max() * 1.25
)

ax.set_title("Completitud de las variables")
ax.set_xlabel("Valores faltantes (%)")

finish("05_missing_values.png")

missing_station = (
    quality["missing_start_station"]
    + quality["missing_end_station"]
    - quality["missing_both_stations"]
)

print(f"Viajes sin alguna estación: {missing_station:,}")
print(f"Porcentaje: {missing_station / total:.2%}")
"""),

    md("""## 6. Distribución de la duración

Se utilizan intervalos de amplitud diferente.
El gráfico muestra frecuencias por categoría de duración,
no densidades de un histograma convencional.

La transformación logarítmica del eje de frecuencias
facilita observar los intervalos poco frecuentes.
"""),

    code("""
duration = pd.DataFrame(report["duration_bins"])

assert (
    duration["count"].sum()
    == report["duration_statistics"]["count"]
)

fig, ax = plt.subplots()

ax.bar(
    duration["interval"],
    duration["count"],
    color=PRIMARY
)

ax.set_yscale("log")
ax.set_xlabel("Intervalo de duración (minutos)")
ax.set_ylabel("Viajes — escala logarítmica")
ax.set_title("Distribución de la duración de los viajes")
ax.tick_params(axis="x", rotation=35)

finish("06_duration_distribution.png")

pd.DataFrame(
    [report["duration_statistics"]]
).round(3)
"""),

    md("""## 7. Estaciones con mayor demanda

Se consideran los viajes que tienen nombre de estación
de origen disponible.
"""),

    code("""
stations = pd.DataFrame(
    report["top_start_stations"]
).sort_values("count")

fig, ax = plt.subplots(figsize=(12, 6))

bars = ax.barh(
    stations["start_station_name"],
    stations["count"],
    color=PRIMARY
)

ax.bar_label(bars, padding=4)
ax.set_xlim(0, stations["count"].max() * 1.15)
ax.set_xlabel("Viajes iniciados")
ax.set_title("Top 10 estaciones de origen")

finish("07_top_stations.png")
"""),

    md("""## 8. Distribución espacial

Los puntos representan celdas geográficas de 0,005 grados.
El color representa el volumen de viajes por celda.

Esta visualización permite explorar concentraciones espaciales
antes de ejecutar K-Means, DBSCAN y OPTICS.

La ventana geográfica no constituye una regla de eliminación.
"""),

    code("""
spatial = pd.DataFrame(report["spatial_grid"])

assert not spatial.empty
assert (
    spatial["count"].sum()
    + report["spatial_outside_window"]
    == total
)

fig, ax = plt.subplots(figsize=(9, 9))

points = ax.scatter(
    spatial["longitude"],
    spatial["latitude"],
    c=spatial["count"],
    cmap="viridis",
    norm=LogNorm(
        vmin=1,
        vmax=max(2, spatial["count"].max())
    ),
    marker="s",
    s=20
)

fig.colorbar(points, ax=ax, label="Viajes por celda")

ax.set_aspect(1 / np.cos(np.deg2rad(41.88)))
ax.set_xlabel("Longitud")
ax.set_ylabel("Latitud")
ax.set_title("Densidad espacial de orígenes")

finish("08_spatial_density.png")

print(
    "Viajes representados:",
    report["spatial_window_trips"]
)

print(
    "Viajes fuera de la ventana:",
    report["spatial_outside_window"]
)
"""),

    md("""## 9. Interpretación y decisiones

1. La variación mensual indica cambios en la demanda,
   pero se requiere un periodo mayor para evaluar estacionalidad.
2. La concentración horaria permite plantear estrategias
   de redistribución anticipada.
3. Los viajes sin estaciones serán conservados cuando
   aporten información útil.
4. Las duraciones extremas serán investigadas antes de
   definir reglas de limpieza o transformación.
5. La distribución espacial será la base de los experimentos
   con algoritmos de clustering.
6. La segmentación se realizará sobre viajes y patrones de
   comportamiento, no sobre identidades individuales.

### Siguiente etapa

Clustering espacial: K-Means, DBSCAN y OPTICS.
"""),

    code("""
print("Gráficos generados:")
for path in sorted(FIGURES.glob("*.png")):
    print("-", path.name)

assert len(list(FIGURES.glob("*.png"))) >= 8

print("[OK] Velosiped EDA notebook completed")
"""),
]

notebook.metadata = {
    "kernelspec": {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3",
    },
    "language_info": {
        "name": "python",
    },
}

destination = ROOT / "notebooks" / "01_eda.ipynb"

nbf.write(notebook, destination)

print(f"[OK] Notebook generated: {destination}")
