from pathlib import Path

import nbformat as nbf


ROOT = Path(__file__).resolve().parents[2]

nb = nbf.v4.new_notebook()
md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell

nb.cells = [
    md("""# VELOSIPED
## 06 — Lakehouse Medallion con Delta Lake

**Ingeniería de Datos a Gran Escala**

Fuente: Divvy, Chicago.
Periodo: abril a junio de 2025.

### Objetivos

- Conservar los datos originales en Bronze.
- Aplicar transformaciones y reglas de calidad en Silver.
- Construir agregaciones analíticas en Gold.
- Reconciliar los resultados con las fases anteriores.
- Demostrar compactación de archivos pequeños.
- Demostrar recuperación de versiones mediante Time Travel.
"""),

    code("""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from IPython.display import display

ROOT = Path.cwd()

if not (ROOT / "config/lakehouse.json").exists():
    ROOT = ROOT.parent

assert (ROOT / "config/lakehouse.json").exists()

OUT = ROOT / "artifacts/lakehouse"
FIGURES = OUT / "figures"
FIGURES.mkdir(parents=True, exist_ok=True)

def load_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )

def load_csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)

bronze = load_json("bronze_report.json")
silver = load_json("silver_report.json")
gold = load_json("gold_report.json")
compaction = load_json("compaction_report.json")
travel = load_json("time_travel_report.json")

reports = [
    bronze, silver, gold, compaction, travel
]

assert all(
    report["status"] == "passed"
    for report in reports
)

total = bronze["bronze_statistics"]["rows"]

plt.style.use("seaborn-v0_8-whitegrid")

plt.rcParams.update({
    "figure.figsize": (11, 6),
    "figure.dpi": 120,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.titleweight": "bold",
})

BRONZE = "#B77942"
SILVER = "#8A9BA8"
GOLD = "#D6A44F"
PRIMARY = "#147D78"

def finish(name):
    plt.tight_layout()
    plt.savefig(
        FIGURES / name,
        dpi=180,
        bbox_inches="tight"
    )
    plt.show()
    plt.close()

print("Viajes representados:", total)
print("Spark:", bronze["spark_version"])
print("Delta Lake:", bronze["delta_version"])
"""),

    md("""## 1. Arquitectura Medallion

Bronze conserva los valores originales leídos
de los CSV y sus metadatos de procedencia.

Silver incorpora datos tipados, indicadores de
calidad y asignaciones de segmentos versionadas.

Gold contiene agregaciones preparadas para
consumo analítico.

Las tres capas utilizan tablas Delta Lake.
"""),

    code("""
inventory = pd.DataFrame([
    {
        "layer": "Bronze",
        "table": bronze["table_path"],
        "rows": total,
        "version": bronze["latest_delta_version"],
        "active_files": bronze["active_data_files"],
        "active_bytes": bronze["active_data_bytes"],
    },
    {
        "layer": "Silver",
        "table": silver["table_path"],
        "rows": silver["silver_trips"],
        "version": compaction["version_after"],
        "active_files": compaction["active_files_after"],
        "active_bytes": compaction["active_bytes_after"],
    },
    *[
        {
            "layer": "Gold",
            "table": item["table_path"],
            "rows": item["rows"],
            "version": item["latest_delta_version"],
            "active_files": item["active_data_files"],
            "active_bytes": item["active_data_bytes"],
        }
        for item in gold["tables"].values()
    ],
])

inventory.to_csv(
    OUT / "lakehouse_inventory.csv",
    index=False
)

display(inventory)

assert len(inventory) == 6

assert silver["silver_trips"] == total
assert gold["represented_trips"] == total

fig, ax = plt.subplots(figsize=(12, 5))

ax.axis("off")

stages = [
    ("BRONZE", BRONZE, "Datos originales"),
    ("SILVER", SILVER, "Datos tipados y validados"),
    ("GOLD", GOLD, "Cuatro tablas analiticas"),
]

for i, (name, color, description) in enumerate(stages):
    x = 0.03 + i * 0.33

    ax.add_patch(
        plt.Rectangle(
            (x, 0.28),
            0.28, 0.46,
            facecolor=color,
            alpha=0.2,
            edgecolor=color,
            linewidth=2,
            transform=ax.transAxes
        )
    )

    ax.text(
        x + 0.14, 0.62,
        name,
        ha="center",
        fontweight="bold",
        fontsize=17,
        transform=ax.transAxes
    )

    ax.text(
        x + 0.14, 0.47,
        description,
        ha="center",
        fontsize=9,
        transform=ax.transAxes
    )

    ax.text(
        x + 0.14, 0.36,
        (
            f"{total:,} viajes"
            if i < 2
            else "Segmentos, estaciones, KPIs, calidad"
        ),
        ha="center",
        fontsize=9,
        transform=ax.transAxes
    )

    if i < 2:
        ax.annotate(
            "",
            xy=(x + 0.33, 0.51),
            xytext=(x + 0.28, 0.51),
            xycoords="axes fraction",
            arrowprops={"arrowstyle": "->"}
        )

ax.set_title(
    "Velosiped: arquitectura Medallion implementada"
)

finish("01_medallion_architecture.png")
"""),

    md("""## 2. Bronze — Integridad de los datos originales

Los 13 campos originales se conservan como cadenas
de texto, junto con cuatro campos de trazabilidad.

Se verifican los archivos mediante SHA-256.

La comparación entre CSV y Bronze se realiza sobre
todos los identificadores y valores originales.

Los archivos CSV originales se mantienen separados
de la representación columnar Delta.
"""),

    code("""
display(pd.DataFrame(bronze["source_files"]))

display(pd.DataFrame([
    bronze["source_statistics"],
    bronze["bronze_statistics"]
], index=["CSV", "Bronze"]))

assert len(bronze["original_columns"]) == 13
assert len(bronze["metadata_columns"]) == 4

assert bronze[
    "original_values_comparison"
]["mismatched_rows"] == 0

raw_bytes = sum(
    row["bytes"]
    for row in bronze["source_files"]
)

bronze_bytes = bronze["active_data_bytes"]

fig, ax = plt.subplots()

bars = ax.bar(
    ["CSV originales", "Bronze Delta"],
    [raw_bytes / 1e6, bronze_bytes / 1e6],
    color=[SILVER, BRONZE]
)

ax.bar_label(
    bars,
    fmt="%.2f MB",
    padding=4
)

ax.set_ylabel("Megabytes decimales")
ax.set_title("Almacenamiento original frente a Bronze")

finish("02_bronze_storage.png")
"""),

    md("""## 3. Silver — Calidad y enriquecimiento

Silver conserva todos los viajes del lote.

Las duraciones atípicas se mantienen identificadas.

Los viajes sin coordenadas válidas de destino
conservan una distancia observada nula.

La distancia utilizada en el entrenamiento del
modelo no sustituye la distancia observada.

Las asignaciones espaciales y de comportamiento
se incorporan con sus versiones de modelo.
"""),

    code("""
rules = load_csv("silver_quality_rules.csv")

display(rules)

assert len(rules) == 10
assert rules["reconciled"].all()

assert silver["discarded_trips"] == 0

assert not silver["observed_distance_imputed"]

assert silver[
    "factorial_reconciliation"
]["mismatched_profiles"] == 0

affected = rules[
    rules["affected_rows"] > 0
].sort_values("affected_rows")

fig, ax = plt.subplots()

bars = ax.barh(
    affected["rule_id"] + " - " + affected["name"],
    affected["affected_rows"],
    color=GOLD
)

ax.bar_label(
    bars,
    fmt="%.0f",
    padding=4
)

ax.set_xlim(
    0,
    affected["affected_rows"].max() * 1.2
)

ax.set_title("Incidencias de calidad en Silver")
ax.set_xlabel("Viajes afectados por regla")

finish("03_silver_quality_rules.png")
"""),

    code("""
quality = load_csv(
    "silver_monthly_quality.csv",
    dtype={"source_month": str}
)

quality["affected_pct"] = (
    100 * quality["rows_with_quality_issues"]
    / quality["trips"]
)

display(quality)

fig, axes = plt.subplots(
    1, 2, figsize=(13, 5)
)

axes[0].plot(
    quality["source_month"],
    quality["affected_pct"],
    marker="o",
    color=PRIMARY
)

axes[0].set_title("Viajes con alguna incidencia")
axes[0].set_ylabel("Porcentaje")

axes[1].plot(
    quality["source_month"],
    quality["distance_missing_pct"],
    marker="o",
    color=GOLD
)

axes[1].set_title("Distancia desconocida")
axes[1].set_ylabel("Porcentaje")

finish("04_monthly_data_quality.png")
"""),

    md("""## 4. Gold — Agregaciones analíticas

Se publican cuatro tablas Delta.

Las medidas aditivas conservan sus conteos y sumas.

Los porcentajes deben recalcularse mediante sus
numeradores y denominadores.

Cada viaje aporta un evento de estación de origen
y un evento de destino. Estos eventos no equivalen
a viajes independientes.
"""),

    code("""
gold_tables = pd.DataFrame([
    {
        "table": name,
        **item
    }
    for name, item in gold["tables"].items()
])

display(gold_tables[[
    "table",
    "rows",
    "active_data_files",
    "active_data_bytes",
    "source_silver_version",
    "latest_delta_version"
]])

fig, ax = plt.subplots()

bars = ax.barh(
    gold_tables["table"],
    gold_tables["rows"],
    color=GOLD
)

ax.set_xscale("log")

ax.bar_label(
    bars,
    labels=[
        f"{v:,}"
        for v in gold_tables["rows"]
    ],
    padding=4
)

ax.set_xlim(10, 200000)

ax.set_title("Filas por tabla Gold")
ax.set_xlabel("Filas, escala logarítmica")

finish("05_gold_tables.png")
"""),

    code("""
station = load_csv(
    "gold_station_monthly.csv",
    dtype={"source_month": str}
)

display(station)

assert station["events"].sum() == total * 2

for role, group in station.groupby("role"):
    assert group["events"].sum() == total

kpis = load_csv(
    "gold_business_kpis.csv",
    dtype={"source_month": str}
)

display(kpis)

assert len(kpis) == 36

quarter = kpis[
    kpis["period_level"] == "quarter"
]

assert len(quarter) == 9

selected = kpis[
    (kpis["period_level"] == "month")
    & kpis["kpi_id"].isin([
        "KPI02", "KPI03", "KPI04", "KPI08"
    ])
]

fig, ax = plt.subplots()

for name, group in selected.groupby("name"):
    group = group.sort_values("source_month")

    ax.plot(
        group["source_month"],
        group["value"],
        marker="o",
        label=name
    )

ax.set_ylabel("Porcentaje")
ax.set_title("Evolución mensual de KPIs gerenciales")
ax.legend()

finish("06_monthly_business_kpis.png")
"""),

    md("""## 5. Compactación real de Silver

Delta OPTIMIZE consolida archivos pequeños.

Se comparan las versiones 0 y 1 de Silver.

La comparación incluye todos los campos y todos
los viajes del lote.

La reducción de archivos activos no implica
eliminar los archivos históricos.

No se ejecuta VACUUM durante el experimento.
"""),

    code("""
comparison = pd.DataFrame([
    {
        "version": compaction["version_before"],
        "files": compaction["active_files_before"],
        "bytes": compaction["active_bytes_before"],
        "trips": compaction["trips_before"],
    },
    {
        "version": compaction["version_after"],
        "files": compaction["active_files_after"],
        "bytes": compaction["active_bytes_after"],
        "trips": compaction["trips_after"],
    },
])

display(comparison)

assert compaction[
    "row_comparison"
]["mismatched_rows"] == 0

assert compaction["quality_statistics_preserved"]

assert compaction["historical_snapshot_readable"]

assert not compaction["vacuum_executed"]

fig, axes = plt.subplots(
    1, 2,
    figsize=(13, 5)
)

labels = [
    "Antes de OPTIMIZE",
    "Después de OPTIMIZE"
]

bars = axes[0].bar(
    labels,
    comparison["files"],
    color=[SILVER, PRIMARY]
)

axes[0].bar_label(bars, padding=4)
axes[0].set_title("Archivos activos")

bars = axes[1].bar(
    labels,
    comparison["bytes"] / 1e6,
    color=[SILVER, PRIMARY]
)

axes[1].bar_label(
    bars,
    fmt="%.2f MB",
    padding=4
)

axes[1].set_title("Tamaño de datos activos")
axes[1].set_ylabel("MB decimales")

finish("07_delta_compaction.png")

display(pd.DataFrame(compaction["history"]))

print(
    "Reducción de archivos:",
    compaction["file_reduction_pct"],
    "%"
)

print(
    "Tiempo de OPTIMIZE:",
    compaction["optimization_seconds"],
    "segundos"
)
"""),

    md("""## 6. Time Travel

Se crea una tabla experimental a partir de los
indicadores mensuales reales de Gold.

La versión 0 contiene abril.

La versión 1 incorpora mayo y junio mediante APPEND.

Después de la nueva publicación, las dos versiones
se consultan mediante Python y SQL.

La tabla oficial Gold permanece sin modificaciones.
"""),

    code("""
travel_kpis = load_csv(
    "time_travel_kpi_comparison.csv"
)

display(travel_kpis)

snapshots = pd.DataFrame([
    travel["version_0"],
    travel["version_1"]
], index=["Versión 0", "Versión 1"])

display(snapshots)

fig, ax = plt.subplots()

bars = ax.bar(
    snapshots.index,
    snapshots["represented_trips"],
    color=[BRONZE, PRIMARY]
)

ax.bar_label(
    bars,
    labels=[
        f"{v:,}"
        for v in snapshots["represented_trips"]
    ],
    padding=4
)

ax.set_ylim(0, total * 1.15)
ax.set_ylabel("Viajes representados")
ax.set_title("Delta Time Travel: publicaciones históricas")

finish("08_time_travel.png")

display(pd.DataFrame(travel["history"]))

assert travel["historical_snapshot_verified"]
assert travel["latest_snapshot_verified"]

assert not travel["production_gold_modified"]
assert not travel["synthetic_records_added"]

assert travel["sql_version_0_trips"] == 371341
assert travel["sql_version_1_trips"] == total
"""),

    md("""### Consultas SQL utilizadas

```sql
SELECT SUM(numerator) AS trips
FROM delta.`/workspace/artifacts/lakehouse/time_travel_demo`
VERSION AS OF 0
WHERE kpi_id = 'KPI01';
```

```sql
SELECT SUM(numerator) AS trips
FROM delta.`/workspace/artifacts/lakehouse/time_travel_demo`
VERSION AS OF 1
WHERE kpi_id = 'KPI01';
```

Las consultas anteriores se ejecutaron realmente
mediante demonstrate_time_travel.py.

Este notebook presenta las evidencias obtenidas;
no vuelve a ejecutar las operaciones Delta.
"""),

    md("""## 7. Trazabilidad y reproducibilidad

El orden original de ejecución es:

1. build_bronze.py
2. build_silver.py
3. build_gold.py
4. compact_silver.py
5. demonstrate_time_travel.py

Los scripts se ejecutan mediante spark-submit
con Spark 3.5.5 y Delta Lake 3.3.2.

Los reportes de construcción corresponden
a las versiones originales publicadas.

El reporte de compactación registra por separado
la versión optimizada de Silver.

No se deben sobrescribir los reportes históricos
reconstruyendo Silver sobre una tabla ya compactada.

Para una reproducción integral se debe utilizar
un espacio de datos limpio y conservar las evidencias
de las ejecuciones anteriores.
"""),

    code("""
assert bronze["status"] == "passed"
assert silver["status"] == "passed"
assert gold["status"] == "passed"

assert silver["silver_trips"] == total

assert gold[
    "kpi_validation"
]["total_kpi_values_validated"] == 36

assert gold[
    "kpi_validation"
]["mismatched_kpis"] == 0

assert compaction["trips_before"] == total
assert compaction["trips_after"] == total

assert len(travel_kpis) == 18

assert len(
    list(FIGURES.glob("*.png"))
) == 8

print("[OK] All Medallion evidence reconciled")
print("[OK] Lakehouse notebook completed")
"""),

    md("""## 8. Conclusiones

- Se implementaron seis tablas Delta oficiales.
- Bronze conserva los datos originales.
- Silver conserva todos los viajes y aplica diez reglas.
- Gold reconcilia nueve KPIs globales y 27 mensuales.
- OPTIMIZE reduce los archivos activos de 48 a 3.
- No se modifican registros durante la compactación.
- Time Travel recupera dos publicaciones históricas.
- La demostración no introduce datos ficticios.

### Limitaciones

La ejecución utiliza Spark local con dos hilos.

No se ha medido aún una aceleración de consultas
atribuible a la compactación.

La tabla experimental no representa una operación
de publicación real realizada por Divvy.

La disponibilidad de versiones históricas depende
de las políticas de retención y mantenimiento Delta.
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
    ROOT / "notebooks/06_lakehouse_medallion.ipynb"
)

nbf.write(nb, destination)

print(f"[OK] Notebook generated: {destination}")
