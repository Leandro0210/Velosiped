from pathlib import Path
import nbformat as nbf

ROOT = Path(__file__).resolve().parents[2]

nb = nbf.v4.new_notebook()

cells = []

def md(content):
    cells.append(nbf.v4.new_markdown_cell(content.strip()))

def code(content):
    cells.append(nbf.v4.new_code_cell(content.strip()))


md("""
# Velosiped — Modelo dimensional y SCD tipo 2

## Objetivos

- Implementar un esquema estrella con Apache Spark y Delta Lake.
- Conservar la granularidad de un viaje individual.
- Utilizar claves sustitutas y dimensiones de rol.
- Preservar los reportes históricos mediante SCD tipo 2.
- Reconciliar los indicadores con las tablas Gold.

Fuente: Divvy, Chicago.

Periodo nominal: archivos de abril, mayo y junio de 2025.

La cobertura real de inicio incluye el 31 de marzo de 2025.
""")

code("""
from pathlib import Path
import json
import hashlib

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

from matplotlib.patches import FancyBboxPatch
from IPython.display import display

ROOT = Path.cwd()

if not (ROOT / "config/warehouse.json").exists():
    ROOT = ROOT.parent

assert (ROOT / "config/warehouse.json").exists()

OUT = ROOT / "artifacts/warehouse"
FIG = OUT / "figures"

FIG.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "figure.figsize": (10, 5),
    "figure.dpi": 120,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "font.size": 11
})

TEAL = "#147D78"
GOLD = "#D6A44F"
GRAY = "#8796A5"

def report(name):
    result = json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )
    assert result["status"] == "passed"
    return result

def csv(name):
    return pd.read_csv(OUT / name)

def finish(fig, name):
    fig.tight_layout()
    fig.savefig(
        FIG / name,
        dpi=160,
        bbox_inches="tight"
    )
    plt.show()
    plt.close(fig)

dimensions = report("dimensions_report.json")
facts = report("facts_report.json")
scd = report("scd_report.json")
gold = report("gold_reconciliation_report.json")

TOTAL = facts["statistics"]["rows"]

assert TOTAL == 1552701

print("Viajes:", f"{TOTAL:,}")
print("Fuente: Silver version", facts["source_silver_version"])
print("Validaciones disponibles: 4")
""")

md("""
## 1. Esquema estrella

La tabla fact_viajes representa un viaje original de Divvy.

La dimension estacion se utiliza dos veces: origen y destino.

La dimension segmento tambien cumple dos roles:
segmentacion espacial y de comportamiento.

La dimension usuario representa tipos de cliente,
no personas identificables.
""")

code("""
fig, ax = plt.subplots(figsize=(12, 7))

ax.set_xlim(0, 12)
ax.set_ylim(0, 8)
ax.axis("off")

def node(x, y, w, h, title, lines, color):
    patch = FancyBboxPatch(
        (x, y), w, h,
        boxstyle="round,pad=0.12",
        facecolor=color,
        edgecolor="white",
        linewidth=2
    )
    ax.add_patch(patch)

    ax.text(
        x + w / 2, y + h - 0.35,
        title,
        color="white",
        weight="bold",
        ha="center",
        fontsize=13
    )

    ax.text(
        x + w / 2, y + h / 2 - 0.2,
        chr(10).join(lines),
        ha="center",
        va="center",
        color="white",
        fontsize=10
    )

node(0.3, 5.6, 4.1, 1.6, "dim_estacion",
     ["PK estacion_sk", "Origen / destino"], TEAL)

node(7.6, 5.6, 4.1, 1.6, "dim_tiempo",
     ["PK tiempo_sk", "Fecha / hora"], TEAL)

node(3.6, 2.9, 4.8, 2.0, "fact_viajes",
     ["PK viaje_sk | 6 FK",
      "1.552.701 viajes",
      "Duracion / distancia / calidad"], "#9B762B")

node(0.3, 0.4, 4.1, 1.6, "dim_usuario",
     ["PK usuario_sk", "Tipo de cliente"], TEAL)

node(7.6, 0.4, 4.1, 1.6, "dim_segmento",
     ["PK segmento_sk", "Espacial / comportamiento",
      "Historial SCD 2"], TEAL)

for start, end in [
    ((2.0, 5.6), (4.0, 4.9)),
    ((3.5, 5.6), (5.2, 4.9)),
    ((9.5, 5.6), (7.5, 4.9)),
    ((2.5, 2.0), (4.3, 2.9)),
    ((8.5, 2.0), (6.8, 2.9)),
    ((10.5, 2.0), (8.1, 2.9))
]:
    ax.annotate(
        "",
        xy=end,
        xytext=start,
        arrowprops=dict(
            arrowstyle="-",
            color=GRAY,
            linewidth=2
        )
    )

ax.set_title(
    "Velosiped | Modelo dimensional",
    fontsize=18,
    weight="bold"
)

finish(fig, "01_star_schema.png")
""")

md("""
## 2. Inventario dimensional

Las claves sustitutas de las estaciones son independientes
de los identificadores originales de Divvy.

Se utiliza la clave 0 para estaciones desconocidas.

La dimension temporal cubre 92 dias completos.
Se conservaron las claves iniciales al ampliar el calendario.

La dimension de segmentos tiene diez filas despues de SCD,
aunque representa nueve segmentos logicos.
""")

code("""
inventory = pd.DataFrame([
    {
        "table": name,
        "rows": info["rows"],
        "surrogate_key": info["surrogate_key"],
        "initial_delta_version": info["delta_version"]
    }
    for name, info in dimensions["dimensions"].items()
])

inventory["current_rows"] = inventory["rows"]

inventory.loc[
    inventory["table"] == "dim_segmento",
    "current_rows"
] = scd["dimension_validation"]["rows"]

display(inventory)

inventory.to_csv(
    OUT / "warehouse_dimension_inventory.csv",
    index=False
)

fig, ax = plt.subplots()

bars = ax.barh(
    inventory["table"],
    inventory["current_rows"],
    color=TEAL
)

ax.set_xscale("log")
ax.bar_label(bars, padding=5)
ax.set_xlabel("Filas (escala logaritmica)")
ax.set_title("Inventario de dimensiones")
ax.set_xlim(1, 10000)

finish(fig, "02_dimension_inventory.png")
""")

md("""
## 3. Integridad de la tabla de hechos

Se conserva un registro por ride_id.

La clave viaje_sk se obtiene mediante xxhash64 determinista.

La unicidad fue validada sobre todos los registros.
En futuras cargas tambien sera necesario comprobar colisiones.

Las seis claves foraneas fueron verificadas.
Las comparaciones se ejecutaron sobre el dataset completo.
""")

code("""
display(pd.DataFrame(
    facts["statistics"].items(),
    columns=["validation", "result"]
))

display(pd.DataFrame(
    facts["foreign_key_violations"].items(),
    columns=["foreign_key", "violations"]
))

assert facts["source_comparison"]["mismatched_rows"] == 0
assert facts["storage_comparison"]["mismatched_rows"] == 0

assert all(
    value == 0
    for value in facts["foreign_key_violations"].values()
)
""")

md("""
## 4. Dimensiones de rol

Cada viaje aporta un evento de origen y uno de destino.

Los identificadores faltantes se conservan mediante
la clave de estacion desconocida.

Los eventos no deben confundirse con viajes individuales.
""")

code("""
roles = csv("fact_station_roles.csv")

roles["known_events"] = (
    roles["events"] - roles["unknown_events"]
)

display(roles)

fig, ax = plt.subplots()

ax.bar(
    roles["role"],
    roles["known_events"],
    label="Estaciones conocidas",
    color=TEAL
)

ax.bar(
    roles["role"],
    roles["unknown_events"],
    bottom=roles["known_events"],
    label="Estaciones desconocidas",
    color=GOLD
)

ax.set_title("Eventos de estacion por rol")
ax.set_ylabel("Eventos")
ax.ticklabel_format(axis="y", style="plain")
ax.legend()

finish(fig, "03_station_roles.png")
""")

md("""
## 5. Calendario real y mes de procedencia

El mes del archivo no siempre coincide con el mes
de inicio del viaje.

Se conservaron 262 viajes cuyo inicio corresponde
al mes anterior al archivo de procedencia.

La distincion es necesaria para consultas OLAP
y reconciliacion de indicadores.
""")

code("""
source = pd.read_csv(
    OUT / "fact_monthly_trips.csv",
    dtype={"source_month": str}
).set_index("source_month")["trips"]

calendar = pd.read_csv(
    OUT / "fact_calendar_months.csv",
    dtype={"anio_mes": str}
).set_index("anio_mes")["trips"]

comparison = pd.concat(
    [
        source.rename("Archivo"),
        calendar.rename("Inicio real")
    ],
    axis=1
).fillna(0).astype(int).sort_index()

display(comparison)

fig, ax = plt.subplots()

comparison.plot.bar(
    ax=ax,
    color=[TEAL, GOLD],
    rot=0
)

ax.set_title("Mes de procedencia vs. mes de inicio")
ax.set_xlabel("Mes")
ax.set_ylabel("Viajes")
ax.ticklabel_format(axis="y", style="plain")

finish(fig, "04_calendar_comparison.png")
""")

md("""
## 6. Cruce de segmentos

El esquema estrella permite analizar simultaneamente
las zonas espaciales y los perfiles de comportamiento.

Existen 16 combinaciones observadas de 18 posibles.
""")

code("""
segments = csv("fact_segment_distribution.csv")

matrix = segments.pivot(
    index="zona",
    columns="segmento_comportamiento",
    values="trips"
).fillna(0).astype(int)

matrix = matrix.reindex(
    ["C0", "C1", "C2", "C3", "C4", "Movilidad dispersa"]
)

display(matrix)

assert matrix.to_numpy().sum() == TOTAL

fig, ax = plt.subplots(figsize=(9, 6))

image = ax.imshow(
    np.log1p(matrix.to_numpy()),
    cmap="YlGnBu",
    aspect="auto"
)

ax.set_xticks(range(len(matrix.columns)))
ax.set_xticklabels(matrix.columns)

ax.set_yticks(range(len(matrix.index)))
ax.set_yticklabels(matrix.index)

for i in range(len(matrix.index)):
    for j in range(len(matrix.columns)):
        value = matrix.iloc[i, j]
        ax.text(
            j, i, f"{value:,}",
            ha="center",
            va="center",
            color="white" if np.log1p(value) > 9 else "black"
        )

ax.set_title("Demanda por zona y comportamiento")

fig.colorbar(
    image,
    ax=ax,
    label="log(1 + viajes)"
)

finish(fig, "05_segment_matrix.png")
""")

md("""
## 7. Implementacion de SCD tipo 2

El perfil B1 fue recalculado utilizando sus 373.229 viajes.

El predominio electrico se sustenta en los datos observados.

Se cerro la definicion anterior y se inserto una nueva
mediante una operacion MERGE de Delta Lake.

La fecha efectiva experimental es el 1 de julio de 2025.

No se reentreno el modelo ni se modificaron las
clasificaciones originales.
""")

code("""
profile = scd["profile_recalculation"]

display(pd.DataFrame(
    profile.items(),
    columns=["metric", "value"]
))

history = csv("dim_segmento_scd.csv")

display(history.loc[
    history["codigo_segmento"] == "B1"
])

fig, ax = plt.subplots(figsize=(11, 4))

ax.barh(
    [1],
    [92],
    left=[0],
    height=0.35,
    color=GRAY
)

ax.barh(
    [0],
    [50],
    left=[92],
    height=0.35,
    color=TEAL
)

ax.axvline(92, linestyle="--", color="black")

ax.set_yticks([1, 0])
ax.set_yticklabels(["SK 8 - v1", "SK 10 - v2"])

ax.set_xticks([0, 92])
ax.set_xticklabels(["31/03/2025", "01/07/2025"])

ax.set_xlim(0, 142)

ax.text(
    46, 1, "373.229 viajes historicos",
    ha="center",
    va="center",
    color="white"
)

ax.text(
    117, 0, "Nueva vigencia",
    ha="center",
    va="center",
    color="white"
)

ax.set_title("Evolucion de B1 mediante SCD tipo 2")
ax.set_xlabel("Vigencia analitica; version 2 sin fecha final")

finish(fig, "06_scd_history.png")
""")

md("""
## 8. Preservacion de reportes historicos

La consulta historica utiliza la clave sustituta
de la version asociada con cada viaje.

Ejemplo del principio utilizado:

    SELECT
        b.codigo_segmento,
        b.version_definicion,
        SUM(f.trip_count) AS viajes
    FROM fact_viajes f
    JOIN dim_segmento b
        ON f.segmento_comportamiento_sk = b.segmento_sk
    GROUP BY
        b.codigo_segmento,
        b.version_definicion;

No se filtra por es_actual al consultar viajes historicos.

La consulta completa ejecutada se encuentra en
src/warehouse/demonstrate_scd2.py.
""")

code("""
before_path = OUT / "scd_history_before.csv"
after_path = OUT / "scd_history_after.csv"

before = pd.read_csv(before_path)
after = pd.read_csv(after_path)

pd.testing.assert_frame_equal(before, after)

assert before_path.read_bytes() == after_path.read_bytes()

digest = hashlib.sha256(
    before_path.read_bytes()
).hexdigest()

print("Filas comparadas:", len(before))
print("Viajes representados:", before["trips"].sum())
print("SHA-256:", digest)
print("Reportes identicos: SI")

display(after.head(10))

display(csv("scd_boundary_test.csv"))

assert scd["historical_report_mismatches"] == 0
assert scd["fact_table_modified"] is False
""")

md("""
## 9. Reconciliacion con Gold

Se reconstruyeron los atributos mediante las relaciones
dimensionales, utilizando la dimension SCD actualizada.

Las medidas de estacion proceden del esquema estrella.

Los nombres historicos por mes y rol se verificaron
por separado contra Silver version 1.

Las reglas de agregacion se reutilizaron desde Gold.
Esta prueba verifica consistencia entre representaciones,
no constituye una implementacion independiente de las reglas.
""")

code("""
reconciliation = csv("gold_reconciliation_summary.csv")

display(reconciliation)

assert reconciliation["actual_rows"].sum() == 68742
assert reconciliation["missing_rows"].sum() == 0
assert reconciliation["unexpected_rows"].sum() == 0

fig, ax = plt.subplots()

bars = ax.barh(
    reconciliation["table"],
    reconciliation["actual_rows"],
    color=TEAL
)

ax.set_xscale("log")
ax.set_xlim(10, 200000)
ax.bar_label(bars, padding=5)
ax.set_xlabel("Filas reconciliadas (escala logaritmica)")
ax.set_title("Reconciliacion del esquema estrella con Gold")

finish(fig, "07_gold_reconciliation.png")
""")

md("""
## 10. Indicadores disponibles para OLAP y dashboard
""")

code("""
kpis = csv("warehouse_business_kpis.csv")

display(
    kpis.loc[
        kpis["source_month"] == "ALL",
        ["kpi_id", "name", "numerator",
         "denominator", "value", "unit"]
    ].reset_index(drop=True)
)

quality = csv("warehouse_data_quality.csv")

display(
    quality.loc[
        quality["rule_id"] == "DQ_ANY",
        ["source_month", "trips",
         "affected_rows", "affected_pct"]
    ]
)

assert len(kpis) == 36
assert len(quality) == 33

print("[OK] All warehouse analytical evidence validated")
""")

md("""
## 11. Conclusiones y limitaciones

- Se implementaron cinco tablas Delta dimensionales.
- Los 1.552.701 viajes fueron conservados.
- Las seis relaciones dimensionales fueron verificadas.
- Se preservaron los registros incompletos.
- Se implemento SCD tipo 2 mediante MERGE.
- Las 48 filas del reporte historico permanecieron identicas.
- Se reconciliaron 68.742 filas de Gold.

Limitaciones:

- No existen identificadores individuales de usuarios.
- La distancia representa desplazamiento en linea recta.
- La evolucion SCD es un experimento descriptivo controlado.
- No se realizo un nuevo entrenamiento del modelo.
- La fecha efectiva es retrospectiva y experimental.
- El historial de nombres de estaciones permanece en Silver.
- Las claves y relaciones se validan mediante el proceso ETL.
- Las cargas incrementales futuras deben preservar las claves.
- El procesamiento es local y batch.
- El notebook consume evidencias generadas por los scripts Spark.

Reproduccion:

Con el Lakehouse validado y un esquema estrella limpio,
ejecutar build_dimensions.py, build_facts.py,
demonstrate_scd2.py y reconcile_gold.py, en ese orden.

Despues ejecutar este notebook.

No reconstruir las dimensiones iniciales sobre una
dimension SCD ya evolucionada.
""")

nb["cells"] = cells

nb["metadata"] = {
    "kernelspec": {
        "display_name": "Python 3",
        "language": "python",
        "name": "python3"
    },
    "language_info": {
        "name": "python",
        "version": "3.11"
    }
}

path = ROOT / "notebooks/07_dimensional_model.ipynb"

nbf.write(nb, str(path))

print("[OK] Notebook generated:", path)
print("[OK] Notebook cells:", len(cells))
