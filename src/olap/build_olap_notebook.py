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
# Velosiped — Analisis multidimensional OLAP

## Objetivo de negocio

Identificar periodos, zonas, perfiles de movilidad y estaciones
candidatas para evaluar la redistribucion de bicicletas.

## Operaciones

- Roll-up: consolidacion temporal.
- Drill-down: detalle diario y horario.
- Slice: seleccion de la zona C3.
- Dice: combinacion de filtros multidimensionales.
- Analisis complementario de estaciones.

Fuente: Divvy, Chicago.

Se utilizan los archivos de abril, mayo y junio de 2025,
con la fecha real de inicio como eje temporal.
""")

code("""
from pathlib import Path
import json

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

from IPython.display import display, Markdown

ROOT = Path.cwd()

if not (ROOT / "config/olap.json").exists():
    ROOT = ROOT.parent

assert (ROOT / "config/olap.json").exists()

OUT = ROOT / "artifacts/olap"
FIG = OUT / "figures"
SQL = ROOT / "sql/olap"

FIG.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "figure.figsize": (11, 5),
    "figure.dpi": 120,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "font.size": 11
})

TEAL = "#147D78"
GOLD = "#D6A44F"
GRAY = "#8796A5"
ORANGE = "#C96E32"

def report(name):
    result = json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )
    assert result["status"] == "passed"
    return result

def csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)

def show_sql(name):
    source = (SQL / name).read_text(encoding="utf-8")
    display(Markdown("```sql\\n" + source + "\\n```"))

def finish(fig, name):
    fig.tight_layout()
    fig.savefig(
        FIG / name,
        dpi=160,
        bbox_inches="tight"
    )
    plt.show()
    plt.close(fig)

olap = report("olap_report.json")
validation = report("olap_independent_validation.json")
stations = report("station_analysis_report.json")

TOTAL = olap["source_statistics"]["trips"]

assert TOTAL == 1552701

display(pd.DataFrame(
    olap["source_versions"].items(),
    columns=["table", "delta_version"]
))

print("Viajes:", f"{TOTAL:,}")
print("Operaciones OLAP:", len(olap["operations"]))
print("Consultas:", olap["queries_executed"] + stations["queries_executed"])
""")

md("""
## 1. Roll-up — Evolucion temporal

Pregunta: que mes concentra la mayor demanda observada?

Se utiliza la jerarquia anio, trimestre y mes.

GROUPING_ID permite diferenciar los detalles,
subtotales y el total general.

Los subtotales no deben sumarse entre si porque
representan diferentes niveles de agregacion.
""")

code("""
show_sql("01_rollup.sql")

rollup = csv(
    "01_rollup.csv",
    dtype={"anio_mes": str}
)

display(rollup)

monthly = rollup.loc[
    rollup["aggregation_level"] == "month"
].copy()

assert monthly["trips"].sum() == TOTAL

monthly["growth_pct"] = (
    monthly["trips"].pct_change() * 100
)

# Marzo tiene cobertura parcial.
monthly.loc[
    monthly["anio_mes"].isin(["202503", "202504"]),
    "growth_pct"
] = np.nan

display(monthly[[
    "anio_mes",
    "trips",
    "growth_pct",
    "mean_duration_min"
]])

fig, ax = plt.subplots()

bars = ax.bar(
    monthly["anio_mes"],
    monthly["trips"],
    color=[GRAY, TEAL, TEAL, GOLD]
)

ax.bar_label(
    bars,
    labels=[f"{x:,}" for x in monthly["trips"]],
    padding=4
)

ax.set_ylim(0, monthly["trips"].max() * 1.15)
ax.set_title("Demanda mensual por fecha real de inicio")
ax.set_ylabel("Viajes")
ax.ticklabel_format(axis="y", style="plain")

finish(fig, "01_rollup_monthly.png")
""")

md("""
### Interpretacion

Junio concentra la mayor cantidad de viajes del periodo observado.

Se selecciona ese mes para profundizar mediante Drill-down.

Marzo contiene solamente once viajes incluidos en el archivo
de abril. No representa un mes completo.

Los resultados no deben extrapolarse a todo el anio.
""")

md("""
## 2. Drill-down — Detalle diario y horario

Pregunta: que momentos de junio concentran la demanda?
""")

code("""
show_sql("02_drilldown.sql")

drill = csv("02_drilldown.csv")

days = drill.loc[
    drill["aggregation_level"] == "day"
].copy()

hours = drill.loc[
    drill["aggregation_level"] == "hour"
].copy()

days["fecha"] = pd.to_datetime(days["fecha"])
hours["fecha"] = pd.to_datetime(hours["fecha"])
hours["hora"] = hours["hora"].astype(int)

assert days["trips"].sum() == 678699
assert hours["trips"].sum() == 678699

peak = days.loc[days["trips"].idxmax()]

print("Dia de mayor demanda:", peak["fecha"].date())
print("Viajes:", peak["trips"])

display(
    days.sort_values(
        "trips", ascending=False
    ).head(10)
)

fig, ax = plt.subplots(figsize=(12, 5))

colors = [
    GOLD if value == days["trips"].max() else TEAL
    for value in days["trips"]
]

ax.bar(
    days["fecha"].dt.day,
    days["trips"],
    color=colors
)

ax.set_title("Demanda diaria de junio")
ax.set_xlabel("Dia del mes")
ax.set_ylabel("Viajes")
ax.set_xticks(range(1, 31))

finish(fig, "02_drilldown_daily.png")
""")

code("""
hourly = csv("03_hourly_demand.csv")

show_sql("03_hourly_demand.sql")

display(hourly)

fig, ax = plt.subplots()

ax.plot(
    hourly["hora"],
    hourly["trips"],
    label="Total",
    color=TEAL,
    linewidth=2.5
)

ax.plot(
    hourly["hora"],
    hourly["c3_trips"],
    label="Zona C3",
    color=GOLD,
    linewidth=2.5
)

ax.axvspan(15.5, 18.5, color=GOLD, alpha=0.15)
ax.set_xticks(range(24))
ax.set_xlabel("Hora local de Chicago")
ax.set_ylabel("Viajes acumulados en junio")
ax.set_title("Distribucion horaria de la demanda")
ax.legend()

finish(fig, "03_hourly_demand.png")
""")

code("""
hours["day"] = hours["fecha"].dt.day

matrix = hours.pivot(
    index="day",
    columns="hora",
    values="trips"
).reindex(
    index=range(1, 31),
    columns=range(24)
).fillna(0)

fig, ax = plt.subplots(figsize=(13, 9))

image = ax.imshow(
    matrix.to_numpy(),
    cmap="YlGnBu",
    aspect="auto"
)

ax.set_xticks(range(24))
ax.set_xticklabels(range(24))

ax.set_yticks(range(30))
ax.set_yticklabels(range(1, 31))

ax.set_xlabel("Hora")
ax.set_ylabel("Dia de junio")
ax.set_title("Drill-down: mapa de calor dia-hora")

fig.colorbar(image, ax=ax, label="Viajes")

finish(fig, "04_drilldown_heatmap.png")
""")

md("""
### Interpretacion

El 28 de junio fue el dia de mayor demanda observada,
con 31.913 viajes.

La hora de mayor demanda acumulada durante junio fue
las 17:00, con 69.573 viajes.

El maximo diario corresponde a un sabado, mientras que
el escenario Dice se concentra en lunes a viernes.

Son escenarios operativos diferentes.
""")

md("""
## 3. Slice — Zona C3

Pregunta: como se distribuye la demanda en la zona
de mayor intensidad durante junio?
""")

code("""
show_sql("04_slice.sql")

sliced = csv("04_slice.csv")

assert sliced["trips"].sum() == 502105

display(sliced)

slice_matrix = sliced.pivot_table(
    index="segmento_comportamiento",
    columns="horario",
    values="trips",
    aggfunc="sum"
).reindex(
    columns=["Madrugada", "Manana", "Mediodia", "Tarde", "Noche"]
)

fig, ax = plt.subplots(figsize=(11, 5))

slice_matrix.T.plot.bar(
    ax=ax,
    color=[TEAL, GRAY, GOLD],
    rot=0
)

ax.set_title("Slice C3: demanda por comportamiento y horario")
ax.set_ylabel("Viajes")
ax.set_xlabel("Franja horaria")
ax.legend(title="Segmento")

finish(fig, "05_slice_profiles.png")

print(
    "Participacion de C3 en junio:",
    round(100 * sliced["trips"].sum() / 678699, 2),
    "%"
)
""")

md("""
### Interpretacion

C3 representa el 73,98% de los viajes de junio.

Los perfiles B0 y B2 presentan volumen relevante
durante las tardes laborables.

Se seleccionan estos segmentos para el analisis Dice.

B1 permanece disponible para otros escenarios,
particularmente los relacionados con bicicletas electricas.
""")

md("""
## 4. Dice — Combinacion multidimensional

Pregunta: que perfiles de movilidad deben evaluarse
en el programa piloto de redistribucion?

Filtros: junio, C3, B0 y B2, horas 16 a 18,
lunes a viernes y ambos tipos de bicicleta.
""")

code("""
show_sql("05_dice.sql")

diced = csv("05_dice.csv")

assert len(diced) == 24
assert diced["trips"].sum() == 91985

display(diced)

top = diced.sort_values(
    "trips", ascending=False
).head(10).copy()

top["label"] = (
    top["segmento_comportamiento"]
    + " | "
    + top["hora"].astype(str)
    + ":00 | "
    + top["rideable_type"].map({
        "electric_bike": "Electrica",
        "classic_bike": "Clasica"
    })
    + " | "
    + top["cliente"]
)

fig, ax = plt.subplots(figsize=(12, 7))

bars = ax.barh(
    top["label"],
    top["trips"],
    color=[
        TEAL if bike == "electric_bike" else GRAY
        for bike in top["rideable_type"]
    ]
)

ax.invert_yaxis()
ax.bar_label(bars, padding=4)
ax.set_xlim(0, top["trips"].max() * 1.18)
ax.set_xlabel("Viajes")
ax.set_title("Top 10 combinaciones Dice")

finish(fig, "06_dice_combinations.png")
""")

md("""
### Interpretacion

El subconjunto seleccionado contiene 91.985 viajes.

Las cuatro combinaciones de mayor volumen corresponden
a miembros que utilizaron bicicletas electricas.

Esto justifica evaluar su disponibilidad y carga
antes de los picos vespertinos.

Los viajes completados no permiten medir directamente
la demanda insatisfecha.
""")

md("""
## 5. Estaciones prioritarias

Se identifican estaciones por las salidas del subconjunto Dice.

Las llegadas del subconjunto corresponden a sus viajes
seleccionados, independientemente de su hora de finalizacion.
""")

code("""
show_sql("06_dice_stations.sql")

cohort = csv(
    "06_dice_stations.csv",
    dtype={"station_id": str}
)

candidates = csv(
    "station_priority_candidates.csv",
    dtype={"station_id": str}
)

assert cohort["departures"].sum() == 91985
assert cohort["arrivals"].sum() == 91985
assert len(candidates) == 10

display(candidates)

labels = (
    candidates["station_name"]
    + " [" + candidates["station_id"] + "]"
)

fig, ax = plt.subplots(figsize=(12, 7))

bars = ax.barh(
    labels,
    candidates["departures"],
    color=TEAL
)

ax.invert_yaxis()
ax.bar_label(bars, padding=4)
ax.set_xlim(0, candidates["departures"].max() * 1.2)
ax.set_xlabel("Salidas del subconjunto Dice")
ax.set_title("Diez estaciones candidatas por demanda")

finish(fig, "07_station_candidates.png")
""")

md("""
## 6. Balance temporal de estaciones

Se utilizan las marcas temporales reales de salida
y llegada de toda la red representada en el dataset.

Periodo: junio, lunes a viernes, 16:00 a 18:59.

Balance = llegadas - salidas.

El balance negativo indica un flujo neto de salida,
no una escasez confirmada de bicicletas.
""")

code("""
show_sql("07_station_temporal_balance.sql")

network = csv(
    "07_station_temporal_balance.csv",
    dtype={"station_id": str}
)

outflow = csv(
    "station_top_net_outflow.csv",
    dtype={"station_id": str}
)

inflow = csv(
    "station_top_net_inflow.csv",
    dtype={"station_id": str}
)

display(outflow)
display(inflow)

combined = pd.concat(
    [outflow, inflow],
    ignore_index=True
).sort_values("net_flow")

labels = (
    combined["station_name"]
    + " [" + combined["station_id"] + "]"
)

fig, ax = plt.subplots(figsize=(13, 10))

bars = ax.barh(
    labels,
    combined["net_flow"],
    color=[
        ORANGE if x < 0 else TEAL
        for x in combined["net_flow"]
    ]
)

ax.axvline(0, color="black", linewidth=1)
ax.bar_label(bars, padding=3)
ax.set_xlim(-1050, 550)
ax.set_xlabel("Llegadas menos salidas")
ax.set_title("Estaciones con mayor flujo neto observado")

finish(fig, "08_station_net_flow.png")
""")

md("""
### Recomendaciones operativas

1. Evaluar disponibilidad de bicicletas electricas
   antes de las 16:00 en estaciones de alta demanda.

2. Revisar Franklin St & Monroe St (CHI00449),
   cuyo balance temporal observado es de -854 eventos.

3. Revisar posibles necesidades de recogida en
   Montrose Harbor (CHI00427), con balance de +372.

4. Contrastar las propuestas con inventario, capacidad,
   estado de carga y costos operativos.

5. Realizar un piloto controlado y medir disponibilidad,
   tiempos sin bicicletas y costo de redistribucion.

No se propone trasladar cantidades especificas
sin disponer de los datos operativos necesarios.
""")

md("""
## 7. Validacion independiente

Las cinco consultas principales se contrastaron
mediante agregaciones Pandas sobre Gold.

Las dos consultas de estaciones se contrastaron
contra Silver.

Se verificaron conteos exactos y medias con
una tolerancia absoluta de 1e-6.
""")

code("""
independent = csv("olap_independent_validation.csv")

display(independent)

assert independent["rows"].sum() == 837
assert independent["mismatched_rows"].sum() == 0

assert (
    independent["maximum_mean_absolute_error"] <= 1e-6
).all()

station_validations = pd.DataFrame([
    {
        "analysis": "Dice stations",
        **stations["cohort_silver_validation"]
    },
    {
        "analysis": "Temporal balance",
        **stations["network_silver_validation"]
    }
])

display(station_validations)

assert station_validations["rows_compared"].sum() == 1802
assert station_validations["mismatched_rows"].sum() == 0

executions = pd.concat([
    csv("olap_query_executions.csv"),
    csv("station_query_executions.csv")
], ignore_index=True)

display(executions)

assert len(executions) == 7
assert executions["rows"].sum() == 2639

executions.to_csv(
    OUT / "all_olap_query_executions.csv",
    index=False
)

print("[OK] Seven queries validated")
print("[OK] 2639 result rows reconciled")
""")

md("""
## 8. Sintesis de negocio y limitaciones
""")

code("""
v = olap["validation"]
c = stations["cohort_statistics"]
n = stations["network_statistics"]

summary = pd.DataFrame([
    ["Total de viajes observados", TOTAL],
    ["Viajes de junio", v["peak_month_trips"]],
    ["Viajes C3 en junio", v["slice_trips"]],
    ["Viajes Dice", v["dice_trips"]],
    ["Salidas Dice con estacion conocida", c["known_departures"]],
    ["Salidas Dice con estacion desconocida", c["unknown_departures"]],
    ["Eventos de red seleccionados", n["departures"] + n["arrivals"]],
    ["Balance total de eventos de red", n["arrivals"] - n["departures"]],
    ["Estaciones candidatas", stations["priority_candidates"]],
    ["Filas reconciliadas", 2639]
], columns=["indicator", "value"])

display(summary)

summary.to_csv(
    OUT / "olap_business_summary.csv",
    index=False
)
""")

md("""
### Conclusiones

Se implementaron las cuatro operaciones OLAP
sobre el esquema estrella de Velosiped.

La secuencia permite pasar desde una perspectiva
general de demanda hasta estaciones candidatas
para un programa piloto.

Los resultados fueron contrastados con Gold y Silver.

### Limitaciones

- Solo se analizan los viajes disponibles en tres archivos.
- Marzo y las fronteras mensuales tienen cobertura parcial.
- Los flujos representan eventos observados, no inventarios.
- Existen estaciones de origen y destino desconocidas.
- Los identificadores prevalecen sobre los nombres.
- No se conocen las capacidades reales de estaciones.
- No se demuestra escasez ni beneficio economico.
- No se implemento una optimizacion de rutas.
- Laboral significa lunes a viernes; no excluye festivos.
- Las consultas fueron ejecutadas localmente mediante Spark.

### Reproduccion

Con el esquema estrella validado y sus evidencias disponibles:

1. Ejecutar src/olap/run_olap.py.
2. Ejecutar src/olap/validate_olap_gold.py.
3. Ejecutar src/olap/analyze_stations.py.
4. Generar y ejecutar este notebook.

Los scripts analiticos no modifican las tablas Delta.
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

path = ROOT / "notebooks/08_olap_analysis.ipynb"

nbf.write(nb, str(path))

print("[OK] Notebook generated:", path)
print("[OK] Notebook cells:", len(cells))
