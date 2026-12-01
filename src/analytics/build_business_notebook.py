from pathlib import Path

import nbformat as nbf


ROOT = Path(__file__).resolve().parents[2]

nb = nbf.v4.new_notebook()
md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell

nb.cells = [
    md("""# VELOSIPED
## 05 — Inteligencia de negocio y decisiones gerenciales

**Ingeniería de Datos a Gran Escala**

Fuente: Divvy, Chicago.
Periodo: abril a junio de 2025.

### Objetivo

Integrar los resultados de OPTICS, Bisecting K-Means,
ACM y AFM para formular decisiones gerenciales
cuantificadas, priorizadas y reproducibles.

Los escenarios de impacto son hipotéticos.
No representan beneficios realizados ni predicciones.
"""),

    code("""
import json
import subprocess
import sys

from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

from IPython.display import display

ROOT = Path.cwd()

if not (ROOT / "config/business_intelligence.json").exists():
    ROOT = ROOT.parent

assert (ROOT / "config/business_intelligence.json").exists()

subprocess.run(
    [
        sys.executable,
        str(ROOT / "src/analytics/business_intelligence.py")
    ],
    cwd=ROOT,
    check=True
)

OUT = ROOT / "artifacts/business"
FIGURES = OUT / "figures"
FIGURES.mkdir(parents=True, exist_ok=True)

def load(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)

report = json.loads(
    (OUT / "business_report.json").read_text()
)

assert report["status"] == "passed"

total = report["represented_trips"]

plt.style.use("seaborn-v0_8-whitegrid")

plt.rcParams.update({
    "figure.figsize": (11, 6),
    "figure.dpi": 120,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.titleweight": "bold",
    "font.size": 10,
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

print("Viajes representados:", total)
print("Perfiles agregados:", report["aggregated_profiles"])
"""),

    md("""## 1. Integración de segmentos

OPTICS identifica patrones espaciales y conserva
la movilidad dispersa.

Bisecting K-Means identifica patrones de comportamiento.

ACM valida asociaciones entre categorías.

AFM permite estudiar comportamiento, temporalidad
y contexto espacial como grupos complementarios.

Se integran los resultados sin volver a entrenar
los modelos.
"""),

    code("""
cross = load(
    "zone_behavior_matrix.csv",
    index_col=0
)

assert cross.to_numpy().sum() == total

display(cross)

fig, ax = plt.subplots(figsize=(11, 6))

values = cross.to_numpy()

im = ax.imshow(
    np.log1p(values),
    cmap="YlGnBu",
    aspect="auto"
)

ax.set_xticks(
    range(len(cross.columns)),
    cross.columns
)

ax.set_yticks(
    range(len(cross.index)),
    cross.index
)

for i in range(values.shape[0]):
    for j in range(values.shape[1]):
        v = values[i, j]

        ax.text(
            j, i, f"{v:,}",
            ha="center",
            va="center",
            color=(
                "white"
                if np.log1p(v) > 9
                else "black"
            )
        )

fig.colorbar(
    im,
    ax=ax,
    label="log(1 + viajes)"
)

ax.set_title(
    "Demanda integrada: zona y comportamiento"
)

finish("01_zone_behavior_matrix.png")
"""),

    code("""
shares = load(
    "zone_behavior_pct.csv",
    index_col=0
)

fig, ax = plt.subplots()

shares.plot(
    kind="barh",
    stacked=True,
    color=COLORS,
    ax=ax
)

ax.set_xlim(0, 100)
ax.set_xlabel("Participación dentro de la zona (%)")
ax.set_title("Composición de comportamiento por zona")
ax.legend(title="Segmento")

finish("02_zone_behavior_distribution.png")
"""),

    md("""### Interpretación integrada

C3 concentra el mayor volumen absoluto de viajes.

C2 presenta una elevada participación de B0,
mientras C4 y la movilidad dispersa presentan
mayor participación relativa de B1.

Un porcentaje elevado dentro de una zona pequeña
no equivale a una demanda absoluta elevada.

Las combinaciones no observadas no se consideran
imposibles en periodos futuros.
"""),

    code("""
demand = load(
    "integrated_demand.csv",
    dtype={"mes": str}
)

hours = [
    "Madrugada", "Manana", "Mediodia",
    "Tarde", "Noche"
]

temporal = demand.pivot_table(
    index="horario",
    columns="zona",
    values="trips",
    aggfunc="sum",
    fill_value=0
).reindex(hours, fill_value=0)

assert temporal.to_numpy().sum() == total

display(temporal)

fig, ax = plt.subplots(figsize=(12, 6))

temporal.plot(
    kind="bar",
    stacked=True,
    ax=ax
)

ax.set_xticklabels(
    hours,
    rotation=0
)

ax.set_title("Demanda por horario y zona")
ax.set_ylabel("Viajes")
ax.set_xlabel("Horario local de Chicago")
ax.legend(title="Zona")

finish("03_temporal_demand.png")
"""),

    md("""## 2. Priorización multicriterio

Pesos originales:

- Alcance: 40%.
- Urgencia: 30%.
- Factibilidad: 20%.
- Riesgo inverso: 10%.

El alcance se normaliza dentro de cada dominio.

Las valoraciones de urgencia, factibilidad y riesgo
son supuestos de diseño, no mediciones de Divvy.

Las puntuaciones de dominios diferentes no se
comparan directamente.
"""),

    code("""
priorities = load(
    "recommendation_priorities.csv"
)

operations = priorities[
    priorities["domain"] == "Operaciones"
].sort_values("priority_score")

display(priorities[[
    "id",
    "name",
    "domain",
    "target_trips",
    "target_pct",
    "priority_score",
    "priority_rank",
]])

fig, ax = plt.subplots()

bars = ax.barh(
    operations["id"],
    operations["priority_score"],
    color=PRIMARY
)

ax.bar_label(
    bars,
    fmt="%.2f",
    padding=4
)

ax.set_xlim(0, 105)
ax.set_xlabel("Puntuación sobre 100")
ax.set_title("Prioridades operativas")

finish("04_operational_priorities.png")

display(priorities[
    priorities["domain"] == "Gobierno de datos"
][[
    "id", "name", "target_trips", "priority_score"
]])
"""),

    md("""## 3. Sensibilidad de las prioridades

Se evalúan cuatro esquemas de ponderación.

La estabilidad del primer lugar se comprueba
dentro de los esquemas evaluados, no frente
a todos los escenarios posibles.
"""),

    code("""
sensitivity = load(
    "priority_sensitivity.csv"
)

ranks = sensitivity[
    sensitivity["domain"] == "Operaciones"
].pivot(
    index="id",
    columns="weighting_scheme",
    values="priority_rank"
)

schemes = [
    "Original", "Mayor alcance",
    "Mayor factibilidad", "Menor riesgo"
]

ranks = ranks[schemes]

display(ranks)

fig, ax = plt.subplots()

for rid, row in ranks.iterrows():
    ax.plot(
        range(len(schemes)),
        row.to_numpy(),
        marker="o",
        linewidth=2,
        label=rid
    )

ax.set_xticks(
    range(len(schemes)),
    schemes,
    rotation=15
)

ax.set_yticks([1, 2, 3, 4])
ax.invert_yaxis()
ax.set_ylabel("Posición operativa")
ax.set_title("Sensibilidad de la priorización")
ax.legend()

finish("05_priority_sensitivity.png")

assert (ranks.loc["R01"] == 1).all()
"""),

    md("""## 4. Escenarios de impacto

Cada escenario multiplica la población histórica
objetivo por una tasa hipotética de mejora.

No se conocen los ingresos, costos, inventarios
ni solicitudes de viaje no atendidas.

Los resultados representan equivalentes de viajes
o registros potencialmente beneficiados.

No deben interpretarse como viajes adicionales,
ahorros monetarios ni mejoras causales demostradas.
"""),

    code("""
scenarios = load("impact_scenarios.csv")

display(scenarios[[
    "id",
    "scenario",
    "target_trips",
    "assumed_improvement_rate",
    "estimated_affected_equivalents",
]])

impact = scenarios.pivot(
    index="id",
    columns="scenario",
    values="estimated_affected_equivalents"
)[["Conservador", "Base", "Optimista"]]

fig, axes = plt.subplots(
    1, 2,
    figsize=(14, 6),
    gridspec_kw={"width_ratios": [3, 1]}
)

impact.loc[
    ["R01", "R02", "R03", "R04"]
].plot(
    kind="bar",
    color=COLORS,
    ax=axes[0]
)

axes[0].set_title("Escenarios operativos")
axes[0].set_ylabel("Viajes equivalentes")
axes[0].tick_params(axis="x", rotation=0)

impact.loc[["R05"]].plot(
    kind="bar",
    color=COLORS,
    ax=axes[1],
    legend=False
)

axes[1].set_title("Calidad de datos")
axes[1].set_ylabel("Registros equivalentes")
axes[1].tick_params(axis="x", rotation=0)

finish("06_impact_scenarios.png")
"""),

    md("""## 5. Solapamiento de las recomendaciones

Un viaje puede pertenecer a varias poblaciones
objetivo simultáneamente.

Se calcula la unión de las poblaciones para
evitar el doble conteo.

Los impactos hipotéticos tampoco deben sumarse
sin estudiar las interacciones de las intervenciones.
"""),

    code("""
overlap = load(
    "recommendation_overlap.csv",
    index_col=0
)

display(overlap)

fig, ax = plt.subplots()

values = overlap.to_numpy()

im = ax.imshow(
    np.log1p(values),
    cmap="YlGnBu"
)

ax.set_xticks(
    range(len(overlap.columns)),
    overlap.columns
)

ax.set_yticks(
    range(len(overlap.index)),
    overlap.index
)

for i in range(values.shape[0]):
    for j in range(values.shape[1]):
        v = values[i, j]

        ax.text(
            j, i, f"{v:,}",
            ha="center",
            va="center",
            color=(
                "white"
                if np.log1p(v) > 9
                else "black"
            )
        )

fig.colorbar(
    im,
    ax=ax,
    label="log(1 + viajes)"
)

ax.set_title("Solapamiento entre poblaciones objetivo")

finish("07_recommendation_overlap.png")

print(
    "Población única:",
    report["unique_target_trips"]
)

print(
    "Cobertura histórica:",
    round(report["unique_target_pct"], 4),
    "%"
)
"""),

    md("""## 6. Plan de acción gerencial

Las estrategias son propuestas que requieren
validación operativa antes de su implementación
a gran escala.

Se establecen responsables funcionales propuestos,
acciones, criterios de éxito, riesgos y datos
necesarios para cada piloto.
"""),

    code("""
plans = {
    "R01": {
        "owner": "Operaciones de flota",
        "horizon": "Corto plazo",
        "success": (
            "Mejor disponibilidad frente al control "
            "sin deteriorar las zonas donantes"
        ),
        "guardrail": (
            "Disponibilidad en zonas donantes "
            "y costo de redistribucion"
        ),
    },
    "R02": {
        "owner": "Mantenimiento y flota electrica",
        "horizon": "Corto plazo",
        "success": (
            "Mayor disponibilidad electrica "
            "frente al grupo de control"
        ),
        "guardrail": (
            "Costo por bicicleta operativa "
            "y seguridad de baterias"
        ),
    },
    "R03": {
        "owner": "Area comercial",
        "horizon": "Mediano plazo",
        "success": (
            "Conversion incremental positiva "
            "con margen no deteriorado"
        ),
        "guardrail": (
            "Margen neto y canibalizacion de ventas"
        ),
    },
    "R04": {
        "owner": "Planificacion territorial",
        "horizon": "Mediano plazo",
        "success": (
            "Utilizacion suficiente frente "
            "al costo de la capacidad piloto"
        ),
        "guardrail": (
            "Costo de infraestructura y "
            "utilizacion de capacidad"
        ),
    },
    "R05": {
        "owner": "Ingenieria y gobierno de datos",
        "horizon": "Corto plazo, en paralelo",
        "success": (
            "Menor tasa de distancia desconocida "
            "sin eliminar viajes validos"
        ),
        "guardrail": (
            "Integridad de ride_id y conservacion "
            "de registros originales"
        ),
    },
}

plan_rows = []

for row in priorities.to_dict(orient="records"):
    plan_rows.append({
        **row,
        **plans[row["id"]],
        "status": "proposed_pilot",
        "benefit_verified": False,
    })

action_plan = pd.DataFrame(plan_rows)

action_plan.to_csv(
    OUT / "business_action_plan.csv",
    index=False
)

for row in action_plan.itertuples():
    print(row.id, "-", row.name)

    display(pd.DataFrame({
        "Elemento": [
            "Responsable propuesto",
            "Horizonte",
            "Accion",
            "Beneficio potencial",
            "Riesgo",
            "KPI",
            "Criterio de exito",
            "Control de riesgo",
            "Datos adicionales",
            "Validacion",
        ],
        "Descripcion": [
            row.owner,
            row.horizon,
            row.action,
            row.benefit,
            row.risk,
            row.kpi,
            row.success,
            row.guardrail,
            row.additional_data,
            row.validation,
        ],
    }))
"""),

    code("""
breakdowns = load(
    "recommendation_breakdowns.csv"
)

for rid in priorities["id"]:
    print("Poblacion objetivo:", rid)

    for dimension in [
        "zona", "segmento_comportamiento",
        "horario"
    ]:
        part = breakdowns[
            (breakdowns["id"] == rid)
            & (breakdowns["dimension"] == dimension)
        ].sort_values(
            "trips",
            ascending=False
        )

        display(part[[
            "dimension",
            "category",
            "trips",
            "share_of_target"
        ]].head(3))
"""),

    md("""## 7. Indicadores gerenciales

Los KPIs observables utilizan viajes completados.

Los KPIs de éxito de los pilotos son indicadores
propuestos que requieren datos operativos adicionales.

Ambos tipos de indicadores deben mantenerse separados.

Los porcentajes se calculan con sus numeradores
y denominadores originales, no promediando porcentajes.
"""),

    code("""
kpis = load("business_kpis.csv")

display(kpis[[
    "kpi_id",
    "name",
    "numerator",
    "denominator",
    "value",
    "unit",
    "formula",
    "source",
    "period_start",
    "period_end",
]])

percentages = kpis[
    kpis["metric_type"] == "pct"
].sort_values("value")

fig, ax = plt.subplots(figsize=(12, 7))

bars = ax.barh(
    percentages["name"],
    percentages["value"],
    color=PRIMARY
)

ax.bar_label(
    bars,
    labels=[
        f"{v:.3f}%"
        for v in percentages["value"]
    ],
    padding=4
)

ax.set_xlim(0, 105)
ax.set_xlabel("Porcentaje de viajes")
ax.set_title("Indicadores gerenciales observados")

finish("08_business_kpis.png")
"""),

    md("""## 8. Conclusiones gerenciales

R01 es la primera prioridad operativa en los
cuatro esquemas de ponderación evaluados.

R02 y R04 presentan un solapamiento importante,
lo que motiva estudiar pilotos coordinados.

R03 debe evaluarse con un experimento comercial
y mediciones de margen.

R05 puede atenderse en paralelo como iniciativa
de calidad de datos.

Los resultados del ACM y AFM aportan evidencia
descriptiva de patrones de duración, modalidad,
registro de estaciones y temporalidad.

### Limitaciones

- Los segmentos representan viajes, no personas.
- La demanda registrada no mide demanda insatisfecha.
- No se dispone de inventarios históricos.
- No se dispone de ingresos ni costos operativos.
- Las prioridades contienen supuestos gerenciales.
- Los escenarios no son beneficios comprobados.
- Las asociaciones no establecen causalidad.

### Reproducibilidad

El notebook regenera el módulo utilizando las
evidencias factoriales versionadas.

Se conservan las configuraciones, versiones de
dependencias, modelos y resultados de fases previas.
"""),

    code("""
assert report["observed_segment_combinations"] == 16

assert len(priorities) == 5
assert len(scenarios) == 15
assert len(action_plan) == 5
assert len(kpis) == 9

assert not report[
    "realized_business_benefits_verified"
]

assert len(
    list(FIGURES.glob("*.png"))
) == 8

print("[OK] Business intelligence notebook completed")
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
    ROOT / "notebooks/05_business_intelligence.ipynb"
)

nbf.write(nb, destination)

print(f"[OK] Notebook generated: {destination}")
