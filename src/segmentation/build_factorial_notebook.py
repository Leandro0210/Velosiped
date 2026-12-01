from pathlib import Path

import nbformat as nbf


ROOT = Path(__file__).resolve().parents[2]

nb = nbf.v4.new_notebook()
md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell

nb.cells = [
    md("""# VELOSIPED
## 04 — Análisis de Correspondencias Múltiples y Análisis Factorial Múltiple

**Ingeniería de Datos a Gran Escala**

Fuente: Divvy, Chicago.
Periodo: abril a junio de 2025.

### Objetivos

- Identificar asociaciones entre categorías de movilidad.
- Interpretar las principales dimensiones factoriales.
- Equilibrar tres grupos de variables mediante AFM.
- Estudiar la influencia de categorías poco frecuentes.
- Validar matemáticamente las implementaciones.
- Contrastar asociaciones con los datos originales.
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

OUT = ROOT / "artifacts" / "factorial"
FIGURES = OUT / "figures"

FIGURES.mkdir(parents=True, exist_ok=True)

config = json.loads(
    (ROOT / "config/factorial_analysis.json").read_text()
)

required = [
    "factorial_profiles.csv",
    "factorial_data_report.json",
    "factorial_report.json",
    "factorial_validation.json",
    "original_association_validation.json",
    "original_association_validation.csv",
    "category_frequencies.csv",
    "category_associations.csv",
    "mca_eigenvalues.csv",
    "mca_categories.csv",
    "mca_variable_contributions.csv",
    "mca_barycentric_coordinates.csv",
    "mfa_eigenvalues.csv",
    "mfa_categories.csv",
    "mfa_group_weights.csv",
    "mfa_group_contributions.csv",
    "mfa_barycentric_coordinates.csv",
    "mfa_rv_matrix.csv",
    "mca_mfa_axis_correlations.csv",
    "rare_category_contributions.csv",
    "mca_rare_axis_correlations.csv",
    "mfa_rare_axis_correlations.csv",
    "mca_rare_eigenvalues.csv",
    "mfa_rare_eigenvalues.csv",
]

force = os.environ.get(
    "VELOSIPED_REBUILD_FACTORIAL"
) == "1"

def run_script(name, spark=False):
    script = ROOT / "src/segmentation" / name

    command = (
        ["spark-submit", "--driver-memory", "3g", str(script)]
        if spark
        else [sys.executable, str(script)]
    )

    subprocess.run(
        command,
        cwd=ROOT,
        check=True
    )

if force or not all(
    (OUT / name).exists() for name in required
):
    upstream = [
        "data/raw/manifest.json",
        "artifacts/scalable/features.parquet",
        "artifacts/scalable/behavior_assignments.parquet",
        "artifacts/scalable/feature_report.json",
        "artifacts/scalable/business_behavior_profiles.csv",
        "artifacts/spatial/spatial_clusters.csv",
        "artifacts/spatial/business_spatial_profiles.csv",
    ]

    missing = [
        name for name in upstream
        if not (ROOT / name).exists()
    ]

    if missing:
        raise RuntimeError(
            "Reproducir primero las fases anteriores: "
            + ", ".join(missing)
        )

    run_script("prepare_factorial.py", spark=True)
    run_script("factorial_analysis.py")
    run_script("validate_factorial.py")
    run_script(
        "validate_original_associations.py",
        spark=True
    )

def load_json(name):
    return json.loads(
        (OUT / name).read_text(encoding="utf-8")
    )

def load_csv(name, **kwargs):
    return pd.read_csv(OUT / name, **kwargs)

data = load_json("factorial_data_report.json")
report = load_json("factorial_report.json")
validation = load_json("factorial_validation.json")
original = load_json("original_association_validation.json")

total = data["source_trips"]

assert validation["status"] == "passed"
assert original["status"] == "passed"

assert (
    data["represented_trips"]
    == report["represented_trips"]
    == validation["represented_trips"]
    == original["source_trips"]
    == total
)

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

COLORS = {
    "Comportamiento": "#147D78",
    "Temporalidad": "#D6A44F",
    "Contexto espacial": "#5285B4",
    "segmento_comportamiento": "#9459A5",
}

VARIABLE_GROUP = {
    variable: group
    for group, variables in config["groups"].items()
    for variable in variables
}

def finish(name):
    plt.tight_layout()
    plt.savefig(
        FIGURES / name,
        dpi=180,
        bbox_inches="tight"
    )
    plt.show()
    plt.close()

def heatmap(matrix, title, cmap, vmin, vmax, name):
    fig, ax = plt.subplots(figsize=(9, 6))

    values = matrix.to_numpy(dtype=float)

    im = ax.imshow(
        values,
        cmap=cmap,
        vmin=vmin,
        vmax=vmax,
        aspect="auto"
    )

    ax.set_xticks(
        range(len(matrix.columns)),
        matrix.columns,
        rotation=25,
        ha="right"
    )

    ax.set_yticks(
        range(len(matrix.index)),
        matrix.index
    )

    for i in range(values.shape[0]):
        for j in range(values.shape[1]):
            value = values[i, j]

            ax.text(
                j, i, f"{value:.3f}",
                ha="center",
                va="center",
                color=(
                    "white"
                    if abs(value) > 0.75
                    else "black"
                )
            )

    fig.colorbar(im, ax=ax)
    ax.set_title(title)
    finish(name)

print("Viajes:", total)
print("Perfiles agregados:", data["aggregated_profiles"])
print("Factor de compresión:", data["compression_factor"])
print("NumPy:", report["numpy_version"])
print("Pandas:", report["pandas_version"])
"""),

    md("""## 1. Preparación del dataset factorial

Apache Spark integra las segmentaciones de OPTICS
y Bisecting K-Means.

Se agrupan combinaciones categóricas idénticas
y se conserva su frecuencia original.

Los pesos normalizados son:

    peso = frecuencia / total de viajes

La representación ponderada conserva los resultados
factoriales del conjunto expandido, dentro de la
precisión numérica verificada.

El segmento de comportamiento es suplementario:
no interviene en la construcción de los ejes.
"""),

    code("""
profiles = load_csv(
    "factorial_profiles.csv",
    dtype={"mes": str}
)

frequencies = load_csv(
    "category_frequencies.csv",
    dtype={"category": str}
)

display(pd.DataFrame(
    [data["verification"]]
).T)

display(frequencies)

assert profiles["count"].sum() == total

assert len(profiles) == data["aggregated_profiles"]

assert data["verification"]["missing_behavior"] == 0
assert data["verification"]["missing_spatial"] == 0

assert len(data["active_variables"]) == 9
assert len(config["groups"]) == 3
"""),

    md("""## 2. Análisis de Correspondencias Múltiples

Se construye una matriz indicadora completa.

Cada variable categórica activa aporta exactamente
una modalidad por perfil.

La matriz se centra y se pondera mediante las
frecuencias de las categorías.

La inercia total teórica es (J-Q)/Q, donde J es
la cantidad de categorías y Q la cantidad de variables.
"""),

    code("""
mca_eigen = load_csv("mca_eigenvalues.csv")

mca = load_csv(
    "mca_categories.csv",
    dtype={"category": str}
)

display(mca_eigen.round(5))

fig, ax = plt.subplots()

bars = ax.bar(
    mca_eigen["dimension"],
    mca_eigen["inertia_pct"],
    color=[
        PRIMARY if d <= 3 else "#AAB8C2"
        for d in mca_eigen["dimension"]
    ]
)

mean_inertia = 100 / len(mca_eigen)

ax.axhline(
    mean_inertia,
    linestyle="--",
    color="#C07B2E",
    label="Inercia media"
)

ax.set_title("ACM: espectro de inercia factorial")
ax.set_xlabel("Dimensión")
ax.set_ylabel("Inercia explicada (%)")
ax.legend()

finish("01_mca_inertia.png")

print(
    "Inercia acumulada de tres dimensiones:",
    mca_eigen["cumulative_pct"].iloc[2]
)
"""),

    md("""### Selección de dimensiones

Se priorizan las primeras tres dimensiones por
su contribución relativa, utilidad interpretativa
y estabilidad en la prueba de sensibilidad.

Se reportan las primeras cinco dimensiones y
se conserva el espectro completo.

La inercia acumulada de las primeras tres
dimensiones no representa la mayor parte de
la información original.
"""),

    code("""
def plot_categories(
    table, x, y, title, filename,
    supplementary=False
):
    fig, ax = plt.subplots(figsize=(13, 9))

    plot = table.copy()

    plot["group"] = plot["variable"].map(
        VARIABLE_GROUP
    ).fillna("segmento_comportamiento")

    for group, rows in plot.groupby("group"):
        is_supp = group == "segmento_comportamiento"

        ax.scatter(
            rows[x],
            rows[y],
            color=COLORS[group],
            marker="D" if is_supp else "o",
            s=85 if is_supp else 35,
            alpha=0.9 if is_supp else 0.7,
            label=group
        )

    # Label important categories and supplementary
    # profiles without hiding any plotted category.
    for i, row in plot.iterrows():
        is_supp = (
            row["variable"]
            == "segmento_comportamiento"
        )

        if "label_point" in plot.columns:
            should_label = row["label_point"]
        else:
            should_label = False

        if is_supp or should_label:
            ax.annotate(
                str(row["variable"])
                + ": "
                + str(row["category"]),
                (row[x], row[y]),
                xytext=(5, 5 + (i % 3) * 7),
                textcoords="offset points",
                fontsize=8,
                fontweight=(
                    "bold" if is_supp else "normal"
                )
            )

    ax.axhline(0, color="gray", linewidth=0.8)
    ax.axvline(0, color="gray", linewidth=0.8)

    ax.set_xlabel(x.replace("dim_", "Dimensión "))
    ax.set_ylabel(y.replace("dim_", "Dimensión "))
    ax.set_title(title)
    ax.legend(loc="best")

    finish(filename)

mca["label_point"] = (
    mca["contrib_1_pct"]
    + mca["contrib_2_pct"]
).rank(
    ascending=False, method="first"
) <= 14

plot_categories(
    mca,
    "dim_1",
    "dim_2",
    "ACM: coordenadas principales de categorías",
    "02_mca_category_map.png"
)
"""),

    md("""## 3. Contribuciones y calidad de representación

Las contribuciones indican cuánto participa cada
categoría en la construcción de una dimensión.

El coseno cuadrado (cos²) indica qué proporción
de su distancia factorial queda representada
por la dimensión correspondiente.

Una coordenada extrema no implica necesariamente
una contribución elevada.
"""),

    code("""
variable_contrib = load_csv(
    "mca_variable_contributions.csv"
)

display(variable_contrib.round(4))

fig, axes = plt.subplots(
    1, 3, figsize=(18, 7)
)

for j, ax in enumerate(axes, start=1):
    field = f"contrib_{j}_pct"

    top = mca.nlargest(
        8, field
    ).sort_values(field)

    labels = (
        top["variable"]
        + ": "
        + top["category"].astype(str)
    )

    ax.barh(
        labels,
        top[field],
        color=[
            COLORS[VARIABLE_GROUP[v]]
            for v in top["variable"]
        ]
    )

    ax.axvline(
        100 / len(mca),
        linestyle="--",
        color="gray"
    )

    ax.set_title(f"Dimensión {j}")
    ax.set_xlabel("Contribución (%)")

finish("03_mca_contributions.png")

display(mca[[
    "variable",
    "category",
    "trips",
    "dim_1",
    "contrib_1_pct",
    "cos2_1",
]].sort_values(
    "contrib_1_pct",
    ascending=False
).round(5))
"""),

    md("""## 4. Perfiles de comportamiento suplementarios

Los segmentos B0, B1 y B2 se proyectan como
baricentros ponderados de los perfiles individuales.

Las categorías activas se representan aquí usando
la misma convención baricéntrica.

Este gráfico no mezcla coordenadas principales
de categorías con baricentros sin ajustar su escala.
"""),

    code("""
def common_map(method, category_table, filename):
    common = load_csv(
        f"{method}_barycentric_coordinates.csv",
        dtype={"category": str}
    )

    top = category_table.assign(
        importance=(
            category_table["contrib_1_pct"]
            + category_table["contrib_2_pct"]
        )
    ).nlargest(12, "importance")

    keys = set(
        zip(top["variable"], top["category"])
    )

    common["label_point"] = [
        (v, c) in keys
        for v, c in zip(
            common["variable"],
            common["category"]
        )
    ]

    plot_categories(
        common,
        "dim_1",
        "dim_2",
        f"{method.upper()}: plano baricéntrico común",
        filename,
        supplementary=True
    )

    return common

mca_common = common_map(
    "mca",
    mca,
    "04_mca_supplementary_profiles.png"
)

display(
    mca_common[
        mca_common["role"] == "supplementary"
    ].round(4)
)
"""),

    md("""## 5. Influencia de categorías raras

Se consideran raras las categorías con una
frecuencia inferior al 1% del dataset.

Se realiza un análisis diagnóstico alternativo
excluyendo temporalmente los perfiles afectados.

El dataset principal y su solución factorial
original permanecen intactos.
"""),

    code("""
rare = load_csv(
    "rare_category_contributions.csv"
)

sensitivity = validation[
    "rare_category_sensitivity"
]

display(rare.round(5))

display(pd.DataFrame([{
    "viajes_originales": sensitivity["original_trips"],
    "viajes_diagnostico": sensitivity["diagnostic_trips"],
    "excluidos_temporalmente": sensitivity["excluded_trips"],
    "excluidos_pct": sensitivity["excluded_pct"],
}]))

columns = [
    f"contrib_{j}_pct"
    for j in range(1, 6)
]

fig, ax = plt.subplots(figsize=(12, 6))

labels = (
    rare["variable"]
    + ": "
    + rare["category"].astype(str)
)

rare.set_index(labels)[columns].T.plot(
    kind="bar",
    ax=ax
)

ax.set_xticklabels(
    [f"D{i}" for i in range(1, 6)],
    rotation=0
)

ax.set_title("Contribución de categorías poco frecuentes")
ax.set_ylabel("Contribución (%)")
ax.set_xlabel("Dimensión")

finish("05_rare_category_contributions.png")

assert not sensitivity["production_dataset_modified"]
"""),

    md("""## 6. Análisis Factorial Múltiple

Se utilizan tres grupos de variables categóricas:

1. Comportamiento.
2. Temporalidad.
3. Contexto espacial.

Cada bloque se analiza por separado y se divide
por la raíz cuadrada de su primer valor propio.

Así, el primer valor propio de cada bloque
normalizado es uno.

Esto equilibra la máxima inercia axial, pero no
implica que todos los grupos tengan idéntica
inercia total ni contribución global.
"""),

    code("""
mfa_eigen = load_csv("mfa_eigenvalues.csv")

group_weights = load_csv(
    "mfa_group_weights.csv"
)

mfa = load_csv(
    "mfa_categories.csv",
    dtype={"category": str}
)

display(group_weights.round(6))

assert np.allclose(
    group_weights["normalized_first_eigenvalue"],
    1.0
)

fig, ax = plt.subplots()

ax.bar(
    mfa_eigen["dimension"],
    mfa_eigen["inertia_pct"],
    color=[
        PRIMARY if d <= 3 else "#AAB8C2"
        for d in mfa_eigen["dimension"]
    ]
)

ax.set_title("AFM: espectro de inercia factorial")
ax.set_xlabel("Dimensión")
ax.set_ylabel("Inercia explicada (%)")

finish("06_mfa_inertia.png")

display(mfa_eigen.round(5))
"""),

    code("""
mfa_common = common_map(
    "mfa",
    mfa,
    "07_mfa_factorial_map.png"
)

display(
    mfa_common[
        mfa_common["role"] == "supplementary"
    ].round(4)
)
"""),

    md("""## 7. Contribuciones por grupo

La contribución de cada grupo se obtiene sumando
las contribuciones de sus columnas normalizadas.

El AFM permite identificar dimensiones dominadas
por un grupo y dimensiones compartidas.
"""),

    code("""
group_contrib = load_csv(
    "mfa_group_contributions.csv"
)

display(group_contrib.round(5))

contributions = (
    group_contrib.set_index("group").T
)

fig, ax = plt.subplots(figsize=(11, 6))

contributions.plot(
    kind="bar",
    stacked=True,
    color=[
        COLORS[group]
        for group in contributions.columns
    ],
    ax=ax
)

ax.set_xticklabels(
    [f"D{i}" for i in range(1, 6)],
    rotation=0
)

ax.set_ylim(0, 100)
ax.set_title("AFM: contribución de grupos por dimensión")
ax.set_ylabel("Contribución (%)")
ax.set_xlabel("Dimensión")
ax.legend(loc="upper right")

finish("08_mfa_group_contributions.png")
"""),

    md("""## 8. Coeficientes RV

RV mide similitud estructural entre bloques.

Los valores cercanos a cero indican baja
similitud global, pero no demuestran independencia
estadística completa entre las variables.

El coeficiente tampoco permite inferir causalidad.
"""),

    code("""
rv = load_csv(
    "mfa_rv_matrix.csv",
    index_col=0
)

display(rv.round(6))

heatmap(
    rv,
    "AFM: coeficientes RV entre grupos",
    "YlGnBu",
    0,
    1,
    "09_mfa_rv_matrix.png"
)
"""),

    md("""## 9. Comparación entre ACM y AFM

Las correlaciones ponderadas permiten identificar
estructuras factoriales compartidas.

La ponderación AFM puede reordenar las dimensiones
y hacer más visible la temporalidad y el contexto
espacial.

El signo de un eje puede invertirse sin modificar
la solución factorial.
"""),

    code("""
axis_corr = load_csv(
    "mca_mfa_axis_correlations.csv",
    index_col=0
)

display(axis_corr.round(5))

heatmap(
    axis_corr,
    "Correlaciones entre dimensiones ACM y AFM",
    "RdBu_r",
    -1,
    1,
    "10_mca_mfa_correlations.png"
)
"""),

    md("""## 10. Interpretación de ejes y perfiles

Las siguientes tablas identifican las categorías
con mayor contribución en cada polo factorial.

Las interpretaciones temáticas se basan en las
contribuciones observadas, no solamente en la
proximidad visual de los puntos.
"""),

    code("""
axis_names = {
    "ACM": [
        "Extensión del desplazamiento",
        "Modalidad de bicicleta y características del viaje",
        "Extensión del viaje y registro de estaciones",
    ],
    "AFM": [
        "Contexto espacial y registro de estaciones",
        "Comportamiento y patrones temporales",
        "Patrones de movilidad y contexto semanal",
    ],
}

interpretation = []
pole_rows = []

for method, table, eigen in [
    ("ACM", mca, mca_eigen),
    ("AFM", mfa, mfa_eigen),
]:
    for j in range(1, 4):
        axis = f"dim_{j}"
        contrib = f"contrib_{j}_pct"

        interpretation.append({
            "method": method,
            "dimension": j,
            "theme": axis_names[method][j - 1],
            "inertia_pct": float(
                eigen.loc[
                    eigen["dimension"] == j,
                    "inertia_pct"
                ].iloc[0]
            ),
        })

        for sign, pole in [
            (1, "positivo"),
            (-1, "negativo"),
        ]:
            selected = table[
                sign * table[axis] > 0
            ].nlargest(5, contrib)

            for _, row in selected.iterrows():
                pole_rows.append({
                    "method": method,
                    "dimension": j,
                    "pole": pole,
                    "variable": row["variable"],
                    "category": row["category"],
                    "coordinate": float(row[axis]),
                    "contribution_pct": float(row[contrib]),
                })

axes_df = pd.DataFrame(interpretation)
poles_df = pd.DataFrame(pole_rows)

axes_df.to_csv(
    OUT / "factorial_axis_interpretations.csv",
    index=False
)

poles_df.to_csv(
    OUT / "factorial_axis_poles.csv",
    index=False
)

display(axes_df.round(4))

for method in ["ACM", "AFM"]:
    for dimension in range(1, 4):
        print(method, "dimensión", dimension)

        display(
            poles_df[
                (poles_df["method"] == method)
                & (poles_df["dimension"] == dimension)
            ].round(4)
        )
"""),

    code("""
# Observed categorical profiles of the
# supplementary behavior segments.

business_names = load_csv(
    "../scalable/business_behavior_profiles.csv"
).set_index("segment_code")["segment_name"]

segment_rows = []

for segment, group in profiles.groupby(
    "segmento_comportamiento"
):
    segment_total = group["count"].sum()

    for variable in data["active_variables"]:
        global_counts = profiles.groupby(
            variable
        )["count"].sum()

        local_counts = group.groupby(
            variable
        )["count"].sum()

        for category, global_count in global_counts.items():
            count = int(
                local_counts.get(category, 0)
            )

            local_share = count / segment_total
            global_share = global_count / total

            segment_rows.append({
                "segment_code": segment,
                "segment_name": business_names.loc[segment],
                "variable": variable,
                "category": str(category),
                "trips": count,
                "segment_trips": int(segment_total),
                "segment_share": float(local_share),
                "global_share": float(global_share),
                "lift": float(
                    local_share / global_share
                ),
            })

segment_categories = pd.DataFrame(
    segment_rows
)

segment_categories.to_csv(
    OUT / "factorial_business_profiles.csv",
    index=False
)

for segment, group in segment_categories.groupby(
    "segment_code"
):
    print(segment, business_names.loc[segment])

    supported = group[
        (group["segment_share"] >= 0.05)
        & (group["trips"] >= 100)
    ]

    display(
        supported.nlargest(8, "lift").round(4)
    )
"""),

    md("""### Interpretación de los polos factoriales

**ACM — Dimensión 1. Extensión del desplazamiento**

El polo positivo se caracteriza por viajes inferiores
a cinco minutos y un kilómetro. El negativo se
relaciona con mayores duraciones y distancias.

**ACM — Dimensión 2. Modalidad y características del viaje**

El polo positivo reúne bicicletas clásicas, duraciones
extremas y ambas estaciones registradas. El negativo
se asocia con bicicletas eléctricas, duraciones
intermedias y registros parciales de estaciones.

**ACM — Dimensión 3. Extensión y registro de estaciones**

El polo positivo destaca viajes de cinco a quince
minutos, distancias de uno a tres kilómetros y
bicicletas clásicas. El negativo destaca registros
incompletos, bicicletas eléctricas y distancias extremas.

**AFM — Dimensión 1. Contexto espacial y estaciones**

El polo positivo destaca ambas estaciones registradas,
bicicletas clásicas y la zona C3. El negativo destaca
registros incompletos, bicicletas eléctricas y
movilidad dispersa.

**AFM — Dimensión 2. Comportamiento y temporalidad**

El polo positivo destaca viajes breves, la mañana,
abril y la zona C2. El negativo destaca viajes
extensos, fines de semana y junio.

**AFM — Dimensión 3. Patrones de movilidad y contexto semanal**

El polo positivo destaca viajes breves, zona C2,
fines de semana y ausencia de estaciones registradas.
El negativo destaca días laborales, horarios de
mañana y tarde y duraciones intermedias.

Estos polos describen contrastes factoriales, no
demuestran que todas las categorías correspondientes
aparezcan simultáneamente ni establecen causalidad.

La selección de tres dimensiones es interpretativa.
Se conserva el espectro factorial completo.
"""),

    md("""Los perfiles suplementarios describen viajes.

Sus asociaciones con las variables factoriales
constituyen evidencia descriptiva de coherencia
interna. No son una validación externa, porque
los segmentos originales utilizaron características
relacionadas con las variables del análisis.
"""),

    md("""## 11. Validación contra los CSV originales

Se verificaron asociaciones relevantes mediante
una lectura independiente de los archivos originales.

Lift compara la frecuencia conjunta observada
con la esperada bajo independencia.

Un lift superior a uno indica asociación positiva,
no una relación causal.
"""),

    code("""
associations = load_csv(
    "original_association_validation.csv"
)

display(associations.round(6))

assert (associations["status"] == "passed").all()
assert (associations["count_difference"] == 0).all()

fig, ax = plt.subplots(figsize=(14, 8))

ordered = associations.sort_values(
    "raw_lift"
)

labels = (
    ordered["category_a"].astype(str)
    + " / "
    + ordered["category_b"].astype(str)
)

bars = ax.barh(
    labels,
    ordered["raw_lift"],
    color=PRIMARY
)

ax.bar_label(
    bars,
    labels=[
        f"{v:.2f}"
        for v in ordered["raw_lift"]
    ],
    padding=4
)

ax.axvline(
    1,
    color="gray",
    linestyle="--"
)

ax.set_xlim(
    0,
    ordered["raw_lift"].max() * 1.15
)

ax.set_title("Asociaciones verificadas en el dataset original")
ax.set_xlabel("Lift")

finish("11_validated_associations.png")
"""),

    md("""## 12. Validación matemática y sensibilidad

Se contrastaron las descomposiciones de covarianza
con SVD de residuos estandarizados.

Un caso de prueba expandido verificó la equivalencia
de las frecuencias ponderadas y los coeficientes RV.

La sensibilidad se evalúa mediante correlaciones
de ejes y ángulos principales de subespacios.
"""),

    code("""
display(pd.DataFrame(
    [validation["full_weighted_svd_validation"]]
).T)

display(pd.DataFrame(
    [validation["expanded_fixture_validation"]]
).T)

fig, axes = plt.subplots(
    1, 2, figsize=(14, 5)
)

for method, ax, color in [
    ("mca", axes[0], PRIMARY),
    ("mfa", axes[1], "#5285B4"),
]:
    values = sensitivity[
        "methods"
    ][method]["same_axis_abs_correlations"]

    ax.plot(
        range(1, 6),
        values,
        marker="o",
        color=color
    )

    ax.set_ylim(0.8, 1.005)
    ax.set_xticks(range(1, 6))
    ax.set_title(method.upper())
    ax.set_xlabel("Dimensión")
    ax.set_ylabel("Correlación absoluta")

finish("12_rare_sensitivity.png")

for method in ["mca", "mfa"]:
    print(method.upper())

    display(load_csv(
        f"{method}_rare_eigenvalues.csv"
    ).round(5))

    print(
        "Similitudes del subespacio de tres dimensiones:",
        sensitivity["methods"][method][
            "first_three_subspace_similarities"
        ]
    )
"""),

    md("""## 13. Conclusiones

- Se representaron todos los viajes mediante
  perfiles categóricos ponderados.
- El ACM identifica principalmente diferencias
  de extensión y modalidad de desplazamiento.
- El AFM equilibra los grupos y hace más visibles
  las estructuras espaciales y temporales.
- Los coeficientes RV muestran una similitud
  estructural global baja entre los grupos.
- Las tres primeras dimensiones son muy estables
  ante la exclusión diagnóstica de categorías raras.
- La categoría de distancia desconocida merece
  atención por su influencia en dimensiones posteriores.
- Las nueve asociaciones verificadas coinciden
  exactamente con los registros originales.
- Ningún viaje se elimina del análisis principal.
- Las asociaciones estadísticas no demuestran causalidad.

### Limitaciones

La discretización pierde parte de la resolución
de las variables continuas.

Los primeros ejes representan una fracción
limitada de la inercia factorial.

El AFM implementado es categórico.

Las zonas y segmentos describen patrones
observados en viajes históricos de Chicago.
"""),

    code("""
assert len(mca) == report["mca"]["categories"]

assert len(group_weights) == 3

assert len(associations) == 9

assert original["count_mismatches"] == 0

assert len(axes_df) == 6

assert segment_categories[
    "segment_code"
].nunique() == 3

assert len(list(
    FIGURES.glob("*.png")
)) == 12

print("[OK] Velosiped factorial notebook completed")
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
    ROOT / "notebooks" / "04_factorial_analysis.ipynb"
)

nbf.write(nb, destination)

print(f"[OK] Notebook generated: {destination}")
