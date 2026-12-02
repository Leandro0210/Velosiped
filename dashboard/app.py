import pandas as pd
import plotly.express as px
import streamlit as st

from operations import render_operations, render_quality

from modules import (
    render_spatial,
    render_behavior
)

from data import (
    read_manifest,
    load_bundle,
    filter_demand,
    calculate_kpis,
    aggregate_demand,
    format_number
)


st.set_page_config(
    page_title="Velosiped | Urban Mobility Intelligence",
    page_icon="🚲",
    layout="wide",
    initial_sidebar_state="expanded"
)

TEAL = "#147D78"
GOLD = "#D6A44F"
NAVY = "#172C3C"

COLORS = [
    "#147D78",
    "#D6A44F",
    "#507E9C",
    "#8E9EAD",
    "#9A7258",
    "#738B62"
]

ZONE_NAMES = {
    "C0": "Nucleo de baja actividad A",
    "C1": "Nucleo de baja actividad B",
    "C2": "Nucleo secundario",
    "C3": "Demanda intensiva",
    "C4": "Demanda moderada-baja",
    "Movilidad dispersa": "Movilidad dispersa"
}

BEHAVIOR_NAMES = {
    "B0": "Movilidad corta",
    "B1": "Movilidad intermedia",
    "B2": "Movilidad extendida"
}

KPI_LABELS = {
    "KPI01": "Viajes registrados",
    "KPI02": "Movilidad eléctrica",
    "KPI03": "Viajes de miembros",
    "KPI04": "Demanda en zona C3",
    "KPI05": "Movilidad dispersa",
    "KPI06": "Demanda vespertina",
    "KPI07": "Distancia desconocida",
    "KPI08": "Estaciones completas",
    "KPI09": "Viajes de 30 min o más"
}


st.markdown(
    """
    <style>
    .block-container {
        padding-top: 2rem;
        padding-bottom: 3rem;
        max-width: 1550px;
    }
    div[data-testid="stMetric"] {
        background: #FFFFFF;
        border: 1px solid #E0E7ED;
        border-left: 4px solid #147D78;
        padding: 18px;
        border-radius: 12px;
        min-height: 110px;
    }
    div[data-testid="stMetricValue"] {
        font-size: 30px;
        font-weight: 700;
        color: #172C3C;
    }
    </style>
    """,
    unsafe_allow_html=True
)


@st.cache_data(show_spinner=False)
def cached_bundle(manifest):
    return load_bundle(manifest)


try:
    demand, reference, quality, metadata = cached_bundle(
        read_manifest()
    )
except Exception as exc:
    st.error(
        "No se pudo cargar la capa de consumo validada."
    )
    st.exception(exc)
    st.stop()


def styled_chart(fig, height=340):
    fig.update_layout(
        template="plotly_white",
        height=height,
        margin=dict(l=15, r=15, t=25, b=15),
        font=dict(
            family="Arial",
            color=NAVY
        ),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend_title_text=""
    )

    return fig


# Sidebar

st.sidebar.title("🚲 Velosiped")

st.sidebar.caption(
    "URBAN MOBILITY INTELLIGENCE"
)

st.sidebar.divider()

st.sidebar.radio(
    "Navegación",
    [
        "Resumen ejecutivo",
        "Inteligencia espacial",
        "Comportamiento",
        "OLAP y operaciones",
        "Calidad y trazabilidad"
    ],
    key="module"
)

st.sidebar.divider()

st.sidebar.subheader("Filtros de análisis")

minimum = demand["start_date"].min().date()
maximum = demand["start_date"].max().date()

period = st.sidebar.date_input(
    "Periodo de inicio del viaje",
    value=(minimum, maximum),
    min_value=minimum,
    max_value=maximum,
    format="DD/MM/YYYY"
)


zones = sorted(
    demand["zona"].unique().tolist()
)

selected_zones = st.sidebar.multiselect(
    "Zona espacial",
    zones,
    default=zones,
    format_func=lambda x: (
        f"{x} — {ZONE_NAMES[x]}"
        if x != "Movilidad dispersa"
        else x
    )
)

segments = sorted(
    demand["segmento_comportamiento"]
    .unique().tolist()
)

selected_segments = st.sidebar.multiselect(
    "Perfil de comportamiento",
    segments,
    default=segments,
    format_func=lambda x: (
        f"{x} — {BEHAVIOR_NAMES[x]}"
    )
)

bikes = sorted(
    demand["bicicleta"].unique().tolist()
)

selected_bikes = st.sidebar.multiselect(
    "Tipo de bicicleta",
    bikes,
    default=bikes
)

customers = sorted(
    demand["cliente"].unique().tolist()
)

selected_customers = st.sidebar.multiselect(
    "Tipo de cliente",
    customers,
    default=customers
)

st.sidebar.divider()

st.sidebar.caption(
    "Fuente: Divvy, Chicago"
)

st.sidebar.caption(
    "Archivos de abril a junio de 2025"
)

st.sidebar.caption(
    "Zona horaria: America/Chicago"
)

if not isinstance(period, (tuple, list)) or len(period) != 2:
    st.info(
        "Selecciona una fecha inicial y una fecha final."
    )
    st.stop()

filters = {
    "zona": selected_zones,
    "segmento_comportamiento": selected_segments,
    "bicicleta": selected_bikes,
    "cliente": selected_customers
}

selected = filter_demand(
    demand,
    period[0],
    period[1],
    filters
)

total = int(selected["trips"].sum())

module = st.session_state["module"]

if module != "Resumen ejecutivo":
    st.caption(
        f"Periodo: {period[0]:%d/%m/%Y} — "
        f"{period[1]:%d/%m/%Y} | "
        f"{format_number(total)} viajes seleccionados"
    )

    if module == "Inteligencia espacial":
        render_spatial(
            selected,
            period,
            filters,
            metadata
        )

    elif module == "Comportamiento":
        render_behavior(selected)

    elif module == "OLAP y operaciones":
        render_operations(selected, period)

    elif module == "Calidad y trazabilidad":
        render_quality(selected, reference, quality, metadata)

    st.divider()

    st.caption(
        "Fuente: Divvy, Chicago | Datos históricos. "
        "Capa de consumo generada: "
        + metadata["generated_at_utc"]
    )

    st.stop()

# Header

st.caption(
    "INTELIGENCIA DE MOVILIDAD  /  CHICAGO"
)

st.title("Resumen ejecutivo")

st.markdown(
    "Explora la demanda de bicicletas compartidas, "
    "los patrones de movilidad y la calidad de los datos."
)

st.caption(
    f"Periodo seleccionado: {period[0]:%d/%m/%Y}"
    f" — {period[1]:%d/%m/%Y}"
    f" | {format_number(total)} viajes seleccionados"
)

st.caption(
    "Capa de consumo generada: "
    + metadata["generated_at_utc"]
    + " | Fuente: Gold Delta v0"
)

st.progress(
    min(1.0, total / metadata["represented_trips"])
)

st.caption(
    f"{format_number(100 * total / metadata['represented_trips'], 2)}%"
    " del dataset original"
)

st.divider()

# KPI cards

kpis = calculate_kpis(
    selected, reference
)

st.subheader("Indicadores clave de rendimiento")

for offset in range(0, len(kpis), 3):
    columns = st.columns(3)

    for col, row in zip(
        columns,
        kpis.iloc[offset:offset + 3].itertuples(index=False)
    ):
        value = (
            format_number(row.value)
            if row.metric_type == "count"
            else (
                format_number(row.value, 2) + "%"
                if not pd.isna(row.value)
                else "N/D"
            )
        )

        col.metric(
            KPI_LABELS[row.kpi_id],
            value,
            help=(
                f"{row.formula}. "
                f"Numerador: {row.numerator:,}. "
                f"Denominador: {row.denominator:,}."
            )
        )

if total == 0:
    st.warning(
        "No existen viajes para esta combinación de filtros. "
        "Los porcentajes no están definidos."
    )
    st.stop()

st.caption(
    "Todos los porcentajes utilizan los viajes "
    "de la selección actual como denominador."
)

# Temporal demand

st.divider()
st.subheader("Evolución de la demanda")

daily = aggregate_demand(
    selected, ["start_date"]
)

daily = daily.sort_values("start_date")

left, right = st.columns([2, 1])

with left:
    fig = px.area(
        daily,
        x="start_date",
        y="trips",
        color_discrete_sequence=[TEAL],
        labels={
            "start_date": "Fecha de inicio",
            "trips": "Viajes"
        }
    )

    fig.update_traces(
        line=dict(width=2, color=TEAL),
        fillcolor="rgba(20,125,120,0.18)"
    )

    st.plotly_chart(
        styled_chart(fig),
        use_container_width=True,
        theme=None
    )

with right:
    monthly = (
        selected.assign(
            mes=selected["start_date"].dt.strftime("%Y-%m")
        )
        .groupby("mes")["trips"]
        .sum()
        .reset_index()
    )

    fig = px.bar(
        monthly,
        x="mes",
        y="trips",
        color_discrete_sequence=[TEAL],
        text="trips",
        labels={
            "mes": "Mes de inicio",
            "trips": "Viajes"
        }
    )

    fig.update_traces(
        textposition="outside",
        texttemplate="%{text:,}"
    )

    fig.update_yaxes(
        range=[0, monthly["trips"].max() * 1.2]
    )

    st.plotly_chart(
        styled_chart(fig),
        use_container_width=True,
        theme=None
    )

st.caption(
    "Marzo contiene únicamente los 11 viajes observados "
    "en el archivo de abril. No representa un mes completo."
)

# Composition

st.divider()
st.subheader("Composición de la movilidad")

left, right = st.columns(2)

with left:
    st.markdown("**Tipo de bicicleta**")

    composition = (
        selected.groupby("bicicleta")["trips"]
        .sum()
        .reset_index()
    )

    fig = px.pie(
        composition,
        names="bicicleta",
        values="trips",
        hole=0.65,
        color="bicicleta",
        color_discrete_map={
            "Electrica": TEAL,
            "Clasica": GOLD
        }
    )

    fig.update_traces(
        textposition="inside",
        textinfo="percent"
    )

    st.plotly_chart(
        styled_chart(fig),
        use_container_width=True,
        theme=None
    )

with right:
    st.markdown("**Tipo de cliente**")

    composition = (
        selected.groupby("cliente")["trips"]
        .sum()
        .reset_index()
    )

    fig = px.pie(
        composition,
        names="cliente",
        values="trips",
        hole=0.65,
        color="cliente",
        color_discrete_map={
            "Miembro": TEAL,
            "Ocasional": "#507E9C"
        }
    )

    fig.update_traces(
        textposition="inside",
        textinfo="percent"
    )

    st.plotly_chart(
        styled_chart(fig),
        use_container_width=True,
        theme=None
    )

# Segment comparison

st.divider()
st.subheader("Distribución por zona y comportamiento")

matrix = selected.pivot_table(
    index="zona",
    columns="segmento_comportamiento",
    values="trips",
    aggfunc="sum",
    fill_value=0
)

matrix = matrix.reindex(
    index=zones,
    columns=segments,
    fill_value=0
)

fig = px.imshow(
    matrix,
    text_auto=True,
    aspect="auto",
    color_continuous_scale=[
        "#F0F7F6",
        "#7FB8B4",
        "#147D78"
    ],
    labels={
        "x": "Segmento de comportamiento",
        "y": "Zona espacial",
        "color": "Viajes"
    }
)

st.plotly_chart(
    styled_chart(fig, height=440),
    use_container_width=True,
    theme=None
)

# Decision support

st.divider()
st.subheader("Información para decisiones")

zone_summary = (
    selected.groupby("zona")["trips"]
    .sum()
    .sort_values(ascending=False)
)

hour_summary = (
    selected.groupby("start_hour")["trips"]
    .sum()
    .sort_values(ascending=False)
)

top_zone = zone_summary.index[0]
top_hour = int(hour_summary.index[0])

col1, col2, col3 = st.columns(3)

col1.metric(
    "Zona de mayor demanda",
    top_zone,
    help="Zona con más viajes en la selección."
)

col2.metric(
    "Hora de mayor demanda",
    f"{top_hour:02d}:00",
    help="Hora acumulada de inicio con más viajes."
)

col3.metric(
    "Viajes con incidencias",
    format_number(
        100 * selected["quality_affected_trips"].sum()
        / total,
        2
    ) + "%"
)

st.info(
    f"Evaluar disponibilidad de bicicletas en {top_zone} "
    f"antes de las {top_hour:02d}:00. "
    "La demanda observada no demuestra por sí sola "
    "una escasez de bicicletas."
)

# Metadata and definitions

st.divider()
st.subheader("Definiciones y trazabilidad")

with st.expander("Consultar definiciones de los nueve KPIs"):
    definitions = kpis[[
        "name",
        "numerator",
        "denominator",
        "formula",
        "value",
        "unit"
    ]].rename(columns={
        "name": "Indicador",
        "numerator": "Numerador",
        "denominator": "Denominador",
        "formula": "Definición",
        "value": "Valor",
        "unit": "Unidad"
    })

    st.dataframe(
        definitions,
        use_container_width=True,
        hide_index=True
    )

with st.expander("Fuentes y versiones de datos"):
    st.write("Proveedor:", metadata["provider"])
    st.write("Ciudad:", metadata["city"])
    st.write("Zona horaria:", metadata["timezone"])
    st.write("Fecha de exportación:", metadata["generated_at_utc"])
    st.json(metadata["source_versions"])

st.download_button(
    "Exportar indicadores filtrados (CSV)",
    data=kpis.to_csv(index=False).encode("utf-8-sig"),
    file_name="velosiped_kpis.csv",
    mime="text/csv"
)

st.caption(
    "Velosiped — Proyecto de Ingeniería de Datos a Gran Escala. "
    "Datos históricos de movilidad compartida. "
    "No corresponde a un sistema de monitoreo en tiempo real."
)
