import json
import hashlib

import pandas as pd
import plotly.express as px
import streamlit as st

from data import (
    DATA_DIR,
    filter_demand,
    aggregate_demand,
    format_number
)


TEAL = "#147D78"
GOLD = "#D6A44F"
NAVY = "#172C3C"

ZONE_COLORS = {
    "C0": "#7568A8",
    "C1": "#D99555",
    "C2": "#507E9C",
    "C3": "#147D78",
    "C4": "#B75778",
    "Movilidad dispersa": "#A0A9B2"
}

BEHAVIOR_COLORS = {
    "B0": "#147D78",
    "B1": "#507E9C",
    "B2": "#D6A44F"
}

BEHAVIOR_NAMES = {
    "B0": "Movilidad urbana de corta distancia",
    "B1": "Movilidad intermedia con mayor uso eléctrico",
    "B2": "Movilidad extendida con actividad vespertina"
}

BEHAVIOR_ACTIONS = {
    "B0": (
        "Evaluar disponibilidad y rotación de bicicletas "
        "en zonas urbanas de viajes cortos."
    ),
    "B1": (
        "Evaluar disponibilidad y estado de carga "
        "de bicicletas eléctricas."
    ),
    "B2": (
        "Evaluar disponibilidad antes de los picos "
        "de movilidad vespertina."
    )
}


def chart(fig, height=350):
    fig.update_layout(
        template="plotly_white",
        height=height,
        margin=dict(l=15, r=15, t=30, b=15),
        font=dict(family="Arial", color=NAVY),
        legend_title_text=""
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        theme=None
    )


@st.cache_data(show_spinner=False)
def load_spatial(manifest_bytes):
    report = json.loads(manifest_bytes)

    assert report["status"] == "passed"

    path = DATA_DIR / report["file"]

    assert hashlib.sha256(
        path.read_bytes()
    ).hexdigest() == report["sha256"]

    data = pd.read_parquet(path)

    assert len(data) == report["aggregated_rows"]
    assert data["trips"].sum() == report["represented_trips"]

    data["start_date"] = pd.to_datetime(
        data["start_date"]
    ).dt.normalize()

    return data, report


def render_spatial(selected, period, filters, metadata):
    st.caption("INTELIGENCIA ESPACIAL / OPTICS")
    st.title("Mapa de movilidad")

    st.markdown(
        "Identifica zonas de concentración de viajes "
        "y áreas de movilidad dispersa."
    )

    if selected.empty:
        st.warning("No existen viajes para los filtros seleccionados.")
        return

    try:
        manifest = (
            DATA_DIR / "spatial_data_report.json"
        ).read_bytes()

        spatial, report = load_spatial(manifest)

        reference = next(
            item for item in metadata["files"]
            if item["file"] == "demand.parquet"
        )

        assert report["demand_sha256"] == reference["sha256"]

    except Exception as exc:
        st.error("No se pudo cargar la capa espacial validada.")
        st.exception(exc)
        return

    filtered = filter_demand(
        spatial,
        period[0],
        period[1],
        filters
    )

    total = int(selected["trips"].sum())

    assert filtered["trips"].sum() == total

    points = (
        filtered.groupby(
            ["latitude", "longitude", "zona"]
        )["trips"]
        .sum()
        .reset_index()
    )

    zones = (
        points.groupby("zona")["trips"]
        .sum()
        .sort_values(ascending=False)
        .reset_index()
    )

    zones["share_pct"] = (
        100 * zones["trips"] / total
    )

    dispersed = int(
        zones.loc[
            zones["zona"] == "Movilidad dispersa",
            "trips"
        ].sum()
    )

    columns = st.columns(4)

    columns[0].metric(
        "Viajes seleccionados",
        format_number(total)
    )

    columns[1].metric(
        "Celdas activas",
        format_number(len(points))
    )

    columns[2].metric(
        "Zona principal",
        zones.iloc[0]["zona"]
    )

    columns[3].metric(
        "Movilidad dispersa",
        format_number(
            100 * dispersed / total, 2
        ) + "%"
    )

    st.divider()

    st.subheader("Mapa interactivo de demanda")

    show_basemap = st.checkbox(
        "Mostrar mapa base",
        value=True,
        key="show_basemap",
        help=(
            "El mapa base necesita acceso a Internet. "
            "Desactívalo para visualizar los puntos sin teselas."
        )
    )

    figure = px.scatter_mapbox(
        points,
        lat="latitude",
        lon="longitude",
        color="zona",
        size="trips",
        size_max=26,
        zoom=10,
        center={
            "lat": 41.88,
            "lon": -87.63
        },
        color_discrete_map=ZONE_COLORS,
        hover_name="zona",
        hover_data={
            "latitude": ":.4f",
            "longitude": ":.4f",
            "trips": ":,"
        },
        labels={
            "trips": "Viajes",
            "zona": "Zona espacial",
            "latitude": "Latitud",
            "longitude": "Longitud"
        },
        mapbox_style=(
            "open-street-map"
            if show_basemap
            else "white-bg"
        )
    )

    chart(figure, height=620)

    st.caption(
        "Los puntos representan centros de celdas de 0,005°. "
        "Su tamaño indica el volumen de viajes seleccionados. "
        "No representan estaciones exactas ni trayectorias GPS."
    )

    st.divider()

    st.subheader("Distribución de demanda por zona")

    left, right = st.columns([2, 1])

    with left:
        figure = px.bar(
            zones,
            x="trips",
            y="zona",
            color="zona",
            orientation="h",
            text="trips",
            color_discrete_map=ZONE_COLORS,
            labels={
                "trips": "Viajes",
                "zona": "Zona"
            }
        )

        figure.update_yaxes(
            autorange="reversed"
        )

        figure.update_traces(
            textposition="auto",
            texttemplate="%{text:,}"
        )

        chart(figure, height=390)

    with right:
        figure = px.pie(
            zones,
            names="zona",
            values="trips",
            color="zona",
            hole=0.6,
            color_discrete_map=ZONE_COLORS
        )

        chart(figure, height=390)

    st.dataframe(
        zones,
        use_container_width=True,
        hide_index=True
    )

    st.info(
        "Las zonas conservan la clasificación OPTICS histórica. "
        "Los filtros modifican la demanda representada, "
        "pero no reentrenan el algoritmo."
    )

    st.download_button(
        "Exportar demanda espacial (CSV)",
        points.to_csv(index=False).encode("utf-8-sig"),
        file_name="velosiped_spatial.csv",
        mime="text/csv"
    )

    st.caption(
        "Fuente: Silver Delta v"
        + str(report["source_delta_version"])
        + " | Modelo: "
        + report["spatial_model_version"]
        + " | Exportación UTC: "
        + report["generated_at_utc"]
    )


def render_behavior(selected):
    st.caption("INTELIGENCIA DE COMPORTAMIENTO / SPARK ML")
    st.title("Perfiles de movilidad")

    st.markdown(
        "Compara los patrones de uso de las bicicletas "
        "según los segmentos de comportamiento."
    )

    if selected.empty:
        st.warning("No existen viajes para los filtros seleccionados.")
        return

    total = int(selected["trips"].sum())

    profiles = aggregate_demand(
        selected,
        ["segmento_comportamiento"]
    )

    profiles["share_pct"] = (
        100 * profiles["trips"] / total
    )

    profiles["electric_pct"] = (
        100 * profiles["electric_trips"]
        / profiles["trips"]
    )

    profiles["member_pct"] = (
        100 * profiles["member_trips"]
        / profiles["trips"]
    )

    profiles["profile_name"] = (
        profiles["segmento_comportamiento"]
        .map(BEHAVIOR_NAMES)
    )

    profiles = profiles.sort_values(
        "segmento_comportamiento"
    )

    st.subheader("Segmentos identificados")

    cards = st.columns(3)

    for index, code in enumerate(["B0", "B1", "B2"]):
        with cards[index]:
            st.markdown(
                f"### {code} · {BEHAVIOR_NAMES[code]}"
            )

            profile = profiles.loc[
                profiles["segmento_comportamiento"] == code
            ]

            if profile.empty:
                st.metric("Viajes", "0")
                st.caption("Sin viajes en la selección.")
                continue

            row = profile.iloc[0]

            st.metric(
                "Viajes",
                format_number(row["trips"])
            )

            st.metric(
                "Participación",
                format_number(row["share_pct"], 2) + "%"
            )

            st.metric(
                "Duración promedio",
                format_number(
                    row["mean_duration_min"], 2
                ) + " min"
            )

            st.metric(
                "Distancia promedio",
                (
                    format_number(
                        row["mean_distance_km"], 2
                    ) + " km"
                    if pd.notna(row["mean_distance_km"])
                    else "N/D"
                )
            )

    st.divider()

    st.subheader("Comparación de perfiles")

    left, right = st.columns(2)

    with left:
        figure = px.bar(
            profiles,
            x="segmento_comportamiento",
            y="mean_duration_min",
            color="segmento_comportamiento",
            color_discrete_map=BEHAVIOR_COLORS,
            text_auto=".2f",
            labels={
                "segmento_comportamiento": "Segmento",
                "mean_duration_min": "Duración promedio (min)"
            }
        )

        figure.update_layout(showlegend=False)
        chart(figure)

    with right:
        figure = px.bar(
            profiles,
            x="segmento_comportamiento",
            y="mean_distance_km",
            color="segmento_comportamiento",
            color_discrete_map=BEHAVIOR_COLORS,
            text_auto=".2f",
            labels={
                "segmento_comportamiento": "Segmento",
                "mean_distance_km": "Distancia promedio (km)"
            }
        )

        figure.update_layout(showlegend=False)
        chart(figure)

    st.caption(
        "La distancia se calcula en línea recta. "
        "Las medias utilizan sus respectivos conteos válidos."
    )

    composition = profiles.melt(
        id_vars=["segmento_comportamiento"],
        value_vars=["electric_pct", "member_pct"],
        var_name="indicator",
        value_name="percentage"
    )

    composition["indicator"] = composition[
        "indicator"
    ].map({
        "electric_pct": "Viajes eléctricos",
        "member_pct": "Viajes de miembros"
    })

    figure = px.bar(
        composition,
        x="segmento_comportamiento",
        y="percentage",
        color="indicator",
        barmode="group",
        text_auto=".1f",
        color_discrete_sequence=[TEAL, GOLD],
        labels={
            "percentage": "Participación (%)",
            "segmento_comportamiento": "Segmento"
        }
    )

    figure.update_yaxes(range=[0, 115])

    chart(figure)

    st.divider()

    st.subheader("Patrones horarios")

    hourly = (
        selected.groupby(
            ["segmento_comportamiento", "start_hour"]
        )["trips"]
        .sum()
        .reset_index()
    )

    index = pd.MultiIndex.from_product(
        [
            profiles["segmento_comportamiento"].tolist(),
            list(range(24))
        ],
        names=[
            "segmento_comportamiento",
            "start_hour"
        ]
    )

    hourly = (
        hourly.set_index([
            "segmento_comportamiento",
            "start_hour"
        ])
        .reindex(index, fill_value=0)
        .reset_index()
    )

    figure = px.line(
        hourly,
        x="start_hour",
        y="trips",
        color="segmento_comportamiento",
        color_discrete_map=BEHAVIOR_COLORS,
        markers=True,
        labels={
            "start_hour": "Hora local de Chicago",
            "trips": "Viajes",
            "segmento_comportamiento": "Segmento"
        }
    )

    figure.update_xaxes(dtick=1)

    chart(figure, height=430)

    st.divider()

    st.subheader("Recomendaciones por perfil")

    for row in profiles.itertuples(index=False):
        code = row.segmento_comportamiento

        with st.expander(
            f"{code} — {BEHAVIOR_NAMES[code]}",
            expanded=True
        ):
            st.write(BEHAVIOR_ACTIONS[code])

            st.caption(
                f"Alcance de la selección: "
                f"{format_number(row.trips)} viajes."
            )

    st.info(
        "Los perfiles representan viajes, no personas "
        "identificadas. Las recomendaciones requieren "
        "validación operativa adicional."
    )

    st.download_button(
        "Exportar perfiles filtrados (CSV)",
        profiles.to_csv(index=False).encode("utf-8-sig"),
        file_name="velosiped_behavior.csv",
        mime="text/csv"
    )

    st.caption(
        "Modelo: Bisecting K-Means, k=3, bkm_v1. "
        "Fuente de indicadores: Gold demand_by_segment."
    )
