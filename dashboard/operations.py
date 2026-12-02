import hashlib
import json

import pandas as pd
import plotly.express as px
import streamlit as st

from data import (
    DATA_DIR,
    calculate_kpis,
    aggregate_demand,
    format_number
)

from modules import chart, TEAL, GOLD


@st.cache_data(show_spinner=False)
def load_operations(manifest_bytes):
    manifest = json.loads(manifest_bytes)

    assert manifest["status"] == "passed"

    files = {}

    for item in manifest["files"]:
        path = DATA_DIR / item["file"]

        data = path.read_bytes()

        assert len(data) == item["bytes"]

        assert hashlib.sha256(
            data
        ).hexdigest() == item["sha256"]

        if path.suffix == ".json":
            files[path.name] = json.loads(data)
        else:
            files[path.name] = pd.read_csv(
                path,
                dtype={"station_id": str}
            )

    return files


def render_operations(selected, period):
    st.caption("INTELIGENCIA OPERATIVA / OLAP")
    st.title("OLAP y operaciones")

    st.markdown(
        "Analiza los momentos de mayor demanda "
        "y evalúa oportunidades de redistribución."
    )

    total = int(selected["trips"].sum())

    st.subheader("Exploración OLAP dinámica")

    if selected.empty:
        st.warning("No hay viajes para los filtros globales.")

    else:
        temporal = selected.assign(
            mes=selected["start_date"].dt.strftime("%Y-%m")
        )

        monthly = (
            temporal.groupby("mes")["trips"]
            .sum()
            .reset_index()
        )

        daily = (
            selected.groupby("start_date")["trips"]
            .sum()
            .reset_index()
        )

        hourly = (
            selected.groupby("start_hour")["trips"]
            .sum()
            .reindex(range(24), fill_value=0)
            .reset_index()
        )

        peak_day = daily.loc[daily["trips"].idxmax()]
        peak_hour = hourly.loc[hourly["trips"].idxmax()]

        a, b, c = st.columns(3)

        a.metric(
            "Viajes seleccionados",
            format_number(total)
        )

        b.metric(
            "Día de mayor demanda",
            peak_day["start_date"].strftime("%d/%m/%Y")
        )

        c.metric(
            "Hora de mayor demanda",
            f"{int(peak_hour['start_hour']):02d}:00"
        )

        st.markdown("### Roll-up · Demanda mensual")

        chart(px.bar(
            monthly,
            x="mes",
            y="trips",
            text_auto=True,
            color_discrete_sequence=[TEAL],
            labels={
                "mes": "Mes de inicio",
                "trips": "Viajes"
            }
        ))

        st.markdown("### Drill-down · Demanda diaria y horaria")

        chart(px.line(
            daily,
            x="start_date",
            y="trips",
            markers=True,
            color_discrete_sequence=[TEAL],
            labels={
                "start_date": "Fecha",
                "trips": "Viajes"
            }
        ))

        chart(px.bar(
            hourly,
            x="start_hour",
            y="trips",
            color_discrete_sequence=[TEAL],
            labels={
                "start_hour": "Hora local",
                "trips": "Viajes"
            }
        ))

        matrix = selected.pivot_table(
            index="start_date",
            columns="start_hour",
            values="trips",
            aggfunc="sum",
            fill_value=0
        ).reindex(
            index=pd.date_range(period[0], period[1]),
            columns=range(24),
            fill_value=0
        )

        assert matrix.to_numpy().sum() == total

        matrix.index = matrix.index.strftime("%d/%m/%Y")

        chart(px.imshow(
            matrix,
            aspect="auto",
            color_continuous_scale="YlGnBu",
            labels={
                "x": "Hora",
                "y": "Fecha",
                "color": "Viajes"
            }
        ), height=650)

        st.markdown("### Slice · Demanda por zona")

        zone = st.selectbox(
            "Zona para analizar",
            sorted(selected["zona"].unique()),
            key="olap_slice_zone"
        )

        sliced = selected.loc[
            selected["zona"] == zone
        ]

        st.metric(
            "Viajes de la zona seleccionada",
            format_number(sliced["trips"].sum())
        )

        zone_hourly = (
            sliced.groupby("start_hour")["trips"]
            .sum()
            .reset_index()
        )

        chart(px.bar(
            zone_hourly,
            x="start_hour",
            y="trips",
            color_discrete_sequence=[TEAL]
        ))

        st.markdown("### Dice · Exploración multidimensional")

        st.caption(
            "Los siguientes filtros se aplican sobre "
            "la selección global y la zona del Slice."
        )

        left, right = st.columns(2)

        with left:
            profiles = sorted(
                sliced["segmento_comportamiento"].unique()
            )

            chosen_profiles = st.multiselect(
                "Segmentos Dice",
                profiles,
                default=profiles,
                key="olap_dice_profiles"
            )

        with right:
            hours = st.slider(
                "Rango de horas Dice",
                0, 23, (16, 18),
                key="olap_dice_hours"
            )

        day_type = st.radio(
            "Tipo de día Dice",
            ["Todos", "Laboral", "Fin de semana"],
            horizontal=True,
            key="olap_dice_day"
        )

        diced = sliced.loc[
            sliced["segmento_comportamiento"].isin(
                chosen_profiles
            )
            & sliced["start_hour"].between(
                hours[0], hours[1]
            )
        ]

        if day_type != "Todos":
            diced = diced.loc[
                diced["tipo_dia"] == day_type
            ]

        st.metric(
            "Viajes Dice",
            format_number(diced["trips"].sum())
        )

        if diced.empty:
            st.info("No hay viajes para esta combinación Dice.")

        else:
            result = aggregate_demand(
                diced,
                [
                    "segmento_comportamiento",
                    "start_hour",
                    "bicicleta",
                    "cliente"
                ]
            ).sort_values(
                "trips", ascending=False
            )

            st.dataframe(
                result[[
                    "segmento_comportamiento",
                    "start_hour",
                    "bicicleta",
                    "cliente",
                    "trips",
                    "mean_duration_min",
                    "mean_distance_km"
                ]],
                hide_index=True,
                use_container_width=True
            )

            st.download_button(
                "Exportar resultado Dice (CSV)",
                result.to_csv(index=False).encode("utf-8-sig"),
                file_name="velosiped_dice.csv",
                mime="text/csv"
            )

    st.divider()

    st.subheader("Estaciones candidatas para redistribución")

    st.info(
        "Escenario histórico fijo: junio de 2025, zona C3, "
        "segmentos B0 y B2, lunes a viernes, "
        "16:00 a 18:59. "
        "Este escenario no cambia con los filtros globales."
    )

    try:
        files = load_operations(
            (DATA_DIR / "operations_manifest.json").read_bytes()
        )

    except Exception as exc:
        st.error("No se pudieron cargar las evidencias OLAP.")
        st.exception(exc)
        return

    report = files["station_analysis_report.json"]

    candidates = files["station_priority_candidates.csv"]

    a, b, c = st.columns(3)

    a.metric(
        "Viajes del escenario histórico",
        format_number(report["cohort_trips"])
    )

    b.metric(
        "Estaciones candidatas",
        format_number(report["priority_candidates"])
    )

    c.metric(
        "Salidas prioritarias",
        format_number(report["candidate_departures"])
    )

    st.dataframe(
        candidates[[
            "priority_rank",
            "station_id",
            "station_name",
            "departures",
            "network_net_flow"
        ]].rename(columns={
            "priority_rank": "Prioridad",
            "station_id": "Identificador",
            "station_name": "Estación",
            "departures": "Salidas Dice",
            "network_net_flow": "Balance de red"
        }),
        use_container_width=True,
        hide_index=True
    )

    st.markdown("### Balance temporal de la red")

    st.caption(
        "Toda la red observada durante las tardes laborables "
        "de junio, según las horas reales de salida y llegada."
    )

    flows = pd.concat([
        files["station_top_net_outflow.csv"],
        files["station_top_net_inflow.csv"]
    ], ignore_index=True).sort_values("net_flow")

    flows["station_label"] = (
        flows["station_name"]
        + " [" + flows["station_id"] + "]"
    )

    flows["direction"] = flows["net_flow"].map(
        lambda x: "Salida neta" if x < 0 else "Entrada neta"
    )

    chart(px.bar(
        flows,
        x="net_flow",
        y="station_label",
        color="direction",
        orientation="h",
        color_discrete_map={
            "Salida neta": "#C96E32",
            "Entrada neta": TEAL
        },
        labels={
            "net_flow": "Llegadas menos salidas",
            "station_label": "Estación"
        }
    ), height=700)

    st.markdown("### Recomendaciones operativas")

    st.write(
        "Evaluar la reposición en estaciones de alta demanda "
        "con flujo neto negativo y revisar posibles "
        "necesidades de recogida en estaciones con flujo positivo."
    )

    st.warning(
        "El balance de eventos no equivale al inventario "
        "disponible. No demuestra escasez ni permite "
        "determinar cantidades exactas de redistribución."
    )

    st.download_button(
        "Exportar estaciones prioritarias (CSV)",
        candidates.to_csv(index=False).encode("utf-8-sig"),
        file_name="velosiped_station_candidates.csv",
        mime="text/csv"
    )

    st.caption(
        "Fuente: esquema estrella y validación contra Silver. "
        "Evidencias históricas de la fase OLAP."
    )


def render_quality(selected, reference, quality, metadata):
    st.caption("GOBIERNO DE DATOS / DATA QUALITY")
    st.title("Calidad y trazabilidad")

    st.markdown(
        "Consulta la integridad de los registros, "
        "las reglas de calidad y la procedencia de los datos."
    )

    total = int(selected["trips"].sum())

    affected = int(
        selected["quality_affected_trips"].sum()
    )

    complete = int(
        selected["complete_station_trips"].sum()
    )

    missing_distance = int(
        selected["distance_missing_trips"].sum()
    )

    st.subheader("Calidad de la selección actual")

    def percentage(numerator):
        if total == 0:
            return "N/D"

        return format_number(
            100 * numerator / total, 2
        ) + "%"

    a, b, c, d = st.columns(4)

    a.metric(
        "Viajes seleccionados",
        format_number(total)
    )

    b.metric(
        "Viajes con incidencias",
        percentage(affected)
    )

    c.metric(
        "Estaciones completas",
        percentage(complete)
    )

    d.metric(
        "Distancias desconocidas",
        percentage(missing_distance)
    )

    if total > 0:
        composition = pd.DataFrame({
            "Estado": [
                "Con incidencias",
                "Sin incidencias"
            ],
            "Viajes": [
                affected,
                total - affected
            ]
        })

        chart(px.pie(
            composition,
            names="Estado",
            values="Viajes",
            hole=0.65,
            color="Estado",
            color_discrete_map={
                "Con incidencias": GOLD,
                "Sin incidencias": TEAL
            }
        ))

        daily = aggregate_demand(
            selected,
            ["start_date"]
        )

        daily["affected_pct"] = (
            100 * daily["quality_affected_trips"]
            / daily["trips"]
        )

        chart(px.line(
            daily,
            x="start_date",
            y="affected_pct",
            color_discrete_sequence=[TEAL],
            labels={
                "start_date": "Fecha",
                "affected_pct": "Viajes con incidencias (%)"
            }
        ))

    else:
        st.info("Los porcentajes no están definidos sin viajes.")

    st.divider()

    st.subheader("Auditoría histórica de reglas de calidad")

    st.info(
        "Auditoría de Gold por mes del archivo original. "
        "Esta sección utiliza su propio filtro mensual "
        "y no los filtros globales del dashboard."
    )

    months = sorted(
        quality["source_month"].unique().tolist()
    )

    selected_month = st.selectbox(
        "Archivo mensual de auditoría",
        ["Todos"] + months,
        key="quality_source_month"
    )

    audited = (
        quality.copy()
        if selected_month == "Todos"
        else quality.loc[
            quality["source_month"] == selected_month
        ].copy()
    )

    rules = audited.groupby(
        ["rule_id", "name", "severity", "action"],
        dropna=False
    ).agg(
        affected_rows=("affected_rows", "sum"),
        trips=("trips", "sum")
    ).reset_index()

    rules["affected_pct"] = (
        100 * rules["affected_rows"]
        / rules["trips"]
    )

    detailed = rules.loc[
        rules["rule_id"] != "DQ_ANY"
    ].sort_values(
        "affected_rows", ascending=False
    )

    assert len(detailed) == 10

    chart(px.bar(
        detailed,
        x="affected_rows",
        y="rule_id",
        orientation="h",
        color="severity",
        hover_data=["name", "action", "affected_pct"],
        labels={
            "affected_rows": "Registros afectados",
            "rule_id": "Regla"
        }
    ), height=430)

    st.dataframe(
        rules,
        use_container_width=True,
        hide_index=True
    )

    st.caption(
        "Un viaje puede incumplir varias reglas. "
        "Los conteos de reglas individuales no deben sumarse "
        "para obtener la cantidad de viajes afectados."
    )

    st.download_button(
        "Exportar auditoría de calidad (CSV)",
        rules.to_csv(index=False).encode("utf-8-sig"),
        file_name="velosiped_quality.csv",
        mime="text/csv"
    )

    st.divider()

    st.subheader("Catálogo de indicadores")

    kpis = calculate_kpis(
        selected, reference
    )

    st.dataframe(
        kpis,
        hide_index=True,
        use_container_width=True
    )

    st.subheader("Trazabilidad y procedencia")

    st.write("Proveedor: Divvy")
    st.write("Ciudad: Chicago")
    st.write("Zona horaria:", metadata["timezone"])
    st.write("Periodo de origen:", metadata["source_period"])
    st.write("Última exportación UTC:", metadata["generated_at_utc"])

    st.dataframe(
        pd.DataFrame(
            metadata["source_versions"].items(),
            columns=["Tabla de origen", "Versión Delta"]
        ),
        hide_index=True,
        use_container_width=True
    )

    st.markdown("### Flujo de procedencia de los KPIs")

    st.code(
        "Divvy CSV\n"
        "  -> Bronze: viajes originales\n"
        "  -> Silver: limpieza y segmentación\n"
        "  -> Gold: medidas agregadas\n"
        "  -> Parquet: capa de consumo\n"
        "  -> Dashboard: indicadores filtrados",
        language="text"
    )

    with st.expander("Integridad de archivos y hashes SHA-256"):
        st.dataframe(
            pd.DataFrame(metadata["files"]),
            hide_index=True,
            use_container_width=True
        )

    st.success(
        "La exportación de Gold reconcilió "
        f"{metadata['validated_kpis']} indicadores "
        f"con {metadata['kpi_mismatches']} discrepancias."
    )

    st.caption(
        "La fecha de exportación indica cuándo se generó "
        "la capa de consumo. No representa datos en tiempo real."
    )
