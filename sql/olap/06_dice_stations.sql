WITH selected AS (
    SELECT
        estacion_origen_sk,
        estacion_destino_sk,
        trip_count
    FROM olap_trips
    WHERE anio_mes = '202506'
      AND zona = 'C3'
      AND segmento_comportamiento IN ('B0', 'B2')
      AND hora IN (16, 17, 18)
      AND tipo_dia = 'Laboral'
      AND rideable_type IN ('classic_bike', 'electric_bike')
),
events AS (
    SELECT
        estacion_origen_sk AS estacion_sk,
        trip_count AS departures,
        CAST(0 AS BIGINT) AS arrivals
    FROM selected

    UNION ALL

    SELECT
        estacion_destino_sk AS estacion_sk,
        CAST(0 AS BIGINT) AS departures,
        trip_count AS arrivals
    FROM selected
),
aggregated AS (
    SELECT
        estacion_sk,
        SUM(departures) AS departures,
        SUM(arrivals) AS arrivals
    FROM events
    GROUP BY estacion_sk
)
SELECT
    a.estacion_sk,
    d.station_id,
    d.station_name,
    d.station_missing,
    a.departures,
    a.arrivals,
    a.departures + a.arrivals AS total_events,
    a.arrivals - a.departures AS cohort_net_flow
FROM aggregated a
JOIN olap_station_dimension d
    ON a.estacion_sk = d.estacion_sk
ORDER BY a.departures DESC, a.estacion_sk
