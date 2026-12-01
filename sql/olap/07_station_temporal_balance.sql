WITH events AS (
    SELECT
        estacion_origen_sk AS estacion_sk,
        start_ts AS event_ts,
        trip_count AS departures,
        CAST(0 AS BIGINT) AS arrivals
    FROM olap_fact_events

    UNION ALL

    SELECT
        estacion_destino_sk AS estacion_sk,
        end_ts AS event_ts,
        CAST(0 AS BIGINT) AS departures,
        trip_count AS arrivals
    FROM olap_fact_events
),
selected AS (
    SELECT *
    FROM events
    WHERE DATE_FORMAT(event_ts, 'yyyyMM') = '202506'
      AND DAYOFWEEK(event_ts) BETWEEN 2 AND 6
      AND HOUR(event_ts) IN (16, 17, 18)
),
aggregated AS (
    SELECT
        estacion_sk,
        SUM(departures) AS departures,
        SUM(arrivals) AS arrivals
    FROM selected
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
    a.arrivals - a.departures AS net_flow,
    CASE
        WHEN a.arrivals < a.departures
            THEN 'Net outflow'
        WHEN a.arrivals > a.departures
            THEN 'Net inflow'
        ELSE 'Balanced'
    END AS flow_type
FROM aggregated a
JOIN olap_station_dimension d
    ON a.estacion_sk = d.estacion_sk
ORDER BY net_flow ASC, a.estacion_sk
