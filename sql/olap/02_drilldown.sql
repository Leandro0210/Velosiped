SELECT
    fecha,
    hora,
    CASE GROUPING_ID(fecha, hora)
        WHEN 0 THEN 'hour'
        WHEN 1 THEN 'day'
        WHEN 3 THEN 'month'
    END AS aggregation_level,
    SUM(trip_count) AS trips,
    SUM(CASE
        WHEN rideable_type = 'electric_bike'
        THEN trip_count ELSE 0
    END) AS electric_trips,
    AVG(duration_min) AS mean_duration_min
FROM olap_trips
WHERE anio_mes = '202506'
GROUP BY ROLLUP(fecha, hora)
ORDER BY fecha NULLS LAST, hora NULLS LAST
