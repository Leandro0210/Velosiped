SELECT
    zona,
    segmento_comportamiento,
    horario,
    tipo_dia,
    SUM(trip_count) AS trips,
    SUM(CASE
        WHEN rideable_type = 'electric_bike'
        THEN trip_count ELSE 0
    END) AS electric_trips,
    SUM(CASE
        WHEN member_casual = 'member'
        THEN trip_count ELSE 0
    END) AS member_trips,
    AVG(duration_min) AS mean_duration_min,
    AVG(distance_km) AS mean_distance_km
FROM olap_trips
WHERE anio_mes = '202506'
  AND zona = 'C3'
GROUP BY
    zona,
    segmento_comportamiento,
    horario,
    tipo_dia
ORDER BY trips DESC,
    segmento_comportamiento,
    horario,
    tipo_dia
