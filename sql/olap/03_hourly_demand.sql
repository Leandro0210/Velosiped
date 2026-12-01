SELECT
    hora,
    horario,
    SUM(trip_count) AS trips,
    SUM(CASE
        WHEN zona = 'C3'
        THEN trip_count ELSE 0
    END) AS c3_trips,
    SUM(CASE
        WHEN rideable_type = 'electric_bike'
        THEN trip_count ELSE 0
    END) AS electric_trips
FROM olap_trips
WHERE anio_mes = '202506'
GROUP BY hora, horario
ORDER BY hora
