SELECT
    zona,
    segmento_comportamiento,
    hora,
    tipo_dia,
    rideable_type,
    cliente,
    SUM(trip_count) AS trips,
    AVG(duration_min) AS mean_duration_min,
    AVG(distance_km) AS mean_distance_km,
    SUM(CASE
        WHEN has_quality_issue
        THEN trip_count ELSE 0
    END) AS quality_affected_trips
FROM olap_trips
WHERE anio_mes = '202506'
  AND zona = 'C3'
  AND segmento_comportamiento IN ('B0', 'B2')
  AND hora IN (16, 17, 18)
  AND tipo_dia = 'Laboral'
  AND rideable_type IN ('classic_bike', 'electric_bike')
GROUP BY
    zona,
    segmento_comportamiento,
    hora,
    tipo_dia,
    rideable_type,
    cliente
ORDER BY trips DESC,
    segmento_comportamiento,
    hora,
    rideable_type,
    cliente
