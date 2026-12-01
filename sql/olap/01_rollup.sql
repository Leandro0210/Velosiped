SELECT
    anio,
    trimestre,
    anio_mes,
    CASE GROUPING_ID(anio, trimestre, anio_mes)
        WHEN 0 THEN 'month'
        WHEN 1 THEN 'quarter'
        WHEN 3 THEN 'year'
        WHEN 7 THEN 'total'
    END AS aggregation_level,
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
    AVG(distance_km) AS mean_distance_km,
    COUNT(distance_km) AS valid_distance_trips
FROM olap_trips
GROUP BY ROLLUP(anio, trimestre, anio_mes)
ORDER BY
    anio NULLS LAST,
    trimestre NULLS LAST,
    anio_mes NULLS LAST
