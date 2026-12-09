# Revisión espacial y cierre factorial

Evidencia local ACM/AFM: 85 pruebas descubiertas en Windows (84 pasan y una omitida por NumPy), seis pruebas factoriales pasan dentro de Docker incluyendo la matemática. ACM/AFM passed: 5.707.577 viajes de 2024 y 5.547.168 de 2025, representados por 16.329 y 15.916 perfiles exactos ponderados. ACM 8 variables, 27 categorías, inercia teórica y calculada 2,375, primeros tres ejes 25,84%. AFM primeros tres ejes 23,68%; contribución espacial al eje 1 64,48%, conductual/temporal al eje 2 53,32%/45,40%, conductual al eje 3 52,40%. Todos los bloques normalizados con primer autovalor 1. RV entre bloques 0,00195 a 0,06571: asociación global baja, no independencia. Interpretación de categorías requiere consultar detalle de reporte, no solo eigenvalues. No atribuir causalidad.

## Selección espacial propuesta
Revisar 29 candidatos existentes de 2024. Exigir al menos dos clusters, silhouette definida, máximo 5% de viajes en ruido y máximo 80% en cluster dominante. Entre elegibles, priorizar silhouette; si ninguno cumple concentración, proponer menor dominancia entre candidatos que cumplen cobertura, con bandera explícita de revisión. No elegir usando 2025. Umbrales analíticos de esta fase, no requisitos del negocio ni estándar estadístico. No incorporar aún el resultado en Silver; revisar mapa, perfiles, cluster mínimo, concentración y nuevas celdas. Se reajusta exclusivamente la configuración escogida sobre las mismas celdas 2024, verifica reproducción de métricas y reconcilia los perfiles congelados 2024/2025. Se conserva el reporte original de experimentos. Se requiere revisión humana antes de enriquecimiento y DQ09.

Ejecutar: docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m src.v2.spatial_selection

Resultados: artifacts/v2/spatial_selection.json y spatial_selected.png. Sin escritura Delta.
