# Bronze V2: carga incremental y reconciliación

La ingesta local comunicada por el estudiante completó 24 meses, 11.413.562 registros, 440.234.692 bytes ZIP, 2.303.423.500 bytes CSV; 21 pruebas unitarias aprobadas. Total 2024: 5.860.568; 2025: 5.552.994. Categorías: 6.585.548 electric_bike, 4.683.677 classic_bike, 144.337 electric_scooter; 7.262.407 member y 4.151.155 casual. Son registros de viajes, no clientes individuales. Se preservan scooters en Bronze; métricas de bicicletas utilizarán un ámbito explícito de 11.269.225 filas antes de otras reglas de calidad.

Bronze independiente: data/v2/lakehouse/bronze/trips_raw. Usa manifiesto completo, verifica hashes y conteos por mes, conserva 13 campos originales como cadenas con metadatos, compara multiconjunto de filas con CSV, rechaza IDs vacíos o duplicados dentro del mes y entre los meses del alcance. No sobrescribe particiones existentes: verifica y continúa. Ejecutar una sola instancia a la vez. Si se detecta una discrepancia después de escribir una partición, se detiene; no reparar automáticamente ni eliminar tablas. El informe de cobertura registra fechas locales sin zona explícita y días con viajes, no demuestra demanda cero ni cobertura externa completa. Las fechas discrepantes y fin inválido se informan sin eliminar filas. Un piloto no certifica unicidad intermensual. Los informes de piloto y total tienen nombres separados; no consumir un informe viejo después de un fallo sin verificar la ejecución actual.

## Piloto
    docker compose -f compose.v2.yaml build analytics
    docker compose -f compose.v2.yaml run --rm -T analytics python -m src.v2.bronze --pilot 202507

Luego, solo tras revisar el piloto:
    docker compose -f compose.v2.yaml run --rm -T analytics python -m src.v2.bronze --full

Spark local[2], driver 3g, particiones shuffle 32. El proyecto Docker y caché Ivy están separados de V1. La primera ejecución puede requerir descargar dependencias Maven. Pruebas de contratos sin Spark en CI; la integración real Spark/Delta se valida localmente. Silver base y análisis de clientes son posteriores.
