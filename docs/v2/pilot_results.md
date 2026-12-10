# Evidencia inicial de ingesta V2

Resultados informados por el estudiante desde el worktree local (2026-12-08). No equivalen a ejecución independiente en CI.

- Respaldo TAR de data y artifacts de V1: SHA-256 verificado; restauración aún no probada.
- 17 pruebas unitarias locales aprobadas.
- HEAD: 24/24 archivos disponibles, 440234692 bytes comprimidos; no valida CSV.
- Julio 2025: 763432 filas, 13 columnas, 0 identificadores vacíos, 440095 member, 323337 casual, 265251 classic_bike, 498181 electric_bike.
- ZIP: 30091311 bytes, SHA-256 0113c49d4fef6cea81145d68dec763aa03830218cf1e4851d2e50a3cd825b48a.
- CSV: 152333181 bytes, SHA-256 49526c3d611058bb159b114e25557e7faf330f48ff1b00b97109a471b798e435.
- 56.657 segundos de ingesta; segunda ejecución verified_existing.
- Pendientes: duplicados intra/intermes, cobertura temporal, Spark/Delta y validación de los 23 meses restantes.

## Ingesta completa
Desde el worktree V2:
    python -m src.v2.ingest_batch --execute

El proceso es secuencial, conserva meses ya descargados y verifica sus hashes antes de reutilizarlos. Detiene la ejecución si un mes falla. Volver a ejecutar para reanudar. No elimina datos. El manifiesto global data/v2/raw/manifest.json se publica solo al terminar todos los meses y reconcilia categorías y conteos; los manifiestos mensuales permanecen separados. En caso de una ejecución posterior fallida, un manifiesto global previo puede permanecer: no usarlo sin volver a validar fuentes. Bronze deberá cotejar hashes, fechas y unicidad global antes de emitir una certificación de integridad. Las pruebas unitarias usan fuentes simuladas.
