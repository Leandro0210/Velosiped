# Auditoría local y piloto de ingesta

Reporte de usuario 2026-12-08: master limpio y sincronizado con origin/master; 216 G disponibles en C: (df -h); data 742 M, artifacts 227 M; RAM física 7.31 GiB; Docker 5.78 GiB y 16 CPU lógicas. No limpiar Docker: volúmenes pueden pertenecer a otros proyectos.

Decisión provisional: objetivo 24 meses (2024–2025), mínimo 2025. Spark local[2], driver 3g inicialmente; procesar por mes, medir pico de RAM y disco antes de ampliar. Reservar al menos 20 GiB libres para el piloto. No se ha medido almacenamiento extraído ni rendimiento Spark.

Antes de descargar, respaldar data/artifacts de V1 y comprobar hashes; conservar entregables externos y usar worktree V2 fuera de OneDrive si es posible. Preflight HEAD de 24 meses no demuestra integridad de contenido. Ejecutar un solo mes, preferentemente julio 2025 para probar volumen alto y un mes nuevo. No iniciar descargas múltiples hasta revisar el piloto.

Comandos desde worktree V2:
    python -m src.v2.preflight --scope target
    python -m src.v2.ingest_month --month 202507 --execute

Cada mes se publica en data/v2/raw/YYYYMM/ con ZIP, CSV y manifest.json; el script verifica tamaño, esquema, filas, categorías y hashes. Un mes existente se verifica sin descargar de nuevo. La detección de duplicados intra/intermes, cobertura temporal y reconciliación global son puertas pendientes del Bronze. El piloto no certifica todas las reglas de calidad ni los resultados de negocio. No usar esta estructura directamente con el script de Bronze V1.
