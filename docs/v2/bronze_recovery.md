# Recuperación tras interrupción Docker

Ejecución local del estudiante: 32 pruebas aprobadas; carga de enero–julio 2024 completó validación por mes, además del piloto previo julio 2025. Docker Compose terminó con unexpected EOF. No se ha identificado la causa (OOM, reinicio del motor, WSL u otra desconexión). No eliminar contenedores, volúmenes, datos ni particiones para recuperar.

## Nuevo modo
- Ejecutar una sola instancia a la vez. Grupos de tres meses en procesos Docker independientes mediante --prepare YYYYMM YYYYMM YYYYMM.
- Cada mes verifica archivos y hashes, conteos, categorías, IDs y equivalencia exacta CSV/Delta; reutiliza particiones ya existentes, incluso las escritas antes de la interrupción.
- Registra recibos atómicos en artifacts/v2/bronze_receipts. No hay recibos retrospectivos basados únicamente en logs.
- Un recibo previo solo es reutilizable si coinciden fuente, identidad de tabla y versión, y el historial posterior contiene exclusivamente escrituras append sin huecos. La reconciliación final comprueba que los conteos por partición permanecen iguales.
- --finalize en un proceso fresco verifica los 24 recibos, hashes, conteos, procedencia, unicidad exacta global, categorías y calendario; lee una versión Delta fija. Usa 128 particiones shuffle para distribuir la agregación global. No cambia datos.
- No afirmar integridad global hasta obtener bronze_report.json de la ejecución final actual. Los recibos son evidencia local, no firma criptográfica independiente.
- CI verifica contratos con datos sintéticos, no sustituye ejecución Spark.
