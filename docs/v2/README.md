# Velosiped V2 — Fundamentos y puertas de control

Base histórica: 2887f797b510b48424d255c4bb8d32ff6260f10d. Rama de respaldo: backup/v1-final. La rama protege código versionado, no datos ignorados.

## Alcance
Mínimo: enero–diciembre 2025. Objetivo: enero 2024–diciembre 2025, sujeto a disponibilidad, espacio, benchmark y plazo. Configuración nueva en config/v2/dataset.json; no sustituye config/dataset.json. Los directorios V2 están separados dentro de data/v2 y artifacts/v2, ya ignorados por Git. Se recomienda un worktree adicional y respaldo físico verificable antes de procesamiento. No ejecutar los scripts V1 apuntándolos a V2 sin adaptar sus contratos.

## Dependencias verificadas en código
- config/lakehouse.json fija 1.552.701 filas, tres meses y versiones de modelos.
- build_bronze.py coteja conteos y orden de columnas con configuración histórica; no sobrescribe tablas Delta existentes.
- build_silver.py combina limpieza con asignaciones B0/B1/B2, 1.498 celdas y etiquetas espaciales históricas. Separar Silver base de enriquecimiento modelado para evitar dependencia circular.
- config/business_intelligence.json fija trimestre y filtros C3/B1; no extrapolar.
- .gitignore excluye data y artifacts; preservar además modelos, tablas Delta completas incluyendo _delta_log y entregables externos.
- verify_historical.sh restaura artefactos y deselecciona ocho pruebas físicas; no equivale a reconstrucción integral.
- Los demás scripts, contratos y pruebas requieren inventario sistemático antes de migrar.

## Preflight (solo lectura)
Desde raíz del repositorio:
    python -m src.v2.preflight --local-only
    python -m src.v2.preflight --scope target
    python -m unittest discover -s tests_v2 -v

La consulta remota HEAD no descarga ZIP; confirma solo respuesta y tamaño comprimido. Un HTTP error o tamaño ausente deja el mes sin verificar. No valida esquema, contenido, hashes ni capacidad de almacenamiento descomprimido. No autoriza descarga. El espacio de un runner CI no representa la computadora del estudiante.

## Orden de implementación
1. Proteger V1 y medir espacio/Docker/RAM local. Cerrar alcance tras inventario y benchmark.
2. Ingesta mensual con manifiesto, hashes, filas y categorías; detectar cambio de esquema y duplicados intra/intermes. No perder registros.
3. Bronze inmutable por lote; Silver base con tipos, flags y reglas, sin clusters. Reconciliar por mes.
4. EDA anual, estacionalidad y miembros/ocasionales. Determinar si junio representa un patrón repetido.
5. Clima opcional. Segmentar espacialmente y con MLlib; comparar miembro como variable activa vs suplementaria; medir estabilidad. ACM y AFM.
6. Enriquecer Silver con versiones de modelos; Gold, dimensiones, SCD2, OLAP. Reconciliar y mantener historial.
7. Estrategias basadas en evidencia, dashboard, informe, defensa y validación integral.

Cada fase tiene pruebas y resultados reales antes de declararse cerrada. El PR de fundamentos no cambia ningún archivo de V1 ni afirma resultados nuevos.
