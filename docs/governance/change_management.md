# Gestion de cambios de datos

## Objetivo

Controlar modificaciones de fuentes, esquemas,
reglas, modelos e indicadores sin alterar
inadvertidamente los resultados historicos.

## Tipos de cambios

- Nuevas fuentes de datos.
- Modificaciones de esquemas.
- Cambios de reglas de calidad.
- Nuevas variables de modelos.
- Nuevas versiones de segmentacion.
- Cambios de formulas de KPIs.
- Cambios de infraestructura.
- Cambios de acceso y retencion.

## Procedimiento

1. Registrar una solicitud de cambio.
2. Describir el motivo y el impacto esperado.
3. Identificar activos y consumidores afectados.
4. Revisar el linaje y las dependencias.
5. Definir estrategia de migracion y reversibilidad.
6. Obtener aprobacion del Data Owner.
7. Implementar en una rama independiente.
8. Ejecutar pruebas y reconciliaciones.
9. Revisar mediante Pull Request.
10. Actualizar catalogo y diccionario.
11. Publicar una version aprobada.
12. Conservar evidencias del cambio.

## Versiones de modelos

Cada version debe conservar:

- Identificador.
- Configuracion.
- Semilla.
- Periodo de entrenamiento.
- Metricas.
- Artefactos.
- Hashes.
- Fecha de vigencia.

Una nueva version no modifica automaticamente
las asignaciones historicas.

## Evidencia implementada: SCD tipo 2

Se demostro una evolucion controlada del segmento B1.

La definicion anterior conserva su clave sustituta.

La nueva definicion recibe una clave diferente
y una fecha de inicio de vigencia.

El reporte historico anterior y posterior al cambio
conservo exactamente los mismos resultados.

La tabla de hechos no fue modificada.

El experimento no representa un reentrenamiento real
del modelo de segmentacion.

Evidencias:

- docs/evidence/warehouse/scd_report.json
- docs/evidence/warehouse/scd_history_before.csv
- docs/evidence/warehouse/scd_history_after.csv
- docs/evidence/warehouse/scd_boundary_test.csv

## Reversion

En caso de detectar errores:

1. Suspender la nueva publicacion.
2. Recuperar el ultimo snapshot valido.
3. Identificar las versiones afectadas.
4. Corregir mediante un cambio aprobado.
5. Reconciliar los resultados.
6. Registrar la decision y las evidencias.

Delta Time Travel facilita consultar versiones
anteriores mientras sus archivos permanezcan retenidos.

No sustituye las copias de seguridad independientes.
