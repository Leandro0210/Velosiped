# Velosiped — Arquitectura de referencia

## Objetivo

Documentar la arquitectura implementada del proyecto
y proponer su evolucion hacia una plataforma de
procesamiento batch y streaming.

## Documentos

- [Arquitectura actual](../../architecture/current_architecture.md)
- [Arquitectura objetivo](../../architecture/target_architecture.md)
- [Escalabilidad y resiliencia](../../architecture/scalability_resilience.md)
- [Decisiones arquitectonicas](../../architecture/decisions.md)
- [Inventario de componentes](../../architecture/component_inventory.csv)

## Resultados de validacion

| Indicador | Resultado |
|---|---:|
| Documentos validados | 5 |
| Estructuras Mermaid verificadas | 2 |
| Componentes documentados | 27 |
| Componentes implementados | 14 |
| Componentes propuestos | 13 |
| Referencias inexistentes | 0 |
| Decisiones arquitectonicas | 9 |
| Escenarios de capacidad | 3 |
| Tablas Delta oficiales | 11 |
| Viajes representados | 1552701 |
| Pruebas anteriores aprobadas | 127 |

## Arquitectura implementada

Procesamiento historico batch con Python,
Apache Spark, Delta Lake, modelos de segmentacion,
esquema estrella, OLAP y Streamlit.

## Arquitectura propuesta

Ingesta GPS autorizada, colector GBFS,
Kafka, Structured Streaming, almacenamiento
de objetos y procesamiento distribuido.

Los componentes propuestos no fueron desplegados.

## Escalabilidad

Se documenta el benchmark real de Bisecting K-Means
y tres escenarios hipoteticos de capacidad streaming.

Los escenarios hipoteticos no constituyen
resultados de pruebas de carga.

## Evidencias

- architecture_report.json
- capacity_scenarios.csv
- validation_results.txt
- manifest.json

## Reproduccion

Desde la raiz del repositorio:

    python src/architecture/validate_architecture.py

No requiere iniciar Spark ni Docker.

## Alcance de la validacion

Se verificaron documentos, referencias existentes,
consistencia de evidencias y calculos de capacidad.

La estructura de los diagramas Mermaid fue validada.

El renderizado visual debe verificarse por separado.

No se ejecutaron pruebas de infraestructura productiva.
