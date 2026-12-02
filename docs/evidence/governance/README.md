# Velosiped - Gobierno de datos

## Objetivo

Garantizar la trazabilidad, calidad y gestion
responsable de los activos de datos del proyecto.

## Documentacion

- [Dominios y responsables](../../governance/data_domains.csv)
- [Catalogo](../../governance/data_catalog.csv)
- [Diccionario](../../governance/data_dictionary.csv)
- [Linaje de activos](../../governance/data_lineage.csv)
- [Linaje de KPIs](../../governance/kpi_lineage.csv)
- [Responsabilidades de calidad](../../governance/quality_responsibilities.csv)
- [Matriz RACI](../../governance/raci.csv)
- [Politica de gobierno](../../governance/governance_policy.md)
- [Gestion de incidentes](../../governance/incident_management.md)
- [Gestion de cambios](../../governance/change_management.md)

## Resultados

| Indicador | Resultado |
|---|---:|
| Dominios | 6 |
| Activos catalogados | 19 |
| Tablas Delta catalogadas | 11 |
| Campos documentados | 78 |
| Relaciones de linaje | 28 |
| Ciclos en el linaje | 0 |
| KPIs reconciliados | 9 |
| Valores historicos de consumo reconciliados | 36 |
| Reglas de calidad | 10 |
| Actividades RACI | 12 |
| Politicas documentadas | 3 |
| Viajes representados | 1552701 |
| Viajes con incidencias | 506884 |

## Evidencias

- governance_report.json
- kpi_lineage_validation.csv
- quality_governance_results.csv
- serving_lineage_validation.csv
- validation_results.txt
- manifest.json

## Reproduccion

Desde la raiz del repositorio:

    python src/governance/validate_governance.py

    docker compose run --rm -T analytics python src/governance/validate_serving_lineage.py

No se requiere iniciar Spark ni entrenar modelos.

## Alcance

El catalogo documenta los principales activos analiticos.

El diccionario contiene campos relevantes para el
negocio y el linaje, no todos los esquemas fisicos.

El linaje de indicadores se reconcilia contra
las evidencias historicas y los archivos Parquet
utilizados por el dashboard.

Los responsables representan roles organizacionales
propuestos y no personas reales asignadas.

No existe un sistema centralizado RBAC desplegado.

Las politicas de retencion y los procedimientos
organizacionales estan sujetos a aprobacion.

## Preservacion historica

El experimento SCD tipo 2 conserva los reportes
anteriores y no modifica la tabla de hechos.

Los registros incompletos se conservan mediante
indicadores de calidad y tratamiento explicito.
