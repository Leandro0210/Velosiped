# Velosiped - Evidencias finales

## Resultados

| Validacion | Resultado observado |
|---|---:|
| Integridad de evidencias anteriores | 84/84 |
| Artefactos historicos restaurados | 208 |
| Pruebas analiticas completas | 109/109 |
| Pruebas del dashboard limpio | 18/18 |
| Pruebas historicas seleccionadas | 101/101 |
| Pruebas excluidas en modo historico | 8 |
| Valores de linaje reconciliados | 36/36 |
| Notebooks ejecutados | 8 |
| Graficos analiticos | 67 |
| Capturas incorporadas | 5 |

## Registros de validacion

- release_validation.txt
- clean_release_validation.txt
- clean_analytics_initial_failure.txt
- artifact_restore_results.txt
- artifact_restore_report.json
- clean_analytics_after_restore.txt
- clean_analytics_after_html.txt
- historical_validation.txt
- full_environment_tests.txt
- clean_dashboard_tests.txt
- clean_lineage_tests.txt

Los registros iniciales de errores se conservan
para documentar la auditoria de reproducibilidad.

Las ocho pruebas fisicas fueron aprobadas en el
entorno completo y no se eliminaron del proyecto.

## Material visual

Las capturas se conservan en screenshots/
con sus nombres originales.

## Documentacion complementaria

- [Reproducibilidad](../../final/reproducibility.md)
- [Rubrica](../../final/rubric_traceability.md)

## Integridad

El manifiesto final registra los archivos de
validacion, documentacion y capturas mediante SHA-256.

## Limitaciones

La validacion historica no equivale a reconstruir
la totalidad del pipeline desde los archivos originales.

No se realizaron pruebas de carga streaming
ni despliegues distribuidos productivos.
