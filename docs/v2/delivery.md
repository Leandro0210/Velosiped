# Entrega final V2 — 10 de diciembre de 2026

## Estado y trazabilidad académica
El cierre analítico se verificó el 9 de diciembre. Las notas de fase anteriores conservan el estado histórico de cada implementación; sus pendientes de ejecución deben interpretarse a la luz de la auditoría final, no como estado actual. 
| Hito | Evidencias V2 |
|---|---|
| Segmentación (40) | spatial.py y spatial_selection.py; behavior.py; factorial.py; business_baseline.py; defensa empresarial |
| Almacenamiento (40) | Bronze/Silver/Gold, seis dimensiones, ocho OLAP, estaciones, dashboard |
| Arquitectura y gobierno (20) | governance_closure.md, hashes, versiones, calidad, cuarentena y respaldo |
La rúbrica original literal requiere revisión docente. Evidencia V1 de SCD2, compactación y Time Travel preservada en backup/v1-final; V2 usa versiones Delta certificadas.

## Resultados para evaluación
| Indicador | 2024 | 2025 |
|---|---:|---:|
| Viajes de bicicleta | 5.715.862 | 5.552.941 |
| Miembros | 3.649.646 | 3.553.481 |
| Ocasionales | 2.066.216 | 1.999.460 |
| Eléctricas | 52,14% | 64,92% |
| Pico semanal miembros | Miércoles 17h | Martes 17h |
| Pico semanal ocasionales | Sábado 15h | Sábado 15h |

BKM k=2: muestra disjunta de entrenamiento (57.173) y validación (14.348), silhouette 0,266768; 11.254.745 clasificados de 11.268.803 bicicletas, exclusiones explícitas 14.058. K-Means espacial k3: silhouette 0,40504, 29 candidatos, selección 2024 por cobertura y concentración, no ajuste 2025. ACM 8 variables, 27 categorías, primeros tres ejes 25,84% de inercia; AFM 23,68%. Los perfiles son descriptivos, no predicción causal. Consultar [hallazgos](defense_findings.md).

## Guía de ejecución
La configuración usa data/v2 y artifacts/v2 (ignorados por Git) y los volúmenes persistentes velosiped-v2_silver-native y velosiped-v2_gold-native. Se recomienda conservar el entorno ya certificado; no reconstruir innecesariamente. Antes de iniciar desde cero, revisar espacio, memoria y respaldos; la reconstrucción integral no fue probada como un único replay.

Orden de fases, con sus instrucciones y dependencias:
1. [Preflight y fundamentos](README.md), [ingesta piloto](local_pilot.md) y [resultados](pilot_results.md). Consultar --help de ingest_batch antes de descargar.
2. [Bronze](bronze.md), [recuperación Bronze](bronze_recovery.md), [calendario](calendar_policy.md), [conflictos](duplicate_policy.md).
3. [Silver](silver_base.md), [recuperación](silver_recovery.md), [almacenamiento nativo](native_storage.md).
4. [Análisis empresarial](business_baseline.md), [espacial](spatial.md), [conductual](behavior.md), [factorial](factorial.md), [selección espacial](spatial_selection.md).
5. [Enriquecimiento](enrichment.md), [Gold](gold.md), [OLAP y estaciones](olap_stations.md).
6. [Dashboard](dashboard.md), [auditoría final](final_audit.md) y [gobernanza](governance_closure.md).

Ejecutar consumidores de Silver y Gold con ambos archivos Compose. No ejecutar escritores en paralelo, down -v, prune ni VACUUM destructivo. Los comandos de auditoría solo leen Delta y generan evidencia JSON.

## Evidencia y entregables
Resultados locales certificados: artifacts/v2/final_audit.json, presentation_evidence.json, business_report.json, behavior_report.json, spatial_selection.json, factorial_report.json, gold_report.json, olap_report.json, dashboard_report.json y velosiped_v2_dashboard.html. El dashboard certificado tiene SHA-256 b07e91cba78fe9333620d995108f963f37cc8e95899cf14a7fa8d1afe434fc10. Auditoría: 24 meses, 48 hashes de fuentes, 12 snapshots downstream, 361.196 filas de hechos, 32.134 granos del cubo y 672 combinaciones semanales. No equivale a hash de todos los parquet ni a prueba de restore.

Archivos de entrega preparados fuera de Git: Velosiped_V2_Informe_Final.pdf y .docx (23 páginas), presentación HTML y Velosiped_V2_Evidencias.zip (58 archivos). Para adjuntar los originales exactos al repositorio, copiar únicamente los entregables revisados a docs/v2/entregables/ y registrar hashes; no subir raw, Delta, modelos físicos, credenciales ni archivos temporales. El informe y presentación no están incluidos en este commit. La descripción y resultados resumidos sí quedan disponibles en GitHub. El análisis horario adicional de estaciones fue ejecutado localmente y validó ocho IDs anuales; no forma parte de la auditoría original ni certifica inventario.

Respaldo local de 2,4 GB: bundle Git con 23 refs, tar host y tar nativo; tres hashes OK. Copia en la misma unidad; restauración aislada y respaldo externo pendientes. Mantener backup/v1-final intacto.
