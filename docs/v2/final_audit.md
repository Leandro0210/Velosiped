# Cierre de evidencia y auditoría V2

Dashboard v3 generado localmente el 9/12: status passed, 11.268.803 viajes, 32.134 granos, 672 combinaciones año/día ISO/hora/cliente, referencia conductual verificada, 42,450 s. 115 pruebas unitarias descubiertas (114 pasan, una matemática aprobada anteriormente en Docker) y una integración Spark SQL ya aprobada. Interacciones de v3 pendientes de smoke test; no confundir con validación de v1.

## Auditoría de solo lectura
Ejecutar con ambos Compose: python -m src.v2.final_audit. Revalida hashes ZIP/CSV, recibos y versiones Bronze/Silver, cuarentena, identidades/versiones Delta downstream, carga del modelo, hashes de informes y HTML, medidas del cubo, márgenes semanales y referencias conductuales. No reescribe Delta. Genera final_audit.json y presentation_evidence.json. No es reconstrucción integral ni prueba de restauración.

## Rúbrica: evidencia existente y pendientes de revisión
| Hito | Evidencia | Revisión pendiente |
|---|---|---|
| 1 (40) | 29 candidatos espaciales, BKM Spark MLlib con holdout, ACM y AFM ponderados, proyección 2025 | Interpretación comercial de categorías, gráficos y reproducibilidad de evidencia |
| 2 (40) | Bronze/Silver/Gold, estrella de seis dimensiones, ocho OLAP, hechos estaciones, dashboard v3 | Smoke test v3 y contraste de requisitos específicos de la rúbrica (p.ej. SCD2/time travel de V1 si aplica) |
| 3 (20) | Arquitectura local batch, trazabilidad, cuarentena, controles DQ, versiones y hashes | Diagrama, responsables y riesgos, política de retención/respaldo, restauración no verificada; no afirmar ejecución distribuida o streaming |

No asignar nota ni afirmar 100/100. Preservar V1 y sus evidencias. No inventar equivalencias históricas de estaciones. Priorizar comportamiento: quién/cuándo/cómo/dónde, perfiles B0/B1, cambios 2024–2025, hipótesis y pilotos con controles. El análisis describe viajes, no clientes individuales. Extraer gráficos reales de v3 y resultados certificados para diapositivas.

## Respaldo
Con ningún escritor activo, copiar raw, Bronze, Silver nativo, Gold nativo, artifacts/v2 y código Git (bundle). Usar tar sin borrar ni sobrescribir; verificar listado, checksum y existencia de archivos esenciales. Copia en el mismo disco protege de cambios accidentales, no fallo físico. Restauración aislada y copia externa siguen pendientes hasta ejecución. Nunca usar down -v, prune ni --remove-orphans durante el cierre.
