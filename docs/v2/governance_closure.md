# Arquitectura y gobierno de datos — cierre V2

## Arquitectura implementada (batch local)
Divvy S3 público -> ZIP/CSV y manifest SHA-256 (24 meses) -> Bronze Delta (v23; 11.413.562 registros) -> cuarentena de 211 IDs conflictivos (422 filas) + Silver Delta (v7; 11.413.140 filas únicas) -> población bicicleta 11.268.803 viajes -> segmentaciones congeladas de 2024 (espacial y conductual; sidecars por año) -> Gold estrella (361.196 filas de hechos; seis dimensiones) + hechos de estaciones por cohorte de inicio -> ocho consultas OLAP y cubo HTML offline (32.134 granos, 672 combinaciones semanales).
Spark 3.5.5, Delta 3.3.2, Python, Docker local[2], driver 3 GiB. Raw/Bronze/artifacts en bind mount; Silver y Gold en volúmenes nativos por fallos I/O observados en Windows. No cluster multinodo ni streaming ejecutado. ACM/AFM usan perfiles categóricos agregados ponderados; modelos y proyecciones preservan población y año.

## Arquitectura objetivo (propuesta, no desplegada)
Ingesta mensual orquestada con validación de disponibilidad, hash y esquema; almacenamiento de objetos con versionado y copia externa; Spark distribuido escalable según carga; catálogo y linaje central, control de acceso por roles; monitoreo de calidad, coste y frescura; serving SQL/dashboard separado del procesamiento. Eventual feed de estado de estaciones se incorporaría por streaming con event-time, watermark, deduplicación, checkpoint y reconciliación por station_id histórico; requiere fuente operativa autorizada, no se simula con estos CSV. Dimensionar por benchmark de volumen, memoria, shuffle y SLA acordado, no prometer latencias o ahorro sin medición.

## Dominios y responsables propuestos (roles, no personas asignadas por Divvy)
| Dominio | Owner propuesto | Steward propuesto | Control |
|---|---|---|---|
| Fuente y adquisición | Ingeniería de datos | Operador de ingesta | Manifest, hash, 13 columnas y cobertura mensual |
| Viajes y calidad | Ingeniería de datos | Analista de calidad | IDs únicos Silver, cuarentena, flags, tiempos locales |
| Clientes y movilidad | Comercial | Analista de negocio | Conteos de viajes, no individuos; denominadores explícitos |
| Vehículos y estaciones | Operaciones | Steward de catálogo | Tipos conocidos, cobertura de IDs, equivalencias validadas |
| Modelos analíticos | Ciencia de datos | Responsable ML | Versiones, split 2024, modelo congelado 2025, métricas y exclusiones |
| BI y publicación | Gerencia analítica | Responsable BI | Reconciliación Gold/OLAP, hashes, revisión de etiquetas y alcance |

## Catálogo mínimo V2
| Activo | Grano / clave | Linaje y control |
|---|---|---|
| raw manifest y CSV | mes / archivo | Divvy, SHA-256 ZIP y CSV |
| Bronze trips_raw | registro de origen | source_month/file/hash; recibos mensuales |
| cuarentena | fila de ID repetido | Bronze, no selección arbitraria de variante |
| Silver trips_base_recovery | id_normalized | Bronze menos cuarentena; fecha real de inicio y flags |
| modelo conductual y scaler | versión de entrenamiento | features y muestra hash 2024, sin categoría cliente como predictor |
| spatial_selection | celda 2024 | KMeans k3, lookup congelado, nueva celda -2 |
| sidecars segmentation_v2 | id_normalized por año | Silver y modelos certificados; DQ09 inválidas cero |
| factorial_report | categorías/ejes y perfiles ponderados | Silver/modelo, 2024 activo y 2025 suplementario |
| fact_mobility | fecha/hora/cliente/vehículo/zona/perfil | Gold desde Silver+sidecar; sumas y denominadores |
| dim_date/hour/customer/vehicle/zone/behavior | clave de dimensión | definiciones conformadas |
| fact_station_cohort | mes de inicio/id estación | llegadas y salidas por cohorte; desconocidos conservados |
| dashboard y certificados | cubo agregado / hash | Gold, informes analíticos, sin IDs de viaje |

## Calidad y limitaciones
Bronze preserva los originales. Silver excluye 422 registros conflictivos, no elimina otros por flags. DQ02 timestamp, DQ03 duración no positiva, DQ04 duración >24h, DQ05/06 estación inicio/fin, DQ07/08 coordenadas, DQ10 categoría. DQ09 se valida en sidecar; exclusión explícita por variables no es asignación inválida. DQ01 gestionada por cuarentena de IDs repetidos; no afirmar ausencia de repetición en Bronze. Los 144.337 scooters no pertenecen a población bicicleta. 14.058 bicicletas excluidas del modelo conductual, conservadas en indicadores de volumen. Tiempo civil America/Chicago, ambigüedad DST sin resolver; Haversine es separación de extremos. Cobertura de días observados no demuestra completitud externa. Identificadores de estación pueden cambiar: no unir por nombre ni contar IDs como estaciones físicas. Sin datos individuales, precios históricos, GPS completo, inventario o demanda no satisfecha. No inferir ingresos, causalidad o retención.

## Riesgos, controles y recuperación
| Riesgo | Control aplicado | Acción pendiente/propuesta |
|---|---|---|
| Corrupción de archivos | SHA-256 y recibos | monitoreo periódico y copia externa |
| Falla I/O Windows | volúmenes nativos; no borrar restos | restauración aislada y plan de capacidad |
| Pérdida del equipo | backup local 2,4 GB, tres hashes OK | copia en disco independiente y prueba de restore |
| Cambio de esquema o categorías | validación de columnas y categorías | bloquear publicación hasta revisión |
| Deriva de modelos | referencia 2024 y comparación 2025 | revisión antes de reentrenar, versionar nuevo modelo |
| IDs de estación ambiguos | conservar ID y nombre observado | catálogo histórico validado por operaciones |
| Mala interpretación | denominadores y límites explícitos | revisión comercial y pilotos controlados |

Retención propuesta: mantener raw/manifest, logs Delta y modelos/evidencia necesarios para reproducibilidad durante el proyecto y evaluación; acordar política posterior con owner. No ejecutar VACUUM destructivo ni prune sin revisión. Separar permisos de lectura y escritura, evitar exportación de detalle innecesario y verificar restauración en rutas/volúmenes nuevos antes de sustituir nada. No afirmar SCD2 o compactación ejecutada en V2: las demostraciones V1 quedan en su rama y evidencias históricas; V2 sí usa lecturas versionAsOf y verifica versiones, sin prueba específica de restauración temporal o SCD2 histórico de estaciones.

## Evidencia de cierre 9/12/2026
Auditoría final passed: 24 meses, 48 archivos originales hasheados, 12 snapshots downstream, 8 consultas, 22.537.606 eventos y carga del modelo; 85,151 s. 118 pruebas unitarias descubiertas (117 pasan en Windows, una matemática aprobada previamente en Docker) y una integración Spark SQL aprobada previamente. No afirmar replay completo. Backup local V2 verificado: repository.bundle, host_v2.tar.gz, native_v2.tar.gz (tres SHA256 OK), 23 refs Git, commit e41c500. Restauración no verificada, misma unidad. Paquete de 58 evidencias ZIP sin error CRC; 9 hashes de dependencias y hash HTML coinciden. Smoke test v3 en Chromium offline cargando contenido HTML (file:// bloqueado): 7 secciones, filtros, cambio de referencia anual, selección vacía, reset y exportación CSV; cero errores JS/solicitudes HTTP observadas; ancho móvil 390 sin desborde horizontal. No es prueba exhaustiva, modo pantalla completa no probado. 
