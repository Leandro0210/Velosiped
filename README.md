# Velosiped

## Urban Mobility Intelligence

Proyecto integrador de Ingeniería de Datos a Gran Escala.


## Resumen ejecutivo

Velosiped es una plataforma de inteligencia de movilidad
urbana basada en datos reales del sistema Divvy de Chicago.

### Resultados finales

| Indicador | Resultado |
|---|---:|
| Viajes analizados | 1.552.701 |
| Experimentos espaciales | 59 |
| Configuraciones Spark evaluadas | 7 |
| Segmentos de comportamiento | 3 |
| Categorías espaciales | 6 |
| Tablas Delta oficiales | 11 |
| Consultas SQL OLAP | 7 |
| Indicadores gerenciales | 9 |
| Módulos interactivos | 5 |
| Notebooks ejecutados | 8 |
| Gráficos analíticos | 67 |
| Pruebas originales aprobadas | 127 |
| Activos catalogados | 19 |
| Campos documentados | 78 |

## Inicio rápido

### Ejecutar el dashboard

Desde la raíz del repositorio:

~~~bash
mkdir -p artifacts/dashboard
cp docs/evidence/dashboard/data/* artifacts/dashboard/
docker compose -f compose.dashboard.yaml up --build -d
~~~

Abrir http://localhost:8501.

No requiere descargar el dataset ni entrenar modelos.

### Validar los resultados históricos

Desde una copia limpia del repositorio:

~~~bash
docker compose -p velosiped-verification build analytics
bash src/validation/verify_historical.sh
~~~

Resultado observado: 101 pruebas aprobadas y 8 excluidas
por dependencias físicas del entorno completo.

### Verificar la integridad

~~~bash
python src/validation/verify_release.py
python src/validation/verify_final_manifest.py
~~~

### Documentación de entrega

- [Reproducibilidad](docs/final/reproducibility.md)
- [Trazabilidad de la rúbrica](docs/final/rubric_traceability.md)
- [Evidencias finales](docs/evidence/final/)
- [Capturas del dashboard](docs/evidence/final/screenshots/)
- [Arquitectura actual](docs/architecture/current_architecture.md)
- [Arquitectura objetivo](docs/architecture/target_architecture.md)
- [Catálogo de datos](docs/governance/data_catalog.csv)

### Alcance y limitaciones

El procesamiento batch histórico fue implementado y validado.

La arquitectura GPS, Kafka y streaming constituye
una propuesta de evolución productiva.

Los escenarios de impacto son hipotéticos.

Las 109 pruebas analíticas fueron aprobadas en el entorno
completo y las 18 pruebas del dashboard en una copia limpia.

La reproducibilidad histórica fue validada.
La reconstrucción integral desde cero no fue verificada
experimentalmente durante la auditoría final.

## Objetivo

Desarrollar una plataforma analítica Big Data para identificar
patrones de movilidad urbana mediante datos reales del sistema
de bicicletas compartidas Divvy, Chicago.

## Fuente de datos

- https://divvybikes.com/system-data
- https://divvy-tripdata.s3.amazonaws.com/index.html

Periodo inicial: abril, mayo y junio de 2025.

## Hitos

1. Segmentación de movilidad urbana (40%).
2. Almacenamiento analítico (40%).
3. Arquitectura y gobierno de datos (20%).

## Tecnologías

- Python 3.11
- Java 17
- Apache Spark 3.5.5
- Delta Lake 3.3.2
- Scikit-learn
- Docker Compose

## Instalación

    docker compose build

## Validación del entorno

    docker compose run --rm analytics python tests/smoke_environment.py

## Estado del proyecto

- [x] Configuración inicial.
- [x] Ingesta y exploración de datos.
- [x] Clustering espacial.
- [x] Clustering escalable.
- [x] ACM y AFM.
- [x] Interpretación de negocio.
- [x] Lakehouse Medallion.
- [x] Modelo dimensional.
- [x] Consultas OLAP.
- [x] Dashboard gerencial.
- [x] Arquitectura de referencia.
- [x] Gobierno de datos.
- [x] Validación y entrega final.


## Dataset y resultados exploratorios

Fuente: Divvy, Chicago, Estados Unidos.

Periodo: abril a junio de 2025.

| Indicador | Resultado |
|---|---:|
| Total de viajes | 1.552.701 |
| Abril | 371.341 |
| Mayo | 502.456 |
| Junio | 678.904 |
| Variables originales | 13 |
| Identificadores duplicados | 0 |
| Viajes de miembros | 968.755 |
| Viajes de clientes ocasionales | 583.946 |
| Viajes en bicicletas eléctricas | 973.858 |
| Viajes en bicicletas clásicas | 578.843 |
| Duración promedio | 16,76 minutos |
| Duración mediana | 9,76 minutos |
| Celdas geográficas | 1.498 |

### Reproducción del análisis exploratorio

Ejecutar desde la raíz del repositorio:

```bash
docker compose build
docker compose run --rm analytics python src/ingestion/download_data.py
docker compose run --rm analytics python src/preprocessing/explore_data.py
docker compose run --rm analytics python src/preprocessing/build_eda_notebook.py
docker compose run --rm analytics jupyter nbconvert --to notebook --execute notebooks/01_eda.ipynb --output 01_eda.executed.ipynb --output-dir artifacts/eda --ExecutePreprocessor.timeout=600
docker compose run --rm analytics jupyter nbconvert --to html artifacts/eda/01_eda.executed.ipynb
docker compose run --rm analytics python -m pytest tests/test_eda_artifacts.py -v
```

### Evidencias

- [Notebook ejecutado](docs/evidence/eda/01_eda.executed.ipynb)
- [Resultados del EDA](docs/evidence/eda/eda_report.json)
- [Gráficos exploratorios](docs/evidence/eda/figures/)

### Decisiones iniciales de calidad

- Preservar los archivos originales.
- Mantener los viajes sin estaciones cuando aporten información.
- Investigar las duraciones extremas antes de aplicar filtros.
- No confundir viajes con usuarios individuales.
- No interpretar asociaciones como relaciones causales.


## Clustering espacial

Se compararon K-Means, DBSCAN y OPTICS mediante
59 experimentos reproducibles.

| Indicador | Resultado |
|---|---:|
| Celdas geográficas | 1.498 |
| Viajes representados | 1.552.701 |
| Experimentos K-Means | 11 |
| Experimentos DBSCAN | 39 |
| Experimentos OPTICS | 9 |
| Gráficos generados | 9 |
| Pruebas acumuladas aprobadas | 24 |

### Segmentación espacial

OPTICS se seleccionó como herramienta exploratoria
para identificar cinco núcleos espaciales y una
categoría de movilidad dispersa.

### Reproducción

Ejecutar desde la raíz del repositorio, después
de completar el análisis exploratorio:

```bash
docker compose build
docker compose run --rm analytics python src/segmentation/build_spatial_notebook.py
docker compose run --rm analytics jupyter nbconvert --to notebook --execute notebooks/02_spatial_clustering.ipynb --output 02_spatial_clustering.executed.ipynb --output-dir artifacts/spatial --ExecutePreprocessor.timeout=600
docker compose run --rm analytics jupyter nbconvert --to html artifacts/spatial/02_spatial_clustering.executed.ipynb
docker compose run --rm analytics python -m pytest tests/ -v
```

### Evidencias

- [Metodología espacial](docs/evidence/spatial/README.md)
- [Notebook ejecutado](docs/evidence/spatial/02_spatial_clustering.executed.ipynb)
- [Resultados de clustering](docs/evidence/spatial/spatial_report.json)
- [Diagnósticos adicionales](docs/evidence/spatial/spatial_diagnostics.json)
- [Perfiles de negocio](docs/evidence/spatial/business_spatial_profiles.csv)
- [Gráficos](docs/evidence/spatial/figures/)
- [Pruebas automatizadas](docs/evidence/spatial/test_results.txt)

### Reproducibilidad del entorno

Docker instala las dependencias directas y las versiones
registradas en requirements.lock.txt.


## Clustering escalable con Spark MLlib

Se implementó Bisecting K-Means sobre los 1.552.701
viajes originales, conservando todos los registros.

| Indicador | Resultado |
|---|---:|
| Viajes entrenados por modelo | 1.552.701 |
| Características | 12 |
| Configuraciones evaluadas | 7 |
| Modelo seleccionado | K=3 |
| Versión | bkm_v1 |
| Mediciones de escalabilidad | 15 |
| Tiempo mediano con todos los datos | 66,38 s |
| Discrepancias de asignación | 0 |
| Gráficos generados | 7 |
| Pruebas acumuladas aprobadas | 34 |

### Reproducción

Ejecutar desde la raíz del repositorio:

```bash
docker compose build
docker compose run --rm analytics python src/segmentation/build_scalable_notebook.py
docker compose run --rm analytics jupyter nbconvert --to notebook --execute notebooks/03_scalable_clustering.ipynb --output 03_scalable_clustering.executed.ipynb --output-dir artifacts/scalable --ExecutePreprocessor.timeout=-1
docker compose run --rm analytics jupyter nbconvert --to html artifacts/scalable/03_scalable_clustering.executed.ipynb
docker compose run --rm analytics python -m pytest tests/test_scalable_artifacts.py -v
```

El notebook reutiliza los resultados existentes y genera
los experimentos cuando estos no están disponibles.

Se puede forzar su reconstrucción mediante la variable
de entorno VELOSIPED_REBUILD_SCALABLE=1.

### Evidencias

- [Metodología](docs/evidence/scalable/README.md)
- [Notebook ejecutado](docs/evidence/scalable/03_scalable_clustering.executed.ipynb)
- [Comparación de modelos](docs/evidence/scalable/model_comparison.csv)
- [Perfiles de comportamiento](docs/evidence/scalable/business_behavior_profiles.csv)
- [Escalabilidad](docs/evidence/scalable/scalability_summary.csv)
- [Validación independiente](docs/evidence/scalable/scalable_validation.json)
- [Modelo versionado](docs/evidence/scalable/bkm_v1.tar.gz)
- [Gráficos](docs/evidence/scalable/figures/)
- [Pruebas automatizadas](docs/evidence/scalable/test_results.txt)


## Análisis de Correspondencias Múltiples y Análisis Factorial Múltiple

Se implementaron ACM y AFM ponderados por frecuencias,
conservando todos los viajes originales.

| Indicador | Resultado |
|---|---:|
| Viajes representados | 1.552.701 |
| Perfiles ponderados | 23.252 |
| Variables activas | 9 |
| Categorías activas | 33 |
| Grupos AFM | 3 |
| Categorías raras analizadas | 4 |
| Asociaciones verificadas | 9 |
| Discrepancias de conteos | 0 |
| Gráficos factoriales | 12 |
| Pruebas acumuladas aprobadas | 49 |

### Reproducción

Después de reproducir las fases de EDA, clustering
espacial y clustering escalable, ejecutar:

```bash
docker compose run --rm analytics python src/segmentation/build_factorial_notebook.py
docker compose run --rm analytics jupyter nbconvert --to notebook --execute notebooks/04_factorial_analysis.ipynb --output 04_factorial_analysis.executed.ipynb --output-dir artifacts/factorial --ExecutePreprocessor.timeout=-1
docker compose run --rm analytics jupyter nbconvert --to html artifacts/factorial/04_factorial_analysis.executed.ipynb
docker compose run --rm analytics python -m pytest tests/test_factorial_artifacts.py -v
```

El notebook reutiliza resultados existentes o reconstruye
los análisis si sus archivos no están disponibles.

Para forzar la reconstrucción factorial, utilizar
la variable VELOSIPED_REBUILD_FACTORIAL=1.

### Evidencias

- [Metodología factorial](docs/evidence/factorial/README.md)
- [Notebook ejecutado](docs/evidence/factorial/04_factorial_analysis.executed.ipynb)
- [Resultados factoriales](docs/evidence/factorial/factorial_report.json)
- [Validación matemática](docs/evidence/factorial/factorial_validation.json)
- [Asociaciones originales verificadas](docs/evidence/factorial/original_association_validation.csv)
- [Interpretación de ejes](docs/evidence/factorial/factorial_axis_interpretations.csv)
- [Perfiles de negocio](docs/evidence/factorial/factorial_business_profiles.csv)
- [Matriz RV](docs/evidence/factorial/mfa_rv_matrix.csv)
- [Gráficos](docs/evidence/factorial/figures/)
- [Pruebas](docs/evidence/factorial/test_results.txt)


## Inteligencia de negocio y decisiones gerenciales

Se integraron las segmentaciones espaciales y de
comportamiento con los resultados del ACM y AFM.

| Indicador | Resultado |
|---|---:|
| Viajes representados | 1.552.701 |
| Combinaciones de segmentos observadas | 16 de 18 |
| Recomendaciones cuantificadas | 5 |
| Escenarios hipotéticos de impacto | 15 |
| Esquemas de priorización | 4 |
| Viajes únicos incluidos en las recomendaciones | 839.072 |
| Cobertura histórica de poblaciones objetivo | 54,04% |
| KPIs gerenciales | 9 |
| Gráficos generados | 8 |
| Pruebas acumuladas aprobadas | 61 |

La redistribución preventiva y la evaluación de
disponibilidad en C3 constituyen la primera prioridad
operativa en los cuatro esquemas evaluados.

Las estimaciones de impacto son hipotéticas.

### Reproducción

El módulo utiliza las evidencias factoriales
versionadas y no requiere volver a entrenar modelos.

```bash
docker compose run --rm analytics python src/analytics/business_intelligence.py
docker compose run --rm analytics python src/analytics/build_business_notebook.py
docker compose run --rm analytics jupyter nbconvert --to notebook --execute notebooks/05_business_intelligence.ipynb --output 05_business_intelligence.executed.ipynb --output-dir artifacts/business --ExecutePreprocessor.timeout=-1
docker compose run --rm analytics jupyter nbconvert --to html artifacts/business/05_business_intelligence.executed.ipynb
docker compose run --rm analytics python -m pytest tests/test_business_artifacts.py -v
```

### Evidencias

- [Interpretación de negocio](docs/evidence/business/README.md)
- [Notebook ejecutado](docs/evidence/business/05_business_intelligence.executed.ipynb)
- [Matriz integrada](docs/evidence/business/zone_behavior_matrix.csv)
- [Prioridades](docs/evidence/business/recommendation_priorities.csv)
- [Escenarios de impacto](docs/evidence/business/impact_scenarios.csv)
- [Sensibilidad](docs/evidence/business/priority_sensitivity.csv)
- [Plan de acción](docs/evidence/business/business_action_plan.csv)
- [KPIs](docs/evidence/business/business_kpis.csv)
- [Gráficos](docs/evidence/business/figures/)
- [Pruebas automatizadas](docs/evidence/business/test_results.txt)


## Lakehouse Medallion con Delta Lake

Se implementaron las tres capas de la arquitectura
Medallion utilizando Apache Spark y Delta Lake.

| Indicador | Resultado |
|---|---:|
| Viajes conservados | 1.552.701 |
| Tablas Delta oficiales | 6 |
| Reglas de calidad | 10 |
| Perfiles factoriales reconciliados | 23.252 |
| Filas agregadas Gold | 68.742 |
| KPIs reconciliados | 36 |
| Archivos Silver antes de OPTIMIZE | 48 |
| Archivos Silver después de OPTIMIZE | 3 |
| Reducción de archivos activos | 93,75% |
| Discrepancias después de compactar | 0 |
| Versiones históricas experimentales | 2 |
| Registros transaccionales preservados | 9 |
| Pruebas acumuladas aprobadas | 79 |

### Evidencias y reproducción

- [Documentación y reproducción](docs/evidence/lakehouse/README.md)
- [Inventario de tablas](docs/evidence/lakehouse/lakehouse_inventory.csv)
- [Notebook ejecutado](docs/evidence/lakehouse/06_lakehouse_medallion.executed.ipynb)
- [Reporte Bronze](docs/evidence/lakehouse/bronze_report.json)
- [Reporte Silver](docs/evidence/lakehouse/silver_report.json)
- [Reporte Gold](docs/evidence/lakehouse/gold_report.json)
- [Compactación](docs/evidence/lakehouse/compaction_report.json)
- [Time Travel](docs/evidence/lakehouse/time_travel_report.json)
- [Registros transaccionales](docs/evidence/lakehouse/transactions/)
- [Pruebas automatizadas](docs/evidence/lakehouse/test_results.txt)


## Modelo dimensional y SCD tipo 2

Se implemento un esquema estrella mediante Apache Spark
y Delta Lake, con cuatro dimensiones y una tabla de hechos.

| Indicador | Resultado |
|---|---:|
| Viajes conservados | 1.552.701 |
| Tablas dimensionales Delta | 5 |
| Claves foraneas validadas | 6 |
| Violaciones de integridad referencial | 0 |
| Estaciones conocidas | 2.910 |
| Filas de dimension tiempo | 2.208 |
| Segmentos logicos | 9 |
| Versiones de segmentos almacenadas | 10 |
| Viajes historicos B1 conservados | 373.229 |
| Filas de reporte historico comparadas | 48 |
| Discrepancias historicas | 0 |
| Filas Gold reconciliadas | 68.742 |
| KPIs reconciliados | 36 |
| Pruebas acumuladas aprobadas | 97 |

### Evidencias

- [Documentacion y reproduccion](docs/evidence/warehouse/README.md)
- [Notebook ejecutado](docs/evidence/warehouse/07_dimensional_model.executed.ipynb)
- [Esquema estrella](docs/evidence/warehouse/figures/01_star_schema.png)
- [Reporte de dimensiones](docs/evidence/warehouse/dimensions_report.json)
- [Reporte de hechos](docs/evidence/warehouse/facts_report.json)
- [SCD tipo 2](docs/evidence/warehouse/scd_report.json)
- [Reporte historico anterior](docs/evidence/warehouse/scd_history_before.csv)
- [Reporte historico posterior](docs/evidence/warehouse/scd_history_after.csv)
- [Reconciliacion Gold](docs/evidence/warehouse/gold_reconciliation_report.json)
- [Transacciones Delta](docs/evidence/warehouse/transactions/)
- [Pruebas automatizadas](docs/evidence/warehouse/test_results.txt)


## Analisis multidimensional OLAP

Se implementaron operaciones Roll-up, Drill-down,
Slice y Dice sobre el esquema estrella de Velosiped.

El analisis permite identificar periodos de alta demanda,
zonas prioritarias y estaciones candidatas para evaluar
la redistribucion de bicicletas.

| Indicador | Resultado |
|---|---:|
| Viajes analizados | 1.552.701 |
| Operaciones OLAP | 4 |
| Consultas SQL ejecutadas | 7 |
| Viajes iniciados en junio | 678.699 |
| Dia de mayor demanda | 28/06/2025 |
| Viajes del dia maximo | 31.913 |
| Hora de mayor demanda acumulada | 17:00 |
| Viajes acumulados a las 17:00 | 69.573 |
| Viajes Slice C3 | 502.105 |
| Viajes Dice | 91.985 |
| Combinaciones Dice | 24 |
| Estaciones candidatas | 10 |
| Filas reconciliadas | 2.639 |
| Discrepancias en validacion | 0 |
| Pruebas acumuladas aprobadas | 109 |

### Evidencias OLAP

- [Documentacion y reproduccion](docs/evidence/olap/README.md)
- [Consultas SQL](sql/olap/)
- [Notebook ejecutado](docs/evidence/olap/08_olap_analysis.executed.ipynb)
- [Reporte OLAP](docs/evidence/olap/olap_report.json)
- [Validacion independiente](docs/evidence/olap/olap_independent_validation.json)
- [Analisis de estaciones](docs/evidence/olap/station_analysis_report.json)
- [Estaciones prioritarias](docs/evidence/olap/station_priority_candidates.csv)
- [Visualizaciones](docs/evidence/olap/figures/)
- [Manifiesto de evidencias](docs/evidence/olap/manifest.json)
- [Pruebas automatizadas](docs/evidence/olap/test_results.txt)

Las recomendaciones operativas requieren validacion
adicional de inventario y capacidad de estaciones.

## Dashboard gerencial interactivo

Velosiped Intelligence permite explorar los resultados
del proyecto mediante una aplicacion Streamlit.

### Modulos

- Resumen ejecutivo.
- Inteligencia espacial.
- Comportamiento.
- OLAP y operaciones.
- Calidad y trazabilidad.

| Indicador tecnico | Resultado |
|---|---:|
| Viajes representados | 1552701 |
| Modulos funcionales | 5 |
| KPIs dinamicos | 9 |
| Celdas espaciales | 1498 |
| Combinaciones espaciales verificadas | 4567 |
| Discrepancias de reconciliacion | 0 |
| Nuevas pruebas aprobadas | 18 |
| Pruebas acumuladas | 127 |

### Ejecutar el dashboard

Desde la raiz del repositorio:

~~~bash
mkdir -p artifacts/dashboard
cp docs/evidence/dashboard/data/* artifacts/dashboard/
docker compose -f compose.dashboard.yaml up --build -d
~~~

Abrir http://localhost:8501.

### Evidencias

- [Documentacion del dashboard](docs/evidence/dashboard/README.md)
- [Datos de consumo](docs/evidence/dashboard/data/)
- [Pruebas del dashboard](docs/evidence/dashboard/dashboard_test_results.txt)
- [Pruebas de regresion](docs/evidence/dashboard/regression_test_results.txt)
- [Manifiesto de integridad](docs/evidence/dashboard/manifest.json)

## Arquitectura de referencia

Velosiped dispone de una arquitectura batch implementada
y una propuesta de evolucion hacia procesamiento streaming.

### Arquitectura actual

Divvy CSV, Python, Spark, Delta Lake, segmentacion,
esquema estrella, OLAP, Parquet y Streamlit.

### Arquitectura objetivo

Se propone incorporar telemetria GPS autorizada,
GBFS, Kafka, Structured Streaming, almacenamiento
de objetos y servicios de alta disponibilidad.

Los componentes productivos propuestos no fueron desplegados.

| Indicador | Resultado |
|---|---:|
| Componentes documentados | 27 |
| Componentes implementados | 14 |
| Componentes propuestos | 13 |
| Decisiones arquitectonicas | 9 |
| Escenarios de capacidad | 3 |
| Documentos validados | 5 |
| Referencias inexistentes | 0 |

### Documentacion

- [Arquitectura actual](docs/architecture/current_architecture.md)
- [Arquitectura objetivo](docs/architecture/target_architecture.md)
- [Escalabilidad y resiliencia](docs/architecture/scalability_resilience.md)
- [Decisiones arquitectonicas](docs/architecture/decisions.md)
- [Inventario de componentes](docs/architecture/component_inventory.csv)
- [Evidencias de arquitectura](docs/evidence/architecture/)

## Gobierno de datos

Velosiped incorpora un marco documental de gobierno
de datos con catalogo, diccionario, linaje, calidad,
responsabilidades y procedimientos de gestion.

| Indicador | Resultado |
|---|---:|
| Dominios de datos | 6 |
| Activos catalogados | 19 |
| Campos documentados | 78 |
| Tablas Delta catalogadas | 11 |
| Relaciones de linaje | 28 |
| KPIs reconciliados | 9 |
| Valores de consumo reconciliados | 36 |
| Reglas de calidad | 10 |
| Actividades RACI | 12 |
| Politicas documentadas | 3 |

Los roles organizacionales y las politicas empresariales
constituyen propuestas para una evolucion productiva.

### Documentacion

- [Catalogo de datos](docs/governance/data_catalog.csv)
- [Diccionario de datos](docs/governance/data_dictionary.csv)
- [Dominios y responsables](docs/governance/data_domains.csv)
- [Linaje de datos](docs/governance/data_lineage.csv)
- [Linaje de KPIs](docs/governance/kpi_lineage.csv)
- [Matriz RACI](docs/governance/raci.csv)
- [Politica de gobierno](docs/governance/governance_policy.md)
- [Gestion de incidentes](docs/governance/incident_management.md)
- [Gestion de cambios](docs/governance/change_management.md)
- [Evidencias](docs/evidence/governance/)
