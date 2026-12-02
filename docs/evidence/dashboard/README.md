# Velosiped — Dashboard gerencial

## Objetivo

Proporcionar una plataforma interactiva de inteligencia
de movilidad para explorar la demanda, los segmentos,
las estaciones y la calidad de los datos.

## Tecnologias

- Python 3.11.
- Streamlit 1.41.1.
- Plotly 5.24.1.
- Pandas 2.2.3.
- PyArrow 17.0.0.
- Apache Spark y Delta Lake.
- Docker Compose.

Las dependencias de la aplicacion estan fijadas
en dashboard/requirements.lock.txt.

## Modulos implementados

1. Resumen ejecutivo.
2. Inteligencia espacial.
3. Comportamiento.
4. OLAP y operaciones.
5. Calidad y trazabilidad.

## Fuente de datos

Divvy, Chicago.

Archivos de abril, mayo y junio de 2025.

Cobertura de inicio observada:
31 de marzo al 30 de junio de 2025.

Zona horaria: America/Chicago.

## Capa de consumo

| Archivo | Filas |
|---|---:|
| demand.parquet | 60570 |
| spatial.parquet | 260918 |
| reference_kpis.parquet | 36 |
| quality.parquet | 33 |

- Viajes representados: 1552701.
- Celdas espaciales: 1498.
- Combinaciones espaciales verificadas: 4567.
- Discrepancias: 0.
- Reduccion de filas de demanda: 96,10%.
- Fuente de demanda: Gold Delta version 0.
- Fuente espacial: Silver Delta version 1.

## Indicadores

| Indicador | Resultado global |
|---|---:|
| Viajes registrados | 1552701 |
| Movilidad electrica | 62,72% |
| Viajes de miembros | 62,39% |
| Demanda en C3 | 72,68% |
| Movilidad dispersa | 22,93% |
| Demanda vespertina | 28,28% |
| Distancia desconocida | 0,12% |
| Estaciones completas | 67,36% |
| Viajes de 30 minutos o mas | 9,56% |

Los indicadores se recalculan utilizando numeradores
y denominadores correspondientes a los filtros activos.

## Filtros globales

- Fecha inicial y final.
- Zona espacial.
- Segmento de comportamiento.
- Tipo de bicicleta.
- Tipo de cliente.

La auditoria historica de calidad tiene su propio filtro
por mes de procedencia del archivo.

Las recomendaciones de estaciones utilizan un escenario
historico fijo de junio de 2025, identificado en la interfaz.

## Ejecucion rapida

Los archivos de consumo validados se incluyen en data/.

Desde la raiz del repositorio:

~~~bash
mkdir -p artifacts/dashboard

cp docs/evidence/dashboard/data/* artifacts/dashboard/

docker compose -f compose.dashboard.yaml up --build -d
~~~

Abrir http://localhost:8501.

No se requiere ejecutar Spark para utilizar esta
copia historica del dashboard.

## Regeneracion desde el Lakehouse

Con las fases anteriores reproducidas:

~~~bash
docker compose run --rm analytics spark-submit \
  --driver-memory 3g \
  --packages io.delta:delta-spark_2.12:3.3.2 \
  src/dashboard/export_dashboard_data.py

docker compose run --rm analytics spark-submit \
  --driver-memory 3g \
  --packages io.delta:delta-spark_2.12:3.3.2 \
  src/dashboard/export_spatial_data.py

python src/dashboard/export_operations_data.py
~~~

## Pruebas

~~~bash
docker compose -f compose.dashboard.yaml exec -T dashboard \
  python -m unittest test_dashboard -v
~~~

Resultados:

- Pruebas de datos: 14 aprobadas.
- Pruebas de interfaz: 4 aprobadas.
- Pruebas anteriores: 109 aprobadas.
- Total acumulado: 127 pruebas aprobadas.

## Limitaciones

- Datos historicos, no monitoreo en tiempo real.
- No se conocen los inventarios reales de bicicletas.
- Los balances de estaciones son flujos observados.
- Las recomendaciones requieren validacion operativa.
- La distancia corresponde a desplazamiento en linea recta.
- El mapa base requiere acceso a Internet.
- La segmentacion no se reentrena al modificar filtros.
- La fecha de exportacion no equivale a la fecha
  de ocurrencia de los viajes.

## Evidencias

- data/: archivos de consumo y reportes de validacion.
- dashboard_test_results.txt.
- regression_test_results.txt.
- manifest.json: integridad SHA-256.
