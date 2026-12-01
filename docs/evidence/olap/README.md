# Velosiped — Analisis multidimensional OLAP

## Objetivo

Implementar operaciones OLAP sobre el esquema estrella
para identificar periodos, zonas, perfiles de movilidad
y estaciones candidatas para evaluar la redistribucion
de bicicletas.

## Fuente de datos

- Divvy, Chicago.
- Archivos de abril, mayo y junio de 2025.
- 1.552.701 viajes originales.
- Zona horaria: America/Chicago.
- Eje temporal: fecha real de inicio del viaje.

## Versiones Delta utilizadas

| Tabla | Version |
|---|---:|
| dim_estacion | 0 |
| dim_tiempo | 1 |
| dim_usuario | 0 |
| dim_segmento | 2 |
| fact_viajes | 0 |

La dimension de segmentos incluye el historial SCD tipo 2.

Las consultas conservan las relaciones historicas
mediante claves sustitutas.

## Secuencia de preguntas de negocio

1. Que mes concentra la mayor demanda observada?
2. Que dias y horas concentran la demanda de ese mes?
3. Como se distribuye la demanda en la zona C3?
4. Que combinaciones multidimensionales deben priorizarse?
5. Que estaciones son candidatas para un piloto operativo?

## Consultas implementadas

| Consulta | Operacion | Filas |
|---|---|---:|
| 01_rollup.sql | Roll-up | 8 |
| 02_drilldown.sql | Drill-down | 751 |
| 03_hourly_demand.sql | Demanda horaria | 24 |
| 04_slice.sql | Slice | 30 |
| 05_dice.sql | Dice | 24 |
| 06_dice_stations.sql | Estaciones Dice | 651 |
| 07_station_temporal_balance.sql | Balance temporal | 1151 |
| Total | | 2639 |

Las consultas se encuentran en sql/olap/.

## Roll-up

Jerarquia temporal: anio, trimestre y mes.

| Mes de inicio | Viajes |
|---|---:|
| Marzo | 11 |
| Abril | 371376 |
| Mayo | 502615 |
| Junio | 678699 |
| Total | 1552701 |

Marzo tiene cobertura parcial.

El crecimiento observado entre abril y junio
es aproximadamente 82,75%.

No representa una tendencia anual.

## Drill-down

Se analizaron 30 dias y 720 combinaciones dia-hora
correspondientes a junio de 2025.

- Mes seleccionado: junio.
- Viajes: 678699.
- Dia de mayor demanda: 28 de junio.
- Viajes del dia maximo: 31913.
- Hora de mayor demanda acumulada: 17:00.
- Viajes acumulados a las 17:00: 69573.
- Viajes entre las 16:00 y 18:59: 187406.

El maximo diario corresponde a un sabado.

El escenario Dice se enfoca en lunes a viernes
y representa una pregunta operativa diferente.

## Slice

Se selecciono la zona espacial C3 durante junio.

- Viajes: 502105.
- Participacion en junio: 73,98%.
- Combinaciones agregadas: 30.

La zona concentra el mayor volumen de demanda observada.

## Dice

Filtros simultaneos:

- Mes real de inicio: junio de 2025.
- Zona: C3.
- Segmentos de comportamiento: B0 y B2.
- Horas: 16, 17 y 18.
- Tipo de dia: lunes a viernes.
- Bicicletas: clasicas y electricas.

Resultados:

- Viajes seleccionados: 91985.
- Participacion dentro de C3: 18,32%.
- Participacion dentro de junio: 13,55%.
- Combinaciones observadas: 24.

Las cuatro combinaciones de mayor volumen corresponden
a miembros que utilizaron bicicletas electricas.

La combinacion B2, bicicleta electrica, miembro
y hora 17:00 registra 7026 viajes.

## Estaciones del subconjunto Dice

- Viajes: 91985.
- Eventos de origen: 91985.
- Eventos de destino: 91985.
- Eventos totales: 183970.
- Estaciones conocidas: 650.
- Filas incluyendo estacion desconocida: 651.
- Origenes desconocidos: 16091.
- Salidas con estacion conocida: 75894.

Se seleccionaron diez estaciones candidatas
segun su volumen observado de salidas.

Las llegadas corresponden a los viajes seleccionados,
independientemente de su momento de finalizacion.

## Balance temporal de la red

El balance temporal utiliza las marcas de tiempo
reales de inicio y finalizacion.

Periodo: junio, lunes a viernes, 16:00 a 18:59.

- Salidas: 140906.
- Llegadas: 138475.
- Eventos totales: 279381.
- Balance de eventos: -2431.
- Estaciones conocidas: 1150.
- Filas incluyendo estacion desconocida: 1151.

Balance = llegadas - salidas.

No representa directamente inventario disponible.

## Recomendaciones operativas

1. Evaluar la disponibilidad de bicicletas electricas
   antes del pico vespertino.

2. Revisar las estaciones con alta demanda
   y flujo neto negativo.

3. Revisar estaciones con flujo neto positivo
   como posibles candidatas para recogida.

4. Contrastar las recomendaciones con inventario,
   capacidad, carga y costos operativos.

5. Ejecutar un piloto controlado y medir disponibilidad,
   tiempo sin bicicletas y costos de redistribucion.

No se proponen cantidades especificas de bicicletas
ni rutas optimizadas sin informacion adicional.

## Validacion independiente

Las primeras cinco consultas fueron contrastadas
mediante Pandas sobre Gold version 0.

- Filas Gold de referencia: 60570.
- Filas OLAP verificadas: 837.
- Discrepancias en conteos: 0.
- Tolerancia absoluta de medias: 0.000001.
- Error maximo observado: 1.1126190457844132e-07.

Las consultas de estaciones fueron contrastadas
contra Silver version 1.

- Filas Dice verificadas: 651.
- Filas de balance temporal verificadas: 1151.
- Total de filas de estaciones: 1802.
- Discrepancias: 0.

Total de filas reconciliadas: 2639.

Ninguna tabla Delta fue modificada.

## Evidencias

- olap_report.json
- olap_independent_validation.json
- station_analysis_report.json
- olap_business_summary.csv
- all_olap_query_executions.csv
- station_priority_candidates.csv
- station_top_net_outflow.csv
- station_top_net_inflow.csv
- 08_olap_analysis.executed.ipynb
- 08_olap_analysis.executed.html
- figures/
- test_results.txt
- manifest.json

## Reproduccion

Con las fases anteriores reproducidas y validadas,
ejecutar desde la raiz del repositorio:

~~~bash
for script in run_olap validate_olap_gold analyze_stations
do
    docker compose run --rm analytics spark-submit \
      --driver-memory 3g \
      --packages io.delta:delta-spark_2.12:3.3.2 \
      src/olap/${script}.py || exit 1
done
~~~

Generar y ejecutar el notebook:

~~~bash
docker compose run --rm analytics \
  python src/olap/build_olap_notebook.py

docker compose run --rm analytics jupyter nbconvert \
  --to notebook \
  --execute notebooks/08_olap_analysis.ipynb \
  --output 08_olap_analysis.executed.ipynb \
  --output-dir artifacts/olap \
  --ExecutePreprocessor.timeout=600

docker compose run --rm analytics jupyter nbconvert \
  --to html \
  artifacts/olap/08_olap_analysis.executed.ipynb \
  --output-dir artifacts/olap
~~~

## Pruebas automatizadas

- Nuevas pruebas: 12 de 12 aprobadas.
- Pruebas acumuladas: 109 de 109 aprobadas.
- Ocho notebooks acumulados.
- Ocho visualizaciones nuevas.
- 67 visualizaciones acumuladas.

## Limitaciones

- Cobertura temporal de tres archivos mensuales.
- Fronteras temporales parcialmente observadas.
- No se conoce el inventario historico de estaciones.
- No se conocen las capacidades ni los costos operativos.
- Existen estaciones desconocidas.
- Los nombres de estaciones pueden repetirse.
- Laboral significa lunes a viernes sin excluir festivos.
- Los viajes realizados no miden demanda insatisfecha.
- No se demuestra escasez de bicicletas.
- No se ha verificado un beneficio economico real.
- No se ha implementado optimizacion de rutas.
- El procesamiento fue realizado localmente con Spark.
