# Velosiped — Lakehouse Medallion

## Objetivo

Implementar una arquitectura Medallion con Delta Lake,
garantizando integridad, calidad, trazabilidad,
versionado transaccional y consumo analítico.

## Entorno

- Apache Spark 3.5.5.
- Delta Lake 3.3.2.
- Python 3.11.
- Java 17.
- Docker Compose.
- Spark local[2].
- Memoria del driver: 3 GB.

## Bronze

Tabla: data/lakehouse/bronze/trips_raw

Granularidad: un registro original por fila.

- Tres CSV verificados mediante SHA-256.
- 1.552.701 registros conservados.
- 13 campos originales y cuatro metadatos.
- Tres particiones mensuales.
- Cero identificadores duplicados.
- Cero discrepancias respecto a los CSV.
- Seis archivos activos.
- 78.740.582 bytes activos.
- Versión Delta 0.

Los archivos CSV originales se conservan por separado.

## Silver

Tabla: data/lakehouse/silver/trips_clean

Granularidad: un viaje por fila.

- 1.552.701 viajes conservados.
- Cero viajes descartados.
- Diez reglas de calidad.
- Fechas y coordenadas tipadas.
- Modelos bkm_v1 y optics_v1.
- 23.252 perfiles factoriales reconciliados.
- Cero discrepancias factoriales.
- Cero discrepancias en los registros almacenados.

### Reglas de calidad

| Regla | Incidencia | Viajes afectados |
|---|---|---:|
| DQ01 | Identificador inválido | 0 |
| DQ02 | Fecha inválida | 0 |
| DQ03 | Duración no positiva | 0 |
| DQ04 | Duración superior a 24 horas | 1846 |
| DQ05 | Estación de origen faltante | 325460 |
| DQ06 | Estación de destino faltante | 337843 |
| DQ07 | Coordenadas de origen inválidas | 0 |
| DQ08 | Coordenadas de destino inválidas | 1828 |
| DQ09 | Segmentación inválida | 0 |
| DQ10 | Categorías desconocidas | 0 |

506.884 viajes presentan al menos una incidencia.

Las incidencias pueden solaparse.

Se conservan los registros incompletos y las duraciones
atípicas. La distancia observada desconocida permanece
nula y no se sustituye por valores imputados.

## Gold

| Tabla | Filas | Archivos activos |
|---|---:|---:|
| demand_by_segment | 60570 | 4 |
| demand_by_station | 8103 | 4 |
| business_kpis | 36 | 3 |
| data_quality | 33 | 1 |

Total: 68.742 filas agregadas.

### Granularidades

- Segmentos: fecha, hora, zona, comportamiento,
  cliente, bicicleta y versiones de modelos.
- Estaciones: mes, identificador y rol.
- Indicadores: periodo e identificador del KPI.
- Calidad: mes e identificador de regla.

Cada viaje aporta un evento de origen y uno de destino.

Total de eventos de estación: 3.105.402.

Se conservan los eventos sin estación registrada.
No se fusionan identificadores por coincidencia de nombres.

### Validaciones

- Nueve KPIs globales reconciliados.
- Veintisiete KPIs mensuales reconciliados.
- Cero discrepancias de indicadores.
- Cero discrepancias de calidad.
- Matriz integrada de segmentos reconciliada.

Los porcentajes se recalculan utilizando sus
numeradores y denominadores.

## Compactación

| Indicador | Antes | Después |
|---|---:|---:|
| Versión Delta | 0 | 1 |
| Archivos activos | 48 | 3 |
| Bytes activos | 109207539 | 98300133 |
| Viajes | 1552701 | 1552701 |

- Reducción de archivos activos: 93,75%.
- Tres particiones optimizadas.
- Tiempo de OPTIMIZE: 99,29 segundos.
- Filas comparadas: 1.552.701.
- Filas diferentes: 0.

La compactación no modifica el contenido lógico.

No se ejecutó VACUUM.

Los archivos históricos permanecen disponibles.

No se ha medido una mejora de rendimiento de consultas
atribuible a la compactación.

## Time Travel

| Versión | Meses | Filas KPI | Viajes |
|---|---:|---:|---:|
| 0 | 1 | 9 | 371341 |
| 1 | 3 | 27 | 1552701 |

La versión 0 contiene abril.
La versión 1 incorpora mayo y junio mediante Append.

Ambas versiones fueron consultadas mediante Python
y SQL VERSION AS OF.

No se modificó Gold ni se introdujeron datos ficticios.

## Evidencias transaccionales

El directorio transactions contiene nueve registros
originales de Delta Lake y un manifiesto SHA-256.

Estas evidencias no sustituyen las tablas Delta completas.

## Reproducibilidad

Con las fases anteriores reproducidas y un espacio
Lakehouse limpio, ejecutar en este orden:

1. build_bronze.py
2. build_silver.py
3. build_gold.py
4. compact_silver.py
5. demonstrate_time_travel.py

Desde la raíz del repositorio:

~~~bash
for script in build_bronze build_silver build_gold compact_silver demonstrate_time_travel
do
    docker compose run --rm analytics spark-submit \
      --driver-memory 3g \
      --packages io.delta:delta-spark_2.12:3.3.2 \
      src/lakehouse/${script}.py || exit 1
done
~~~

Gold referencia la versión inicial de Silver.

No reconstruir Silver sobre la tabla compactada
si se desea conservar el reporte original.

El notebook consolida las evidencias generadas.

## Pruebas

- 18 pruebas nuevas del Lakehouse.
- 79 pruebas acumuladas aprobadas.
- Seis notebooks acumulados.
- Ocho gráficos nuevos.
- 52 gráficos acumulados.

## Limitaciones

- Procesamiento histórico batch.
- Ejecución local, no clúster multinodo.
- GPS en tiempo real como arquitectura propuesta.
- Disponibilidad histórica sujeta a retención Delta.
- No se conocen las trayectorias reales.
- Las evidencias no incluyen todo el dataset.
