# Velosiped — Modelo dimensional y SCD tipo 2

## Objetivo

Implementar un modelo dimensional mediante esquema
estrella, claves sustitutas, dimensiones de rol
y preservacion de reportes historicos.

## Fuente

- Divvy, Chicago.
- Archivos de abril, mayo y junio de 2025.
- Silver Delta version 1.
- Gold de referencia: version 0.
- 1.552.701 viajes.

## Modelo dimensional

| Tabla | Granularidad | Filas finales |
|---|---|---:|
| dim_estacion | Identificador de estacion | 2911 |
| dim_tiempo | Fecha y hora | 2208 |
| dim_usuario | Tipo de cliente | 2 |
| dim_segmento | Version de segmento | 10 |
| fact_viajes | Viaje individual | 1552701 |

Total de registros dimensionales: 5131.

## Claves sustitutas

- Estaciones: claves enteras asignadas deterministicamente.
- Tiempo: claves enteras con preservacion del calendario inicial.
- Usuarios: claves por tipo de cliente.
- Segmentos: claves por version de definicion.
- Viajes: xxhash64 determinista sobre ride_id.

La unicidad de las claves de viaje fue comprobada
sobre todo el dataset.

Las cargas futuras deben comprobar posibles colisiones
y preservar las claves previamente asignadas.

## Dimensiones de rol

dim_estacion se utiliza como origen y destino.

dim_segmento se utiliza como segmento espacial
y segmento de comportamiento.

Se validaron seis claves foraneas.

## Estaciones desconocidas

- Identificadores conocidos: 2910.
- Clave de estacion desconocida: 0.
- Eventos de origen: 1552701.
- Eventos de destino: 1552701.
- Origenes desconocidos: 325460.
- Destinos desconocidos: 337843.
- Total de eventos: 3105402.

No se fusionan estaciones solamente por compartir nombre.

## Cobertura temporal

La cobertura real de inicio abarca desde
el 31 de marzo hasta el 30 de junio de 2025.

Se preservaron 262 viajes cuyo mes de inicio
difiere del mes del archivo original.

| Mes | Procedencia | Inicio real |
|---|---:|---:|
| Marzo | 0 | 11 |
| Abril | 371341 | 371376 |
| Mayo | 502456 | 502615 |
| Junio | 678904 | 678699 |
| Total | 1552701 | 1552701 |

El calendario incluye 92 dias y 2208 horas.

## Integridad referencial

- Viajes conservados: 1552701.
- Claves sustitutas unicas: 1552701.
- Claves foraneas nulas: 0.
- Violaciones de claves foraneas: 0.
- Discrepancias de almacenamiento: 0.
- Discrepancias en los atributos comparados con Silver: 0.

Las relaciones son verificadas por el proceso ETL.

## SCD tipo 2

Se recalculo el perfil estadistico del segmento B1.

- Viajes: 373229.
- Viajes electricos: 267307.
- Participacion electrica: 71,62%.
- Duracion promedio: 17,04 minutos.
- Distancia promedio en linea recta: 2,99 km.

Se publico una nueva definicion descriptiva mediante MERGE.

| SK | Segmento | Version | Desde | Hasta | Actual |
|---:|---|---:|---|---|---|
| 8 | B1 | 1 | 2025-03-31 | 2025-07-01 | No |
| 10 | B1 | 2 | 2025-07-01 | NULL | Si |

La vigencia inicial es inclusiva y la final exclusiva.

La fecha efectiva es experimental y retrospectiva.
No representa la fecha real de entrenamiento del modelo.

No se reentreno Bisecting K-Means ni se modificaron
las asignaciones originales.

## Preservacion historica

La consulta SQL anterior y posterior al MERGE
produjo 48 filas agregadas identicas.

- Viajes historicos conservados: 1552701.
- Viajes historicos B1 conservados: 373229.
- Diferencias entre reportes: 0.
- Casos de vigencia aprobados: 3 de 3.
- Intervalos superpuestos: 0.
- Version Delta de fact_viajes: 0 antes y despues.
- Filas actualizadas mediante MERGE: 1.
- Filas insertadas mediante MERGE: 1.

SHA-256 de ambos reportes:

cc541532c345c094b95f0b2ddc6c7a51942db48217020ed1b2a70c790ed5c4b7

Los casos sinteticos de prueba no fueron almacenados
en la tabla de hechos.

## Reconciliacion con Gold

| Tabla | Filas | Discrepancias |
|---|---:|---:|
| demand_by_segment | 60570 | 0 |
| demand_by_station | 8103 | 0 |
| business_kpis | 36 | 0 |
| data_quality | 33 | 0 |
| Total | 68742 | 0 |

Se validaron nueve KPIs globales y veintisiete mensuales.

Las medidas de estacion provienen del esquema estrella.
Los metadatos historicos de nombres se validaron
por separado contra Silver version 1.

La reconciliacion reutiliza las reglas de agregacion
de Gold y comprueba consistencia entre representaciones.

## Evidencias

- dimensions_report.json
- facts_report.json
- scd_report.json
- gold_reconciliation_report.json
- scd_history_before.csv
- scd_history_after.csv
- warehouse_business_kpis.csv
- warehouse_data_quality.csv
- warehouse_dimension_inventory.csv
- 07_dimensional_model.executed.ipynb
- 07_dimensional_model.executed.html
- figures/
- transactions/
- test_results.txt

Se preservaron ocho registros transaccionales Delta
con sus hashes SHA-256.

## Reproduccion

Con las fases anteriores reproducidas y un esquema
estrella limpio, ejecutar desde la raiz del repositorio:

~~~bash
for script in build_dimensions build_facts demonstrate_scd2 reconcile_gold
do
    docker compose run --rm analytics spark-submit \
      --driver-memory 3g \
      --packages io.delta:delta-spark_2.12:3.3.2 \
      src/warehouse/${script}.py || exit 1
done
~~~

Generar y ejecutar el notebook:

~~~bash
docker compose run --rm analytics \
  python src/warehouse/build_warehouse_notebook.py

docker compose run --rm analytics jupyter nbconvert \
  --to notebook \
  --execute notebooks/07_dimensional_model.ipynb \
  --output 07_dimensional_model.executed.ipynb \
  --output-dir artifacts/warehouse \
  --ExecutePreprocessor.timeout=600

docker compose run --rm analytics jupyter nbconvert \
  --to html \
  artifacts/warehouse/07_dimensional_model.executed.ipynb \
  --output-dir artifacts/warehouse
~~~

No reconstruir las dimensiones iniciales directamente
sobre una dimension SCD ya evolucionada.

Las versiones fisicas Delta de una reproduccion limpia
pueden diferir de las obtenidas durante el desarrollo.

## Pruebas

- 18 nuevas pruebas aprobadas.
- 97 pruebas acumuladas aprobadas.
- Siete notebooks acumulados.
- Siete graficos nuevos.
- 59 graficos acumulados.

## Limitaciones

- No existen identificadores personales de usuarios.
- No se conocen las trayectorias reales.
- La distancia es en linea recta.
- La evolucion SCD es descriptiva y experimental.
- No se realizo un nuevo entrenamiento de clustering.
- Las futuras cargas incrementales requieren ampliar
  el calendario y preservar las claves existentes.
- El procesamiento es local y batch.
- Las evidencias no sustituyen las tablas Delta completas.
- La reproduccion integral desde cero queda pendiente.
