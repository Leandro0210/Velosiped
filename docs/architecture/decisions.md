# Registro de decisiones arquitectonicas

## ADR-01: Apache Spark

Estado: implementado.

Decision: utilizar Spark para procesamiento,
transformacion y agregaciones sobre el dataset completo.

Ventajas:
- Procesamiento mediante DataFrames.
- Compatibilidad con MLlib y Spark SQL.
- Posibilidad de evolucion distribuida.

Limitaciones:
- Sobrecarga en volumenes pequenos.
- Consumo de memoria.
- Necesidad de ajustar particiones.

## ADR-02: Delta Lake y Medallion

Estado: implementado.

Decision: organizar los datos en Bronze, Silver y Gold.

Ventajas:
- Transacciones y versionado.
- Time travel.
- Separacion de datos originales y transformados.
- Compactacion de archivos.

Limitaciones:
- Dependencia de un motor compatible.
- Necesidad de mantenimiento y retencion.

## ADR-03: Segmentacion mixta

Estado: implementado.

Decision: utilizar OPTICS para segmentacion espacial
y Bisecting K-Means para comportamiento.

OPTICS permite explorar densidades variables.

Bisecting K-Means utiliza Spark MLlib sobre
el conjunto completo de viajes.

Las asignaciones se conservan con sus versiones.

## ADR-04: Esquema estrella y SCD tipo 2

Estado: implementado.

Decision: construir fact_viajes y dimensiones
con claves sustitutas.

Motivos:
- Consultas multidimensionales.
- Conservacion de definiciones historicas.
- Reutilizacion de la dimension estacion
  como origen y destino.

## ADR-05: Capa de consumo Parquet

Estado: implementado.

Decision: separar el procesamiento analitico
del servicio interactivo.

El dashboard no inicia Spark por cada consulta.

Ventajas:
- Menor volumen de datos.
- Menor procesamiento por interaccion.
- Demostracion sin recalcular modelos.

Limitacion:
- Requiere regenerar y publicar snapshots
  cuando cambian los datos.

## ADR-06: Kafka y Structured Streaming

Estado: propuesto.

Decision: incorporar un registro de eventos
y procesamiento incremental para datos operativos.

Motivos:
- Desacoplar productores y consumidores.
- Posibilitar relectura de eventos.
- Controlar procesamiento incremental.

Alternativa: ingesta directa con microbatches HTTP.

La alternativa puede ser suficiente para una fuente
GBFS pequena. Kafka se justifica mejor cuando existen
multiples fuentes o mayores volumenes.

## ADR-07: Separacion de granularidades

Estado: propuesto para nuevas fuentes.

Decision: mantener tablas diferentes para viajes,
telemetria GPS y observaciones GBFS.

Motivos:
- Evitar duplicacion de viajes.
- Evitar interpretaciones incorrectas de inventario.
- Mantener contratos de datos independientes.

## ADR-08: Gobierno y seguridad transversal

Estado: parcialmente implementado.

El prototipo incorpora validaciones, manifiestos,
versiones, reglas de calidad y trazabilidad.

Se propone complementar con:
- Catalogo centralizado.
- Control de acceso por roles.
- Auditoria centralizada.
- Gestion de secretos.
- Observabilidad continua.

El gobierno formal se desarrolla en la fase 12.

## ADR-09: Orquestacion

Estado: propuesto.

Decision: utilizar un orquestador como Apache Airflow
para coordinar trabajos batch y sus dependencias.

El prototipo utiliza comandos manuales y Docker Compose.

No existe un DAG productivo desplegado.
