# Escalabilidad y resiliencia de Velosiped

## Evidencia experimental actual

El benchmark de Bisecting K-Means utilizo Spark local,
semilla fija y tres repeticiones por volumen.

| Fraccion del dataset | Tiempo mediano (s) |
|---|---:|
| 10% | 10.645 |
| 25% | 18.798 |
| 50% | 33.202 |
| 75% | 46.867 |
| 100% | 66.383 |

El volumen aumento aproximadamente diez veces
y el tiempo mediano aumento 6.24 veces.

Estos resultados describen el entorno local evaluado.
No demuestran escalabilidad distribuida ni capacidad
real de procesamiento streaming.

## Dimensionamiento hipotetico

Supuestos:

- Un evento cada 30 segundos por bicicleta.
- 500 bytes por evento.
- Emision continua durante 24 horas.
- Retencion de siete dias en Kafka.
- Factor de replicacion de tres.

| Bicicletas | Eventos/s | Eventos/dia | GB/dia | GB replicados en 7 dias |
|---|---:|---:|---:|---:|
| 1000 | 33.33 | 2880000 | 1.44 | 30.24 |
| 10000 | 333.33 | 28800000 | 14.40 | 302.40 |
| 50000 | 1666.67 | 144000000 | 72.00 | 1512.00 |

Se utiliza GB decimal.

Los valores excluyen compresion, metadatos,
indices y sobrecarga de protocolos.

No representan capacidad medida ni costos contratados.

## Estrategias de escalabilidad

### Ingesta

- Particionar Kafka por identificador de vehiculo.
- Incrementar particiones segun la carga.
- Evitar particiones calientes.
- Monitorear el retraso de consumidores.
- Ajustar capacidad mediante pruebas de carga.

### Procesamiento

- Migrar Spark local hacia un cluster distribuido.
- Incrementar ejecutores segun demanda.
- Ajustar memoria y particiones.
- Controlar skew y shuffle.
- Limitar el estado streaming mediante ventanas.
- Mantener checkpoints persistentes.
- Separar entrenamiento y procesamiento operativo.

### Almacenamiento

- Particionar por fechas segun patrones de consulta.
- Evitar particiones de alta cardinalidad.
- Compactar archivos pequenos.
- Aplicar politicas de retencion.
- Mantener copias de seguridad independientes.

### Consumo

- Publicar datos agregados.
- Utilizar cache y snapshots versionados.
- Evitar procesar todos los viajes por interaccion.
- Separar el consumo historico del operativo.
- Escalar replicas del servicio segun concurrencia.

## Puntos unicos de fallo

| Componente | Riesgo | Mitigacion propuesta |
|---|---|---|
| Equipo local | Indisponibilidad | Infraestructura distribuida |
| Disco local | Perdida de datos | Backups y almacenamiento de objetos |
| Divvy | Descarga interrumpida | Reintentos y archivos originales |
| Driver Spark | Procesamiento interrumpido | Reejecucion y checkpoints |
| Publicacion Parquet | Snapshot incompleto | Publicacion atomica y manifiestos |
| Dashboard | Servicio inaccesible | Replicas y balanceador |
| Manifiestos | Perdida de trazabilidad | Copias independientes y hashes |
| Fuente GBFS | Datos desactualizados | Alertas de frescura |
| Kafka | Perdida de disponibilidad | Replicacion y multiples brokers |

## Resiliencia de Kafka propuesta

- Tres brokers distribuidos entre dominios de fallo.
- Factor de replicacion tres.
- min.insync.replicas igual a dos.
- Productores con acks=all.
- Monitoreo de replicas y particiones.
- Dimensionamiento mediante pruebas de carga.

Esta configuracion no garantiza por si sola
disponibilidad ni rendimiento.

## Objetivos operativos propuestos

| Indicador | Objetivo inicial |
|---|---|
| Frescura historica | Actualizacion tras cada lote aprobado |
| Frescura operativa | Menor a 2 minutos |
| Retraso del consumidor | Menor a 60 segundos |
| RTO batch | Menor a 4 horas |
| RTO operativo | Menor a 30 minutos |
| RPO historico | Hasta 24 horas |

Los objetivos requieren validacion experimental
y aprobacion de responsables.

## Recuperacion ante incidentes

1. Detectar y registrar el incidente.
2. Detener publicaciones inconsistentes.
3. Mantener disponible el ultimo snapshot valido.
4. Identificar la ultima version confiable.
5. Recuperar desde Bronze, backups o Kafka.
6. Reprocesar mediante escrituras idempotentes.
7. Reconciliar conteos y medidas.
8. Publicar la nueva version aprobada.
9. Documentar causa raiz y acciones preventivas.

## Pruebas futuras necesarias

- Carga sostenida y rafagas de eventos.
- Caida de brokers.
- Reinicio de consultas streaming.
- Duplicados y eventos fuera de orden.
- Recuperacion desde checkpoints.
- Restauracion de backups.
- Publicacion atomica de snapshots.
- Concurrencia de usuarios.
- Degradacion de la fuente GBFS.

Ninguna de estas pruebas productivas se presenta
como ejecutada en el prototipo actual.
