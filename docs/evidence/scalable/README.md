# Velosiped — Clustering escalable

## Objetivo

Identificar patrones de comportamiento de movilidad urbana
mediante Bisecting K-Means de Apache Spark MLlib.

## Dataset

- Fuente: Divvy, Chicago.
- Periodo: abril a junio de 2025.
- Viajes procesados: 1.552.701.
- Características por viaje: 12.
- Viajes eliminados: 0.
- Semilla: 42.

## Entorno experimental

- Apache Spark 3.5.5.
- Python 3.11.
- Java 17.
- Spark local[2].
- Heap JVM: 3 GiB.
- Particiones de entrenamiento: 16.
- Persistencia explícita: DISK_ONLY.

## Ingeniería de características

- Duración y distancia geográfica transformadas con log1p.
- Imputación mediante medianas.
- Limitación de extremos mediante percentiles 99 aproximados.
- Codificación cíclica de hora y día de la semana.
- Estandarización de ocho características continuas.
- Cuatro características binarias.

Las transformaciones no modifican los datos originales.

## Comparación de modelos

| K | Silhouette | Davies-Bouldin | Entrenamiento (s) |
|---:|---:|---:|---:|
| 2 | 0,2103 | 2,5436 | 92,33 |
| 3 | 0,1638 | 2,4265 | 119,64 |
| 4 | 0,1589 | 2,6563 | 135,24 |
| 5 | 0,1346 | 2,4428 | 183,54 |
| 6 | 0,1311 | 2,5272 | 209,32 |
| 7 | 0,1505 | 2,3861 | 291,89 |
| 8 | 0,1548 | 2,2280 | 268,46 |

Silhouette utiliza distancia euclidiana cuadrática.
Davies-Bouldin utiliza distancia euclidiana.

## Selección del modelo

Se seleccionó K=3 como compromiso entre calidad
estadística, granularidad y complejidad gerencial.

K=2 maximiza Silhouette y K=8 minimiza Davies-Bouldin.

Dentro del rango gerencial propuesto de tres a cinco
segmentos, K=3 obtiene las mejores dos métricas.

## Segmentos de comportamiento

Modelo: bkm_v1.

| Código | Segmento | Viajes |
|---|---|---:|
| B0 | Movilidad urbana de corta distancia | 761.710 |
| B1 | Movilidad intermedia con mayor uso eléctrico | 373.229 |
| B2 | Movilidad extendida con mayor actividad vespertina | 417.762 |
| Total | | 1.552.701 |

## Escalabilidad

Se realizaron tres mediciones por cada volumen,
utilizando subconjuntos anidados y reproducibles.

| Dataset | Viajes | Tiempo mediano (s) |
|---|---:|---:|
| 10% | 155.123 | 10,65 |
| 25% | 388.519 | 18,80 |
| 50% | 776.614 | 33,20 |
| 75% | 1.164.540 | 46,87 |
| 100% | 1.552.701 | 66,38 |

- Mediciones completadas: 15.
- Crecimiento del volumen: 10,0095 veces.
- Crecimiento temporal: 6,2361 veces.
- Pendiente empírica log-log: 0,7832.
- Rendimiento al 100%: aproximadamente 23.390 viajes/s.

El crecimiento observado fue sublineal dentro
del rango experimental.

## Validación independiente

Se compararon ambas métricas con Scikit-learn
sobre una muestra reproducible de 2.000 vectores.

- Error absoluto Davies-Bouldin: 4,44e-16.
- Error absoluto Silhouette: 1,11e-16.
- Discrepancias de asignación: 0.
- Identificadores únicos asignados: 1.552.701.
- Etiquetas nulas: 0.
- Pruebas acumuladas aprobadas: 34.

## Versionado

El archivo bkm_v1.tar.gz conserva el modelo operativo
y el escalador utilizados en los experimentos originales.

model_sha256.txt registra su huella de integridad.

Un entrenamiento posterior que produzca un modelo diferente
deberá recibir una nueva versión antes de utilizarse
para actualizar las dimensiones históricas.

## Limitaciones metodológicas

- Los segmentos representan viajes, no personas.
- Silhouette indica solapamiento entre los perfiles.
- Haversine no representa la longitud real de la ruta.
- El uso observado no demuestra preferencias personales.
- La escalabilidad medida corresponde a una sola máquina.
- La pendiente empírica no es una complejidad formal.
- Las acciones de negocio requieren validación operativa.

## Evidencias

- Notebook ejecutado y exportación HTML.
- Siete configuraciones de clustering.
- Quince mediciones de escalabilidad.
- Siete gráficos.
- Perfiles de comportamiento.
- Validación independiente de métricas.
- Modelo operativo versionado.
- Resultados de pruebas automatizadas.
