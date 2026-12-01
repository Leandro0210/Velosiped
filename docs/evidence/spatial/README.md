# Velosiped — Clustering espacial

## Objetivo

Identificar núcleos espaciales de movilidad urbana mediante
K-Means, DBSCAN y OPTICS utilizando datos reales de Divvy.

## Datos

- Ciudad: Chicago.
- Periodo: abril a junio de 2025.
- Viajes representados: 1.552.701.
- Celdas geográficas ocupadas: 1.498.
- Resolución: 0,005 grados.
- Semilla aleatoria: 42.
- Unidad de distancia: kilómetros.

La cantidad de viajes se utiliza para evaluar el impacto
de los clusters, no como peso de entrenamiento.

## Experimentación

| Algoritmo | Experimentos |
|---|---:|
| K-Means | 11 |
| DBSCAN inicial | 9 |
| DBSCAN ampliado | 30 |
| OPTICS | 9 |
| Total | 59 |

## Configuraciones seleccionadas

- K-Means: k=2.
- DBSCAN inicial: epsilon=1,3863 km, minPts=8.
- DBSCAN candidato: epsilon=0,75 km, minPts=8.
- OPTICS: minPts=8, xi=0,05 y min_cluster_size=0,02.

## Comparación general

| Modelo | Clusters | Silhouette | Davies-Bouldin | Ruido en viajes |
|---|---:|---:|---:|---:|
| K-Means | 2 | 0,5356 | 0,6636 | 0% |
| DBSCAN inicial | 2 | 0,3206 | 0,4645 | 0,0091% |
| DBSCAN candidato | 31 | 0,1445 | 0,7866 | 13,9036% |
| OPTICS | 5 | 0,3979 | 0,6689 | 22,9313% |

Las métricas de los modelos de densidad excluyen el ruido.

## Comparación complementaria

Se utilizaron 321 celdas clasificadas por los cuatro modelos.

| Modelo | Silhouette | Davies-Bouldin |
|---|---:|---:|
| K-Means | 0,5291 | 0,7382 |
| DBSCAN inicial | No aplica | No aplica |
| DBSCAN candidato | 0,2168 | 0,6231 |
| OPTICS | 0,4011 | 0,6146 |

DBSCAN inicial presenta solamente un cluster dentro del
subconjunto común, por lo que sus métricas son indefinidas.

## Decisión de negocio

Se recomienda OPTICS para la exploración de núcleos
espaciales de movilidad.

K-Means se conserva como referencia de partición territorial.
DBSCAN permite estudiar la sensibilidad al radio de búsqueda
y la fragmentación de las agrupaciones.

OPTICS identifica cinco agrupaciones y una categoría de ruido.

| Segmento | Viajes |
|---|---:|
| Núcleo de demanda intensiva | 1.128.557 |
| Núcleo secundario de demanda | 62.830 |
| Núcleo de demanda moderada-baja | 3.031 |
| Núcleo de baja actividad A | 1.012 |
| Núcleo de baja actividad B | 1.216 |
| Movilidad dispersa | 356.055 |
| Total | 1.552.701 |

## Evidencia de densidades variables

La distancia núcleo mediana de los clusters de OPTICS
varía aproximadamente entre 0,693 y 0,997 kilómetros.

El cluster de demanda intensiva presenta aproximadamente
4.994 viajes por celda, frente a 24 viajes por celda
en el cluster de menor intensidad media.

La densidad espacial de celdas y la intensidad de viajes
son conceptos distintos.

## Consideraciones metodológicas

- Ningún viaje se elimina por su etiqueta espacial.
- Los clusters no representan barrios administrativos.
- La resolución de la cuadrícula influye en los resultados.
- Silhouette favorece determinadas estructuras geométricas.
- Las métricas deben interpretarse junto con la cobertura.
- La recomendación de OPTICS tiene un propósito exploratorio.
- Los tiempos de entrenamiento dependen del entorno.
- Los patrones observados no demuestran causalidad.

## Evidencias reproducibles

- Notebook ejecutado.
- Resultados completos de los 59 experimentos.
- Gráfico k-distancia.
- Gráfico de alcanzabilidad OPTICS.
- Comparación espacial.
- Análisis de sensibilidad.
- Perfiles de densidad.
- Análisis geométrico.
- Comparación sobre celdas comunes.
- Perfiles de negocio.
- Resultados de pruebas automatizadas.
