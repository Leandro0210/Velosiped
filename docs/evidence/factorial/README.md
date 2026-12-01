# Velosiped — ACM y AFM

## Objetivo

Identificar asociaciones entre características categóricas
de movilidad urbana mediante Análisis de Correspondencias
Múltiples y Análisis Factorial Múltiple.

## Dataset

- Fuente: Divvy, Chicago.
- Periodo: abril a junio de 2025.
- Viajes representados: 1.552.701.
- Perfiles ponderados: 23.252.
- Factor de compresión: aproximadamente 66,78.
- Variables activas: 9.
- Categorías activas: 33.
- Variable suplementaria: segmento de comportamiento.
- Viajes eliminados del análisis principal: 0.

## Metodología

Apache Spark integra las asignaciones de OPTICS y
Bisecting K-Means y agrega combinaciones categóricas.

Las frecuencias se utilizan como pesos factoriales.

El ACM se implementa mediante una matriz indicadora
centrada y ponderada.

El AFM utiliza tres grupos categóricos, normalizados
por la raíz cuadrada de su primer valor propio.

Las implementaciones se contrastan mediante SVD
de residuos estandarizados y un caso expandido.

## Resultados ACM

| Dimensión | Valor propio | Inercia |
|---|---:|---:|
| 1 | 0,195713 | 7,3392% |
| 2 | 0,182676 | 6,8503% |
| 3 | 0,174248 | 6,5343% |
| 4 | 0,149435 | 5,6038% |
| 5 | 0,130285 | 4,8857% |

Las primeras tres dimensiones acumulan 20,7239%
de la inercia.

Se conservan las 24 dimensiones positivas y se
reportan las cinco principales.

### Interpretación

- D1: extensión del desplazamiento.
- D2: modalidad de bicicleta y características del viaje.
- D3: extensión del viaje y registro de estaciones.

Los polos y contribuciones se documentan en
factorial_axis_poles.csv.

## Resultados AFM

### Grupos

| Grupo | Variables | Primer valor propio | Peso métrico |
|---|---:|---:|---:|
| Comportamiento | 4 | 0,412070 | 2,426772 |
| Temporalidad | 3 | 0,406403 | 2,460613 |
| Contexto espacial | 2 | 0,557623 | 1,793326 |

Los primeros valores propios normalizados son uno.

| Dimensión | Valor propio | Inercia |
|---|---:|---:|
| 1 | 1,248231 | 6,7931% |
| 2 | 1,161662 | 6,3220% |
| 3 | 1,091768 | 5,9416% |
| 4 | 0,941337 | 5,1229% |
| 5 | 0,928226 | 5,0516% |

### Interpretación

- D1: contexto espacial y registro de estaciones.
- D2: comportamiento y patrones temporales.
- D3: patrones de movilidad y contexto semanal.

### Coeficientes RV

| Grupos | RV |
|---|---:|
| Comportamiento y temporalidad | 0,010845 |
| Comportamiento y contexto espacial | 0,040041 |
| Temporalidad y contexto espacial | 0,002439 |

Los grupos presentan baja similitud estructural global.
Esto no demuestra independencia estadística completa.

## Comparación ACM y AFM

El ACM destaca principalmente las características
de extensión de los desplazamientos.

El AFM incorpora con mayor protagonismo las
dimensiones espaciales y temporales.

La correlación ponderada entre ACM D1 y AFM D2
es aproximadamente 0,8160.

## Categorías poco frecuentes

Se analizaron cuatro categorías cuya frecuencia
individual es inferior al 1%.

Se excluyeron temporalmente 7.052 viajes en un
experimento diagnóstico independiente.

El análisis principal conserva todos los viajes.

| Indicador | ACM | AFM |
|---|---:|---:|
| Menor correlación absoluta de los tres primeros ejes | 0,998964 | 0,999527 |
| Menor similitud del subespacio de tres dimensiones | 0,999718 | 0,999442 |

Las primeras tres dimensiones son estables bajo
la prueba de sensibilidad realizada.

La distancia desconocida aporta aproximadamente
13,97% de la contribución de ACM D5.

## Asociaciones verificadas

Se contrastaron nueve asociaciones mediante
una lectura independiente de los CSV originales.

| Asociación | Viajes | Lift |
|---|---:|---:|
| Duración >=30 min y distancia >=5 km | 58.480 | 4,3691 |
| Duración <5 min y distancia <1 km | 258.877 | 2,8493 |
| Duración 15-30 min y distancia 3-5 km | 123.489 | 2,5089 |
| Cliente ocasional y duración >=30 min | 96.153 | 1,7233 |
| Bicicleta clásica y duración >=30 min | 90.335 | 1,6333 |
| Duración >=30 min y distancia desconocida | 1.816 | 10,3969 |
| Distancia desconocida y solo estación de origen | 1.828 | 8,5601 |
| Duración <5 min y zona C2 | 27.271 | 2,0282 |
| Bicicleta eléctrica y ninguna estación registrada | 156.455 | 1,5944 |

Discrepancias de conteos: cero.

Los resultados relacionados con información faltante
constituyen señales para investigar la calidad de datos.

## Validación matemática

- ACM frente a SVD: error máximo 1,93e-15.
- AFM frente a SVD: error máximo 2,22e-15.
- Contribuciones ACM: error máximo 4,61e-12.
- Contribuciones AFM: error máximo 1,15e-12.
- Caso expandido: 150 perfiles y 462 filas.
- Validación RV del caso expandido: error máximo 5,88e-15.

## Perfiles suplementarios

Se proyectaron los tres segmentos del modelo bkm_v1:

- B0: movilidad urbana de corta distancia.
- B1: movilidad intermedia con mayor uso eléctrico.
- B2: movilidad extendida con mayor actividad vespertina.

Las proyecciones muestran coherencia descriptiva
con las características de los segmentos anteriores.

No constituyen validación externa independiente.

## Reproducibilidad

- Cuatro notebooks acumulados.
- Doce gráficos factoriales.
- Quince nuevas pruebas automatizadas.
- Cuarenta y nueve pruebas acumuladas aprobadas.
- Evidencias agregadas versionadas.

## Limitaciones

- La discretización reduce resolución de variables continuas.
- El AFM implementado es categórico.
- Los tres primeros ejes explican una fracción limitada
  de la inercia total.
- El signo de los ejes factoriales es arbitrario.
- Las asociaciones no demuestran causalidad.
- Los segmentos describen viajes, no personas individuales.
- Los resultados corresponden al periodo analizado.
