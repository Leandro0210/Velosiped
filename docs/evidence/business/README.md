# Velosiped — Inteligencia de negocio

## Objetivo

Convertir los resultados de OPTICS, Bisecting K-Means,
ACM y AFM en recomendaciones gerenciales cuantificadas,
priorizadas y reproducibles.

## Dataset

- Fuente: Divvy, Chicago.
- Periodo: abril a junio de 2025.
- Viajes representados: 1.552.701.
- Perfiles ponderados: 23.252.
- Segmentos espaciales: 6.
- Segmentos de comportamiento: 3.
- Combinaciones posibles: 18.
- Combinaciones observadas: 16.

## Integración de segmentos

| Zona | B0 | B1 | B2 |
|---|---:|---:|---:|
| C0 | 864 | 0 | 148 |
| C1 | 851 | 111 | 254 |
| C2 | 57.856 | 0 | 4.974 |
| C3 | 577.037 | 188.857 | 362.663 |
| C4 | 1.034 | 1.857 | 140 |
| Movilidad dispersa | 124.068 | 182.404 | 49.583 |
| Total | 761.710 | 373.229 | 417.762 |

C3 concentra el mayor volumen de viajes.

C2 presenta una participación de B0 superior al 92%.

C4 y la movilidad dispersa presentan un predominio
relativo del segmento B1.

Las combinaciones no observadas no se consideran
imposibles en periodos futuros.

## Priorización multicriterio

Pesos del esquema original:

- Alcance: 40%.
- Urgencia: 30%.
- Factibilidad: 20%.
- Riesgo inverso: 10%.

El alcance se normaliza dentro de cada dominio.

Las valoraciones de urgencia, factibilidad y riesgo
son supuestos metodológicos del proyecto.

### Prioridades operativas

| Orden | Código | Estrategia | Viajes objetivo | Puntuación |
|---:|---|---|---:|---:|
| 1 | R01 | Disponibilidad y redistribución | 327.461 | 88,79 |
| 2 | R02 | Disponibilidad eléctrica | 267.307 | 72,03 |
| 3 | R04 | Cobertura territorial | 356.055 | 70,00 |
| 4 | R03 | Promociones comerciales | 96.153 | 50,80 |

R01 mantiene el primer lugar en los cuatro esquemas
de ponderación evaluados.

### Gobierno de datos

R05 estudia 1.828 viajes con distancia desconocida.

Obtiene 94 puntos dentro de su dominio independiente.

Su puntuación no es directamente comparable con
las prioridades operativas.

## Escenarios hipotéticos de impacto

| Estrategia | Conservador | Base | Optimista |
|---|---:|---:|---:|
| R01 | 3.275 | 9.824 | 16.373 |
| R02 | 2.673 | 8.019 | 13.365 |
| R03 | 962 | 2.885 | 4.808 |
| R04 | 3.561 | 10.682 | 17.803 |
| R05 | 183 | 457 | 914 |

Las estrategias operativas utilizan tasas supuestas
del 1%, 3% y 5%.

La estrategia de calidad utiliza tasas supuestas
del 10%, 25% y 50%.

Los valores representan viajes o registros equivalentes
potencialmente beneficiados, no beneficios realizados.

## Solapamiento

- Suma de poblaciones objetivo: 1.048.804.
- Viajes únicos incluidos: 839.072.
- Cobertura histórica: 54,0395%.
- Exceso de conteo por solapamiento: 209.732.

R02 y R04 comparten 129.724 viajes.

No se deben sumar los impactos de las recomendaciones
como si fueran independientes.

## Plan de acción

### R01 — Redistribución

Evaluar redistribución preventiva en C3 antes del
horario vespertino.

El 78,26% de la población objetivo corresponde
a días laborales.

Riesgo: deteriorar la disponibilidad de zonas donantes.

### R02 — Flota eléctrica

Evaluar disponibilidad eléctrica y recarga.

C3 y movilidad dispersa concentran conjuntamente
aproximadamente el 99,45% de la población objetivo.

Riesgo: incrementar costos de mantenimiento y recarga.

### R04 — Cobertura

Investigar celdas con demanda dispersa.

El segmento B1 representa el 51,23% de esta población.

Riesgo: invertir en capacidad con utilización insuficiente.

### R03 — Promociones

Evaluar promociones para clientes ocasionales
con viajes de 30 minutos o más.

El 74,63% corresponde al segmento B2.

Riesgo: reducir el margen mediante descuentos
que no generen demanda incremental.

### R05 — Calidad de datos

Investigar los registros con distancia desconocida.

El 81,84% corresponde al segmento B2.

| Mes | Viajes | Distancia desconocida |
|---|---:|---:|
| Abril | 371.341 | 289 |
| Mayo | 502.456 | 551 |
| Junio | 678.904 | 988 |

La tasa de junio es aproximadamente 1,87 veces
la tasa de abril.

Este patrón constituye una señal de calidad
y no permite determinar su causa.

Los responsables funcionales, criterios de éxito,
controles de riesgo y datos adicionales necesarios
se documentan en business_action_plan.csv.

## Indicadores gerenciales

| KPI | Numerador | Valor |
|---|---:|---:|
| Viajes registrados | 1.552.701 | 1.552.701 |
| Participación eléctrica | 973.858 | 62,7203% |
| Participación de miembros | 968.755 | 62,3916% |
| Demanda en C3 | 1.128.557 | 72,6835% |
| Movilidad dispersa | 356.055 | 22,9313% |
| Demanda vespertina | 439.115 | 28,2807% |
| Distancia desconocida | 1.828 | 0,1177% |
| Ambas estaciones registradas | 1.045.853 | 67,3570% |
| Duración de 30 minutos o más | 148.363 | 9,5552% |

Los indicadores conservan sus numeradores,
denominadores, fórmulas, fuentes y periodos.

Estos resultados servirán como referencia para
validar Gold, OLAP y el dashboard gerencial.

## Reproducibilidad

El módulo utiliza factorial_profiles.csv,
versionado en docs/evidence/factorial/.

La fuente se verifica mediante SHA-256.

No requiere descargar nuevamente los archivos
originales ni volver a entrenar los modelos.

- Cinco notebooks acumulados.
- Ocho gráficos de inteligencia de negocio.
- Doce nuevas pruebas automatizadas.
- Sesenta y una pruebas acumuladas aprobadas.

## Limitaciones

- Se analizan viajes completados, no demanda insatisfecha.
- No se dispone de inventarios ni telemetría de baterías.
- No se dispone de ingresos ni costos operativos.
- Las prioridades incluyen supuestos gerenciales.
- Los escenarios de mejora son hipotéticos.
- No se han ejecutado pilotos operativos reales.
- No se han demostrado beneficios económicos.
- Los segmentos representan viajes, no personas.
- Las asociaciones no establecen causalidad.
