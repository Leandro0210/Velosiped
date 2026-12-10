# Divvy: modelo de negocio y diseño de análisis V2

Investigación inicial (consulta 2026-12-08). No confundir oferta vigente con condiciones 2024–2025.

## Hechos documentados
- Divvy es un sistema público de bicicletas y scooters de Chicago operado por Lyft bajo contrato municipal. Fuente: https://chicago.gov/scooters
- La oferta publicada comprende viaje individual, pase diario, membresía anual Divvy y Lyft Pink All Access; además existen programas para residentes elegibles y empresas. Los productos diferencian minutos incluidos, desbloqueo y cargos por uso eléctrico. Fuente: https://divvybikes.com/pricing
- Bike Angels incentiva movimientos de bicicletas entre estaciones; su existencia orienta un estudio de balance, no demuestra escasez histórica. Fuente: https://divvybikes.com/pricing
- Divvy anunció cambios tarifarios efectivos el 11 de marzo de 2026. No aplicar precios vigentes a viajes de 2024–2025. Fuente: https://divvybikes.com/blog/divvy-updates-2026
- Los viajes publicados son anonimizados y mensuales. La documentación general describe un filtrado previo de viajes operativos y muy cortos; verificar lo que realmente contienen los archivos. Fuente: https://divvybikes.com/system-data
- Archivo oficial: https://divvy-tripdata.s3.amazonaws.com/index.html

## Unidad y alcance
Unidad: viaje publicado, no persona. member/casual son categorías observadas de viaje; no distinguen todos los productos comerciales. Conservar todos los registros en Bronze. El análisis de bicicletas incluirá classic_bike y electric_bike; otras categorías (incluidos posibles scooters) se informarán aparte, no se convertirán a bicicletas. Conservar categorías desconocidas y reconciliar exclusiones. Fechas de inicio locales Chicago; evaluar discrepancias con mes fuente y cambios de hora. Invierno DJF, primavera MAM, verano JJA, otoño SON; no confundir invierno meteorológico que cruza año con agrupación por año calendario. Días laborales operativos = lunes a viernes, no excluye feriados salvo calendario explícito.

## Preguntas, hipótesis y decisiones (no resultados)
| ID | Pregunta / hipótesis a contrastar | Evidencia | Decisión posible |
|---|---|---|---|
| Q1 | ¿Qué grupo explica el crecimiento estacional? | Viajes/día, composición y diferencias interanuales | Calendario de campañas y capacidad |
| Q2 | ¿Miembros muestran picos laborales y ocasionales mayor peso de fin de semana? | Distribuciones internas por hora y tipo de día, normalización por días | Disponibilidad por hora y oferta diferenciada |
| Q3 | ¿Cambia la participación eléctrica por grupo y estación? | Proporción entre tipos de bicicleta conocidos, desagregación temporal | Evaluar oferta y recarga |
| Q4 | ¿Difieren duración y separación origen-destino? | Medianas, P25/P75/P90, proporción >30 y >45 min, cobertura válida | Evaluar diseño de planes, sin imputar ingresos |
| Q5 | ¿Qué zonas y pares origen-destino concentran los viajes? | Cuadrícula estable, estaciones registradas, flujos y cobertura | Pilotos territoriales condicionados a inventario |
| Q6 | ¿Los perfiles de movilidad se mantienen entre años? | Modelo congelado, tamaño, distribución y calidad temporal | Priorización de perfiles reproducibles |

## Contratos KPI preliminares
| KPI | Numerador / denominador | Interpretación y cautela |
|---|---|---|
| Viajes publicados | Conteo de filas reconciliadas | No equivale a usuarios ni demanda no atendida |
| Viajes de bicicleta por día | Viajes de bicicleta iniciados en el periodo / días calendario cubiertos (incluidos ceros) | No comparar meses incompletos; verificar cobertura |
| Participación de miembros | Viajes de bicicleta member / viajes de bicicleta con tipo cliente conocido | Reportar desconocidos y cobertura |
| Participación eléctrica | Viajes electric_bike / viajes classic_bike + electric_bike en el mismo grupo | Uso observado, no preferencia causal ni disponibilidad |
| Actividad por tipo de día | Viajes del grupo y día laboral o fin de semana / cantidad de días de ese tipo | Comparar tasas, no solo conteos |
| Distribución horaria | Viajes en hora / viajes con hora válida del mismo grupo y periodo | Informar cobertura; no motivación |
| Duración mediana | P50 de minutos válidos positivos hasta 1440 | Informar N y excluidos; sensibilidad a outliers |
| Viajes extensos | Viajes válidos >30 o >45 min / viajes con duración regular válida | Umbrales analíticos, no ingresos |
| Distancia mediana | P50 de Haversine entre coordenadas válidas | Separación, no recorrido real |
| Índice estacional | Viajes/día del mes / viajes/día del mismo año y grupo | Base comparable; años completos |
| Cambio interanual | (Tasa periodo 2025 / tasa periodo equivalente 2024 - 1) × 100 | Indefinido si base cero; misma cobertura |
| Calidad | Viajes con bandera / total del ámbito | Informar por regla y unión sin duplicar |

Fuente de KPIs: CSV oficiales, Silver base validada y calendario de cobertura. Publicar periodo, filtros, N, denominador, cobertura y unidades; agregados deben reconciliar con Silver.

## Decisiones y límites
No hay datos persistentes de cliente, ingresos por viaje, inventario histórico completo, motivo del viaje o GPS completo. No medir churn, retención, CLV, conversiones individuales ni rentabilidad real. Las acciones serán hipótesis de intervención con hallazgo, objetivo, KPI, riesgo, datos adicionales y piloto/control. No atribuir causalidad al clima ni afirmar falta de bicicletas a partir de flujo neto. Distinguir evidencia, hipótesis y recomendaciones en dashboard e informe.
