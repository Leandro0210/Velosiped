# Hallazgos para defensa empresarial (2024–2025)

Fuente: business_report.json, behavior_report.json, spatial_selection.json, enrichment_report.json, presentation_evidence.json, factorial_report.json y dashboard v3 verificados. Unidad: viaje de bicicleta. 

| Hallazgo | Evidencia | Decisión propuesta |
|---|---|---|
| Segmentos comerciales distintos | 2025: 3.553.481 viajes member y 1.999.460 casual; member 63,99% | Diferenciar estrategia comercial, no confundir viajes con clientes únicos |
| Ritmo semanal opuesto | Member 10.425/día entre semana vs 8.005 fin de semana (-23,2%); casual 4.803 vs 7.173 (+49,4%) | Priorizar disponibilidad member entre semana; piloto oferta ocasional fin de semana |
| Picos recurrentes | Member miércoles 17h en 2024 y martes 17h en 2025; casual sábado 15h en ambos | Pilotos de disponibilidad antes de picos; no atribuir automáticamente viajes a trabajo/ocio |
| Duración distinta, separación similar | 2025 media 11,95 vs 19,13 min; mediana separación 1,62 vs 1,61 km; >45 min 1,45% vs 7,77% | Evaluar producto y duración, sin inferir distancia recorrida o propósito |
| Electrificación | Total eléctrico 52,14% -> 64,92%; 2025 member 64,11%, casual 66,36% | Piloto disponibilidad/recarga con datos flota y costos |
| Estacionalidad | 2025 verano 24.267/día vs invierno completo 5.211/día (4,66x); primavera -11,60% interanual, otoño +5,48% | Mantenimiento anticipado; comparar períodos equivalentes, no extrapolar junio |
| Patrones conductuales | B0 55,48% y B1 44,52% clasificados 2025; 6,54 vs 24,46 min, 1,06 vs 3,63 km; miembro 68,20% vs 58,86% | Pilotos según comportamiento observado, ambos tipos comerciales aparecen en ambos perfiles |
| Territorio | Zona 2 concentra 60,31% viajes 2025, zona 1 4,45%, zona 0 35,18%, nuevas celdas 0,055%; zona 1 ~78,86% B0 entre clasificados | Evaluar operación diferenciada, sin etiquetar zonas como barrios oficiales ni inferir necesidad no atendida |
| Gobernanza | cobertura ambas estaciones 72,79% -> 66,51%; IDs cambian | Catálogo validado y seguimiento de cobertura antes de comparar estaciones |

Modelo BKM: muestras disjuntas 2024, 57.173 train y 14.348 validación, k2 silhouette .26677 (cuadrática), cobertura global 99,875%; no precisión predictiva. El tipo comercial no fue predictor. ACM primeros tres ejes 25,84% de inercia: D1 vehículo/cobertura estaciones, D2 duración/separación, D3 intermedios frente a extremos. AFM primeros tres 23,68%; D1 espacial 64,48%, D2 conductual 53,32% y temporal 45,40%, D3 conductual 52,40%. Interpretaciones parciales, no causalidad ni equivalencia entre métodos. 

Narrativa recomendada: negocio Divvy y preguntas -> dos años para controlar estacionalidad -> quién/cuándo/cómo/dónde -> perfiles B0/B1 y asociaciones -> estrategias y criterios de piloto -> arquitectura técnica, calidad y cierre. Mayoría del tiempo en comportamiento y decisiones, no navegación exhaustiva del dashboard. No inventar impacto financiero; obtener costos, disponibilidad, promociones y tarifas históricas antes de piloto. No afirmar rúbrica 100/100; contrastar original y preservar V1.
