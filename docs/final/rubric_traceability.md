# Trazabilidad de la rubrica - Velosiped

## Hito 1. Segmentacion de movilidad urbana

Valor: 40 puntos.

| Criterio | Puntos | Evidencia |
|---|---:|---|
| Clustering espacial | 10 | [Metodologia espacial](../evidence/spatial/README.md) |
| Clustering escalable | 5 | [Spark MLlib](../evidence/scalable/README.md) |
| ACM | 5 | [Analisis factorial](../evidence/factorial/README.md) |
| AFM | 10 | [Analisis factorial multiple](../evidence/factorial/README.md) |
| Interpretacion y reproducibilidad | 10 | [Inteligencia de negocio](../evidence/business/README.md) |

### Resultados

- 59 experimentos espaciales.
- Comparacion de K-Means, DBSCAN y OPTICS.
- Analisis de densidad, ruido y sensibilidad.
- Bisecting K-Means sobre 1552701 viajes.
- Comparacion de siete valores de K.
- Metricas Silhouette y Davies-Bouldin.
- Benchmark de escalabilidad.
- ACM sobre nueve variables categoricas.
- AFM con tres grupos y coeficientes RV.
- Interpretacion de segmentos y recomendaciones.
- Escenarios hipoteticos de impacto.

## Hito 2. Almacenamiento analitico

Valor: 40 puntos.

| Criterio | Puntos | Evidencia |
|---|---:|---|
| Lakehouse Medallion | 10 | [Lakehouse](../evidence/lakehouse/README.md) |
| Modelo dimensional | 10 | [Esquema estrella](../evidence/warehouse/README.md) |
| OLAP | 10 | [Consultas OLAP](../evidence/olap/README.md) |
| Dashboard | 10 | [Dashboard](../evidence/dashboard/README.md) |

### Resultados

- Bronze, Silver y Gold implementados.
- Diez reglas de calidad.
- Conservacion de los 1552701 viajes.
- Compactacion Silver de 48 a 3 archivos.
- Demostracion Delta Time Travel.
- Cuatro dimensiones y una tabla de hechos.
- Seis claves foraneas verificadas.
- SCD tipo 2 con preservacion historica.
- Roll-up, Drill-down, Slice y Dice.
- Siete consultas SQL.
- Cinco modulos del dashboard.
- Nueve indicadores dinamicos.

## Hito 3. Arquitectura y gobierno de datos

Valor: 20 puntos.

| Criterio | Puntos | Evidencia |
|---|---:|---|
| Arquitectura | 10 | [Arquitectura](../evidence/architecture/README.md) |
| Gobierno de datos | 10 | [Gobierno](../evidence/governance/README.md) |

### Resultados

- Arquitectura actual implementada.
- Arquitectura objetivo batch y streaming.
- Identificacion de puntos unicos de fallo.
- Estrategias de escalabilidad y resiliencia.
- Tres escenarios hipoteticos de capacidad.
- Seis dominios de datos.
- Data Owner y Data Steward por dominio.
- Catalogo de 19 activos.
- Diccionario de 78 campos.
- 28 relaciones de linaje.
- Nueve KPIs documentados.
- 36 valores de consumo reconciliados.
- Matriz RACI de 12 actividades.
- Procedimientos de incidentes y cambios.

## Validacion transversal

- 109 pruebas analiticas aprobadas en entorno completo.
- 18 pruebas del dashboard aprobadas en copia limpia.
- 101 pruebas historicas aprobadas.
- Ocho pruebas fisicas excluidas solo en modo historico.
- 84 comprobaciones de integridad anteriores.
- Ocho notebooks ejecutados.
- 67 graficos analiticos.

## Limitaciones

La infraestructura streaming corresponde a una propuesta.

Los escenarios de impacto no representan beneficios
economicos realizados.

Los roles de gobierno son propuestas organizacionales.

La reconstruccion integral del pipeline desde cero
no fue verificada durante la auditoria final.

## Conclusion

Los once criterios de la rubrica cuentan con
evidencias tecnicas o documentales.

La puntuacion indicada corresponde al peso de cada
criterio y no a una calificacion asignada por el docente.
