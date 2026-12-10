# Velosiped V2 — Urban Mobility Intelligence

**Inteligencia de movilidad para comprender clientes y orientar decisiones empresariales.**

Proyecto integrador de Ingeniería de Datos a Gran Escala · UCB Santa Cruz · diciembre de 2026. Estudio independiente sobre datos públicos de Divvy, Chicago, no producto contratado por Divvy.

## Resultados de la versión final (2024–2025)

| Indicador | V1 (abril–junio 2025) | V2 (enero 2024–diciembre 2025) |
|---|---:|---:|
| Meses fuente | 3 | 24 |
| Viajes de bicicleta analizados | 1.552.701 | 11.268.803 |
| Perfiles conductuales | 3 | 2 |
| Zonas espaciales principales | 5 (+ ruido) | 3 (+ celdas nuevas fuera del lookup) |
| Dimensiones analíticas | 4 | 6 |
| Consultas OLAP | 7 | 8 |
| Módulos del dashboard | 5 | 7 |

V2 analiza más de siete veces el volumen de viajes de V1. Los modelos se ajustaron con 2024 y se aplicaron sin reajuste a 2025. Las categorías de viaje no identifican personas únicas.

## Lo que aprendimos del negocio

- **Miembros:** 63,92% de los viajes del bienio. Pico semanal a las 17:00 entre semana en ambos años; en 2025 su actividad diaria de fin de semana fue 23,2% menor que entre semana.
- **Ocasionales:** 36,08% de los viajes. Pico semanal los sábados a las 15:00 en ambos años; actividad diaria de fin de semana 49,4% mayor en 2025. Duración regular media de 19,13 min frente a 11,95 min de miembros.
- **Electrificación:** participación de viajes eléctricos de 52,14% a 64,92% entre 2024 y 2025.
- **Segmentación conductual:** Bisecting K-Means, movilidad corta B0 (55,48% de los viajes clasificados de 2025) y extendida B1 (44,52%). Ambos perfiles incluyen miembros y ocasionales.
- **Segmentación territorial:** K-Means k=3, seleccionado tras comparar 29 configuraciones de K-Means, DBSCAN y OPTICS. Z0 movilidad eléctrica; Z1 movilidad de proximidad; Z2 núcleo de alta actividad (60,31% de los viajes de 2025). Nombres interpretativos, no límites administrativos.

## Propuesta empresarial

Velosiped propone apoyar campañas diferenciadas, planificación estacional, asignación de bicicletas eléctricas y priorización de redistribución por estación y franja horaria. Modelo B2B por licencia e implementación, con pilotos controlados para medir margen incremental y costo operativo. No se han demostrado beneficios financieros ni escasez física de bicicletas.

## Arquitectura y validación

Divvy CSV → Bronze Delta → cuarentena y Silver → perfiles espaciales/conductuales y ACM/AFM → Gold dimensional → OLAP → dashboard HTML offline. Python 3.11, Java 17, Spark 3.5.5, Delta Lake 3.3.2, scikit-learn, Docker Compose.

| Control V2 | Resultado observado 09/12/2026 |
|---|---:|
| Bronze | 11.413.562 filas |
| Cuarentena de IDs conflictivos | 422 filas |
| Silver | 11.413.140 IDs únicos |
| Bicicletas elegibles | 11.268.803 |
| Viajes clasificados BKM | 11.254.745 |
| Granos Gold | 361.196 |
| Eventos de estaciones | 22.537.606 |
| Archivos originales con hash comprobado | 48 |
| Snapshots Delta downstream certificados | 12 |
| Auditoría final | passed |

118 pruebas unitarias descubiertas: 117 aprobadas en Windows y una matemática verificada previamente en Docker. Una integración Spark SQL aprobada. CI con fixtures sintéticos; no equivale a reconstrucción completa de los datos. Respaldo local de 2,4 GB verificado por hashes; restauración y copia externa pendientes.

## Inicio rápido V2

Desde la raíz del repositorio, para comprobar configuración y pruebas sin descargar datos:

```bash
python -m src.v2.preflight --local-only
python -m unittest discover -s tests_v2 -v
docker compose -f compose.v2.yaml build analytics
```

Para **regenerar el dashboard y auditar un entorno V2 ya materializado** (requiere datos, informes, modelos y volúmenes existentes):

```bash
docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m src.v2.dashboard
docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m src.v2.final_audit
```

Abrir `artifacts/v2/velosiped_v2_dashboard.html` en el navegador. No requiere servidor ni conexión al abrir el HTML generado. Un clon nuevo no contiene datos ni modelos físicos: consultar [guía de ejecución y entrega](docs/v2/delivery.md) y las fases de [documentación V2](docs/v2/README.md). No eliminar volúmenes ni apuntar scripts V1 a datos V2.

## Documentación y evidencia

- [Resumen ejecutivo y hallazgos](docs/v2/defense_findings.md)
- [Resultados finales y guía de entrega](docs/v2/delivery.md)
- [Diseño empresarial y KPIs](docs/v2/business_design.md)
- [Segmentación conductual](docs/v2/behavior.md) · [selección espacial](docs/v2/spatial_selection.md) · [ACM/AFM](docs/v2/factorial.md)
- [Gold](docs/v2/gold.md) · [OLAP y estaciones](docs/v2/olap_stations.md) · [dashboard](docs/v2/dashboard.md)
- [Arquitectura y gobierno](docs/v2/governance_closure.md) · [auditoría](docs/v2/final_audit.md)
- [Fuentes Divvy](https://divvybikes.com/system-data) · [archivo mensual oficial](https://divvy-tripdata.s3.amazonaws.com/index.html)

### Versiones y alcance

La versión V1 completa se conserva en [backup/v1-final](https://github.com/Leandro0210/Velosiped/tree/backup/v1-final), incluidos su README, notebooks, evidencias de SCD2, compactación y Time Travel. V2 no afirma haber repetido esas demostraciones históricas. Los archivos de datos y tablas Delta se mantienen fuera de Git. La arquitectura ejecutada fue batch local, no multinodo ni streaming. Separación Haversine entre extremos, no longitud de ruta; los flujos de estación no certifican inventario. Las recomendaciones son propuestas de intervención a validar.
