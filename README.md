# Velosiped

## Urban Mobility Intelligence

Proyecto integrador de Ingeniería de Datos a Gran Escala.

## Objetivo

Desarrollar una plataforma analítica Big Data para identificar
patrones de movilidad urbana mediante datos reales del sistema
de bicicletas compartidas Divvy, Chicago.

## Fuente de datos

- https://divvybikes.com/system-data
- https://divvy-tripdata.s3.amazonaws.com/index.html

Periodo inicial: abril, mayo y junio de 2025.

## Hitos

1. Segmentación de movilidad urbana (40%).
2. Almacenamiento analítico (40%).
3. Arquitectura y gobierno de datos (20%).

## Tecnologías

- Python 3.11
- Java 17
- Apache Spark 3.5.5
- Delta Lake 3.3.2
- Scikit-learn
- Docker Compose

## Instalación

    docker compose build

## Validación del entorno

    docker compose run --rm analytics python tests/smoke_environment.py

## Estado del proyecto

- [x] Configuración inicial.
- [ ] Ingesta y exploración de datos.
- [ ] Clustering espacial.
- [ ] Clustering escalable.
- [ ] ACM y AFM.
- [ ] Interpretación de negocio.
- [ ] Lakehouse Medallion.
- [ ] Modelo dimensional.
- [ ] Consultas OLAP.
- [ ] Dashboard gerencial.
- [ ] Arquitectura de referencia.
- [ ] Gobierno de datos.
- [ ] Validación y entrega final.
