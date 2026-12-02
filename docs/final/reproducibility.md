# Reproducibilidad de Velosiped

## Entorno

- Python 3.11.
- Apache Spark 3.5.5.
- Delta Lake 3.3.2.
- Docker y Docker Compose.
- Dependencias versionadas mediante archivos lock.
- Configuraciones y semillas conservadas.

## Modalidad historica

Permite comprobar los resultados publicados
sin descargar nuevamente los datos originales.

Desde una copia limpia del repositorio:

    docker compose build analytics

    bash src/validation/verify_historical.sh

El procedimiento:

1. Verifica los manifiestos SHA-256.
2. Restaura los artefactos versionados en Git.
3. Regenera reportes HTML desde notebooks ejecutados.
4. Ejecuta las pruebas analiticas compatibles.

Ocho pruebas requieren artefactos fisicos
que no se incluyen directamente en Git.

Estas pruebas se excluyen explicitamente
solo en la modalidad historica.

No se modifican sus criterios de aceptacion.

## Modalidad completa

Requiere los archivos originales de Divvy,
los modelos entrenados, las asignaciones Parquet
y las tablas fisicas Delta Lake.

    docker compose run --rm -T analytics python -m pytest tests/ -v

Esta modalidad ejecuta las 109 pruebas originales
sin excluir ninguna.

## Dashboard reproducible

Desde una copia limpia:

    mkdir -p artifacts/dashboard

    cp docs/evidence/dashboard/data/* artifacts/dashboard/

    docker compose -f compose.dashboard.yaml up --build -d

Acceso:

    http://localhost:8501

Pruebas automatizadas:

    docker compose -f compose.dashboard.yaml run --rm -T dashboard python -m unittest test_dashboard -v

El dashboard no necesita entrenar modelos
ni iniciar una sesion Spark.

## Validacion del linaje

    docker compose run --rm -T analytics python src/governance/validate_serving_lineage.py

Comprueba los nueve indicadores sobre
cuatro periodos de referencia.

## Resultados observados

| Validacion | Resultado |
|---|---|
| Integridad del repositorio | 84 de 84 |
| Integridad de copia limpia | 84 de 84 |
| Primera auditoria analitica limpia | 56 fallos y 53 errores |
| Artefactos restaurados desde Git | 208 |
| Pruebas despues de restauracion | 99 de 109 |
| Pruebas despues de regenerar HTML | 101 de 109 |
| Pruebas del entorno completo | 109 de 109 |
| Pruebas del dashboard limpio | 18 de 18 |
| Valores de linaje reconciliados | 36 de 36 |

## Limitaciones

La restauracion de evidencias no equivale
a ejecutar nuevamente el pipeline completo.

No se reconstruyeron todas las tablas Delta
ni se reentrenaron todos los modelos durante
la auditoria desde una copia limpia.

La reconstruccion integral debe respetar
el orden de dependencias del pipeline.

Algunas comprobaciones dependen de las versiones
fisicas Delta y del historial de ejecucion original.

No se afirma que exista una reconstruccion
integral desde cero validada experimentalmente.

No se desplego infraestructura streaming productiva.

## Preservacion

Las evidencias originales se conservan.

Los artefactos restaurados proceden de Git.

No se crean tablas ficticias ni archivos vacios
para satisfacer las pruebas automatizadas.
