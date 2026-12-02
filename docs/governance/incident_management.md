# Gestion de incidentes de datos

## Severidad

| Nivel | Descripcion | Respuesta propuesta |
|---|---|---|
| P1 | Integridad critica o exposicion no autorizada | Inmediata |
| P2 | Degradacion relevante de calidad | Dentro de 4 horas |
| P3 | Incidencia no critica | Dentro de 1 dia habil |
| P4 | Mejora documental | Siguiente revision |

Los tiempos son objetivos propuestos.

## Flujo de gestion

1. Detectar la incidencia mediante validaciones.
2. Registrar activo, regla, fecha y evidencia.
3. Clasificar severidad e impacto.
4. Asignar Data Owner y Data Steward.
5. Bloquear publicaciones si existe impacto critico.
6. Mantener disponible el ultimo snapshot valido.
7. Investigar la causa raiz.
8. Aplicar una correccion versionada.
9. Reejecutar las validaciones pertinentes.
10. Obtener aprobacion del responsable.
11. Publicar resultados reconciliados.
12. Documentar el cierre y acciones preventivas.

## Informacion minima del incidente

- Identificador.
- Fecha de deteccion.
- Activo afectado.
- Regla relacionada.
- Severidad.
- Cantidad de registros afectados.
- Responsable.
- Estado.
- Evidencias.
- Causa raiz.
- Accion correctiva.
- Validacion posterior.
- Aprobacion de cierre.

## Caso observado: estaciones faltantes

En el dataset historico se detectaron:

- 325460 viajes sin estacion de origen.
- 337843 viajes sin estacion de destino.

Los viajes fueron conservados.

El modelo dimensional utiliza una clave sustituta
para representar estaciones desconocidas.

La ausencia de estacion no demuestra por si sola
un error del sistema de bicicletas.

Debe investigarse considerando el tipo de viaje,
las condiciones de captura y la fuente original.

## Caso observado: distancia desconocida

1828 viajes presentan distancia desconocida.

Los registros se conservaron con indicadores
que permiten excluirlos de las medias de distancia.

La imputacion utilizada para modelado no sustituye
la medida analitica original.

## Caso hipotetico: duplicacion de viajes

Si DQ01 detecta identificadores duplicados:

- Bloquear la publicacion.
- Comparar con los archivos originales.
- Verificar manifiestos y reintentos de ingestion.
- Corregir el proceso responsable.
- Reconciliar los conteos antes de publicar.

Este caso constituye una simulacion documental.
No se detectaron duplicados en el dataset validado.
