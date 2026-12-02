# Politica de gobierno de datos de Velosiped

## Objetivo

Garantizar disponibilidad, integridad, calidad,
trazabilidad y uso responsable de los datos.

## Alcance

Comprende fuentes originales, Lakehouse, modelos,
esquema estrella, indicadores y archivos de consumo.

## Responsabilidades

El Data Owner aprueba definiciones, usos y cambios.

El Data Steward mantiene el significado de los datos,
supervisa calidad e investiga incidencias.

El Data Custodian mantiene la infraestructura
y ejecuta procedimientos tecnicos.

El responsable de gobierno coordina politicas,
revisiones y escalamiento de incidentes.

Los roles son propuestas organizacionales.
No corresponden a personas reales asignadas.

## Clasificacion

public_source:
Datos procedentes de fuentes publicas.

restricted_analytical:
Registros detallados cuya exposicion requiere revision.

analytical:
Resultados derivados destinados al analisis autorizado.

La clasificacion es una politica propuesta.
No existe un sistema centralizado de permisos desplegado.

## Minimización de datos

No se inventan identificadores personales.

La dimension de usuario representa categorias
de clientes y no personas identificables.

Las coordenadas detalladas se utilizan para
procesamiento y segmentacion.

El dashboard publica celdas y medidas agregadas.

No se deben reconstruir trayectorias personales.

## Calidad

Las reglas criticas bloquean la publicacion.

Los problemas no criticos se conservan mediante
indicadores de calidad y tratamiento explicito.

La ausencia de estacion no implica eliminar el viaje.

Las incidencias individuales no deben sumarse
para calcular registros afectados.

## Linaje

Los activos deben registrar su fuente,
transformacion, responsable y granularidad.

Los indicadores deben conservar numeradores,
denominadores y definiciones.

Los cambios deben preservar el linaje historico.

## Versionado

Se conservan versiones Delta, versiones de modelos,
configuraciones, manifiestos y hashes SHA-256.

Los cambios en definiciones de segmentos utilizan
el mecanismo SCD tipo 2 cuando corresponde.

## Acceso y seguridad

En el prototipo el dashboard escucha en localhost
y consume archivos montados en modo de solo lectura.

Para produccion se propone autenticacion,
control de acceso por roles, cifrado y auditoria.

Los secretos no deben almacenarse en Git.

## Retencion

Propuesta inicial sujeta a aprobacion:

- Datos historicos: 24 meses de acceso operativo.
- Telemetria GPS futura: 30 dias de acceso detallado.
- Eventos Kafka futuros: siete dias.
- Evidencias y cambios aprobados: segun politica academica
  u organizacional aplicable.

La eliminacion debe considerar obligaciones legales,
licencias de datos y necesidades de recuperacion.

No se ejecutan eliminaciones ni VACUUM durante esta fase.

## Revision

El catalogo, las reglas y el linaje deben revisarse
ante cambios de fuentes, esquemas o modelos.

Los controles de gobierno deben revisarse periodicamente.

## Estado

Implementado:
Validaciones, hashes, trazabilidad documental,
versionado Delta, reglas de calidad y SCD tipo 2.

Propuesto:
Roles organizacionales, aprobaciones formales,
retencion automatizada, control centralizado de acceso
y seguimiento continuo de cumplimiento.
