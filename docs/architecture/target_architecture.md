# Arquitectura objetivo de Velosiped

## Estado: propuesta de evolucion productiva

Los componentes de streaming, nube, alta disponibilidad
y monitoreo continuo no fueron desplegados en el prototipo.

```mermaid
flowchart TD
    subgraph SOURCES["Fuentes"]
        A["Divvy CSV historicos"]
        B["GPS del operador autorizado"]
        C["GBFS: estados de estaciones y vehiculos"]
    end

    subgraph INGESTION["Ingesta"]
        D["Python: descarga batch"]
        E["Gateway autenticado de telemetria"]
        F["Colector HTTP GBFS"]
        G["Kafka: eventos y estados"]
        H["Spark Structured Streaming"]
        X["Cola de cuarentena"]
    end

    subgraph STORAGE["Lakehouse sobre almacenamiento de objetos"]
        I["Bronze: viajes historicos"]
        J["Bronze: eventos y estados originales"]
        K["Silver: viajes limpios y segmentados"]
        L["Silver: eventos validados"]
        M["Gold: demanda historica y esquema estrella"]
        N["Gold: disponibilidad y alertas operativas"]
    end

    subgraph ANALYTICS["Procesamiento analitico"]
        O["OPTICS y Bisecting K-Means"]
        P["Registro versionado de modelos"]
        R["ACM, AFM y OLAP"]
    end

    subgraph SERVING["Consumo"]
        S["Publicacion de snapshots analiticos"]
        T["Servicio de indicadores operativos"]
        U["Dashboard gerencial historico"]
        V["Panel operativo de disponibilidad"]
    end

    W["Orquestacion, catalogo, linaje, seguridad y observabilidad"]

    A --> D --> I
    B --> E --> G
    C --> F --> G
    G --> H
    H --> J
    H --> X
    I --> K
    J --> L
    I --> O --> P
    P --> K
    K --> M
    K --> R
    L --> N
    M --> S --> U
    R --> S
    N --> T --> V
    W -.-> INGESTION
    W -.-> STORAGE
    W -.-> ANALYTICS
    W -.-> SERVING

    classDef implemented fill:#147D78,color:#ffffff,stroke:#105D59
    classDef proposed fill:#F5EBD2,color:#172C3C,stroke:#D6A44F

    class A,D,I,K,M,O,R,S,U implemented
    class B,C,E,F,G,H,X,J,L,N,P,T,V,W proposed
```

Los componentes verdes tienen una base funcional
en el prototipo local.

Su despliegue distribuido y su integracion con streaming
tambien forman parte de la propuesta futura.

## Camino batch

Los archivos historicos se descargan, validan y almacenan.

Spark ejecuta las transformaciones, segmentacion
y agregaciones analiticas.

Los resultados se publican como snapshots versionados
para consultas OLAP y consumo gerencial.

La ejecucion automatizada mediante un orquestador
es una propuesta, no una funcionalidad desplegada.

## Camino streaming GPS

Requiere un acuerdo de acceso con el operador.

Contrato propuesto del evento:

| Campo | Descripcion |
|---|---|
| event_id | Identificador unico del evento |
| vehicle_token | Identificador seudonimizado |
| event_time_utc | Momento de generacion |
| ingestion_time_utc | Momento de recepcion |
| latitude | Latitud |
| longitude | Longitud |
| battery_pct | Nivel de bateria si esta disponible |
| event_type | Tipo de evento |
| schema_version | Version del contrato |

El gateway valida las solicitudes y publica los eventos
en Kafka.

Spark Structured Streaming procesa los microbatches,
aplica validaciones y persiste los eventos originales.

Silver normaliza los datos, elimina duplicados segun
el contrato y conserva referencias al evento original.

Gold publica agregaciones operativas y alertas.

No se deben inventar identificadores de usuarios
ni reconstruir trayectorias personales.

## Camino GBFS

GBFS proporciona estados actuales del sistema.

Un colector HTTP consulta los endpoints disponibles,
respetando la frecuencia permitida y la version del feed.

Los estados de estacion se almacenan como observaciones
con su propia granularidad:

Una estacion observada en un instante determinado.

No se consideran viajes individuales ni eventos GPS.

Las observaciones GBFS permiten evaluar disponibilidad
registrada, pero no sustituir la informacion historica
de viajes ni garantizar demanda insatisfecha.

## Procesamiento de eventos

- Kafka con particiones y replicacion.
- Structured Streaming mediante microbatches.
- Checkpoints persistentes por consulta.
- Deduplicacion por claves de evento.
- Watermark propuesto de diez minutos.
- Cuarentena para eventos invalidos.
- Reprocesamiento de eventos tardios desde Bronze.
- Escrituras idempotentes donde sea necesario.
- Monitoreo de retrasos y errores.

El watermark es una decision inicial de diseno.

Debe ajustarse usando mediciones reales de latencia.

No se garantiza procesamiento exactamente una vez
sin validar las propiedades de las fuentes,
los destinos y las operaciones de escritura.

## Almacenamiento

Propuesta de almacenamiento de objetos compatible
con Delta Lake, con versionado y politicas de acceso.

Los datos de viajes, telemetria y estados GBFS mantienen
granularidades y tablas separadas.

Las medidas historicas no deben mezclarse directamente
con conteos de observaciones de disponibilidad.

## Modelos analiticos

Se propone un registro de modelos que conserve:

- Identificador y version.
- Variables utilizadas.
- Periodo de entrenamiento.
- Metricas de evaluacion.
- Configuracion y semilla.
- Fecha de activacion.
- Artefactos y hashes.
- Aprobacion del responsable.

Los nuevos modelos se validan antes de publicarse.

No se modifican las asignaciones historicas existentes
sin un procedimiento formal de versionado.

## Capa de consumo

Los datos historicos se publican mediante snapshots
Parquet validados.

Los indicadores operativos se publicarian mediante
una capa de servicio separada.

El dashboard debe indicar claramente:

- Fecha de los datos.
- Fecha de procesamiento.
- Version de la fuente.
- Ultima actualizacion.
- Estado de frescura de los datos.

La publicacion de snapshots debe ser atomica:
los consumidores solo acceden a versiones completas.

## Seguridad propuesta

- Autenticacion del gateway GPS.
- TLS para comunicaciones.
- Cifrado del almacenamiento.
- Control de acceso por roles.
- Secretos fuera del repositorio.
- Minimizacion de datos personales.
- Politicas de retencion.
- Auditoria de accesos y modificaciones.

La informacion GPS detallada no se publicaria
en el dashboard gerencial.

## Referencias tecnicas

- GBFS: https://gbfs.org/documentation/faq/
- GBFS specification:
  https://github.com/MobilityData/gbfs
- Spark Structured Streaming:
  https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html

Las referencias sustentan las capacidades propuestas,
no constituyen evidencia de un despliegue productivo.
