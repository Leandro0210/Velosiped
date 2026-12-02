# Arquitectura actual de Velosiped

## Estado: implementada y validada localmente

```mermaid
flowchart TD
    A["Divvy: archivos CSV historicos"]
    B["Python: descarga y manifiesto SHA-256"]
    C["Archivos originales"]
    D["Spark: exploracion y preparacion"]
    E["Clustering espacial: DBSCAN, OPTICS y K-Means"]
    F["Spark MLlib: Bisecting K-Means"]
    G["Asignaciones espaciales y de comportamiento"]
    H["ACM, AFM e interpretacion de negocio"]
    I["Bronze: Delta Lake"]
    J["Silver: limpieza, calidad y segmentos"]
    K["Gold: agregaciones"]
    L["Esquema estrella y SCD tipo 2"]
    M["Spark SQL: operaciones OLAP"]
    N["Exportacion Parquet y evidencias"]
    O["Streamlit y Plotly"]
    P["Gerencia, operaciones y calidad"]
    Q["Validaciones, manifiestos y pruebas"]

    A --> B --> C
    C --> D
    D --> E
    D --> F
    E --> G
    F --> G
    G --> H
    C --> I
    I --> J
    G --> J
    J --> K
    J --> L
    L --> M
    K --> N
    J --> N
    M --> N
    N --> O --> P
    H --> P
    Q -.-> B
    Q -.-> J
    Q -.-> K
    Q -.-> L
    Q -.-> N

    classDef implemented fill:#147D78,color:#ffffff,stroke:#105D59
    classDef storage fill:#E1EBEF,color:#172C3C,stroke:#507E9C
    classDef governance fill:#F5EBD2,color:#172C3C,stroke:#D6A44F

    class A,B,D,E,F,G,H,M,N,O,P implemented
    class C,I,J,K,L storage
    class Q governance
```

## Entorno de ejecucion

El sistema funciona mediante dos entornos Docker:

- analytics: Python, Java, Spark y Delta Lake.
- dashboard: Python, Pandas, Streamlit y Plotly.

El dashboard consume archivos agregados en modo de solo lectura.

No necesita una sesion Spark activa para atender
las interacciones del usuario.

## Procesamiento

1. Descarga de tres archivos mensuales de Divvy.
2. Conservacion de los archivos originales.
3. Validacion mediante manifiestos SHA-256.
4. Exploracion y preparacion de los datos.
5. Segmentacion espacial y de comportamiento.
6. Analisis factorial e interpretacion de negocio.
7. Construccion de Bronze, Silver y Gold.
8. Construccion del esquema estrella.
9. Demostracion de cambios historicos mediante SCD tipo 2.
10. Ejecucion y reconciliacion de consultas OLAP.
11. Exportacion de la capa de consumo.
12. Visualizacion interactiva mediante Streamlit.

## Capacidad validada

- 1552701 viajes originales.
- 1498 celdas espaciales.
- 6 zonas espaciales incluyendo movilidad dispersa.
- 3 segmentos de comportamiento.
- 11 tablas Delta oficiales.
- 60570 filas agregadas de demanda.
- 260918 filas de consumo espacial.
- 9 indicadores dinamicos.
- 5 modulos del dashboard.
- 127 pruebas automatizadas aprobadas.

## Limitaciones actuales

- Procesamiento batch local.
- Spark ejecutado en modo local.
- Almacenamiento asociado al equipo de ejecucion.
- Actualizaciones iniciadas manualmente.
- Sin infraestructura de alta disponibilidad.
- Sin ingesta GPS en tiempo real.
- Sin monitoreo continuo de inventario.
- Sin despliegue productivo distribuido.
