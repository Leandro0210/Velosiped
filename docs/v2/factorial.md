# ACM y AFM V2

Evidencia conductual local 9/12: 79 tests aprobados; BisectingKMeans K=2, silhouette validación 0,266768, 57.173 train y 14.348 validación. 5.707.577 y 5.547.168 viajes clasificados en 2024/2025, total 11.254.745; 14.058 excluidos. B0 2025: 3.077.835 viajes, 6,54 minutos, separación 1,06 km, 68,20% member; B1 2.469.333, 24,46 min, 3,63 km, 58,86% member. Separación modesta, perfiles descriptivos; no inferir propósito.

ACM y AFM: agregación Spark de combinaciones categóricas exactas con frecuencias de toda población conductual, no muestreo. Reutiliza scaler y BKM congelados, reconcilia conteos por cluster con reporte previo. Ocho variables activas agrupadas comportamiento (vehículo, duración, separación), temporal (franja, día, estación), espacial (actividad de celda y presencia de estaciones). Actividad de origen según conteos 2024 por celda de 0,005 grados: >=10.000 alta, >=1.000 media, resto baja o nueva; umbrales analíticos explícitos, no capacidad. No se depende de modelo espacial definitivo. Cliente y cluster conductual son suplementarios, no contribuyen a ejes. 2024 ajusta frecuencias, métrica y ejes; 2025 se proyecta sin reajuste. Una categoría activa inédita exige revisión y detiene ajuste.

ACM: matriz disyuntiva centrada y ponderada por frecuencia y número de variables; autodescomposición de covarianza ponderada; identidad de inercia (J-Q)/Q, contribuciones y cos2. AFM: ACM de cada bloque, normalización por raíz de primer autovalor, análisis global concatenado; contribuciones por bloque, RV, coordenadas y baricentros suplementarios. Ejes descriptivos, no causalidad. Salidas JSON y figura; no escribir Delta ni alterar modelos. Pruebas de contratos y prueba numérica con NumPy (puede omitirse si no instalado en host; ejecutar test específico dentro de Docker).

    docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m unittest discover -s tests_v2 -p test_factorial.py -v
    docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m src.v2.factorial --year 2024
    docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m src.v2.factorial --year 2025
    docker compose -f compose.v2.yaml -f compose.v2.native.yaml run --rm -T analytics python -m src.v2.factorial --fit
