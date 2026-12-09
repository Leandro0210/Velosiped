# Recuperación Silver V2

Ejecución local del 9 de diciembre de 2026: 48 pruebas unitarias aprobadas; Docker se desconectó con unexpected EOF durante el procesamiento de 2024 (209,230 segundos). No se ha determinado la causa. Bronze y cuarentena no se modifican.

Nuevo modo --months: de uno a tres meses fuente por sesión, en orden secuencial. No se modifican las reglas de transformación. Las particiones ya confirmadas se reutilizan tras comprobar sus conteos; la validación global verifica procedencia, versión de reglas, exclusión de cuarentena e IDs únicos. Se limita el tamaño objetivo de partición de lectura a 32 MiB. No se mide aún el pico de memoria.

Si trips_base existe pero no es una tabla Delta confirmada, se conserva íntegramente y se escribe en trips_base_recovery. No eliminar archivos de una transacción interrumpida. Si ambas rutas son tablas Delta o ambas están incompletas, detener y revisar. El reporte final contiene silver_path y la identidad/versión de la tabla; los consumidores deben leer esa ruta certificada. Nunca ejecutar dos escritores simultáneos. Las pruebas unitarias nuevas cubren selección de meses y ruta de recuperación, no una integración Spark real.

Para acelerar, intentar lotes de tres meses con una sesión fresca y, si falla un lote, usar meses individuales. No ejecutar nuevamente Bronze. No usar el reporte de una ejecución anterior tras un fallo.
