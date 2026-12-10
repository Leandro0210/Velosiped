# Velosiped V2 — documentación de fases

La versión final de V2 cubre enero 2024–diciembre 2025, con auditoría integral aprobada el 9 de diciembre de 2026. Para el estado actualizado y guía de ejecución, consultar [entrega final](delivery.md) y [README principal](../../README.md). Los documentos individuales preservan notas cronológicas de implementación; frases de trabajos pendientes en esas notas no reemplazan el cierre posterior.

Configuración: config/v2/dataset.json. Rutas aisladas data/v2 y artifacts/v2. V1 preservada en backup/v1-final (2887f797b510b48424d255c4bb8d32ff6260f10d). No mezclar configuraciones ni datos. Antes de materializar datos: python -m src.v2.preflight --scope target (HEAD de los 24 ZIP), python -m src.v2.preflight --local-only y python -m unittest discover -s tests_v2 -v. Preflight no garantiza completitud ni espacio descomprimido. 

[Diseño empresarial](business_design.md) · [Resultados y hallazgos](defense_findings.md) · [Arquitectura y gobierno](governance_closure.md) · [Auditoría](final_audit.md) · [Entrega y reproducción](delivery.md).
