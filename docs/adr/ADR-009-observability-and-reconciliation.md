# ADR-009 — Observabilidad y reconciliación

- Fecha: 2026-12-05
- Estado: accepted (laboratorio)

## Contexto

SQS vacío y ausencia de errores Lambda no prueban que todas las versiones fuente estén
indexadas. P12 necesita comparar S3, ledger e índice, con telemetría que no exponga el PDF.

## Decisión

Agregar logs JSON correlacionables, una fila de recibo mock por `processing_id`, una
reconciliación de solo lectura y un resumen de terminal. El recibo vive en DynamoDB local,
solo registra identidad/hash/chunks/timestamp y no almacena vectores. Las alarmas locales se
derivan de DLQ, backlog, discrepancia ledger/índice, fallos y lag medible.

## Consecuencias

Se detecta pérdida silenciosa y se puede seguir un procesamiento sin imprimir la key en
claro. Los scans no forman un snapshot transaccional. En LocalStack faltan métricas Lambda
CloudWatch y `ApproximateAgeOfOldestMessage`; el panel las marca ausentes. En producción hay
que integrar métricas administradas y validar retención, permisos y alarmas.

## Validación

Suite local y demo AC-11 más reconciliación de cuatro objetos; evidencia en
[`P12_2026-12-05.md`](../experiments/P12_2026-12-05.md).
