# RB-01 — Reconciliar S3, ledger e índice mock

## Cuándo usarlo

- La cola parece vacía, pero el inventario podría no estar completo.
- Hay mensajes en DLQ o fallos registrados en el ledger.
- El ledger dice `COMPLETED`, pero sospechamos que no hay constancia de indexación.
- Una key de S3 pudo cambiar sin que se procesara su ETag actual.

## Diagnóstico

1. Ejecuta `.venv/bin/python -m scripts.preflight` y comprueba cuenta `000000000000`.
2. Ejecuta `.venv/bin/python -m scripts.reconcile` (solo lectura).
3. Interpreta `reconciliation.status` y las listas `missing_ledger`, `not_completed`,
   `completed_without_index`, `source_revision_mismatch` y `orphan_index_receipts`.
4. Revisa `dashboard.reasons`, DLQ, antigüedad de cola, `indexing_lag` y
   `failure_hotspots_by_key_prefix`.
5. Si un trabajo está en DLQ, investiga logs por `correlation_id`, `document_id`,
   `processing_id` y `attempt_id`; el log no debe incluir contenido documental ni key en
   claro. No borres la evidencia hasta identificar la causa.

Si `sqs_oldest_age_seconds` aparece como `null`, LocalStack no admite ese atributo. No se
interpreta como edad cero; usa los logs/timestamps y valida esta señal con CloudWatch en AWS.

## Interpretación

- `SQS visible=0` solo indica que no hay mensajes visibles en esa lectura aproximada.
- `COMPLETED` sin recibo es una discrepancia entre ledger y evidencia del índice mock.
- `source_revision_mismatch` indica que la ETag actual en S3 no coincide con la última
  revisión del ledger; puede faltar el evento o el procesamiento nuevo.
- `RETRYABLE` y DLQ describen fallos, no finalización correcta.
- `failure_hotspots_by_key_prefix` agrupa fallos por prefijo de key para orientar una
  investigación; no atribuye causalidad.

## Límites / recuperación

El script no repara datos ni reenvía mensajes. Preserva recursos y se limita a leer. Los
recibos de `fundamento-lab-index` son metadata del mock, no vectores. Métricas Lambda
administradas y alarmas CloudWatch se deben consultar en AWS real; esta práctica no las
simula. Antes de replay, consulta el runbook de DLQ y verifica la idempotencia del trabajo.
