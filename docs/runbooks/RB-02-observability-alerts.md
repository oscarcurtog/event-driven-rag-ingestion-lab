# RB-02 — Responder a señales de observabilidad

## DLQ mayor que cero

1. No vacíes la DLQ para que el panel se vea verde.
2. Agrupa por prefijo y revisa `error_type`, `attempt_id` y `correlation_id` en logs.
3. Distingue error permanente de fallo compartido de dependencia. Ante outage global,
   pausa el Event Source Mapping como en RB-03; conserva backlog y DLQ.
4. Reanuda o reproduce solo tras corregir la causa y comprobar idempotencia.

## Backlog / lag sobre objetivo

1. Comprueba visibles e in-flight de SQS; son estimaciones.
2. Consulta el máximo de `created_at` a `completed_at` y la reconciliación.
3. Si `ApproximateAgeOfOldestMessage` es `null`, no infieras que el backlog es reciente:
   esta versión local de LocalStack rechaza ese atributo.
4. Revisa cuota, throttles y latencia del mock de embeddings; contrasta la presión del
   proveedor con la concurrencia del mapping.

## Ledger e índice no coinciden

Un `COMPLETED` sin recibo es una alerta de consistencia. En esta fase el recibo es metadata
mock; conserva la evidencia, investiga logs y evita reejecutar a ciegas. El procedimiento de
lectura está en [RB-01](RB-01-reconciliation.md).
