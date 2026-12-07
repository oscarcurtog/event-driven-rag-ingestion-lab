# ADR-006 — Circuit breaker y pausa del consumidor

- **Estado:** Aceptado para el laboratorio P8.
- **Fecha:** 2026-11-30.
- **Contexto:** una dependencia de embeddings puede fallar para muchos documentos. Los
  reintentos inmediatos consumen capacidad, aumentan latencia y pueden mover mensajes válidos
  a DLQ. El circuit breaker protege llamadas al proveedor, pero no controla el polling de SQS.

## Decisión

1. Guardar un estado compartido `CLOSED`, `OPEN` o `HALF_OPEN` en DynamoDB para que todas
   las ejecuciones Lambda vean la misma condición del proveedor.
2. Abrir tras tres fallos transitorios consecutivos. Mientras esté OPEN, el worker falla
   rápido sin llamar al mock. Tras el cooldown, permitir un único probe HALF_OPEN mediante
   escritura condicional y lease de probe.
3. Pausar el Event Source Mapping por separado cuando el fallo sea global. La pausa deja
   mensajes en SQS y permite que las invocaciones ya iniciadas terminen.
4. Recuperar con un probe controlado mientras el mapping está pausado. Si tiene éxito,
   cerrar el circuito y reanudar con el límite bajo del laboratorio (`MaximumConcurrency=2`).
5. No contar fallos de datos detectados antes de la dependencia, como un PDF sin cabecera
   válida, como outage global.

## Alternativas consideradas

- **Solo circuit breaker:** descartado porque OPEN no detiene el Event Source Mapping y los
  mensajes siguen reintentándose hacia DLQ.
- **Solo pausar SQS:** insuficiente porque una invocación ya iniciada todavía podría llamar
  repetidamente a una dependencia en outage.
- **Alarmas y controlador automático:** aplazado. P8 enseña primero el control manual; una
  política automática necesita umbrales y recuperación operativa propios.

## Consecuencias

- Circuit breaker y pausa de mapping son controles complementarios, con estados distintos.
- Un mensaje que vence de visibilidad puede volver a SQS; el ledger e idempotencia siguen
  siendo necesarios.
- El estado local y el límite de concurrencia de LocalStack no certifican AWS real.
- El mapping SQS probado rechaza `MaximumConcurrency=1`; la demo hace el probe con una
  invocación controlada mientras el mapping está pausado.

## Evidencia

Cuatro mensajes llegaron a la DLQ con circuito OPEN y mapping Enabled. Durante la pausa,
200 mensajes permanecieron visibles; un probe exitoso cerró el circuito y los 200 trabajos
terminaron al reanudar. [Experimento P8](../experiments/P8_2026-11-30.md).
