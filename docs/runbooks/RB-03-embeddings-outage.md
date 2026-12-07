# RB-03 — Caída global de embeddings

## Señales

- Fallos 429/5xx/timeout para documentos no relacionados.
- Circuit breaker en `OPEN`.
- Crecimiento de `ApproximateAgeOfOldestMessage`, reintentos o DLQ.

## Contención

1. Confirma que el problema afecta a la dependencia. Un PDF corrupto aislado es un fallo del
   documento, no una outage global.
2. Deshabilita el Event Source Mapping para detener nuevas recepciones. El circuito OPEN,
   por sí solo, no pausa SQS.
3. Deja terminar las invocaciones ya iniciadas y observa `visible` e `in-flight`. No borres
   ni purgues la cola.
4. Vigila la DLQ, edad del mensaje más antiguo, retención SQS, tasa de errores y estado del
   ledger. Si hay mensajes en DLQ, conserva el contexto antes de decidir un redrive.

## Recuperación

1. Confirma que la dependencia vuelve a responder.
2. Espera el cooldown y haz un probe controlado en `HALF_OPEN` mientras el mapping sigue
   pausado. Un fallo reabre el circuito y reinicia el cooldown.
3. Si el probe tiene éxito, verifica `CLOSED`.
4. Reanuda con concurrencia baja:

   ```bash
   .venv/bin/python -m scripts.resume_consumer --maximum-concurrency 2
   ```

5. Observa edad del backlog, mensajes in-flight, errores, ledger y DLQ. Aumenta concurrencia
   solo cuando la dependencia sostenga la carga.
6. Si necesitas pausar manualmente:

   ```bash
   .venv/bin/python -m scripts.pause_consumer
   ```

## Límites del laboratorio

La demo P8 realiza el probe mediante una invocación controlada de la Lambda P8 aislada y
reanuda su mapping con concurrencia 2. Los scripts operativos anteriores actúan sobre el
mapping principal por defecto. En AWS real, alarmas, roles IAM, configuración de concurrencia,
retención y política de DLQ requieren validación del entorno.
