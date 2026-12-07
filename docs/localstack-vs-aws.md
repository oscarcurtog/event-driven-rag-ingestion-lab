# LocalStack frente a AWS — observaciones P0/P1

Entorno medido: LocalStack Pro 2026.10.8, Docker 29.8.1, endpoint local 4566.
No se hicieron solicitudes a AWS real. [Salidas](experiments/p1-demo.txt).

- Persistencia disabled: perder recursos/datos al reiniciar es una expectativa de esa
  configuración; no se reinició para comprobarlo en P0/P1.
- Repetir create_bucket sobre bucket propio us-east-1 devolvió 200. AWS documenta
  [200 y reinicio de ACL en ese caso histórico](https://docs.aws.amazon.com/botocore/latest/reference/services/s3/client/exceptions/BucketAlreadyOwnedByYou.html).
  Solo se midió el código de respuesta local, no las ACL ni la equivalencia completa.
- Cliente eu-west-1 pudo consultar el bucket us-east-1 sin error (200, ubicación null).
  Es tolerancia observada localmente; no prueba paridad regional con AWS.
- VersionId y lectura histórica funcionaron en un bucket separado. Versionado del
  principal permanece sin activar hasta P9.
- Multipart de dos partes devolvió ETag con `-2` y bytes correctos. Es consistente con
  la [documentación de integridad S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html),
  pero no certifica todas las combinaciones de cifrado, checksums y multipart de AWS.
- STS con credenciales ficticias devolvió cuenta 000000000000. Esa comprobación y el
  guard de endpoint protegen este laboratorio; no son una certificación de seguridad AWS.

Sin mediciones de cuotas, latencias, costes ni capacidad productiva. FT-003 (licencia)
y FT-009 (Docker parado) solo documentados; no se provocaron.

## P5 — SQS redrive y DLQ

La política del laboratorio usa `maxReceiveCount=3` para hacer visible el redrive con
pocos reintentos. En AWS, la guía de Lambda recomienda al menos 5; en un entorno real hay
que elegir el margen según errores transitorios, duración del procesamiento y coste de
espera, no copiar el 3 del experimento. [Configuración de Lambda con SQS](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html).

En LocalStack, la demo registró `ApproximateReceiveCount=4` en el mensaje que ya estaba
en la DLQ con límite 3. Esto es una observación del emulador y no se usa para afirmar que
AWS y LocalStack tengan idéntica contabilidad. La API de SQS describe el traslado cuando
`ReceiveCount` supera `maxReceiveCount`; el valor observado ayuda a razonar, pero hay que
verificar el comportamiento del proveedor en la cuenta y configuración reales. [Redrive de SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html).

El dry-run de replay también llama `ReceiveMessage`: no reenvía ni borra mensajes, y los
deja visibles otra vez, pero SQS incrementa `ApproximateReceiveCount`. Por ello esa métrica
no equivale al número de invocaciones de Lambda ni a los intentos de replay manual. Un
replay confirmado usa send-then-delete, que puede duplicar el mensaje si el envío tuvo éxito
y el borrado falla; la deduplicación duradera queda para el ledger de P6.

## P6 — Ledger y escrituras condicionales

La suite de P6 creó tablas temporales en LocalStack y observó una sola adquisición en una
carrera de 20 writers, recuperación de lease y rechazo del owner obsoleto. Esto valida el
comportamiento del emulador en la prueba, no certifica capacidad, latencia o paridad total
con DynamoDB administrado.

El ledger no habilita TTL. En AWS, TTL es borrado de fondo; los items expirados pueden seguir
visibles hasta que se complete el borrado eventual, normalmente dentro de unos días. No debe
usarse como alarma o temporizador de lease. El laboratorio compara `lock_expires_at_epoch`
dentro de la escritura condicional y conserva el item como historial de idempotencia.
[Documentación AWS sobre TTL](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).

AWS describe la condición como parte de la operación de escritura; si no se cumple, DynamoDB
rechaza la operación con `ConditionalCheckFailedException`. La carrera P6 se ejecutó contra
LocalStack, sin tráfico a AWS. [Condition expressions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html).

La identidad de P6 usa `VersionId` cuando el evento lo proporciona; con el bucket actual sin
versionar, cae al ETag como token de revisión. El ETag no es SHA-256 ni se presenta como
identidad de versión S3. El digest del contenido descargado se guarda aparte. P9 habilitará
versionado y probará `get_object(VersionId=...)`.

## P7 — Mapping y cuota compartida

Con LocalStack Pro 2026.10.8 se configuraron `MaximumConcurrency=2`, `10` y `20`, pero el
mock observó como máximos 2, 4 y 5 solicitudes en vuelo. La carga terminó sin exceder la
cuota y sin perder documentos; estos números describen esta ejecución local y no permiten
afirmar que el emulador escala el Event Source Mapping igual que AWS. La carga acelerada no
alcanzó 100 RPM; la prueba separada del limitador comprobó el 429 al request 101. Ver
[evidencia P7](experiments/P7_2026-11-28.md).

El contador compartido usa escrituras condicionales DynamoDB y un reloj escalado para
mantener el experimento pequeño. No se midieron contención, capacidad ni coste con varias
aplicaciones reales. La fila DynamoDB, sus marcas de tiempo y el `scope` son instrumentación
del mock, no una recomendación directa de limitador productivo.

## P8 — Circuit breaker, SQS y reanudación

En LocalStack Pro 2026.10.8, al dejar el mapping habilitado con el circuito en OPEN,
cuatro mensajes sintéticos fallaron y llegaron a la DLQ. Al deshabilitar el mapping,
200 mensajes quedaron visibles en la cola, sin incremento de DLQ. Un probe Lambda
controlado cerró HALF_OPEN y los 200 trabajos terminaron tras reanudar con concurrencia 2.
La evidencia está en [P8](experiments/P8_2026-11-30.md).

El SDK rechazó `MaximumConcurrency=1` para SQS; en la configuración probada el mínimo fue
2. El experimento ejecutó el probe manualmente con el mapping pausado. En AWS se debe
verificar la configuración admitida para la modalidad y API usadas; el comportamiento local
no certifica la semántica del mapping administrado.

LocalStack no aceptó `ApproximateAgeOfOldestMessage` en `GetQueueAttributes`. En AWS, la
edad de mensajes se observa normalmente como métrica de CloudWatch. En P8 registramos el
tiempo transcurrido desde la primera subida y desde confirmar el backlog completo, como
estimación local; no es una medición exacta del timestamp de envío de cada mensaje.

## P9 — VersionId y sequencer

LocalStack Pro 2026.10.8 creó `VersionId` diferentes y `get_object(VersionId=...)` devolvió
los bytes esperados de cada PUT. En cambio, los tres eventos `ObjectCreated` de un mismo
run entregaron el mismo `sequencer` (`0055AED6DCD90281E5`), por lo que no se pudo observar
orden temporal usando valores generados por el simulador. La práctica conservó esos valores
como evidencia y usó copias de los eventos reales con `sequencer` sintéticos `A`, `B`, `C`
para validar el comparador condicional de DynamoDB. Esto no es una afirmación sobre el
comportamiento de AWS; hay que verificarlo en AWS antes de depender de la emulación.

La prueba procesó las versiones mediante un Event Source Mapping P9 aislado. Una versión
metadata-only tuvo el mismo SHA-256 que su versión previa, pero un `VersionId` distinto.
El experimento eligió re-procesarla para conservar identidad separada por versión; un
sistema de producción podría separar el almacenamiento de embeddings por hash del flujo de
metadatos, según la semántica y coste deseados.

## P10 — Publicación del índice, ACL y tombstone

La demo publicó v1 (10 chunks), dejó v2 incompleta tras 7/12 escrituras y confirmó que la
búsqueda seguía mostrando solo v1. Al completar v2, el puntero de DynamoDB permitió leer
solo v2; un rollback CAS restauró v1 mientras la política la consideraba válida. El índice
SQLite y sus vectores son simulados. El DeleteMarker se creó en S3, pero el tombstone se
invocó directamente: no se probó una ruta de notificación `ObjectRemoved`.

En la comprobación final del 2026-12-01 LocalStack no respondió al preflight. Por tanto,
la suite completa marcó las 12 pruebas de integración como SKIP; ese resultado no equivale
a una verificación de integración. Véase [evidencia P10](experiments/P10_2026-12-01.md).

## P11 — SQS partial batch response

LocalStack Pro 2026.10.8 aceptó el ESM con `BatchSize=5` y
`FunctionResponseTypes=["ReportBatchItemFailures"]`. La demo confirmó cinco mensajes visibles
antes de habilitar el mapping. Un solo request ID de Lambda procesó cinco mensajes; cuatro
terminaron y el ID del cuarto fue devuelto como fallido. Ese mensaje se recibió tres veces y
acabó en la DLQ; la cola de origen quedó vacía. Esta evidencia verifica el comportamiento del
emulador probado, no sustituye una validación de AWS. Véase
[evidencia P11](experiments/P11_2026-12-05.md).

## P12 — Observabilidad y reconciliación

La reconciliación usa paginación S3 y `Scan` de DynamoDB del endpoint local; los datos son
consistentes con el instante observado, no una transacción distribuida. Los atributos
`Approximate*` de SQS se presentan como aproximados. El panel no inventa métricas de
Invocations/Errors/Duration/Throttles: esta implementación no las recoge desde CloudWatch.
En AWS real deben añadirse métricas Lambda/CloudWatch y alarmas administradas, junto con
retención, permisos y coste. Los recibos de `fundamento-lab-index` son metadata del mock,
no un índice vectorial ni prueba de que una base vectorial externa haya confirmado escrituras.
En la lectura del 2026-12-05, LocalStack rechazó `ApproximateAgeOfOldestMessage` con
`InvalidAttributeName`; P12 lo informa como no disponible (`null`), nunca como edad cero.
