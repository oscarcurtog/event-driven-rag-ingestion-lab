# Fundamento Ingestion Lab

Laboratorio Python 3.12 y LocalStack. El tablero [PLAN.md](../PLAN.md) registra las fases ejecutadas y sus límites. La [spec](../contexto/FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md) prevalece;
[PLAN.md](../PLAN.md) registra ejecución y evidencia. Sin AWS real ni documentos confidenciales.

## Arranque desde cero

Desde la raíz de este repositorio, con Python 3.12 y Docker Desktop instalados:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check
```

Arrancar Docker Desktop y LocalStack desde el Toolkit configurado, publicando el puerto
4566. Si falta licencia (FT-003), revisar autenticación del Toolkit y reiniciar LocalStack
por su interfaz; nunca pegar el token aquí ni usar credenciales AWS reales. Si Docker
está parado (FT-009), abrir Docker Desktop, esperar a que esté listo y repetir preflight.
FT-003 y FT-009 se documentan: no se apaga infraestructura para probarlos.

```bash
.venv/bin/python -m scripts.preflight
.venv/bin/python -m scripts.create_bucket
.venv/bin/python -m scripts.s3_demo
```

La demo sube `fixtures/synthetic/documento.pdf` (texto sintético **no parseable como PDF**)
a `Bucket=fundamento-lab-docs`, `Key=incoming/contrato_000001.pdf`; lista Key, Size,
ETag, LastModified y metadatos, descarga y compara bytes y SHA-256. Muestra NoSuchKey
como fallo esperado, prueba otra región y demuestra versionado en un bucket separado,
`fundamento-lab-versioning-demo`. Crea también un objeto multipart de unos 5 MiB, dos
partes, sin ejecutar carga. Cada repetición añade dos versiones al bucket de demo.
No habilita versionado en el bucket principal, ni crea estados de negocio.

LocalStack tiene persistencia deshabilitada: al reiniciar se pierden recursos y datos.
Repetir estos tres comandos recupera la demo. P2 incluye bootstrap para recrear bucket/cola y reset seguro de la cola.

## Configuración y protecciones

[.env.example](../.env.example) documenta valores, no se carga automáticamente.
Endpoint predeterminado `http://localhost:4566`; `LAB_ENDPOINT_URL` solo admite HTTP
con autoridad exacta `localhost:4566`, `127.0.0.1:4566` o
`localhost.localstack.cloud:4566`, sin rutas, usuario, query ni fragmento.
No se admiten subdominios arbitrarios ni otros puertos.
Región fija `us-east-1` (la demo FT-010 consulta deliberadamente `eu-west-1`).
Los clientes usan credenciales ficticias explícitas `test/test`, token ficticio `test`,
sin cargar perfiles ni `~/.aws`, sin proxies del entorno. STS exige cuenta `000000000000`.
El guard destructivo rechaza nombres sin `fundamento-lab-` antes de mutar.

Preflight comprueba el intérprete, Docker, la salud de S3 y la cuenta STS. Los errores de infraestructura salen
con código distinto de cero y sin traza ni volcado de configuración.

## Verificación

```bash
.venv/bin/ruff check src scripts tests
.venv/bin/ruff format --check src scripts tests
.venv/bin/python -m pytest -m 'not integration' -q
.venv/bin/python -m pytest -m integration -v
.venv/bin/python -m pytest -q
```

Sin LocalStack accesible, integración se muestra como **SKIP**, nunca PASS. Una identidad
incorrecta o endpoint rechazado falla; no se disimula como indisponibilidad. Los tests no
arrancan servicios. La integración usa un bucket temporal aleatorio para probar dos
creaciones concurrentes y dos páginas pequeñas; lo elimina pasando el guard. La prueba
con más de 1.000 objetos queda para P13. Ruff y dependencias directas/transitivas están
fijados en requirements.txt. FT-005 se reproduce creando un venv temporal limpio,
comprobando que `import boto3` falla, instalando requirements y ejecutando unitarios.

P2, sin S3 Events ni Lambda:

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.sqs_demo
.venv/bin/python -m scripts.reset_lab --dry-run
```

La demostración usa visibilidad de 2 segundos para hacer visible la reentrega y deja
4 días de retención como configuración observada. `delete_message` confirma mediante
el ReceiptHandle de la recepción actual. `reset_lab --confirm` elimina solo la cola del
laboratorio; los objetos S3 quedan intactos.

P3/P4, despliegue y prueba Lambda:

```bash
.venv/bin/python -m scripts.configure_s3_events
.venv/bin/python -m scripts.deploy_lambda
.venv/bin/python -m scripts.lambda_demo
.venv/bin/python -m scripts.lambda_failure_demo
.venv/bin/python -m scripts.lambda_auto_retry_demo
```

La demo de fallo espera la visibilidad configurada (30 s), pausa temporalmente el mapping,
observa el mensaje de nuevo, limpia el mensaje sintético y reactiva el mapping. P4 demuestra
reintento automático: el mismo MessageId aparece en logs con un `attempt_id` diferente.

P5 añade clasificación básica de PDF, política de reintentos y DLQ. El fixture
`documento-valido.pdf` solo valida la cabecera `%PDF-`; no es un parser de producción.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.configure_s3_events
.venv/bin/python -m scripts.deploy_lambda
.venv/bin/python -m scripts.lambda_dlq_demo
.venv/bin/python -m scripts.replay_dlq --dry-run --max-messages 3
```

La práctica sube un PDF sintético válido y otro corrupto mediante S3. El válido se procesa;
el corrupto produce `PermanentParseError`, se relanza y, tras las recepciones fallidas,
SQS lo mueve a `fundamento-lab-ingestion-dlq`. Lambda escribe diagnóstico en sus logs;
SQS conserva el evento original y atributos de recepción. `replay_dlq --dry-run` lee hasta
10 mensajes y los vuelve a dejar visibles sin reenviarlos. `--confirm` reenvía un único
mensaje solo cuando el objeto sigue en la misma versión (VersionId o ETag); cada mensaje
admite como máximo un replay manual. El replay confirmado no forma parte de la comprobación
automática. FT-048 tiene una prueba negativa unitaria del contrato ACK/retry, no una
inyección en el mapping real; FT-050 (timeout forzado) no se ejecutó.

P6 añade el ledger DynamoDB y los locks condicionales:

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.deploy_lambda
.venv/bin/python -m scripts.ledger_demo
```

`ledger_demo` comprueba veinte propietarios concurrentes en DynamoDB y una recuperación
de lease con reloj simulado. Después pausa temporalmente el Event Source Mapping, sube un
PDF válido, invoca el worker dos veces con distintos MessageId y devuelve el mapping a su
estado inicial. Al reanudarse, el evento S3 real también se procesa como duplicado. El
ledger identifica el trabajo por documento + revisión de origen + `pipeline_version`; el
MessageId SQS solo sirve para correlación. Antes de P9, cuando no hay `VersionId`, usa ETag
como revisión provisional, nunca como SHA-256 del contenido. La tabla no configura TTL:
no queremos que la limpieza eventual borre el historial de trabajos completados.

P7 añade un generador de vectores determinista `MOCK_VECTOR` y una cuota compartida guardada
en DynamoDB. El worker hace cinco solicitudes simuladas por PDF; no se conecta a Bedrock ni
a otro proveedor real. El límite compartido cuenta solicitudes en una ventana móvil y espera
cuando se alcanza la cuota. Los modos configurables permiten inyectar 429, 503, timeout,
400, outage, pico de latencia y respuesta inválida. Batching y tamaño máximo de payload se
pueden ajustar por variables de entorno `LAB_EMBEDDING_*`.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.configure_s3_events
.venv/bin/python -m scripts.deploy_lambda
.venv/bin/python -m scripts.embedding_demo
```

La demo confirma primero que, sin espera del limitador, la solicitud 101 supera el límite
de 100 RPM y recibe 429. Después crea 26 PDFs sintéticos por escenario (130 solicitudes),
deja que SQS acumule la ráfaga y compara `MaximumConcurrency=2`, `10` y `20`. La escala del
reloj se acelera para que la prueba termine en LocalStack. La métrica `max_in_flight` informa
la concurrencia que sí observó el mock; `MaximumConcurrency` es solo el tope configurado.
Los objetos sintéticos y mensajes DLQ se conservan para inspección; el script no hace carga
masiva ni borra datos.

Consultar [registro y límites de P7](experiments/P7_2026-11-28.md) y la decisión del
limitador en [ADR-005](adr/ADR-005-shared-embedding-rate-limiter.md).

P8 usa una Lambda, bucket, cola y DLQ dedicados bajo `fundamento-lab-p8-*`. El circuit
breaker guarda `CLOSED`, `OPEN` o `HALF_OPEN` en DynamoDB. La demo ejecuta un control
negativo con el mapping habilitado, pausa el consumidor durante una carga sintética, hace un
probe controlado y reanuda con concurrencia 2. Por defecto usa 200 documentos para una
práctica rápida; para reproducir la aceptación P8 de cinco minutos y 1.000 mensajes usa los
parámetros del ejemplo inferior. Todos los documentos son sintéticos; el proveedor de
embeddings sigue siendo un mock.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.p8_demo
.venv/bin/python -m scripts.p8_demo --paused-documents 1000 --outage-seconds 300
```

Los scripts operativos `pause_consumer` y `resume_consumer` actúan sobre la cola principal
por defecto. La demo P8 los invoca con su cola aislada. `resume_consumer` empieza con
`MaximumConcurrency=2`, el mínimo aceptado por el mapping probado. Ver
[evidencia P8](experiments/P8_2026-11-30.md), [ADR-006](adr/ADR-006-circuit-breaker-and-pause.md)
y [runbook RB-03](runbooks/RB-03-embeddings-outage.md).
La prueba de escala de aceptación está registrada [aquí](experiments/p8-scale-2026-12-01.md).

P9 usa recursos aislados `fundamento-lab-p9-*`. Bootstrap crea el bucket con versionado,
la cola y la tabla DynamoDB de watermark; `p9_demo` conecta eventos S3 con SQS y la Lambda,
y prueba tres PUTs, una reentrega duplicada y un evento antiguo. Conserva los objetos
sintéticos y deja el mapping habilitado.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.p9_demo
```

La evidencia P9 incluye el límite observado de `sequencer` en LocalStack y distingue los
valores reales del simulador de los valores controlados usados para probar el comparador.
Ver [experimento P9](experiments/P9_2026-12-01.md).

P10 simula un índice de chunks en SQLite temporal y mantiene el selector de versión activa
en DynamoDB. La demo falla v2 después de 7/12 chunks, comprueba que las consultas siguen
devolviendo solo v1, completa y publica v2, y prueba rollback, ACL y tombstone. No ejecuta
cargas por defecto ni toca el bucket principal.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.p10_demo
```

Consultar [experimento P10](experiments/P10_2026-12-01.md) y
[ADR-007](adr/ADR-007-versioned-publishing-and-mock-index.md).

P11 despliega un worker y una cola aislados para probar lotes de cinco mensajes. La demo
pausa el mapping mientras prepara cuatro PDFs sintéticos válidos y uno inválido; al habilitarlo,
Lambda informa solo el `messageId` fallido con `ReportBatchItemFailures`. La cola y la DLQ
usan nombres únicos por ejecución para no mezclar mensajes entre prácticas.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.p11_demo
```

La evidencia incluye los logs de la invocación con los cinco registros y el reintento del
único mensaje fallido: [experimento P11](experiments/P11_2026-12-05.md).

P12 añade una constancia DynamoDB por `processing_id` para confirmar que terminó el mock de
embeddings; no guarda vectores. El worker registra logs JSON con `document_id`,
`processing_id`, `attempt_id`, correlación, fase y duración, y oculta la key original usando
un hash. `scripts.reconcile` compara el inventario `incoming/*.pdf` con el ledger y los
recibos; `scripts.p12_demo` crea cuatro objetos aislados para enseñar un caso completo y
tres discrepancias. También muestra el contraejemplo AC-11 como snapshot sintético; no
carga 1.000 objetos.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.p12_demo
.venv/bin/python -m scripts.reconcile
```

Los contadores de SQS se marcan aproximados; ledger y recibos se leen de DynamoDB. El script
no presenta métricas Lambda como CloudWatch: LocalStack no las aporta a este panel. Ver
[runbook de reconciliación](runbooks/RB-01-reconciliation.md) y
[respuesta a alertas](runbooks/RB-02-observability-alerts.md), además del
[experimento P12](experiments/P12_2026-12-05.md).

P13 integra recursos aislados `fundamento-lab-p13-*`, genera PDFs sintéticos reproducibles
con semilla y hashes, los sube bajo un prefijo único y mide el recorrido hasta ledger, recibo
y logs. No ejecuta carga por defecto: el baseline de 1.000 objetos requiere invocación
explícita y tarda varios minutos en LocalStack.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.run_load_test --count 1000 --seed mi-semilla --timeout-seconds 1200
```

El runner exige colas aisladas vacías, nunca las purga, y deja los artefactos sintéticos para
inspección. No usar con un endpoint distinto del LocalStack protegido por el preflight. El
baseline de 1.000 ya está ejecutado; los escenarios de duplicados, fallos/outage, latencia
variable, updates y deletes siguen pendientes. Consultar [evidencia P13](experiments/P13_2026-12-05.md)
y [reporte baseline](experiments/LOAD_1000_20261205T212556Z_20261205T212556Z-b8cdbf.md).

P14 prepara un bucket versionado y un router DynamoDB aislados. `p14_demo` toma un snapshot de
versiones S3, construye Blue/Green con vectores mock diferentes, simula cambios mientras se
construye Green, aplica catch-up por documento y compara ambos resultados antes de cambiar el
puntero. El cambio de índice y modelo ocurre en una única escritura condicional. La demo hace
rollback a Blue tras mantenerlo actualizado con los mismos deltas.

```bash
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.p14_demo
```

Los documentos sintéticos quedan en `fundamento-lab-p14-docs` bajo un prefijo por ejecución;
los índices SQLite son temporales. Los cambios/sequencers del diario son simulados para
controlar el orden del experimento, no son notificaciones S3 reales. Ver
[evidencia P14](experiments/P14_2026-12-06.md).

Consultar [identidad S3](s3-identidad.md), [límites de emulación](localstack-vs-aws.md)
y [evidencia P0/P1](experiments/P0_P1_2026-11-20.md).
