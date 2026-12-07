# PLAN — Fundamento Ingestion Lab

Tablero de ejecución del laboratorio. El diseño, la teoría, los 125 casos de fallo (FT), los criterios Given/When/Then (AC) y los runbooks (RB) están en la especificación maestra, que prevalece sobre este plan:

**Spec:** [contexto/FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md](contexto/FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md), citada aquí como `spec §n`.

**Estados:** `TODO` · `IN PROGRESS` · `DONE` · `BLOCKED`. Una tarea pasa a `DONE`, o una prueba a `PASS`, solo después de ejecutar la comprobación y anotar la evidencia (spec §0.8).

## Reglas de trabajo

- Solo LocalStack (`http://localhost:4566`). Nada en AWS real. El código falla cerrado si el endpoint no es local (spec §0.3).
- Una fase cada vez. Al cerrarla, informe con el formato de spec §16 y parada hasta que el usuario la valide (spec §0.4, §16).
- `un repositorio privado adyacente` no se toca y su `.venv` no se reutiliza (spec §0.2).
- Operaciones destructivas solo sobre recursos `fundamento-lab-*` (spec §0.10).
- Primero el mínimo código demostrable, sin abstracciones prematuras (spec §0.5).
- Los tests de carga solo se lanzan de forma explícita (spec §0.17).
- Las cifras de capacidad, coste y latencia son hipótesis de laboratorio. LocalStack no certifica paridad con AWS (spec §0.6, §0.7, §0.14).

## Definición de terminado (todas las fases)

Basada en spec §20 «Al terminar» y §16:

1. Tests ejecutados y resultado real (PASS / FAIL / SKIP) anotado en el [registro de evidencias](#registro-de-evidencias).
2. El fallo inyectado de la fase se comporta como estaba previsto.
3. README actualizado con los comandos exactos.
4. A partir de P2, `scripts/bootstrap.py` recrea los recursos de la fase, porque la persistencia de LocalStack está deshabilitada.
5. Diferencias LocalStack vs AWS real anotadas en `docs/localstack-vs-aws.md`, que se crea al observar la primera.
6. Cada experimento queda en `docs/experiments/` con hipótesis, configuración, observación, explicación y límites de validez (spec §0.13).
7. Informe al usuario con el formato de spec §16 y parada.

## Tablero

| Fase | Nombre | Bloque | Estado |
|---|---|---|---|
| P0 | Preflight, protección del entorno y esqueleto | Núcleo | DONE |
| P1 | S3: bucket, upload, list, get, key y versionado básico | Núcleo | DONE |
| P2 | SQS: cola y mensajes manuales | Núcleo | DONE |
| P3 | S3 Event Notifications → SQS | Núcleo | DONE |
| P4 | Lambda: primer worker de un mensaje | Núcleo | DONE |
| P5 | Errores, reintentos y DLQ | Núcleo | DONE |
| P6 | Ledger DynamoDB, race conditions e idempotencia | Núcleo | DONE |
| P7 | Embeddings mock, concurrencia y backpressure | Núcleo | DONE |
| P8 | Circuit breaker, pausa/reanudación y DLQ storms | Núcleo | DONE |
| P9 | S3 Versioning, SHA-256 y actualizaciones | Staff | DONE |
| P10 | Índice mock, activación segura, borrados y ACL | Staff | DONE |
| P11 | Batching SQS y partial batch response | Staff | DONE |
| P12 | Observabilidad, métricas de negocio y alertas | Staff | IN PROGRESS |
| P13 | Load test reproducible: 1.000 documentos | Staff | IN PROGRESS |
| P14 | Reindexación Blue-Green, Canary/Shadow, backfill + catch-up | Staff | IN PROGRESS |
| P15 | Hardening: runbooks, costes, seguridad y ADRs | Staff | DONE |
| P16 | Escenario SaaS externo | Aparcada | BLOCKED: no se desarrolla hasta que se pida (spec §1.2) |

Las fases P0–P8 son el núcleo y P9–P15 desarrollan el nivel Staff. Un objetivo opcional no bloquea la siguiente fase si queda documentado (spec §8).

## Estado de partida (inspección 2026-11-20)

**Entorno:** Python 3.12.14 en `.venv` · boto3 1.44.7 · pytest 9.2.0 · LocalStack Pro 2026.10.8 con `persistence: disabled` · contenedor `localstack-aws` healthy · rama `main` sin commits.

El trabajo hecho antes de recibir la spec se reubica en P0 y P1:

| Elemento | Qué hace hoy | Fase | Ajuste pendiente |
|---|---|---|---|
| `scripts/aws_clients.py` | Clientes Boto3 con endpoint local obligatorio, credenciales ficticias fijas y comprobación de la cuenta `000000000000` | P0 | Mover a `src/ingestion_lab/` junto a `config.py`. Restringir el allowlist a host **y** puerto |
| `scripts/phase0_s3_bucket.py` | Health, STS, bucket idempotente y listado paginado | P0 + P1 | Separar en `scripts/preflight.py` (P0) y `scripts/create_bucket.py` (P1) |
| `tests/test_phase0_s3.py` | 7 tests: 3 unitarios del guard y 4 de integración | P0 + P1 | Repartir en `tests/unit/` y `tests/integration/` con marcador |
| `pytest.ini`, `requirements.txt`, `scripts/__init__.py` | Configuración de tests y dependencias | P0 | Fijar la versión de pytest y elegir formatter |
| Bucket `fundamento-lab-docs` | Existe en LocalStack | P1 | Desaparece si se reinicia LocalStack. Se recrea con el script |

Este plan sustituye al primer borrador de 8 fases. Equivalencias con las fases antiguas: 0 → P0+P1 · 1 → P2+P3+P5 · 2 → P4 (+P11) · 3 → P6 (+P9) · 4 → P7 (+P10) · 5 → P13 · 6 → P5+P8+P11 · 7 → P12. Los nombres de recursos pasan a ser los de spec §4 (por ejemplo `fundamento-lab-ingestion-queue`, no `fundamento-lab-ingest`).

---

## P0 — Preflight, protección del entorno y esqueleto · DONE

**Objetivo:** que todo se ejecute solo contra el LocalStack del Mac y que el entorno sea repetible (spec §8 P0).

| ID | Tarea | Estado |
|---|---|---|
| P0.1 | Inspeccionar repo y entorno sin modificar nada: Python, boto3, health de LocalStack, git | DONE |
| P0.2 | `AGENTS.md` breve que remita a la spec y a este plan; sin `CLAUDE.md` según el traspaso | DONE |
| P0.3 | Configuración centralizada en `src/ingestion_lab/config.py`: endpoint, región `us-east-1` y nombres de recursos de spec §4. Mover `aws_clients.py` a `src/ingestion_lab/`. Añadir `.env.example` sin secretos | DONE |
| P0.4 | Guard que falla cerrado: allowlist explícita `host:puerto` (`localhost:4566`, `127.0.0.1:4566`, `localhost.localstack.cloud:4566`), credenciales ficticias fijas que nunca se leen del entorno y cuenta `000000000000`. Ya existe una versión parcial | DONE |
| P0.5 | `scripts/preflight.py`: imprime `sys.executable`, la versión de Python y la de boto3, y el estado de LocalStack (sin token) y de Docker. Comprueba que el intérprete pertenece al `.venv` del laboratorio. La comprobación de estado de un repositorio adyacente fue histórica y se retiró en P15 para permitir una instalación independiente. Si algo falla, sale con código ≠ 0 y un diagnóstico claro | DONE |
| P0.6 | Guard de recursos destructivos que rechaza nombres sin el prefijo `fundamento-lab-`. Lo usará `reset_lab.py` en P2 | DONE |
| P0.7 | Dependencias reproducibles: `requirements.txt` con versiones fijadas y formatter/linter elegido a conciencia (propuesta: `ruff`) | DONE |
| P0.8 | Separar `tests/unit/` y `tests/integration/`. Marcador `integration` que se salta si LocalStack no responde, mostrado como SKIP y nunca como PASS | DONE |
| P0.9 | README con el arranque desde cero: venv, dependencias, preflight y tests | DONE |
| P0.10 | Repo limpio: revisar `.gitignore` y comprobar que no hay credenciales ni temporales | DONE |

No se crean `infra/`, Makefile, Terraform ni Docker Compose. El aprovisionamiento se hará con scripts Boto3 (spec §8 P0.4 y P0.10).

**Aceptación (spec P0):**
- [x] El preflight imprime la versión de Python, la de boto3 y el estado de LocalStack sin revelar secretos.
- [x] Se comprueba que `un repositorio privado adyacente` sigue intacto.
- [x] El README tiene instrucciones de arranque desde cero.
- [x] El repo no contiene credenciales ni temporales.
- [x] Fallo deliberado: con un endpoint inválido o LocalStack apagado, el error es claro y no hay fallback a AWS real.

**Fallos inyectados:**
- [x] FT-001 LocalStack inaccesible (ConnectionRefusedError simulado, sin apagar servicio): código de salida ≠ 0 y mensaje sin credenciales.
- [x] FT-002 Endpoint de AWS real: se rechaza antes de crear el cliente. Un test unitario verifica que Boto3 no llega a invocarse.
- [ ] FT-003 Token de licencia ausente: solo se documenta el procedimiento de recuperación en el README. No se ejecuta para no tumbar LocalStack.
- [x] FT-004 Python incorrecto o fuera de `.venv`: el preflight lo detecta y explica qué intérprete se está usando.
- [x] FT-005 venv limpio sin dependencias: la instalación se reproduce con los comandos del README.
- [x] FT-008 Reset sobre `cliente-prod-bucket`: se aborta sin mutación y se registra `refused unsafe resource`.
- [ ] FT-009 Docker parado: solo procedimiento en README; NO EJECUTADO para no detener infraestructura.
- [x] FT-125 Test deshabilitado o saltado: el informe lo muestra como SKIP o FAIL, nunca como PASS.

**Pregunta:** «¿Por qué preferimos fallar antes que dejar que Boto3 caiga silenciosamente en AWS real?»

---

## P1 — S3: bucket, upload, list, get, key y versionado básico · DONE

**Objetivo:** dominar el almacenamiento de origen y la identidad de un objeto (spec §8 P1). Arranca con el «Paso 7» del tutorial, `scripts/create_bucket.py`, en versión idempotente (spec §9.2).

| ID | Tarea | Estado |
|---|---|---|
| P1.1 | `scripts/create_bucket.py` crea `fundamento-lab-docs`. Si ya existe es un éxito idempotente; cualquier otro error se propaga. Create directo, admite solo `BucketAlreadyOwnedByYou`; LocalStack devuelve 200 al recrear bucket propio, sin distinguir nuevo/existente | DONE |
| P1.2 | Fixture sintético pequeño en `fixtures/synthetic/`, marcado explícitamente como documento de prueba. Al principio puede ser texto con extensión `.pdf` marcado como no parseable (spec §6.1) | DONE |
| P1.3 | Subir el archivo local `documento.pdf` a la key `incoming/contrato_000001.pdf`, para que nombre local y key sean distintos | DONE |
| P1.4 | Listar con `list_objects_v2` mostrando `Key`, `Size`, `ETag`, `LastModified` y metadatos. Ya existe el listado paginado | DONE |
| P1.5 | Descargar con `get_object(Bucket, Key)` y comparar el SHA-256 con el del archivo de origen | DONE |
| P1.6 | `get_object` de una key inexistente: `NoSuchKey` se gestiona con un error claro y nada se marca `COMPLETED` | DONE |
| P1.7 | Versionado básico: mostrar `VersionId` tras dos sobrescrituras de la misma key. **Decisión provisional aplicada:** bucket separado `fundamento-lab-versioning-demo`; principal sin versionado hasta P9 | DONE |
| P1.8 | Documentar `Bucket`, `Key`, `Prefix`, `VersionId`, `ETag` y SHA-256 con ejemplos reales en `docs/s3-identidad.md`, incluido el ETag de una subida multipart | DONE |
| P1.9 | Paginación: el listado ya usa paginator. Probadas dos páginas pequeñas; la prueba con más de 1.000 objetos se hace en P13 | DONE |

**Aceptación (spec P1):**
- [x] create, list y get pasan.
- [x] El hash del objeto descargado coincide con el del origen.
- [x] No se ha creado nada en AWS real.
- [x] Fallo deliberado: `NoSuchKey` se gestiona sin marcar `COMPLETED`.

**Fallos inyectados:**
- [x] FT-010 Región inconsistente: bucket creado en `us-east-1` y consultado desde otra región. Se observa y se documenta el comportamiento.
- [x] FT-011 Key distinta del nombre de archivo: se trabaja con la key, y lectura y hash coinciden.
- [x] FT-027 ETag multipart: la identidad del contenido es el SHA-256 propio, no el ETag.

**Fuera de alcance todavía:** notificaciones, SQS, Lambda, DynamoDB y embeddings.

---

## Backlog de fases futuras

Cada fase se detalla en una tabla de tareas cuando se activa. Hasta entonces muestra el objetivo, lo que entra, la aceptación, los FT asignados y los ADR y RB. Las tareas completas están en spec §8.

### P2 — SQS: cola y mensajes manuales · DONE

- **Objetivo:** entender un mensaje SQS sin S3 Events todavía.
- **Incluye:**
  - Cola estándar `fundamento-lab-ingestion-queue`, y la diferencia entre nombre, URL y ARN.
  - Mensaje manual sintético con `bucket`, `key` y `event_type`.
  - `receive_message`: body, MessageId y ReceiptHandle.
  - VisibilityTimeout: el mensaje se vuelve invisible y reaparece si no hay ACK.
  - `delete_message` explícito.
  - `MessageRetentionPeriod` con un ejemplo documental.
  - Primera versión de `scripts/bootstrap.py` (bucket + cola, solo crea lo que falta) y de `scripts/reset_lab.py` (`--dry-run`, confirmación, solo `fundamento-lab-*`).
- **Aceptación:** envío, recepción, invisibilidad y borrado demostrados sin Lambda.
- **Fallo deliberado:** sin `delete_message` el mensaje vuelve y sube `ApproximateReceiveCount`.
- **FT:**
  - FT-006: reinicio de LocalStack, bootstrap recrea los recursos.
  - FT-007: dos bootstrap simultáneos, resultado idempotente.
- **Pregunta:** «¿Por qué SQS no guarda el PDF y qué diferencia hay entre leer y confirmar el mensaje?»

### P3 — S3 Event Notifications → SQS · DONE

- **Objetivo:** automatizar el aviso de creación y ver el payload real.
- **Incluye:**
  - Queue policy para que `s3.amazonaws.com` pueda enviar desde el bucket.
  - Notificación `s3:ObjectCreated:*` con `prefix=incoming/` y `suffix=.pdf`.
  - Leer el evento en SQS sin Lambda: `Records[*].s3.bucket.name`, `.object.key`, `eventName`, `eventTime`, y `versionId`/`sequencer` si existen.
  - URL-decode de la key.
  - Sobrescritura de la misma key.
  - Diferencias entre el payload emulado y el oficial de AWS.
  - Los deletes van en una prueba aparte, más adelante.
  - bootstrap añade la policy y la notificación.
- **Aceptación:**
  - AC-01.
  - Los filtros aceptan y rechazan lo que deben.
  - Se recupera el objeto usando la key del evento.
- **Fallos:** política de cola incorrecta, key codificada sin decodificar, notificación duplicada, prefijo equivocado.
- **FT:**
  - FT-012: key con espacio y `+`.
  - FT-013: PDF en `processed/` no dispara.
  - FT-014: `.png` en `incoming/` no dispara.
- **ADR:** ADR-001, S3→SQS Standard frente a S3→Lambda directo y S3→EventBridge→SQS.
- **Pregunta:** «Si subes 1.000 PDFs, ¿qué llega a SQS: mil PDFs o notificaciones identificando objetos?»

### P4 — Lambda: primer worker de un mensaje · DONE

- **Objetivo:** que el Event Source Mapping consuma por nosotros.
- **Incluye:**
  - Lambda Python mínima `fundamento-lab-ingestion-worker` con logs estructurados (`event_id`, `bucket`, `key`, `attempt_id`).
  - Event Source Mapping SQS→Lambda con `BatchSize=1`.
  - Endpoint de LocalStack **desde dentro** del contenedor Lambda, sin usar `localhost` a ciegas. Hay que verificar qué variables inyecta LocalStack 2026.10.8 y ampliar el allowlist del guard de forma explícita. También hay que verificar la arquitectura (Apple Silicon).
  - Parsear SQS→S3 anidado, validar la key y descargar de S3.
  - `process_document()` sin embeddings.
  - Éxito: la integración hace el ACK. Excepción: el mensaje vuelve tras el VisibilityTimeout.
  - Comparar `try/except/log/raise` con la versión sin `raise`.
  - Coordinar el timeout de la Lambda con el VisibilityTimeout (la guía de AWS pide visibilidad ≥ 6 × timeout; verificar).
  - bootstrap añade la Lambda y el Event Source Mapping.
- **Aceptación:**
  - Una subida dispara la Lambda.
  - Los logs llevan la identidad documental.
  - El ACK solo llega tras el éxito.
  - Un error repetible provoca reintento.
  - AC-02 en su parte de ACK (el ledger `COMPLETED` llega en P6) y AC-03.
- **Fallos:** parsing de `Records`, key URL-encoded, endpoint `localhost` incorrecto, error devorado, permisos o rol en la emulación.
- **FT:**
  - FT-031: ACK en éxito (la parte `COMPLETED` se completa en P6).
  - FT-032: fallo sin ACK.
  - FT-047: excepción no capturada.
  - FT-048: excepción tragada (test negativo).
  - FT-049: excepción capturada y relanzada.
  - FT-050: timeout de la Lambda.
- **ADR:** ADR-002, Lambda frente a ECS/Fargate y Step Functions.
- **Pregunta:** «¿Quién elimina realmente el mensaje SQS después de terminar Lambda: DynamoDB o el Event Source Mapping?»

### P5 — Errores, reintentos y DLQ · DONE

- **Objetivo:** evitar bucles infinitos sin ocultar fallos.
- **Incluye:**
  - DLQ `fundamento-lab-ingestion-dlq` con RedrivePolicy `maxReceiveCount=3` en el laboratorio. AWS recomienda un margen mayor con Lambda; verificarlo y documentarlo.
  - `PermanentParseError` frente a `TransientEmbeddingError`.
  - Un fallo repetido acaba en la DLQ sin bloquear a los demás.
  - Inspeccionar la DLQ y trazar `document_id`, motivo, intentos y timestamp.
  - `scripts/replay_dlq.py` con `--dry-run`, guarda de versión y sin replay infinito.
  - La DLQ sola no diagnostica nada: hacen falta logs y ledger.
  - Un error devorado produce una falsa finalización (test negativo).
  - VisibilityTimeout y `BatchSize=1` en configuración versionada.
  - Preparar `ReportBatchItemFailures` sin activarlo. La spec dice «para P10», pero el batching está en P11.
- **Aceptación:**
  - AC-04.
  - Un PDF corrupto va a la DLQ tras las recepciones configuradas.
  - Un segundo PDF correcto se procesa.
  - El fallo se puede diagnosticar.
- **FT:**
  - FT-015: objeto vacío.
  - FT-016: objeto demasiado grande.
  - FT-023: evento S3 malformado (`BAD_EVENT`).
  - FT-025: AccessDenied de S3 (SIMULATED).
  - FT-034: VisibilityTimeout largo.
  - FT-035: mensaje poison.
  - FT-036: límite de `maxReceiveCount`.
  - FT-037: replay de la DLQ tras el fix.
  - FT-038: replay sin fix.
  - FT-043: JSON fuera de esquema (`BAD_SCHEMA`).
  - FT-044: bucket fuera del allowlist.
  - FT-051: `MemoryError` simulado.
  - FT-052: error de extracción (`PermanentParseError`).
- **Pregunta:** «Si 1.000 PDFs buenos fallan por Bedrock caído, ¿qué sucede si solo tenemos una DLQ y reintentos rápidos?»

**Cierre P5:** observado el camino real S3→SQS→Event Source Mapping→Lambda. Un objeto existente
con contenido inválido lanza `PermanentParseError`; el handler registra y relanza el error,
SQS lo reintenta y lo mueve a DLQ. Un PDF válido subido durante la misma práctica termina con
log de SHA-256. `replay_dlq --dry-run` inspecciona mensajes y deja los mensajes visibles; el
replay confirmado está limitado a un mensaje por ejecución, bloquea un segundo replay manual
y compara VersionId o ETag con el objeto actual. `TransientEmbeddingError` queda como tipo
de fallo para cuando el laboratorio incorpore esa dependencia; aún no se simula Bedrock.
`ReportBatchItemFailures` no se activa con BatchSize=1. FT-048 tiene una prueba negativa
unitaria del contrato ACK/retry (no una inyección real en el mapping); FT-050 no se ejecutó.

### P6 — Ledger DynamoDB, race conditions e idempotencia · DONE

- **Objetivo:** que eventos duplicados y workers concurrentes no dupliquen efectos.
- **Incluye:**
  - Tabla `fundamento-lab-ingestion-state` con clave por versión y pipeline (spec §5.1).
  - Identificadores de spec §4.2 en `src/ingestion_lab/identifiers.py`.
  - `acquire_lock(processing_id, owner_token, lease_ttl)` con `ConditionExpression` atómica.
  - `mark_completed` condicionado a `owner_token` y `mark_retryable` sin destruir evidencia.
  - Tratamiento de `ConditionalCheckFailedException`:
    - `COMPLETED`: no-op.
    - En curso: sin ACK indebido.
    - Lease expirado: se retoma.
  - 20 workers simultáneos dan un solo propietario.
  - Caída tras `PROCESSING`, con reloj inyectable.
  - Caída tras indexar, y caída tras `COMPLETED` pero antes del ACK.
  - Fencing frente al escritor obsoleto.
  - `ApproximateReceiveCount` no es lo mismo que los intentos de la aplicación.
  - Por qué TTL no es un temporizador y por qué get + put no es seguro.
  - `pipeline_version` forma parte de la identidad.
- **Aceptación:**
  - AC-02 completo, AC-05, AC-06 y AC-07.
  - 20 intentos concurrentes dan un propietario, ninguna segunda indexación y recuperación tras crash.
  - Fallo complejo: A, vivo tras expirar su lease, no puede marcar `COMPLETED` ni mover `active_version`.
- **FT:**
  - FT-019: evento duplicado.
  - FT-020: duplicado con otro messageId.
  - FT-024: `NoSuchKey` reflejado en el ledger.
  - FT-033: VisibilityTimeout corto.
  - FT-039: dos consumidores.
  - FT-057: fallo al registrar `COMPLETED`.
  - FT-061: race read-then-write (test negativo).
  - FT-062: adquisición condicional con 20 procesos.
  - FT-063: muere en `PROCESSING`.
  - FT-064: TTL tardío.
  - FT-065: owner token incorrecto.
  - FT-066: lease expira con A vivo.
  - FT-067: lock demasiado corto.
  - FT-068: lock demasiado largo.
  - FT-069: duplicado en `COMPLETED`.
  - FT-070: duplicado en `PROCESSING`.
  - FT-072: nuevo pipeline con el mismo hash.
  - FT-073: caída tras indexar.
  - FT-074: caída tras `COMPLETED` y antes del ACK.
  - FT-075: throttle de DynamoDB.
  - FT-076: sin conectividad con DynamoDB, falla cerrado.
- **ADR:** ADR-003 (DynamoDB como ledger) y ADR-004 (idempotencia por versión + pipeline).
- **RB:** RB-04.
- **Pregunta:** «¿Quién ejecuta la condición de idempotencia: otra Lambda o DynamoDB?»

**Cierre P6:** `fundamento-lab-ingestion-state` se crea desde `bootstrap.py`. El worker deriva
`document_id` y `processing_id` de bucket/key, revisión de origen y pipeline; usa ETag como
revisión provisional mientras S3 Versioning está pendiente de P9. DynamoDB concede el lease
con `UpdateItem` + `ConditionExpression`, registra `RETRYABLE`/`COMPLETED` y exige el
`owner_token` actual al finalizar. La demo local mostró un solo lock entre 20 workers,
recuperación al expirar un lease, rechazo del owner antiguo y un evento repetido reconocido
como duplicado tanto en invocación directa como al llegar desde S3→SQS→ESM. El ledger guarda
el SHA-256 calculado, no confunde ETag con hash de contenido. Aún no hay side effects de
embeddings/índice; no se afirma exactly-once entre servicios.

### P7 — Embeddings mock, concurrencia y backpressure · DONE

- **Objetivo:** modelar la cuota compartida y la saturación sin un modelo real.
- **Incluye:**
  - `src/ingestion_lab/mock_embedding.py` determinista (`MOCK_VECTOR`) con todos los parámetros de spec §6.3: latencia, RPM, req/doc, batch, `failure_rate` con semilla, throttling, outage, 429/503/timeout/400, `latency_spike`, `partial_response` y `corrupt_embedding`.
  - Contadores `actual_rpm`, `throttled` e `in_flight`.
  - `MaximumConcurrency` del Event Source Mapping (verificar el rango soportado), comparando 2, 10 y 20 frente a 100 RPM.
  - Rate limiter compartido simple: sin Redis y sin prometer comportamiento distribuido.
  - 5 req/doc y 10 s/doc, con escala de tiempo para tests rápidos.
  - Concurrencia no es RPM.
  - Batching y límites de payload.
- **Aceptación:**
  - Con limitador no se supera la cuota simulada.
  - Sin limitador se ve el fallo.
  - Procesamiento completo bajo carga sin pérdida.
- **FT:**
  - FT-045: concurrencia mayor que la cuota.
  - FT-053: PDF escaneado sin texto.
  - FT-054: texto anómalamente corto.
  - FT-055: vector NaN o de dimensión incorrecta.
  - FT-079: 100 RPM con carga de 130.
  - FT-080: concurrencia 20.
  - FT-081: concurrencia 2.
  - FT-082: ráfaga en el mismo segundo.
  - FT-083: cuota compartida entre apps.
  - FT-090: batches grandes.
  - FT-091: 429 transitorio con backoff y jitter.
  - Opcionales: FT-084 (prioridad online), FT-085 (horario con tráfico inesperado), FT-089 (limitador central caído) y FT-093 (autoescalado del mock).
- **Experimentos:** E2 y E4 (opcional).
- **ADR:** ADR-005.
- **Pregunta:** «Si 20 Lambdas tardan 10 s/doc y cada PDF envía 5 llamadas, ¿por qué 20 de concurrencia no significa 20 RPM?»
- **Evidencia ejecutada (2026-11-28):** demo S3→SQS→Lambda con 26 documentos/130
  solicitudes en cada uno de los escenarios `MaximumConcurrency=2/10/20`; todos los
  documentos `COMPLETED`, sin reintentos de negocio ni solicitudes extra. Pico observado
  de peticiones en vuelo: 2/4/5; máximo RPM observado: 10/15/15 bajo la cuota de 100. El
  emulador no saturó RPM en esos recorridos, limitación detallada en
  `docs/experiments/P7_2026-11-28.md`. La prueba negativa rechazó la solicitud 101 con 429.
  Suite completa: 51 passed; Ruff y formato PASS. ADR-005 documenta el contador compartido.
  No se corrieron 1.000 documentos (P13) ni se inyectó una outage en el mapping real.

### P8 — Circuit breaker, pausa/reanudación y DLQ storms · DONE

- **Objetivo:** proteger la ingesta ante una caída generalizada de embeddings.
- **Incluye:**
  - Circuit breaker CLOSED/OPEN/HALF_OPEN que se abre tras un umbral de errores de dependencia.
  - Demostrar que OPEN no detiene el Event Source Mapping.
  - `scripts/pause_consumer.py` y `scripts/resume_consumer.py`.
  - Invocaciones que siguen en curso tras la pausa.
  - 1.000 documentos subidos durante la pausa quedan en SQS durante cinco minutos.
  - Probe HALF_OPEN y reanudación gradual, sin thundering herd.
  - Backlog, edad de los mensajes y retención.
  - Un PDF corrupto no es un outage.
  - La automatización con alarmas es opcional.
- **Aceptación:**
  - AC-10.
  - Una caída de embeddings de 5 min no genera 1.000 mensajes en la DLQ si se pausa bien.
  - Al reanudar, todo termina.
- **FT:**
  - FT-059: trigger deshabilitado.
  - FT-060: trigger reactivado.
  - FT-086: outage total.
  - FT-087: circuito OPEN sin pausa (test negativo).
  - FT-088: probes HALF_OPEN.
- **ADR:** ADR-006.
- **RB:** RB-03.
- **Pregunta:** «Si el Circuit Breaker está OPEN pero Lambda sigue recogiendo mensajes, ¿dónde terminarán muchos de ellos tras varios intentos?»
- **Implementado y probado (2026-11-30):** Circuit breaker DynamoDB, pausa/reanudación del
  ESM, probe HALF_OPEN único, Lambda P8 aislada, outage 503 y carga de 200 documentos en
  pausa. El control negativo mandó 4 mensajes a la DLQ con mapping Enabled. Tras recuperar,
  los 200 documentos terminaron COMPLETED y la DLQ no aumentó. Añadido test unitario que
  confirma que PDF corrupto no consulta/abre el breaker. Ruff y formato PASS; suite completa
  54 passed. Evidencia: [P8](docs/experiments/P8_2026-11-30.md), [salida](docs/experiments/p8-demo.txt).
- **Aceptación de escala verificada (2026-12-01):** outage simulado de embeddings durante
  300 segundos con 1.000 documentos sintéticos. Con el mapping deshabilitado: 1.000 mensajes
  visibles, 0 in-flight, DLQ estable en 8 (sin incremento). El probe HALF_OPEN cerró el
  circuito; después del resume los 1.000 registros quedaron `COMPLETED`, la cola quedó en
  0/0 y la DLQ siguió en 8. El primer timeout de observación fue 900 s y dejó 77 mensajes
  aún procesándose; el mapping siguió habilitado y los completó unos 70 s después. La
  verificación final consistente en DynamoDB confirmó 1.000/1.000. La demo elevó el timeout
  predeterminado de drenado a 1.200 s para reflejar el ritmo medido. No es un benchmark de
  capacidad: P13 mantiene su objetivo separado de carga reproducible.
- La edad se aproximó con marcas de tiempo de subida y confirmación; LocalStack no expuso
  `ApproximateAgeOfOldestMessage` como atributo mediante `GetQueueAttributes`.
- **Incidencia de aislamiento:** una tentativa inicial desplegó el worker principal mientras
  su cola tenía mensajes antiguos. El total DLQ principal pasó de 12 (cierre P7) a 19 por
  redrive de esos mensajes; se conservaron todos. Estado restaurado al final: mapping
  principal Enabled/concurrencia 2, cola principal vacía. El experimento final corrió en los
  recursos P8 dedicados.
- Evidencia de la comprobación de 1.000 y cinco minutos:
  [p8-scale-2026-12-01.md](docs/experiments/p8-scale-2026-12-01.md).

### P9 — S3 Versioning, SHA-256 y actualizaciones · DONE

- **Objetivo:** distinguir eventos duplicados de cambios reales y leer la versión correcta.
- **Incluye:**
  - Versioning en el bucket aislado `fundamento-lab-p9-docs` para no cambiar el bucket principal.
  - v1 y v2 de la misma key, con `versionId` y SHA-256.
  - `document_id` estable aunque cambien la versión y el hash.
  - Un duplicado de v1 no regenera nada y v2 genera embeddings nuevos.
  - Metadatos que cambian sin bytes nuevos.
  - `sequencer` comparado solo dentro de la misma key.
  - El watermark de la key no retrocede si llega una v1 tardía.
  - `get_object(VersionId=...)`.
  - Riesgo de no tener versioning: alternativa con snapshot o manifest.
- **Aceptación:**
  - AC-08.
  - Actualizar una key no se confunde con un duplicado.
  - Un evento viejo no desplaza la versión activa.
- **FT:**
  - FT-017: sobrescritura de la misma key.
  - FT-018: evento de una versión antigua tardío.
  - FT-021: sequencer fuera de orden.
  - FT-022: sequencer de keys distintas.
  - FT-028: mismo hash con versión nueva.
  - FT-029: PDF modificado durante la lectura.
  - FT-046: v2 entregada antes que v1.
  - FT-071: nueva versión del mismo documento.
- **ADR:** ADR-007, la parte de versionado; se cierra en P10.
- **Pregunta:** «¿Por qué `COMPLETED` por key solamente bloquea versiones legítimas nuevas?»
- **Implementación y prueba visible (2026-12-01):** `scripts.p9_demo` creó 3 versiones S3
  de una key única, capturó los eventos S3 reales en la cola aislada y los procesó por el
  mapping P9. `VersionId` distingue revisiones; el worker descargó cada `VersionId` explícito
  y guardó el SHA-256 real en el ledger. El `document_id` permaneció estable. El duplicado
  de v1 conservó `attempt_count_app=1` y no añadió solicitudes de embedding; v2 cambió bytes,
  SHA-256 y `processing_id`; v3 cambió solo metadata, mantuvo SHA-256 pero tuvo `VersionId` y
  `processing_id` nuevos; un evento antiguo v1 quedó `IGNORED_STALE`. La cabecera por key
  (`fundamento-lab-document-heads`) usa una escritura condicional por `sequencer`; el ESM
  terminó habilitado y la cola vacía. Evidencia: [P9](docs/experiments/P9_2026-12-01.md).
- **Límite LocalStack:** los tres eventos S3 de un run devolvieron el mismo `sequencer`
  (`0055AED6DCD90281E5`). El ensayo conserva ese dato, pero para comprobar el comparador
  sustituye únicamente el campo `sequencer` por `A`, `B`, `C` en copias de eventos reales.
  Esto verifica nuestra lógica de orden; no acredita el generador de secuencers de AWS.
  La política del laboratorio re-procesa versiones metadata-only: SHA igual no implica
  `processing_id` igual, porque la identidad incluye `VersionId`.
- **Pruebas:** Ruff PASS; formato PASS; `pytest -q`: 60 passed después del aislamiento de la
  prueba P1; suite y demo final registradas en el experimento. Un primer ensayo falló por
  mantener pausado el ESM mientras esperaba su consumo; se corrigió el orden. Un segundo
  reveló secuencers repetidos en LocalStack y motivó keys únicas y secuencers sintéticos para
  esa subprueba. No se declaran como PASS aquellos primeros ensayos.

### P10 — Índice mock, activación segura, borrados y ACL · DONE

- **Objetivo:** que la recuperación documental sea coherente con las versiones activas.
- **Incluye:**
  - `mock_index` (SQLite o JSON, el mínimo suficiente) y tabla `fundamento-lab-document-heads`.
  - v1 activa con 10 chunks; v2 con 12 chunks falla en el 7.º y v1 sigue activa.
  - Activación de v2 con transición controlada.
  - Histórico filtrado de las búsquedas normales y nunca mezcla de v1 con v2.
  - Selector de versión coherente.
  - Tombstone sin resurrección.
  - Cambios de ACL.
  - `publish`/`rollback` con versión esperada (CAS).
  - Validez legal.
- **Aceptación:**
  - AC-09.
  - Transición v1→v2 segura.
  - v2 incompleta no es visible.
  - Un delete revoca la disponibilidad.
  - Rollback solo si la política lo permite.
- **FT:**
  - FT-026: PUT y DELETE en carrera.
  - FT-056: índice caído al escribir.
  - FT-078: doble commit del puntero.
- **Implementación y prueba visible (2026-12-01):** índice SQLite efímero con vectores
  deterministas, selector de búsqueda que consulta `active_version_id` en DynamoDB, leases
  de publicación y CAS de `expected_active_version`. Con v1 publicada (10 chunks), se
  inyectó `IndexWriteError` tras insertar 7/12 chunks de v2: la búsqueda normal devolvió
  10 chunks de v1 exclusivamente. Tras completar v2, se cambió el puntero y la búsqueda
  devolvió solo sus 12 chunks, conservando v1 histórica fuera del resultado ordinario.
  También pasó rollback autorizado; el owner obsoleto no pudo cambiar la versión; la
  política legal bloqueó rollback a v1; una ACL nueva revocó legal-team y habilitó
  compliance-team sin reindexar ni cambiar SHA-256; un DeleteMarker S3 creó tombstone, las
  búsquedas devolvieron cero resultados y el evento anterior no pudo resucitar el documento.
  Evidencia: [P10](docs/experiments/P10_2026-12-01.md).
- **Verificación:** Ruff PASS, formato PASS. Una ejecución enfocada anterior con LocalStack
  disponible dio 2 passed (unidad e integración CAS). La suite completa final dio 50 passed,
  12 skipped porque LocalStack no respondió; el preflight final falló y no se ejecutó
  bootstrap después de ese fallo. La demo ejecutó el escenario, pero una primera ejecución
  falló al serializar `Decimal`; se corrigió la salida y la demo final terminó con código 0.
  No se declaran como PASS los intentos fallidos ni los SKIP.
- **Límites:** SQLite y vectores deterministas son un índice simulado. El experimento creó
  un DeleteMarker real en S3, pero llamó directamente a la función tombstone: no configuró
  ni probó una notificación ObjectRemoved→Lambda. ACL es una lista simplificada aplicada por
  el selector mock, no IAM ni ACL S3 de producción. Validez legal se modela como allowlist.
  - FT-094: nueva versión incompleta.
  - FT-095: nuevo índice preparado.
  - FT-096: rollback técnico.
  - FT-097: rollback legalmente inválido.
  - FT-098: borrado de un documento activo.
  - FT-099: delete y PUT fuera de orden.
  - FT-100: permiso revocado sin cambio de hash.
  - FT-101: metadatos cambiados.
  - FT-122: índice no disponible.
  - FT-123: usuario cross-tenant.
- **ADR:** ADR-007.
- **RB:** RB-05 y RB-06.
- **Pregunta:** «¿Por qué `COMPLETED` de indexación no equivale automáticamente a que la versión esté activa?»

### P11 — Batching SQS y partial batch response · DONE

- **Objetivo:** pasar de un mensaje por invocación a varios sin duplicar efectos.
- **Incluye:**
  - `BatchSize` de 1 a 5, solo con la idempotencia ya fiable.
  - Un fallo en el 4.º mensaje: sin la feature, se reintenta el lote entero.
  - `FunctionResponseTypes=['ReportBatchItemFailures']`, devolviendo el `messageId` fallido en `batchItemFailures`.
  - Respuesta mal formada.
  - Comparar batch=1 con batch>1.
- **Aceptación:** con 5 mensajes y 1 fallo solo se reintenta el fallido, y el resto no duplica efectos.
- **FT:** FT-058, Records múltiples con un handler que asume uno.
- **Implementación y prueba visible (2026-12-05):** el handler mantiene el comportamiento
  todo-o-nada por defecto y, para el worker P11, procesa cada mensaje SQS por separado y
  devuelve `batchItemFailures` con el `messageId` que falló. El Event Source Mapping P11 se
  configuró con `BatchSize=5` y `FunctionResponseTypes=['ReportBatchItemFailures']`. Con el
  mapping pausado se verificaron cinco mensajes visibles antes de habilitarlo. Una invocación
  procesó los cinco: los cuatro PDFs válidos quedaron `COMPLETED`; el cuarto mensaje falló
  como `PermanentParseError` y fue el único que se reintentó (3 intentos) y llegó a la DLQ.
  Los cuatro correctos conservaron `attempt_count_app=1`. Evidencia:
  [P11](docs/experiments/P11_2026-12-05.md).
- **Verificación:** Ruff PASS, formato PASS, suite completa registrada en P11 y demo ESM PASS.
  Una primera demo falló por un bug del observador y por no verificar que el lote estuviera
  completamente visible antes de habilitar el mapping; ambas condiciones se corrigieron y
  el run final aislado pasó. La prueba unitaria cubre tanto la respuesta parcial como la
  excepción de lote cuando la función no reporta fallos parciales.
- **Límites:** la demo mide el handler de forma secuencial dentro de una invocación; no
  pretende demostrar aumento de throughput ni coste a partir de cinco mensajes. LocalStack
  no certifica por sí solo el comportamiento de AWS. El baseline batch=1 se mantiene como
  configuración de las fases anteriores; no se hizo una comparación estadística.
- **Pregunta:** «¿Por qué una excepción de lote no es lo mismo que informar solo el ítem fallido?»

### P12 — Observabilidad, métricas de negocio y alertas · IN PROGRESS

- **Objetivo:** diagnosticar la ingesta desde la perspectiva operativa y la de negocio.
- **Incluye:**
  - Logs JSON con correlación de extremo a extremo y sin PII.
  - Métricas de spec §13.1.
  - Dashboard de terminal o Markdown, sin afirmar integración con CloudWatch si falta.
  - Alarmas.
  - El contraejemplo SQS=0 / Errors=0 / DLQ=200 / indexed=800 se marca INCOMPLETE.
  - `scripts/reconcile.py`, que cruza S3, ledger e índice.
  - Runbooks.
- **Aceptación:**
  - AC-11.
  - El dashboard señala pérdida silenciosa, backlog crónico, DLQ, hot spots y violación de SLA.
  - Un documento se puede trazar de punta a punta.
- **FT:**
  - FT-030: eventos ausentes.
  - FT-040: SQS vacía pero ingesta incompleta.
  - FT-041: retención caducada (inyección con retención corta y pausa de P8).
  - FT-042: ACK prematuro.
  - FT-077: `COMPLETED` sin índice.
  - FT-111: SQS=0, Errors=0, DLQ=200.
  - FT-112: Errors=0 con excepción en el log.
  - FT-113: AgeOldest engañosa.
  - FT-114: PII en los logs.
  - FT-115: correlation ID.
  - FT-116: AccessDenied sin filtrar detalles.
  - FT-117: alarma DLQ>0.
  - FT-118: backlog creciente.
  - FT-119: indexing lag > SLO.
  - FT-120: reconciliación diaria.
  - FT-121: coste de embeddings duplicados.
- **ADR:** ADR-009.
- **RB:** RB-01 y RB-02.
- **Pregunta:** «¿Por qué SQS vacía y cero Lambda Errors no prueban una ingesta completa?»
- **Implementación ejecutada (2026-12-05):** tabla `fundamento-lab-index` con recibo
  idempotente por procesamiento mock; worker con `correlation_id`, `trace_id`, fase,
  duración, `error_type`, `attempt_id` y hash de Key en logs JSON; `scripts/reconcile.py`
  compara S3/ETag, ledger y recibos, y agrega estado de SQS/DLQ, lag, prefijos con fallos y
  métricas P7 de embeddings. El informe es de solo lectura y limita las muestras a diez keys.
- **Prueba práctica:** `scripts.p12_demo` verificó en LocalStack un objeto reconciliado y
  tres discrepancias (COMPLETED sin recibo, RETRYABLE, sin ledger). El snapshot AC-11
  sintético (SQS=0, LambdaErrors=0, DLQ=200, 800/1000 completados) produjo `INCOMPLETE`.
  La lectura actual del bucket principal encontró 557 objetos, 549 completados, 546 sin
  recibo, 7 sin ledger, 4 retryable y 22 DLQ; alerta `INCOMPLETE`. Evidencias:
  [P12](docs/experiments/P12_2026-12-05.md), [demo](docs/experiments/p12-demo.txt),
  [reconciliación actual](docs/experiments/p12-reconcile-current.txt).
- **Verificación:** Ruff PASS; suite completa **72 passed**; bootstrap PASS; demo P12 PASS;
  reconcile real del bucket principal PASS. Se observó y corrigió `InvalidAttributeName`
  para `ApproximateAgeOfOldestMessage`, que ahora se reporta `null`.
- **Límites y trabajo abierto:** P12 permanece `IN PROGRESS`: `active_unique`, borrados,
  freshness lag y duplicados omitidos no se derivan de las tablas actuales; Lambda
  Invocations/Errors/Duration/Throttles no se publican desde LocalStack como métricas de
  CloudWatch; la edad de SQS tampoco está soportada. Una repetición de la demo P11 falló su
  aserción final (`[1,1,1,3,2]` vs `[1,1,1,3,1]`), aunque quedaron cuatro recibos de los
  cuatro PDFs válidos; se conserva como FAIL y no se atribuye causa. Ver
  [registro](docs/experiments/p11-rerun.txt).

### P13 — Load test reproducible: 1.000 documentos · IN PROGRESS

- **Objetivo:** verificar la resiliencia y la limitación de carga sin extrapolar a AWS real.
- **Incluye:**
  - `scripts/generate_docs.py`, `scripts/upload_docs.py` y `scripts/run_load_test.py`.
  - 1.000 PDFs sintéticos válidos con su hash registrado.
  - Entorno limpio, semilla, snapshot de la configuración y timestamps.
  - Balance de subidos, eventos, entregas, únicos, completados, duplicados omitidos, DLQ y lag E2E.
  - Escenarios:
    - Baseline con `MaximumConcurrency=2` y batch=1.
    - Duplicados.
    - Fallos sintéticos.
    - Caída total con pausa.
    - Latencia variable.
    - 10 % de actualizaciones.
    - Deletes durante la carga.
    - Variantes A–E de spec §6.1.
    - Paginator con más de 1.000 objetos.
    - Perfiles de SLA A y B (spec §6.4).
  - Informe en `docs/experiments/LOAD_1000_<fecha>.md`.
  - Los tests de carga viven en `tests/load/` y no se ejecutan por defecto.
- **Aceptación:**
  - El balance de trabajos únicos es explicable.
  - No hay pérdidas silenciosas.
  - Se respetan los límites del mock.
  - El lag está calculado.
- **FT:** FT-092, documento de tamaño anómalo.
- **Experimentos:** E1 y E3.
- **Pregunta:** «¿Qué demuestra esta prueba local y qué no demuestra sobre un millón de documentos en AWS real?»
- **Avance 2026-12-05:** infraestructura aislada P13, generador con semilla y hashes, subida de manifiesto y runner explícito implementados. Baseline de 1.000 documentos **PASS** en LocalStack: 1.000 subidos/eventos/trabajos completados/recibos; 5.000 solicitudes mock; máximo observado de 2 en vuelo; 0 fallos, duplicados y DLQ. Duración aproximada: 24 min; lag desde `LastModified` hasta recibo: p50 627.735 s, p95 1169.867 s, máximo 1425.239 s. Evidencia: [informe P13](docs/experiments/P13_2026-12-05.md), [reporte de baseline](docs/experiments/LOAD_1000_20261205T212556Z_20261205T212556Z-b8cdbf.md) y manifiesto asociado.
- **Verificación:** Ruff check y format PASS; pytest contra LocalStack 78 PASS. Sin LocalStack, 65 PASS y 13 SKIP (integración no verificada). Un smoke inicial terminó el procesamiento pero falló al construir el reporte por `KeyError`; corregido antes del smoke PASS de 5 y del baseline de 1.000. Evidencia del primer fallo conservada en `docs/experiments/LOAD_5_20261205T212435Z_20261205T212435Z-891c3e.md`.
- **Pendiente de P13:** la evidencia actual cubre solo baseline. No se han ejecutado todavía duplicados artificiales, fallos hacia DLQ y recuperación, pausa/reanudación por outage, latencia variable, actualizaciones del 10 %, deletes concurrentes ni las variantes adicionales listadas arriba. El usuario pidió avanzar a P14; estos casos quedan pendientes y no se atribuyen a P14.

### P14 — Reindexación Blue-Green, Canary/Shadow, backfill + catch-up · IN PROGRESS

- **Objetivo:** cambiar de pipeline o de modelo sin mezclar embeddings incompatibles.
- **Incluye:**
  - Blue activo y Green con otro `embedding_model_version`.
  - Snapshot o manifest con watermark.
  - Backfill + catch-up con 2.600 eventos de cambio (2.000 altas, 500 updates y 100 deletes).
  - Orden por documento, versionId y sequencer.
  - Validar recuentos, ACL y checksum.
  - Activar a la vez el índice y el modelo de query.
  - Blue como rollback.
  - Shadow antes que canary.
  - Abstención si la versión anterior es jurídicamente inválida.
  - Coste de indexar dos veces.
- **Aceptación:**
  - AC-12.
  - Green se activa sin perder cambios.
  - No se mezclan espacios vectoriales.
  - El rollback está controlado.
- **FT:**
  - FT-102: Blue activo.
  - FT-103: modelo distinto.
  - FT-104: backfill sin snapshot.
  - FT-105: 2.600 eventos.
  - FT-106: evento justo en el corte.
  - FT-107: dual-write parcial.
  - FT-108: cachés.
  - FT-109: canary inseguro.
  - FT-110: reconstrucción de 1M de documentos.
- **ADR:** ADR-008.
- **RB:** RB-07.
- **Pregunta:** «¿Qué pasa si Green tardó tres días en construirse pero no sincronizamos los cambios ocurridos en esos tres días?»
- **Avance 2026-12-06:** se añadieron bucket S3 versionado `fundamento-lab-p14-docs` y tabla `fundamento-lab-p14-index-router`. `scripts.p14_demo` hizo un experimento LocalStack con 3 documentos de snapshot y 4 cambios durante la construcción: update, create, update seguido de delete. Green se construyó desde las versiones del snapshot, aplicó el diario de cambios ordenado por `sequencer` dentro de cada documento, y se comparó en shadow con Blue para dos ACL. Ambos índices coincidieron con el estado actual de S3; el router activó índice+modelo Green en una escritura condicional, rechazó una query con modelo incompatible y permitió rollback a Blue porque este recibió los mismos deltas. Evidencia: [P14 2026-12-06](docs/experiments/P14_2026-12-06.md).
- **Verificación:** LocalStack bootstrap y demostración P14 PASS. Ruff check/format PASS. Suite sin LocalStack: 69 PASS, 14 SKIP (integración no verificada). Suite contra LocalStack: 83 PASS.
- **Límites y pendiente:** sequencers/diario de cambios son deterministas simulados; S3 PUT, VersionId y DeleteMarker sí se ejecutaron en LocalStack. No se generaron 2.600 eventos, no se midieron recall semántico/latencia productiva ni se inyectó dual-write parcial, caché o canary real. SQLite es un mock temporal. La evidencia satisface el recorrido didáctico de backfill/catch-up/cutover/rollback, pero P14 queda `IN PROGRESS` hasta decidir y completar los FT restantes.

### P15 — Hardening: runbooks, costes, seguridad y ADRs · DONE

- **Objetivo:** empaquetar la PoC como un diseño defendible.
- **Incluye:**
  - Revisiones de idempotencia y reintentos, seguridad (spec §7), cuotas y coste, y operación.
  - Diagrama C4 o Mermaid en el README.
  - Los 10 riesgos principales.
  - Los ADR pendientes de spec §18.
  - Límites de una sola cuenta y región.
  - Checklist de staging en AWS real, solo como diseño.
  - Guion de 5 minutos.
  - `docs/runbooks.md` consolidado (RB-01 a RB-07).
- **Aceptación:**
  - Otro ingeniero levanta y entiende el laboratorio con el README y los comandos.
  - La evidencia distingue lo probado de lo hipotético.
- **Entregado:** README público en inglés, guía en español, diagrama Mermaid, revisión de seguridad, diez riesgos, costes/capacidad, staging, runbooks y guion de entrevista.
- **Verificación:** Ruff PASS, 83 tests PASS en LocalStack y smoke del quickstart PASS. En el entorno sin acceso al emulador, 69 PASS y 14 SKIP. [Evidencia P15](docs/experiments/P15_public-release.md).
- **FT:** FT-124 se documenta como caso de staging. No se ejecutó una ruta LLM de producción.
- **ADR:** [ADR-010](docs/adr/ADR-010-localstack.md). P13 y P14 conservan sus estados parciales.

### P16 — Escenario SaaS externo · BLOCKED

Aparcada hasta que se pida expresamente (spec §1.2 y §8 P16).

---

## Trazabilidad de los criterios globales (spec §1.5)

| # | Criterio | Fase donde se demuestra |
|---|---|---|
| 1 | Subida a S3 → mensaje en SQS → procesamiento | P3 + P4 |
| 2 | Un fallo del worker se reintenta y no se pierde | P4 + P5 |
| 3 | Un documento inválido va a la DLQ sin bloquear a otros | P5 |
| 4 | Duplicados y concurrencia no activan dos veces | P6 |
| 5 | Un lock abandonado se recupera sin carreras | P6 |
| 6 | Una versión nueva no es visible hasta validarse | P10 |
| 7 | Un delete invalida la versión activa | P10 |
| 8 | 1.000 documentos sin concurrencia ilimitada hacia embeddings | P7 + P13 |
| 9 | Outage global: pausar, conservar y reanudar sin inundar la DLQ | P8 |
| 10 | Las métricas de negocio muestran faltantes | P12 |
| 11 | Reproducible tras reiniciar LocalStack | P2 en adelante (bootstrap) |
| 12 | Diferencias emulado/real documentadas | Todas, consolidado en P15 |

## Decisiones abiertas

1. **P1.7 Versionado.** Opciones:
   - (a) Bucket de demo aparte, `fundamento-lab-versioning-demo`. Es la recomendada: el bucket principal sigue sin versioning hasta P9, como prevé la spec.
   - (b) Activarlo ya en `fundamento-lab-docs`.
   - (c) Posponer la demo a P9.
2. **Formatter/linter.** Propuesta: `ruff` (formato + lint con una sola herramienta).
3. **Commits.** Ninguno por ahora según traspaso; decisión provisional a confirmar en revisión.
4. **¿Versionar `contexto/` (la spec) en git?** La spec la sitúa en la raíz (spec §15). Aquí se enlaza desde `contexto/` sin moverla.

## Registro de evidencias

| Fecha (UTC) | Fase | Comprobación | Resultado |
|---|---|---|---|
| 2026-11-20 | P0/P1 (antes de la spec) | `.venv/bin/python -m scripts.phase0_s3_bucket`, dos ejecuciones | 1.ª «creado», 2.ª «ya existía» |
| 2026-11-20 | P0/P1 (antes de la spec) | `.venv/bin/pytest -v` | 7 passed |
| 2026-11-20T14:29Z | Inspección | `curl /_localstack/health` · `.venv/bin/pytest -v` · `list_buckets` | pro 2026.10.8, persistence disabled · 7 passed · `['fundamento-lab-docs']` |

| 2026-11-20 | P0 | Inspección Docker y health con acceso local | Docker 29.8.1; LocalStack pro 2026.10.8, persistence disabled; sandbox bloqueaba acceso |
| 2026-11-20 | P0 | Primer pytest unitario | FAIL: 20 passed, 1 failed; AWS_PROFILE inexistente afectaba Session; corregido |
| 2026-11-20 | P0 | pytest unitarios tras aislar Session | 21 passed, 2 deselected |
| 2026-11-20 | P0 | Preflight real | PASS; [salida](docs/experiments/p0-preflight.txt), Bank 60 entradas preexistentes sin cambios durante comprobación |
| 2026-11-20 | P0 | FT-005 venv temporal: import ausente → instalar requirements → pip check → unitarios | PASS; 21 passed; [salida](docs/experiments/p0-clean-venv.txt) |
| 2026-11-20 | P0 | pytest sin acceso de red local en sandbox (FT-125) | 21 passed, 2 SKIP; [salida](docs/experiments/p0-sandbox-tests.txt); no equivale a apagar LocalStack |
| 2026-11-20 | P0 | FT-004 python3 del sistema | Rechazo esperado exit 1; Python 3.9.6; [salida](docs/experiments/p0-wrong-python.txt) |
| 2026-11-20 | P0 | Ruff lint/format y pip check | PASS; 11 archivos formateados; sin dependencias rotas |
| 2026-11-20 | P1 | Primer comando create_bucket | FAIL ModuleNotFoundError; corregido arranque de src en scripts/__init__.py; repetido con éxito |
| 2026-11-20 | P1 | create_bucket dos veces y s3_demo | PASS exit 0; [creación 1](docs/experiments/p1-create-first.txt), [creación 2](docs/experiments/p1-create-second.txt), [demo](docs/experiments/p1-demo.txt) |
| 2026-11-20 | P0/P1 | Primera suite completa con acceso local | 23 passed en 0.85 s, sin SKIP |
| 2026-11-20 | P0 | Inyecciones dirigidas FT-001/002/004/008 | 14 passed, 7 deselected; [salida](docs/experiments/p0-faults.txt); FT-001 simulado |
| 2026-11-20 | P0 | Endpoint AWS inválido en integración, FT-002/125 | Rechazo esperado exit 1, 2 errors, 21 deselected; [salida](docs/experiments/p0-invalid-endpoint-integration.txt); nunca SKIP ni AWS real |
| 2026-11-20 | P0/P1 | Verificación final tras centralizar credenciales y corregir fixture de seguridad | Preflight PASS; pytest 23 passed en 0.81 s; [salida](docs/experiments/p1-tests.txt) |
| 2026-11-20 | P0 | Calidad final, revisión de secretos/ignorados y estado git de un repositorio privado adyacente | Ruff check/format PASS, pip check PASS; sin patrones de claves reales ni token; estado adyacente igual al inicial; [calidad](docs/experiments/p0-quality.txt), [estado del repositorio adyacente](docs/experiments/p0-bank-final.txt) |

Cierre: P0 y P1 DONE en implementación/verificación; pendientes de validación del usuario.
FT-003 y FT-009 documentados y NO EJECUTADOS. Informe y límites en
[docs/experiments/P0_P1_2026-11-20.md](docs/experiments/P0_P1_2026-11-20.md).
No se avanza a P2. Las decisiones provisionales se mantienen para confirmación.

Verificación documental final (2026-11-20): enlaces locales existentes; revisión de
patrones de claves AWS/privadas/token incluyendo contexto y evidencias sin hallazgos;
`git diff --check` exit 0 (solo hay archivos sin versionar, no revisa su contenido);
estado git agregado de un repositorio privado adyacente igual a la inspección inicial.

| 2026-11-20 | P2 | Bootstrap dos veces | PASS; crea/reutiliza Bucket, QueueName, QueueUrl y QueueArn; [salida](docs/experiments/p2-bootstrap.txt) |
| 2026-11-20 | P2 | SQS demo práctica | PASS; invisible 2s, reentrega receive_count=2, handle nuevo, delete confirmado; [salida](docs/experiments/p2-sqs-demo.txt) |
| 2026-11-20 | P2 | reset_lab --dry-run | PASS; nombra solo la cola lab y no muta; [salida](docs/experiments/p2-reset-dry-run.txt) |
| 2026-11-20 | P2 | Suite completa con integración | 24 passed en 0.86 s; [salida](docs/experiments/p2-tests.txt) |

Cierre P2: DONE y pendiente de validación del usuario. Evidencia y explicación:
[docs/experiments/P2_2026-11-20.md](docs/experiments/P2_2026-11-20.md). Siguiente fase
propuesta: P3, S3 Events → SQS.

| 2026-11-21 | P4 | Lambda success con S3→SQS→ESM→Lambda→GetObject | PASS; log correlacionado, cola sin visibles/in-flight; [salida](docs/experiments/p4-lambda-success.txt) |
| 2026-11-21 | P4 | NoSuchKey, excepción log/raise, mensaje revisible | PASS parcial; receive count 2 tras visibilidad, luego test message borrado y mapping habilitado; [salida](docs/experiments/p4-lambda-failure.txt) |
| 2026-11-21 | P4 | Actualización del worker | Dos fallos de actualización por diferencias de LocalStack/operación en progreso; deploy corregido con espera de LastUpdateStatus y comprobación success posterior PASS |
| 2026-11-21 | P4 | Ruff + format + suite | PASS; 24 passed, 29 archivos formateados; test SQS usa cola temporal porque el mapping consume la compartida |

P4 funcional queda cerrado tras observar la segunda invocación automática. FT-048 y FT-050
no se ejecutaron y quedan documentados como límites. Informe:
[docs/experiments/P4_2026-11-21.md](docs/experiments/P4_2026-11-21.md).
| 2026-11-20 | P3 | S3 Event Notification positiva, TestEvent y filtros positivos/negativos | PASS; evidencia en [P3_2026-11-20](docs/experiments/P3_2026-11-20.md) |
| 2026-11-21 | P4 | Reintento automático tras NoSuchKey | PASS; mismo MessageId, segundo attempt_id distinto; SQS count 3 tras inspección manual; mensaje limpiado y mapping reactivado; [evidencia](docs/experiments/p4-lambda-auto-retry.txt) |
| 2026-11-21 | P4 | FT-048 excepción tragada / FT-050 timeout forzado | NO EJECUTADOS; no se declaran PASS |

Cierre P4: aceptación funcional completada; FT-048 y FT-050 quedan como inyecciones
pendientes documentadas. Informe en [P4_2026-11-21](docs/experiments/P4_2026-11-21.md).
| 2026-11-21 | P4 | Suite, lint, formato y estado final | 24 passed; Ruff PASS; mapping Enabled y SQS visible=0/in-flight=0; [evidencia](docs/experiments/p4-tests.txt) |

| 2026-11-21 | P5 | Worker PDF corrupto + PDF válido, reintentos automáticos y DLQ | PASS; `PermanentParseError` correlacionado en Lambda, válido procesado; demo DLQ 2→3, luego fixture P1 elevó la DLQ total a 4; [experimento](docs/experiments/P5_2026-11-21.md) |
| 2026-11-21 | P5 | `replay_dlq --dry-run --max-messages 3` | PASS; inspeccionó 3 mensajes, detectó uno huérfano no replayable y dos con ETag vigente; no reenvió ni borró |
| 2026-11-21 | P5 | Ruff, formato y pytest | PASS; 29 passed; ver [salida](docs/experiments/p5-quality.txt) |

Cierre P5: DONE funcional. El replay con `--confirm`, FT-050 (timeout forzado), errores
transitorios y `ReportBatchItemFailures` quedan sin ejecutar o para fases posteriores, y no
se declaran PASS.

| 2026-11-24 | P6 | Ledger DynamoDB: 20 intentos, lease vencido, owner obsoleto | PASS; [salida de integración](docs/experiments/p6-ledger-tests.txt) |
| 2026-11-24 | P6 | Demo Lambda duplicada y evento S3 consumido como no-op | PASS; attempt_count_app=1; [experimento](docs/experiments/P6_2026-11-24.md) |
| 2026-11-24 | P6 | Ruff, formato y pytest | PASS; ver [calidad](docs/experiments/p6-quality.txt) |

| 2026-11-30 | P8 | Control negativo: circuit OPEN con mapping Enabled | PASS; 4 documentos del escenario acabaron en la DLQ aislada; el circuito no pausó SQS |
| 2026-11-30 | P8 | Invocación en vuelo, pausa, backlog y recuperación | PASS; invocación previa terminó, 200 mensajes quedaron visibles durante la pausa, probe HALF_OPEN exitoso y 200/200 COMPLETED; DLQ estable durante pausa/recuperación |
| 2026-11-30 | P8 | PDF corrupto no abre el circuit breaker | PASS; test unitario |
| 2026-11-30 | P8 | Ruff, formato y suite | PASS; 54 passed |
| 2026-11-30 | P8 | Preflight y bootstrap idempotente | PASS; LocalStack 2026.10.8, cuenta simulada 000000000000, un repositorio privado adyacente 61 entradas sin cambios; recursos P8 creados/reutilizados sin carga ni borrado |
| 2026-12-01 | P8 | Backlog de 1.000 durante outage simulado de 300 s, pausa y recuperación | PASS; 1.000 visibles/0 in-flight durante la pausa, DLQ estable en 8; probe HALF_OPEN exitoso; DynamoDB `COMPLETED` 1.000/1.000, cola final 0/0; drenado total en ~970 s, después del timeout inicial de observación de 900 s; mapping habilitado y sin DLQ adicional |

Cierre P6: DONE funcional; pendiente de validación del usuario. Siguiente fase propuesta:
P7, mock de embeddings y backpressure. Detenerse aquí.
