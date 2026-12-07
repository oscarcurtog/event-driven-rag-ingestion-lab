# FUNDAMENTO — AWS Event-Driven Ingestion Lab

> **Especificación maestra y contexto operativo para Codex**  
> Estado: **PLANIFICADO; implementación incremental, no empezar todo a la vez**  
> Idioma de trabajo: español | Código: Python | Proveedor emulado: AWS mediante LocalStack  
> Fecha de la especificación: 20 de noviembre de 2026  
> Objetivo profesional: aprender y demostrar decisiones de **Senior → Staff AI Engineer / AI Solution Architect**.

---

## 0. INSTRUCCIONES FUNDAMENTALES PARA CODEX (LEER ANTES DE TOCAR ARCHIVOS)

**Esta especificación es contexto, contrato de diseño, inventario de pruebas y currículo. NO es una orden para implementar simultáneamente todas las capacidades.**

1. **Abrir e inspeccionar** primero el repositorio local `fundamento-ingestion-lab`; informar del estado existente antes de sobrescribir nada.
2. **No tocar** `un repositorio privado adyacente` ni otros repositorios, ni reutilizar su `.venv`.
3. Todo el tráfico AWS del laboratorio debe dirigirse explícitamente a **LocalStack**. **No crear ni modificar recursos en AWS real**. Rechazar arranque si el endpoint accidentalmente no es local.
4. Avanzar **una fase por vez**; no saltar de S3 al pipeline entero. Mostrar qué cambió, cómo se prueba, el resultado y cuál es el siguiente paso. Pedir validación del usuario tras cada fase.
5. Empezar con **el mínimo código demostrable**, añadir producción y sofisticación solo después de superar pruebas sencillas. No construir 20 abstracciones prematuramente.
6. Los valores de capacidad, costes y latencias en esta especificación son **hipótesis de laboratorio** y no mediciones reales de AWS/Bedrock.
7. Antes de usar un parámetro de AWS que pueda haber cambiado, consultar la documentación vigente y registrar una decisión breve. **La emulación LocalStack no certifica paridad operativa con AWS real**.
8. No inventar métricas, pruebas satisfactorias, cargas soportadas ni capturas. Registrar `PASS` únicamente tras ejecutar la comprobación.
9. Mantener `PLAN.md` con tareas y estados (TODO / IN PROGRESS / DONE / BLOCKED) y `AGENTS.md` breve con reglas del repositorio, **enlazando a este documento** en vez de copiarlo íntegramente.
10. Para operaciones destructivas (borrado de objetos, purga de colas, eliminación de tablas) utilizar **solo recursos `fundamento-lab-*`**; añadir protección/confirmación para recursos no pertenecientes al laboratorio.
11. Seguridad: usar credenciales **ficticias de LocalStack**, nunca credenciales de clientes, IAM reales, tokens, PII ni PDFs confidenciales. No commitear secretos. No imprimir tokens de LocalStack.
12. Preferir código Python 3.12 con tipos claros, logging estructurado, tests con `pytest`, herramientas sencillas y documentación reproducible. Evitar dependencias sin justificación.
13. Preservar resultados y aprendizajes de pruebas en `docs/experiments/`; cada prueba tendrá hipótesis, configuración, observación, explicación y límites de validez.
14. Si alguna función no está soportada por la edición/versión LocalStack disponible, **documentar la limitación y simularla explícitamente**, sin presentarla como equivalente a AWS real.
15. Diferenciar **estado operacional** (mensaje SQS, Lambda Errors) de **estado de negocio** (`INDEXED`, `ACTIVE`, `FAILED`). No confundir un ACK de mensaje con integridad del índice.
16. Enseñar la lógica al usuario: explicar **qué componente hace qué**, especialmente los errores y el motivo de las configuraciones.
17. No ejecutar tests de carga por defecto en cada cambio. Deben ser explícitos, acotados y repetibles.

### Primera tarea que debe recibir Codex

- Inspeccionar árbol de archivos y entorno (`Python`, `boto3`, Docker, LocalStack, Git).
- Crear `PLAN.md` y `AGENTS.md` enlazados a este archivo si todavía no existen.
- **Implementar solamente P0 y P1** (preflight y S3). No crear SQS ni Lambda todavía.
- Demostrar creación de bucket, subida de objeto, listado y lectura; enseñar `Bucket` y `Key` en la salida.
- Mostrar resultados y **detenerse** hasta la revisión del usuario.

---

## 1. CONTEXTO, MOTIVACIÓN Y ALCANCE

### 1.1 Producto de referencia

**Fundamento** es el nombre del RAG de referencia del proyecto. Este laboratorio no reproduce el RAG completo: estudia el **plano de ingesta documental** de un sistema empresarial, con foco en la fiabilidad al incorporar, actualizar, borrar y reindexar documentos a escala.

La pregunta arquitectónica es:

> «¿Cómo ingerimos, mantenemos sincronizados y observamos cientos, miles o millones de documentos, evitando fallos silenciosos, duplicados, saturación del servicio de embeddings y exposición de versiones desactualizadas?»

### 1.2 Dos contextos de arquitectura que se estudiarán en momentos distintos

- **Escenario A — RAG interno del banco (ACTUAL, prioridad absoluta):** S3, SQS, Lambda, DynamoDB, observabilidad e índice dentro de una cuenta AWS controlada por el banco. Laboratorio local equivalente con LocalStack.
- **Escenario B — Fundamento como SaaS externo (POSTERIOR):** la empresa comercializa Fundamento a bancos que mantienen sus fuentes en AWS, SharePoint o Google Drive. Se deben evaluar conectores autorizados, federación de identidad, permisos mínimos, residencia de datos, procesamiento local frente a externo, aislamiento entre clientes y sincronización. **No implementar escenario B en esta ronda.**

La arquitectura principal **no exige** usar Databricks, Kubernetes, SageMaker, Bedrock, Redis u OpenSearch desde el inicio; son opciones a comparar cuando tengan una justificación.

### 1.3 Lo que el usuario ya ha aprendido y quiere practicar

- S3: bucket, objeto, key, prefix, versionado.
- `s3:GetObject` y `s3:ListBucket` con mínimo privilegio; acceso IAM Role en AWS; Boto3 como cliente API.
- Notificaciones S3 de `ObjectCreated` / `ObjectRemoved`; SQS recibe **eventos**, no PDFs.
- SQS estándar, `VisibilityTimeout`, `maxReceiveCount`, DLQ, duplicados, reintentos.
- Lambda Event Source Mapping; éxito/error del handler y efecto sobre eliminación de mensajes.
- `try/except/raise`: **no tragar errores** de negocio y confirmar accidentalmente mensajes.
- Circuit breaker (CLOSED, OPEN, HALF_OPEN) y diferencia con pausar el Event Source Mapping.
- `MaximumConcurrency` no equivale a peticiones por minuto. Cuotas RPM/TPM de embeddings; necesidad de rate limiting compartido.
- DynamoDB: condición atómica, race condition, lease con caducidad y propietario, `PROCESSING` / `COMPLETED`.
- Versionado por objeto S3 y hash SHA-256; `ETag` no equivale siempre a hash de contenido.
- Consistencia del índice, activación versionada, Blue-Green, Canary, Shadow testing y rollback.
- Backfill + Catch-up para migrar un millón de documentos mientras continúan llegando cambios.
- Observabilidad: backlog, AgeOfOldestMessage, Lambda Errors/Duration, DLQ, Indexing Lag y frescura del índice.

### 1.4 Estilo pedagógico solicitado

- Paso a paso, **una pieza por turno**, con ejemplo concreto.
- Preguntas de arquitectura que obliguen a pensar, **no bucles infinitos de preguntas**.
- Primero decisiones y trade-offs, después implementación mínima y prueba.
- Explicar jargon en lenguaje simple antes de usarlo de forma extensa.
- Exigir exactitud sin crear falsa complejidad. Usar analogías solo si ayudan a entender.
- Trabajar como Staff Engineer: hipótesis, límites, SLO/SLA, elección tecnológica, coste, seguridad, reversibilidad, diagnósticos.

### 1.5 Criterios globales de finalización

No considerar completo el laboratorio hasta poder **demostrar**, con pruebas repetibles:

1. Un documento subido a S3 provoca un mensaje en SQS y su procesamiento.
2. Un fallo del worker lleva a reintento; no se pierde silenciosamente.
3. Un documento permanentemente inválido va a DLQ tras el límite configurado, sin bloquear otros documentos.
4. La entrega duplicada y los workers concurrentes no producen dos activaciones del mismo trabajo/versionado.
5. Un lock `PROCESSING` abandonado puede recuperarse después de caducar sin race conditions.
6. Una versión nueva no se hace visible hasta estar íntegramente validada.
7. Un delete invalida la versión activa y evita recuperar contenido prohibido u obsoleto.
8. Cargar 1.000 documentos no dispara concurrencia ilimitada hacia el mock de embeddings.
9. Un fallo global del servicio de embeddings permite pausar, conservar y reanudar trabajos sin vaciar artificialmente SQS en DLQ.
10. El dashboard y las métricas de negocio muestran faltantes; **SQS=0, LambdaErrors=0 no se interpreta automáticamente como éxito**.
11. El proyecto es reproducible tras reinicio de LocalStack, incluso si la persistencia está deshabilitada.
12. Se documentan claramente las diferencias entre comportamiento emulado y comportamiento AWS real.

---

## 2. ESTADO DE PARTIDA REAL, YA CONFIRMADO EN LA CONVERSACIÓN

El usuario ha creado de forma manual un repositorio separado:

```text
~/Documents/Proyecto Github/
├── un repositorio privado adyacente/              # Proyecto original: NO TOCAR
└── fundamento-ingestion-lab/     # Laboratorio nuevo
    ├── .git/
    ├── .gitignore
    ├── README.md
    ├── scripts/
    └── tests/
```

- Git inicializado en rama `main`, sin commit inicial en la última comprobación compartida.
- Mac (Apple Silicon), VS Code, Docker Desktop, LocalStack Toolkit instalado y autenticado.
- LocalStack responde al endpoint `http://localhost:4566`.
- Respuesta de `/_localstack/health` en el momento observado: LocalStack **2026.10.8**, `edition: pro`, `s3`, `sqs`, `lambda`, `dynamodb` `available` y **`persistence: disabled`**.
- VS Code: el workspace fue marcado como confiable (*Trust*).
- `.venv` nuevo creado y activado en `fundamento-ingestion-lab`, usando **Python 3.12** (el usuario confirmó que funcionaba).
- `boto3` instalado y comprobado: **1.44.7**.
- El último paso propuesto antes de pedir esta especificación era crear `scripts/create_bucket.py` y el bucket `fundamento-lab-docs`; **NO se ha confirmado su ejecución**. Codex debe inspeccionar, no asumir que ya existe.
- Terminal del usuario muestra `(.venv)`. No reutilizar virtualenv de `un repositorio privado adyacente`.
- `.gitignore` inicial contiene `.venv/`, `__pycache__/`, `*.pyc`, `.env`, `.DS_Store`.

**Atención:** la cuenta y token LocalStack ya están configurados a través del Toolkit. No pedir al usuario que revele su token. Si hace falta lanzar LocalStack fuera del Toolkit, elegir un método que no exponga secretos.

---

## 3. PRINCIPIOS DE DISEÑO Y FRONTERAS

### 3.1 Arquitectura de referencia, de mínimo a avanzada

**Fase mínima:**

```text
[Generador de PDFs sintéticos]
          |
          v
[S3 bucket: fundamento-lab-docs] -- ObjectCreated --> [SQS: ingestion-queue]
                                                        |
                                                        v
                                               [Lambda ingestion-worker]
                                                        |
                                  +---------------------+---------------------+
                                  |                     |                     |
                                  v                     v                     v
                           [S3 GetObject]       [DynamoDB ledger]      [Mock embeddings]
                                  |                     |                     |
                                  +---------------------+---------------------+
                                                        |
                                                        v
                                              [Mock vector index]
                                                        |
                                                        v
                                              [Ledger COMPLETED]
```

**Fases posteriores:** SQS DLQ, CloudWatch-like métricas, circuit breaker, control de capacidad, version switching, backfill/catch-up, rate limiting multi-aplicación.

**Punto crítico:** S3 Event Notifications se **configura en el bucket**; no es un servicio contenedor aparte. SQS guarda **metadatos del evento**, no el PDF completo. Lambda obtiene el PDF desde S3 por key y, con versionado, por `versionId`.

### 3.2 Responsabilidades por servicio

| Servicio | Responsabilidad primaria | No hace por sí mismo |
|---|---|---|
| S3 | Almacenar bytes y versiones | Parsear PDFs, indexar, asegurar orden de eventos |
| Event Notifications | Informar sobre cambios de objeto | Garantizar una sola entrega o orden total |
| SQS Standard | Buffer, entrega al consumidor, retries según visibilidad | Deducir éxito de negocio, conocer documentos indexados |
| Event Source Mapping | Sondear SQS, invocar Lambda, ACK en éxito | Decidir semántica de `COMPLETED` en DynamoDB |
| Lambda | Orquestar procesamiento y registrar errores | Escalar automáticamente Bedrock según su propia concurrencia |
| DynamoDB | Ledger, locking atómico, estado/versiones | Borrar automáticamente mensajes SQS, garantizar atomicidad multi-sistema |
| Mock embedding service | Simular latencias, cuotas, fallos y batching | Representar la capacidad real de Amazon Bedrock |
| Mock vector index | Persistir registros por versión, filtrar activos | Garantizar por sí solo actualización atómica de S3+DynamoDB+índice |
| Observabilidad | Evidenciar estado técnico y estado del producto | Reparar el problema sin runbooks/control |

### 3.3 Aclaraciones correctivas esenciales

- **SQS estándar es at-least-once y best-effort ordering**, no exactly-once ni FIFO.
- S3 puede producir **eventos duplicados y fuera de orden**; para un objeto, `sequencer` ayuda a decidir precedencia de PUT/DELETE. No comparar `sequencer` entre keys distintas.
- S3 Event Notifications **no admite SQS FIFO directamente**; para FIFO, evaluar EventBridge como intermediario y validar restricciones.
- No tratar S3 `ETag` siempre como MD5 de contenido.
- `DynamoDB TTL` no es un temporizador de desbloqueo preciso; es eliminación **asíncrona**. El lease se evalúa explícitamente en una `ConditionExpression`.
- La `ConditionalExpression` se envía desde Boto3; **DynamoDB** la ejecuta atómicamente.
- `COMPLETED` tiene sentido para **una versión del documento y un pipeline/modelo de indexación concretos**, no para todo documento para siempre.
- Si el handler atrapa la excepción e imprime sin relanzar, el lote puede marcarse como exitoso y perderse el reintento.
- Si la función recibe **varios mensajes**, un fallo de uno puede reintentar el lote entero; usar `ReportBatchItemFailures` al pasar a lotes, con tratamiento apropiado.
- No basta `MaximumConcurrency=20` para asegurar 100 RPM; concurrencia y tasa son magnitudes diferentes.
- La DLQ **no distingue causa permanente y transitoria**: una caída global de embeddings puede inundarla si agotamos rápidamente los intentos.
- Pausar el Event Source Mapping no cancela instantáneamente invocaciones en curso.
- El `SQS VisibilityTimeout` y el lease DynamoDB son mecanismos distintos; deben coordinarse.
- Cambiar `active_version` en DynamoDB **no garantiza por arte de magia** que el vector store use esa versión: las consultas deben pasar por un selector coherente / filtro / alias. Atajos inconsistentes son un bug.
- Una versión histórica inválida jurídicamente no debe reactivarse automáticamente como respuesta legítima. Seguridad y validez documental prevalecen sobre disponibilidad.

---

## 4. NOMENCLATURA DEL LABORATORIO

| Recurso | Identificador propuesto | Motivo |
|---|---|---|
| S3 bucket | `fundamento-lab-docs` | Origen de archivos sintéticos |
| Prefijo de entrada | `incoming/` | Disparador de ingesta |
| Prefijo excluido | `processed/` | Evitar bucles de eventos |
| SQS principal | `fundamento-lab-ingestion-queue` | Buffer de eventos |
| SQS DLQ | `fundamento-lab-ingestion-dlq` | Fallos repetidos |
| Lambda | `fundamento-lab-ingestion-worker` | Consumidor |
| DynamoDB ledger | `fundamento-lab-ingestion-state` | Idempotencia/leases |
| DynamoDB active | `fundamento-lab-document-heads` | Puntero a versión activa |
| Mock índice | `fundamento-lab-index` (archivo/SQLite/local) | Estado indexado, sin modelo real |
| Mock embeddings | Proceso local o módulo configurable | Cuotas/fallos/latencias |
| Región simulada | `us-east-1` | Convención consistente |
| Endpoint host | `http://localhost:4566` | Acceso desde Mac |
| Endpoint contenedores | DNS/endpoint LocalStack compatible | **No usar localhost ciegamente dentro de Lambda** |

**Nota:** nombres exactos pueden ajustarse antes de P1 si las restricciones de LocalStack lo requieren. Mantenerlos centralizados en configuración, no duplicarlos como literales en veinte scripts.

### 4.1 Claves de S3 de ejemplo

```text
incoming/contrato_000001.pdf
incoming/contrato_000002.pdf
incoming/contrato_000003.pdf
incoming/clienteA/contrato_000004.pdf
processed/contrato_000005.pdf   # no debe disparar el filtro incoming/
```

- `Bucket` es contenedor; `Key` es nombre completo **dentro** del bucket.
- El nombre local `documento.pdf` y la key `incoming/contrato_001.pdf` pueden diferir.
- `s3://bucket/key` identifica una ubicación de objeto, pero **no incorpora por sí solo el versionId**.

### 4.2 Modelo de identidad

No confundir:

1. `sqs_message_id`: identifica una entrega/mensaje; puede cambiar en reenvíos manuales.
2. `event_id`: identidad lógica derivada del evento/versión (no asumir unicidad global del mensaje S3).
3. `document_id`: identidad estable de la entidad documental, p. ej. hash de `tenant|bucket|key`.
4. `source_version_id`: `versionId` de S3 cuando está habilitado.
5. `content_hash`: SHA-256 calculado sobre los bytes de la versión exacta; **no equivalente a `ETag`**.
6. `processing_id`: identidad de **documento + versión + versión de pipeline/modelo**.
7. `attempt_id` / `owner_token`: identidad única de una ejecución que posee un lease.
8. `active_version`: versión documental consultable en recuperación, separada de procesamiento `COMPLETED`.

**Error a evitar:** deduplicar solo por `key` y saltarse una versión nueva con la misma key. **Otro error:** deduplicar por `sqs_message_id` y procesar dos veces el mismo documento cuando cambia la envoltura.

---

## 5. MODELO DE DATOS Y SEMÁNTICA DE ESTADOS

### 5.1 Ledger por trabajo/versionado

Tabla `fundamento-lab-ingestion-state` (diseño didáctico; Codex puede normalizar PK/SK):

```json
{
  "pk": "TENANT#bank_internal#DOC#<document_id>",
  "sk": "PIPELINE#emb-v1#SOURCE#<version_id>",
  "document_id": "<id estable>",
  "bucket": "fundamento-lab-docs",
  "key": "incoming/contrato_000001.pdf",
  "source_version_id": "<versionId S3>",
  "content_sha256": "<hash calculado>",
  "pipeline_version": "emb-v1",
  "status": "PROCESSING",
  "owner_token": "<uuid de intento>",
  "lock_expires_at_epoch": 1790000000,
  "attempt_count_app": 1,
  "created_at": "<ISO8601 UTC>",
  "updated_at": "<ISO8601 UTC>",
  "completed_at": null,
  "index_namespace": "blue",
  "chunk_count": null,
  "last_error_code": null
}
```

No copiar este JSON literalmente como fecha real: valores ilustrativos. El número de reintentos SQS (`ApproximateReceiveCount`) y los intentos de aplicación **no tienen por qué coincidir**.

### 5.2 Máquina de estados recomendada

```text
UNSEEN
   |
   v
PROCESSING (lease activo) ---> COMPLETED (version indexada, validada)
   |     ^                         |
   |     |                         +--> ACTIVE (puntero independiente)
   v     |
RETRYABLE / EXPIRED_LEASE -------+
   |
   +--> PERMANENT_FAILURE --> DLQ / revisión

Nueva versión no sobrescribe irrevocablemente la anterior.
```

- Un estado `COMPLETED` no implica automáticamente `ACTIVE`.
- `FAILED` en DynamoDB y «mensaje en DLQ» son conceptos diferentes. Podría haber fallos técnicos que no se reflejen como estado de negocio sin reconciliación.
- `DELETE` o `TOMBSTONED` representa supresión de acceso; distinguir borrado físico, revocación de permisos y baja lógica.

### 5.3 Condición atómica de adquisición

Pseudocódigo:

```python
try:
    dynamodb.update_item(
        Key={...},
        UpdateExpression="SET #status=:processing, owner_token=:owner, lock_expires_at_epoch=:future",
        ConditionExpression=(
            "attribute_not_exists(pk) OR "
            "(#status=:processing AND lock_expires_at_epoch < :now) OR "
            "#status=:retryable"
        ),
        ...
    )
except ConditionalCheckFailedException:
    # No iniciar una segunda ejecución del mismo trabajo.
    # Distinguir COMPLETE de IN_PROGRESS, sin borrar un mensaje
    # en curso si existe posibilidad de fallo del propietario.
    ...
```

**No copiar directamente a producción**: la sintaxis, clave compuesta, estados y excepciones deben corresponder al esquema definitivo. Sobre todo, resolver correctamente la respuesta ante `IN_PROGRESS`, los reintentos y la caducidad del lease.

### 5.4 Evitar split-brain y escritor obsoleto

Caso adversarial:

1. Lambda A adquiere lease hasta T=5.
2. Lambda A sufre una pausa larga (no ha muerto), lease expira.
3. Lambda B adquiere lease y genera la versión correcta.
4. Lambda A despierta y quiere marcar `COMPLETED` o sobrescribir el índice.

Protecciones:

- `owner_token` por intento + `ConditionExpression` en finalización.
- **Fencing token** monotónico o versión esperada para impedir escrituras tardías a servicios externos, si el índice lo soporta.
- Operaciones de índice con IDs/versiones deterministas; actualización idempotente y guardas contra escrituras obsoletas.
- Lease suficientemente largo o renovable; si no se puede garantizar exclusividad, compensación y reconciliación.

**Advertencia:** un `owner_token` chequeado solo en DynamoDB no impide por sí mismo que un proceso antiguo haya escrito ya en un índice externo. No prometer semántica exactly-once multi-sistema sin transacciones/capacidades adicionales.

### 5.5 TTL, timeouts, retención

- `VisibilityTimeout`: oculta temporalmente un mensaje SQS mientras se procesa.
- `lock_expires_at_epoch`: hora a partir de la cual el proceso puede **intentar** recuperar el trabajo.
- `DynamoDB TTL`: borrado eventual de registros; **no** debe disparar exactamente la recuperación.
- `SQS MessageRetentionPeriod`: vida máxima del mensaje en cola (hasta 14 días en AWS); una pausa larga puede provocar pérdidas por expiración.
- `Lambda timeout`: duración máxima de la invocación; coordinarlo con visibilidad y tiempo de las operaciones.

---

## 6. DISEÑO DE PRUEBAS DE RENDIMIENTO Y CAPACIDAD

### 6.1 Ingreso de 1.000 documentos

Carga inicial de laboratorio: 1.000 PDFs **sintéticos y de tamaño controlado**, generados por un script. No usar documentos del banco ni de terceros. Si las pruebas tempranas no necesitan PDF real, pueden usar fixtures de texto con extensión `.pdf`, **marcadas explícitamente como payload sintético no parseable**. Añadir PDFs válidos reales en fase posterior.

- Variante A: 1.000 objetos pequeños creados de forma secuencial.
- Variante B: subida concurrente controlada.
- Variante C: 1.000 archivos con distribución variable de páginas/chunks.
- Variante D: 1.000 objetos de los que un subconjunto repite key/versiones.
- Variante E: 1.000 eventos sintéticos directos a SQS para aislar coste de ingestión S3.

La prueba debe mostrar: objetos creados, eventos recibidos, trabajos únicos, éxito, DLQ, reintentos, throughput y tiempo extremo a extremo.

### 6.2 Concurrencia vs RPM vs throughput

- **Concurrencia** = número de ejecuciones trabajando simultáneamente.
- **RPM** = solicitudes enviadas al modelo por minuto.
- **Throughput** = documentos o chunks completados por segundo/minuto.
- **Latencia E2E** = tiempo desde evento/objeto hasta documento **consultable**.

Ejemplo didáctico reproducido de la conversación:

```text
Cuota hipotética de embeddings: 100 requests/min
Coste por documento: 5 requests
Límite ideal teórico: 20 documentos/min, ignorando otros cuellos de botella.

Con MaximumConcurrency=2, cada Lambda tarda 10 s/doc:
  2 * (60/10) = 12 docs/min
  12 * 5 = 60 RPM (media hipotética)

Con MaximumConcurrency=20:
  20 * 6 = 120 docs/min
  120 * 5 = 600 RPM (demanda, 6x la cuota)
```

No derivar `MaximumConcurrency = RPM / requests_per_doc` sin conocer duración, ráfagas, batching, otras aplicaciones y límites adicionales.

### 6.3 Mock de embeddings con límites realistas para el laboratorio

Implementar un servicio simulador determinista, **no un LLM real al principio**, configurable para:

- `latency_ms` constante o distribución parametrizada.
- `requests_per_minute` como token bucket/ventana deslizante.
- `max_parallel_requests` si se desea controlar también concurrencia del servicio.
- `requests_per_document` configurable (1/5/N).
- `max_batch_size` / `chunks_per_batch` (no asumir que Bedrock admite cualquier lote para todo modelo).
- `failure_rate` con semilla conocida para reproducibilidad.
- `throttling_mode`: lanzar excepción `ThrottlingError` simulada.
- `outage_from` / `outage_until` o interruptor manual.
- Distinción de errores 429/503/timeout/400 y su política de reintento.
- Modo `latency_spike`, modo `partial_response` y modo `corrupt_embedding`.
- Métricas: RPM real, solicitudes rechazadas, latencia p50/p95, concurrencia máxima, tiempo ocioso.

**Importante:** el emulador no pretende inferir embeddings semánticos. Puede producir un vector determinista de dimensión fija derivado del hash del chunk. Etiquetarlo `MOCK_VECTOR` para no confundirlo con E5/Bedrock real.

### 6.4 Dos perfiles de SLA para experimentar

- **Perfil A — Batch nocturno:** 100.000 documentos durante 4 horas; objetivo coste + throughput suficiente (mínimo teórico ~6.95 docs/s de extremo a extremo). Verificar viabilidad con la capacidad real medida en el laboratorio, no extrapolar sin cautela.
- **Perfil B — Freshness interactiva:** documento consultable <30 s después de llegar. Un pico de 1.000 documentos puede volver ese objetivo físicamente inviable con cuotas bajas: calcular límite inferior y documentar SLO, presupuesto de capacidad, prioridades y políticas ante sobrecarga.

### 6.5 Cuota compartida entre aplicaciones

Escenario de aprendizaje:

```text
Bedrock simulado, cuota global: 100 RPM
Fundamento (batch):       demanda 60 RPM
App empleados (online):  demanda 70 RPM
Total:                   demanda 130 RPM (excede 30)
```

- El hecho de usar Lambdas y clientes Boto3 diferentes **no crea cuotas independientes** si comparten el mismo límite.
- `MaximumConcurrency` restringe workers; el **rate limiter compartido** regula solicitudes entre aplicaciones.
- Prioridad a la app online (<2 s) frente al backfill nocturno.
- Escalado programado (`schedule`) es útil, pero insuficiente si hay tráfico inesperado.
- Diseño posterior: presupuestos dinámicos, capacidad sobrante prestada al batch, cesión rápida cuando vuelve tráfico online, margen de seguridad y fairness.
- Opciones a comparar: Redis centralizado, DynamoDB condicionado, servicio gateway de inferencia, colas con prioridad, cuota dedicada si el proveedor lo permite.
- **No introducir Redis en P1–P6**; primero simulador simple de límite global y counters fiables.

---

## 7. SEGURIDAD, GOBERNANZA Y COSTES (DISEÑO, NO IMPLEMENTACIÓN INICIAL)

- Principio de mínimo privilegio para S3/SQS/Lambda/DynamoDB.
- Separar `s3:ListBucket` (ARN de bucket) de `s3:GetObject` (ARN de objetos).
- Lambda con IAM execution role en AWS real; credenciales de prueba solo para LocalStack.
- Validar entradas de evento (bucket permitido, prefix, extensión, tamaño, tenant, versión, schema).
- Restringir la salida de datos (no loguear contenido de contratos, PII ni secretos).
- Cifrado en reposo/transporte; para cloud real: SSE-S3/SSE-KMS según requisito, HTTPS, políticas.
- IAM/bucket policies y cross-account aún fuera de alcance; SaaS externo se tratará después.
- Auditoría de borrados, updates, reindexaciones y cambios de versión activa.
- Multi-tenancy solo como campo/simulación desde el principio; no afirmar aislamiento real de clientes sin pruebas.
- Costes de referencia AWS real: S3 almacenamiento/requests; SQS requests y DLQ; invocaciones/duración Lambda; DynamoDB lecturas/escrituras; logs CloudWatch; inferencia embeddings; índice vectorial; egress.
- Cálculo y comparación: costo/documento, costo/1.000 documentos, costo/1M chunks, costo de reindexación completa, coste de cola acumulada y coste de embeddings duplicados.
- En LocalStack los costes cloud reales pueden ser cero, pero **el usuario puede tener coste/licencia de la herramienta**; no equiparar precios de emulación con AWS real.

---

## 8. ROADMAP DE IMPLEMENTACIÓN: UNA FASE POR VEZ

El orden es deliberado. **Cada fase crea evidencia verificable y termina antes de empezar la siguiente.** Las fases 0–8 son núcleo; las siguientes desarrollan nivel Staff. Un objetivo opcional no bloquea el siguiente núcleo si está documentado.

### P0 — Preflight, protección del entorno y esqueleto del repo

**Objetivo:** confirmar que se ejecutará solo contra el LocalStack del Mac y dejar repetible la configuración básica.

**Precondiciones observadas:** Mac, VS Code, Docker, LocalStack Toolkit operativo; Python 3.12 + `.venv`; Boto3 1.44.7; `fundamento-ingestion-lab` separado de `un repositorio privado adyacente`.

**Tareas Codex:**

1. Inspeccionar archivos existentes y `git status` sin modificar nada.
2. Verificar `python --version`, `python -c 'import boto3'`, `curl http://localhost:4566/_localstack/health`.
3. Verificar que el endpoint local está permitido explícitamente por la configuración.
4. Crear `src/`, `docs/`, `docs/experiments/`, `infra/`, `tests/unit/`, `tests/integration/` solo si una tarea las necesita; KISS.
5. Crear `pyproject.toml` o requirements mínimo; usar `pytest` y formatter elegido conscientemente.
6. Centralizar `LOCALSTACK_ENDPOINT`, `AWS_REGION`, `AWS_ACCESS_KEY_ID=test`, `AWS_SECRET_ACCESS_KEY=test`, recurso names.
7. Crear `PLAN.md` con un checklist de fases enlazando esta especificación.
8. Crear `AGENTS.md` breve: mantener trabajo incremental, proteger un repositorio privado adyacente, nunca AWS real.
9. Añadir script `preflight` que **falle cerrado** si el endpoint no es `localhost:4566` o el host de LocalStack permitido por la prueba.
10. Añadir `make` targets solo si mejora a usuario; evitar introducir Terraform/Docker Compose innecesariamente.

**Criterios de aceptación:**

- El preflight imprime versión Python, Boto3, estado LocalStack sin revelar secretos.
- Se comprueba que `un repositorio privado adyacente` permanece intacto.
- Arrancar el entorno desde cero tiene instrucciones en README.
- Repositorio limpio de credenciales y archivos temporales.

**Fallo deliberado:** endpoint inválido / LocalStack apagado → error claro, no fallback a AWS real.

**Pregunta pedagógica (una sola):** «¿Por qué preferimos fallar antes que dejar que Boto3 caiga silenciosamente en AWS real?»

### P1 — S3: bucket, upload, list, get, key y versionado básico

**Objetivo:** dominar el almacenamiento de origen y la identidad de un objeto.

**Tareas:**

1. Crear `fundamento-lab-docs` con Boto3; si existe, tratarlo como un éxito idempotente (sin enmascarar errores inesperados).
2. Crear un PDF sintético pequeño o un fixture claramente identificado como documento de prueba.
3. Subirlo a `incoming/contrato_000001.pdf`.
4. Listar con `list_objects_v2` y mostrar `Key`, `Size`, metadatos relevantes.
5. Descargar con `get_object(Bucket=..., Key=...)`; comparar bytes con archivo de origen.
6. Probar que ruta local y key son diferentes: `Filename=documento.pdf` → `Key=incoming/contrato_000001.pdf`.
7. Habilitar versioning **solo cuando vaya a estudiarse** y demostrar `VersionId` tras dos sobrescrituras de la misma key.
8. Documentar `Key`, `Prefix`, `VersionId`, `ETag`, `SHA-256` con ejemplos.
9. Preparar acceso a paginación: `list_objects_v2` no cubre necesariamente más de 1.000 objetos; probar paginator posteriormente.

**Acceptance:** `create`, `list`, `get` pasan; hash descargado coincide; no se ha creado nada en AWS real.

**Fallo deliberado:** `get_object` con key inexistente → error `NoSuchKey` o equivalente gestionado; no marcar `COMPLETED`.

**No hacer aún:** notificaciones, SQS, Lambda, DynamoDB, embeddings reales.

### P2 — Crear cola SQS y observar mensajes manuales

**Objetivo:** aprender la naturaleza de un mensaje SQS sin introducir S3 Events todavía.

**Tareas:**

1. Crear cola estándar `fundamento-lab-ingestion-queue` (no FIFO).
2. Registrar la Queue URL y ARN desde Boto3; distinguir nombre, URL y ARN.
3. Enviar un mensaje de prueba manual con `bucket`, `key`, `event_type` (marcarlo como sintético).
4. Recibir mensaje con `receive_message`; inspeccionar body, message ID, receipt handle.
5. Explicar `ReceiptHandle`: se utiliza para borrar **una recepción concreta** del mensaje.
6. Demostrar `VisibilityTimeout`: recibir y observar invisibilidad temporal; luego visibilidad de nuevo sin ACK.
7. Demostrar `delete_message` explícito para una lectura manual; más tarde Lambda lo realizará por integración.
8. Configurar y observar `MessageRetentionPeriod` con un ejemplo documental, no esperar días en test.

**Acceptance:** envío, recepción, invisibilidad y borrado demostrados sin Lambda.

**Fallo deliberado:** no llamar `delete_message` → mensaje puede regresar; recuento de entrega incrementado.

**Pregunta pedagógica:** «¿Por qué SQS no guarda el PDF y qué diferencia hay entre leer y confirmar el mensaje?»

### P3 — S3 Event Notifications → SQS

**Objetivo:** automatizar el aviso de creación de documentos y comprobar el payload real.

**Tareas:**

1. Configurar permisos/política de la cola para que `s3.amazonaws.com` pueda enviar desde el bucket, según lo emule la plataforma.
2. Configurar una notificación en el bucket para `s3:ObjectCreated:*` con `prefix=incoming/` y `suffix=.pdf`.
3. Subir un PDF nuevo y leer su evento en SQS, sin Lambda todavía.
4. Mostrar estructura real `Records[*].s3.bucket.name`, `Records[*].s3.object.key`, `eventName`, `eventTime` y, si existe, `versionId`/`sequencer`.
5. URL-decode de key si S3 la envía URL-encoded: espacios y `+` son un caso de prueba.
6. Subir `.png` a `incoming/`: no debe activar este filtro.
7. Subir `.pdf` a `processed/`: no debe activar este filtro.
8. Subir PDF con misma key: verificar notificación por sobrescritura.
9. Hacer una prueba separada de deletes más adelante, no mezclar ahora.
10. Registrar diferencias observadas entre payload emulado y documento oficial AWS.

**Acceptance:** evento real de creación llega a SQS; filtros aceptan/rechazan correctamente; podemos recuperar el objeto usando la key del evento.

**Fallos:** política de cola incorrecta; key codificada no decodificada; configuración duplicada de notificaciones; subida a prefijo equivocado.

**Pregunta pedagógica:** «Si subes 1.000 PDFs, ¿qué llega a SQS: mil PDFs o notificaciones identificando objetos?»

### P4 — Lambda: primer worker de un mensaje

**Objetivo:** mover el consumo de mensajes al Event Source Mapping gestionado por AWS.

**Tareas:**

1. Crear una Lambda Python mínima con logs estructurados (`event_id`, `bucket`, `key`, `attempt_id`).
2. Crear Event Source Mapping SQS → Lambda con `BatchSize=1`.
3. Confirmar que el runtime Lambda local puede acceder a endpoint LocalStack **dentro de su entorno de ejecución**. `localhost:4566` dentro del contenedor Lambda puede no resolver al LocalStack host.
4. Resolver correctamente el host mediante `LOCALSTACK_HOST`/DNS del entorno, por configuración documentada.
5. Al recibir evento, parsear JSON SQS y luego JSON S3 (posible estructura anidada), validar key, descargar desde S3.
6. Simular pipeline con `process_document()` que no necesita embeddings reales aún.
7. Terminar correctamente → mensaje desaparece de SQS automáticamente por la integración.
8. Lanzar excepción no capturada → después de visibility timeout el mensaje vuelve disponible.
9. Experimentar `try/except/log/raise` vs `try/except/log` sin `raise` y documentar por qué el segundo es peligroso.
10. Coordinar timeout Lambda y VisibilityTimeout acorde a guía AWS; verificar validaciones de mapeo en emulación.

**Acceptance:** archivo creado dispara Lambda, logs incluyen identidad documental, ACK solo tras éxito. Error repetible provoca retry.

**Fallos:** parsing incorrecto de `Records`; `Key` URL-encoded; endpoint `localhost` incorrecto; error devorado; permisos/rol incompatibles con emulación.

**Pregunta pedagógica:** «¿Quién elimina realmente el mensaje SQS después de terminar Lambda: DynamoDB o el Event Source Mapping?»

### P5 — Gestión de errores, reintentos, DLQ

**Objetivo:** evitar bucles infinitos sin ocultar fallos.

**Tareas:**

1. Crear `fundamento-lab-ingestion-dlq`.
2. Configurar `RedrivePolicy` en la cola principal (lab: `maxReceiveCount=3`; en cloud evaluar mayor margen y control de transitorios).
3. Introducir `PermanentParseError` para PDF corrupto y `TransientEmbeddingError` para dependencia caía.
4. Confirmar que un mensaje que falla repetidamente acaba en DLQ, no bloquea otros.
5. Inspeccionar un mensaje de DLQ y trazar `document_id`, motivo, intentos y timestamp.
6. Implementar `replay_dlq` controlado con dry-run y guarda de versión; **no replay infinito**.
7. Demostrar que una DLQ no garantiza diagnóstico: se necesita logging/ledger.
8. Demostrar que un error devorado causa falsa finalización (test negativo, nunca diseño final).
9. Configurar `VisibilityTimeout`, `BatchSize=1`, parámetros mediante configuración versionada.
10. Preparar `ReportBatchItemFailures` para P10 (lotes); no complicarlo aún.

**Acceptance:** 1 PDF corrupto va a DLQ tras recepciones configuradas; 2.º PDF correcto se procesa; usuario puede diagnosticar el fallo.

**Pregunta pedagógica:** «Si 1.000 PDFs buenos fallan por Bedrock caído, ¿qué sucede si solo tenemos una DLQ y reintentos rápidos?»

### P6 — Ledger DynamoDB, race condition, idempotencia

**Objetivo:** demostrar que duplicar eventos y ejecutar workers concurrentes no duplica los efectos.

**Tareas:**

1. Crear tabla de estado con clave de procesamiento **por versión y pipeline**.
2. Escribir `acquire_lock(processing_id, owner_token, lease_ttl)` con `ConditionExpression` atómica.
3. Crear `mark_completed` condicionada a `owner_token` actual, y `mark_retryable` sin destruir evidencia.
4. Manejar `ConditionalCheckFailedException`: estado COMPLETE → no reprocesar, estado IN_PROGRESS → no ACK indebido si trabajo puede quedar perdido (diseñar reintento seguro), lease expirado → candidato a retoma.
5. Simular dos threads/workers intentando adquirir simultáneamente el mismo lock; exactamente una adquisición.
6. Simular caída después de `PROCESSING` y antes del mock embedding; dejar expirar lease (reloj inyectable para tests rápidos) y reintentar.
7. Simular caída después de indexar y después de marcar `COMPLETED` pero antes de ACK SQS; segundo worker debe evitar reprocesar.
8. Añadir `owner_token` y, si procede, fencing/guardas al índice para evitar escritura vieja tras caducidad.
9. Distinguir SQS `ApproximateReceiveCount` de intentos de procesamiento registrados.
10. Documentar por qué TTL no es un timer exacto y por qué un `get_item` seguido de `put_item` no es seguro bajo carrera.
11. Considerar `pipeline_version` al cambiar embeddings o chunking: mismo documento puede necesitar reindexación.

**Acceptance:** test de 20 intentos concurrentes sobre mismo `processing_id`: un solo propietario; ninguna segunda indexación; recovery tras crash.

**Fallo complejo:** proceso A sigue vivo tras expiración y B adquiere: el escritor A no puede marcar `COMPLETED` ni sobrescribir `active_version`.

**Pregunta pedagógica:** «¿Quién ejecuta la condición de idempotencia: otra Lambda o DynamoDB?»

### P7 — Embeddings mock, concurrencia y backpressure

**Objetivo:** modelar cuota compartida y saturación sin llamar a un modelo real.

**Tareas:**

1. Introducir mock de embeddings con latencia fija/variable y fallo configurable.
2. Instrumentar llamadas y contar `actual_rpm`, `throttled`, `in_flight`.
3. Configurar `MaximumConcurrency` en el Event Source Mapping SQS→Lambda en rango soportado por el modo elegido.
4. Probar `MaximumConcurrency=2` y `BatchSize=1`; visualizar cómo SQS absorbe un pico.
5. Comparar `MaximumConcurrency=2`, `10`, `20` frente a cuota hipotética 100 RPM.
6. Introducir rate limiter compartido si hay varios clientes/contribuidores; al principio puede ser un proceso coordinador local o estado atómico simple; **no prometer comportamiento distribuido si no lo es**.
7. Probar 5 peticiones/documento, 10 s/doc, 100 RPM; obtener tasas reales de simulación.
8. Mostrar que un límite de 2 invocaciones concurrentes **no** equivale a 2 RPM ni a un control exacto de RPM.
9. Analizar costes de batching, límites de payload y latencia de chunks.
10. Comparar métrica de cola vs capacidad del mock. Documentar throughput observado.

**Acceptance:** no superar cuota simulada con limitador adecuado; mostrar fallo sin limitador; procesamiento completo bajo carga sin pérdida.

**Pregunta pedagógica:** «Si 20 Lambdas tardan 10s/doc y cada PDF envía 5 llamadas, ¿por qué 20 de concurrencia no significa 20 RPM?»

### P8 — Circuit Breaker, pausa, reanudación y DLQ storms

**Objetivo:** proteger la ingesta ante caída generalizada de embeddings.

**Tareas:**

1. Introducir circuit breaker configurable: `CLOSED`, `OPEN`, `HALF_OPEN`.
2. Abrir tras umbral de errores de dependencia, evitar llamadas inútiles.
3. Demostrar que circuito abierto **no** detiene Event Source Mapping: si seguimos recogiendo, agotamos intentos en SQS.
4. Crear función/operación `pause_consumer` para deshabilitar Mapping, con control de permisos en simulación.
5. Verificar que no recibe **nuevos** mensajes después de la desactivación; documentar invocaciones que ya estaban en curso.
6. Mientras está pausado, subir 200 documentos: quedan pendientes en SQS.
7. Restaurar mock, pasar circuito a HALF_OPEN, realizar probe controlado; al éxito, CLOSED y reactivar consumo gradualmente.
8. Evitar *thundering herd*: no reanudar todos los workers al máximo si la dependencia acaba de recuperarse.
9. Medir backlog y edad de mensajes durante la pausa.
10. Evitar agotar retención de SQS; configurar alertas y plan para outage prolongada.
11. Probar fallos transitorios y permanentes: no tratar un único PDF corrupto como outage global.
12. Considerar automatización mediante alarmas + controlador como **fase optativa**; comenzar con pausa manual.

**Acceptance:** caída de embeddings de 5 min no genera 1.000 mensajes en DLQ si la pausa se hace correctamente; al reanudar, los trabajos siguen y terminan.

**Pregunta pedagógica:** «Si el Circuit Breaker está OPEN pero Lambda sigue recogiendo mensajes, ¿dónde terminarán muchos de ellos tras varios intentos?»

### P9 — Versioning S3, SHA-256 y actualizaciones

**Objetivo:** distinguir eventos duplicados de cambios reales y asegurar lectura de la versión correcta.

**Tareas:**

1. Habilitar S3 Versioning para permitir lectura de `versionId` histórico.
2. Subir `incoming/contrato_001.pdf` como v1; registrar versionId y hash SHA-256 de bytes reales.
3. Sobrescribir la misma key como v2; nuevo versionId, hash y evento.
4. Demostrar que `document_id` puede permanecer igual mientras `source_version_id` y hash cambian.
5. Tratar evento duplicado de v1 sin regenerar.
6. Tratar evento nuevo de v2 generando embeddings nuevos.
7. Si metadatos cambian sin bytes nuevos, decidir qué se actualiza (ACL/frescura/etiquetas) aunque SHA-256 coincida.
8. Decodificar e interpretar `sequencer` para orden relativo **de la misma key** en eventos PUT/DELETE; no confiar en orden de SQS estándar.
9. Si se recibe evento v1 después de v2, no activar v1 por accidente.
10. No descargar la «última key» cuando el evento identifica una versión exacta; usar `VersionId` en `get_object` cuando esté disponible.
11. Si no hay versioning, documentar riesgo de sobrescritura antes de descargar y diseñar alternativa de snapshot/manifest.

**Acceptance:** actualizar una key no es confundido con duplicado; el hash y versionId registran nuevo contenido; evento viejo no puede desplazar activo.

**Pregunta pedagógica:** «¿Por qué `COMPLETED` por key solamente bloquea versiones legítimas nuevas?»

### P10 — Índice mock, activación segura, borrados y ACL

**Objetivo:** mantener la recuperación documental coherente con versiones activas.

**Tareas:**

1. Simular chunks y embeddings deterministas en `mock_index` (SQLite/JSON/archivo local; elegir método mínimo suficiente).
2. Indexar v1 con 10 chunks y activar `active_version=v1`.
3. Indexar v2 con 12 chunks, provocar fallo tras el 7.º; v1 debe seguir siendo la versión consultable, salvo política explícita de bloqueo por invalidez jurídica.
4. Terminar los 12 chunks, validar integridad y activar v2 mediante una transición controlada.
5. Mantener v1 en histórico o índice histórico, **pero filtrado fuera de búsquedas normales**.
6. Comprobar que ninguna búsqueda mezcla v1 y v2 para el mismo documento.
7. Controlar selector de versión activo y fetch del índice coherente: evitar race entre actualizar puntero y materializar índices.
8. Implementar tombstone de documento eliminado y borrado/invalidez de chunks activos; impedir que un evento viejo lo resucite.
9. Manejar cambio de permisos/ACL en origen como evento con efecto potencial sobre recuperación, incluso si hash no cambia.
10. Introducir `publish` / `rollback` con owner token/version esperada y prueba de consulta.
11. Simular vector store parcial, escritura duplicada y error al promover: recuperar sin mezclar versiones.
12. Registrar validez temporal/legal de documentos: no rollback ciego de una versión ya prohibida.

**Acceptance:** transición segura v1→v2; v2 incompleta no es visible; delete revoca disponibilidad; rollback solo si política lo permite.

**Pregunta pedagógica:** «¿Por qué `COMPLETED` de indexación no equivale automáticamente a que la versión esté activa?»

### P11 — Batching SQS y partial batch response

**Objetivo:** pasar de un mensaje/invocación a varios sin duplicar innecesariamente.

**Tareas:**

1. Aumentar `BatchSize` de 1 a un valor pequeño (p. ej. 5) después de tener idempotencia fiable.
2. Introducir un fallo en el 4.º elemento; demostrar que un error de función completa vuelve a intentar el lote.
3. Configurar `FunctionResponseTypes=['ReportBatchItemFailures']` donde esté soportado.
4. Devolver específicamente el `messageId` fallido en `batchItemFailures` y no perder los otros éxitos.
5. Para SQS estándar, verificar el comportamiento documentado de éxito parcial.
6. Probar respuesta mal formada y error inesperado en handler.
7. No olvidar que el mapping debe estar configurado para interpretar partial batch responses.
8. Comparar throughput, costes de Lambda y facilidad de diagnóstico batch=1 vs batch>1.

**Acceptance:** 5 mensajes, 1 fallo -> solo el fallido reintenta (con feature habilitada); resto no duplica efectos.

**Pregunta pedagógica:** «¿Por qué una excepción de lote no es lo mismo que informar solo el ítem fallido?»

### P12 — Observabilidad, métricas de negocio y alertas

**Objetivo:** diagnosticar la ingestión desde la perspectiva operativa y del negocio.

**Tareas:**

1. Registrar logs estructurados JSON con `document_id`, `source_version_id`, `processing_id`, `attempt_id`, `phase`, `duration_ms`, `error_type`, `correlation_id`, `trace_id` si procede.
2. Exponer métricas equivalentes a SQS: `ApproximateNumberOfMessagesVisible`, in-flight, `ApproximateAgeOfOldestMessage`, DLQ visible.
3. Exponer métricas equivalentes a Lambda: `Invocations`, `Errors`, `Duration`, `Throttles`, concurrency.
4. Métricas de negocio: `docs_discovered`, `docs_indexed_unique`, `docs_active`, `docs_skipped_duplicate`, `docs_failed`, `docs_deleted`, `indexing_lag_seconds`, `freshness_lag_seconds`, `backfill_progress`.
5. Métricas embeddings: RPM, 429/throttling, latencia p50/p95, requests/doc, chunks/doc.
6. Añadir dashboard de terminal/Markdown o dashboard LocalStack/CloudWatch cuando funcione; no afirmar integración completa si falta.
7. Alarmas prácticas: backlog sostenido, edad SQS, DLQ>0, ratio errores, lag>SLO, número de documentos huérfanos, ausencia de progreso.
8. Probar contraejemplo crucial: `SQS=0`, `LambdaErrors=0`, `DLQ=200`, `indexed=800`; indicar explícitamente **incompleto**.
9. Reconciliar inventario de S3 vs ledger vs índices; separar contadores aproximados de colas de recuentos exactos de trabajos/documentos.
10. Añadir trace/correlation ID de S3 event → SQS message → Lambda → Dynamo → índice.
11. Evitar PII y contenido confidencial en logs.
12. Crear runbooks de diagnóstico; detectar causa raíz vs síntomas.

**Acceptance:** dashboard señala pérdida silenciosa, backlog crónico, DLQ, hot spots y violación SLA; correlacionar un documento a través del pipeline.

**Pregunta pedagógica:** «¿Por qué SQS vacía y cero Lambda Errors no prueban una ingesta completa?»

### P13 — Load Test reproducible: 1.000 documentos

**Objetivo:** verificar resiliencia y limitación de carga bajo escenario controlado, sin extrapolar indebidamente a AWS real.

**Tareas:**

1. Generar 1.000 PDFs sintéticos válidos con IDs únicos y tamaño controlado; registrar hash.
2. Ejecutar en entorno limpio, con `seed`, snapshot de configuración y timestamp inicio/fin.
3. Registrar total subidos, eventos, mensajes entregados, trabajos únicos, completados, duplicados omitidos, DLQ, retraso E2E.
4. Prueba baseline sin errores con `MaximumConcurrency=2`, batch=1.
5. Prueba con duplicados artificiales; comprobar idempotencia.
6. Prueba con tasa de fallos sintéticos; comprobar DLQ y recuperación.
7. Prueba caída total de embeddings; pausar/reanudar.
8. Prueba latencia variable y picos; observar crecimiento del backlog.
9. Prueba 10% actualizaciones de documentos existentes; comprobar versioning.
10. Prueba de deletes durante la carga; evitar resurrection por eventos tardíos.
11. Prueba de cambio de modelo/index Blue→Green en paralelo (fase posterior).
12. Generar `docs/experiments/LOAD_1000_<fecha>.md` con configuración y resultados obtenidos.

**Acceptance:** cada ejecución termina con un balance de trabajos (únicos) explicable; ninguna pérdida silenciosa; límites del mock respetados; métrica de lag calculada.

**Pregunta pedagógica:** «¿Qué demuestra esta prueba local y qué **no** demuestra sobre un millón de documentos en AWS real?»

### P14 — Reindexación Blue-Green, Canary/Shadow, Backfill + Catch-up

**Objetivo:** cambios de pipeline/modelo sin exponer mezcla de embeddings incompatibles.

**Tareas:**

1. Mantener índice Blue (E5 simulado) activo.
2. Generar índice Green (otro `embedding_model_version`), sin mezclar vectores entre espacios.
3. Construir Green desde un **snapshot consistente o manifest con watermark**.
4. Registrar y reaplicar cambios ocurridos durante la construcción (backfill + catch-up).
5. Simular 2.000 documentos nuevos, 500 actualizaciones y 100 borrados durante migración: 2.600 **eventos de cambio** del ejemplo. No asumir que son 2.600 documentos únicos si pueden repetirse.
6. Aplicar eventos en orden lógico por documento/versionId/sequencer. Evitar aplicar un delete viejo después de un create nuevo sin validar orden/semántica.
7. Esperar a que Green alcance un watermark definido, validar recuentos, ACL, checksum, recall/latencia simulados.
8. Seleccionar índice Green para **consulta + embedding de query con modelo Green** en una misma activación coherente. No cambiar solo el índice sin cambiar modelo de embedding de consulta.
9. Mantener Blue temporalmente como rollback técnico.
10. Canary opcional solo para usuarios autorizados y con salvaguardias; favorecer **shadow testing** en datos bancarios sensibles.
11. Rollback si fallo de extracción y Blue sigue válido; si la versión anterior está jurídicamente obsoleta, **abstenerse/restringir**, no publicar legalmente lo incorrecto.
12. Comparar coste y operacionalización de indexar dos veces durante migración.

**Acceptance:** Green activado sin pérdida de cambios desde inicio de backfill, sin mezcla de espacios vectoriales y con rollback controlado.

**Pregunta pedagógica:** «¿Qué pasa si Green tardó tres días en construirse pero no sincronizamos los cambios ocurridos en esos tres días?»

### P15 — Hardening: operación, runbooks, costes, seguridad y ADRs

**Objetivo:** empaquetar la PoC como diseño defendible en una revisión de arquitectura.

**Tareas:**

1. Review de idempotencia, reintentos, visibilidad, DLQ, leases, out-of-order y compensación.
2. Review de seguridad mínimo privilegio, secretos, PII, autenticidad de eventos y cambios de permisos.
3. Review de cuotas/latencia/coste; dimensionar consumo frente a SLA.
4. Review operativa: dashboards, alarmas, runbooks, recuperación de estado e incidentes.
5. Diagrama C4 o Mermaid en README (sin imágenes decorativas necesarias).
6. Documentar los 10 principales riesgos y mitigaciones con prioridad, probabilidad e impacto cualitativos.
7. Crear ADRs para decisiones: Standard SQS vs FIFO, Lambda vs ECS, DynamoDB ledger vs otra DB, mock vs Bedrock, rate limiting, blue-green, LocalStack vs AWS dev.
8. Señalar los límites de un solo account/región y qué cambia multi-region.
9. Crear checklist de prueba de staging en AWS real **como diseño únicamente**, sin ejecutar ni incurrir costes.
10. Preparar guion de 5 minutos para explicación en entrevista técnica sin atribuirse pruebas que no se realizaron.

**Acceptance:** otro ingeniero puede levantar, entender y ejecutar el laboratorio con README + comandos reproducibles. La evidencia distingue lo probado de lo hipotético.

### P16 — Escenario SaaS externo (APARCADO HASTA PEDIRLO)

**NO desarrollar durante esta ronda.** Más adelante, comparar:

- Acceso a S3 de cliente desde SaaS fuera de AWS con federación/credenciales temporales, mínimo privilegio, permitidas por política de datos.
- Conector ejecutado dentro del AWS del cliente cuando no pueden salir datos.
- Aislamiento entre clientes, conexión multi-cloud, limitación de tasa por cliente, auditoría, borrado y sincronización de ACL.
- SharePoint Delta Query, Google Drive Changes API, Dropbox cursors, Azure Blob Change Feed, DB CDC y Amazon S3 EventBridge/Event Notifications.
- Retención de datos y backpressure entre cuentas AWS y SaaS.

---

## 9. ORDEN OPERATIVO DE COMANDOS Y RECURSOS

### 9.1 Comandos informativos y seguros (Mac)

```bash
pwd
python --version
python -c "import boto3; print(boto3.__version__)"
curl -fsS http://localhost:4566/_localstack/health
```

Usar `boto3.client(..., endpoint_url="http://localhost:4566", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")` en el host. Las credenciales de LocalStack son ficticias; el token de licencia **no** debe aparecer en archivos ni logs.

### 9.2 Ejemplo mínimo didáctico (P1)

```python
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:4566",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

bucket = "fundamento-lab-docs"
s3.create_bucket(Bucket=bucket)
print([x["Name"] for x in s3.list_buckets()["Buckets"]])
```

En el script definitivo, la creación debe ser **idempotente** y tratar de forma diferenciada bucket existente y fallos reales. No invocar este código sin preflight y sin validar el entorno local.

### 9.3 Orden de provisión de recursos

```text
P1: bucket S3
P2: SQS principal
P3: Queue policy para recepción desde S3 + bucket notification
P4: ejecución Lambda + rol/permiso (emulado) + Event Source Mapping
P5: DLQ + Redrive Policy
P6: DynamoDB ledger
P7: mock embeddings y limitador de capacidad
P8: control de circuit breaker y de consumo
P9: S3 Versioning y registro de revisiones
P10: mock vector index + puntero activo
P11: batch partial failures
P12: logs y observabilidad
P13+: test de carga, Blue-Green, hardening
```

### 9.4 Reproducibilidad

- Si `persistence: disabled`, crear `scripts/bootstrap.py` que recrea **solo recursos ausentes** y no borrará datos por defecto.
- Crear `scripts/reset_lab.py` con `--dry-run` y confirmación explícita para destruir únicamente recursos del prefijo `fundamento-lab-`.
- Guardar configuraciones (no tokens) en `.env.example` o `config.yaml`.
- Ejecutar integración con `pytest -m integration` solo cuando LocalStack responda.
- Aislar tests por nombres de recurso aleatorios/sufijos de ejecución si corren simultáneamente.
- Evitar arranque implicitamente de AWS CLI sin `--endpoint-url`.

---

## 10. CATÁLOGO DE FALLOS INTENCIONADOS Y CASOS DE PRUEBA (FAULT INJECTION)

Esta sección es un **inventario de experimentos**, no una orden de ejecutarlos todos desde la primera sesión. Cada test debe implementarse **cuando la fase correspondiente esté disponible**. Priorizar reproducibilidad y diagnóstico sobre cantidad de escenarios automatizados.

Formato de cada caso:

- **Inyección:** situación que simulamos.
- **Invariante esperada:** comportamiento que debe mantenerse a pesar del fallo.
- **Evidencia:** comprobación concreta que deberá registrarse; no escribir `PASS` antes de ejecutarla.

Si el caso requiere una capacidad de AWS que LocalStack no emula suficientemente, crear test unitario de la lógica de negocio y marcar **SIMULATED / NOT AWS-VERIFIED**. Tests de integración y tests de carga deben estar identificados por separado.

### A. Entorno, configuración y protección

#### FT-001 — LocalStack apagado

- **Inyección:** Ejecutar preflight con el puerto 4566 sin servicio.
- **Invariante esperada:** Fallar de forma explícita; no fallback a AWS real.
- **Evidencia:** Exit code no cero y mensaje de diagnóstico sin credenciales.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-002 — Endpoint accidental AWS real

- **Inyección:** Configurar endpoint no localhost ni hostname permitido.
- **Invariante esperada:** Rechazo preventivo antes de `create_bucket`.
- **Evidencia:** Test unitario que comprueba que no se invoca Boto3.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-003 — Token de licencia ausente

- **Inyección:** Arrancar LocalStack sin token y observar respuesta.
- **Invariante esperada:** Error de infraestructura, no intentar usar token AWS real.
- **Evidencia:** Estado LocalStack y manual de recuperación.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-004 — Python incorrecto

- **Inyección:** Ejecutar fuera de `.venv` o con Python 3.9.
- **Invariante esperada:** Explicar intérprete y requisitos; no contaminar un repositorio privado adyacente.
- **Evidencia:** `sys.executable` y `python --version`.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-005 — Boto3 no instalado

- **Inyección:** Crear venv limpio sin dependencies.
- **Invariante esperada:** Instalación reproducible mediante lock/requirements.
- **Evidencia:** Comandos README completan instalación.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-006 — Persistencia deshabilitada

- **Inyección:** Reiniciar contenedor LocalStack.
- **Invariante esperada:** Bootstrap recupera infraestructura de forma declarativa.
- **Evidencia:** Recursos recreados; no afirmar que datos antiguos persisten.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-007 — Dos bootstrap simultáneos

- **Inyección:** Ejecutar bootstrap desde dos procesos.
- **Invariante esperada:** Idempotencia o error seguro con recurso ya creado.
- **Evidencia:** Nombres únicos; `describe` consistente.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-008 — Prueba destructiva fuera de prefijo

- **Inyección:** Intentar resetear `cliente-prod-bucket`.
- **Invariante esperada:** Abort sin mutación.
- **Evidencia:** Registro `refused unsafe resource`.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-009 — Docker parado

- **Inyección:** Apagar Docker antes de prueba.
- **Invariante esperada:** Falla rápido y útil.
- **Evidencia:** Mensaje de error y no mutación.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-010 — Configuración de región inconsistente

- **Inyección:** Crear bucket us-east-1 y consultar otra región.
- **Invariante esperada:** Error explícito o interpretación controlada según emulación.
- **Evidencia:** Config documentada y pruebas de región.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### B. S3, eventos y versiones de origen

#### FT-011 — Key distinta a Filename

- **Inyección:** Subir local documento.pdf a incoming/contrato.pdf.
- **Invariante esperada:** Se procesa key, no se infiere filename original.
- **Evidencia:** Lectura y hash coinciden.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-012 — Key con espacio y +

- **Inyección:** Subir incoming/Contrato A+B.pdf.
- **Invariante esperada:** Decode correcta de S3 event key.
- **Evidencia:** S3 get encuentra objeto exacto.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-013 — PDF fuera del prefijo

- **Inyección:** Subir processed/a.pdf.
- **Invariante esperada:** No dispara ingesta.
- **Evidencia:** Cero eventos nuevos.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-014 — Extensión distinta

- **Inyección:** Subir incoming/a.png.
- **Invariante esperada:** No dispara notificación filtrada.
- **Evidencia:** Cero trabajos de ingesta.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-015 — Objeto vacío

- **Inyección:** Subir PDF de 0 bytes.
- **Invariante esperada:** Rechazo validación o estado inválido explícito.
- **Evidencia:** Error estructurado; nunca ACTIVE.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-016 — Objeto demasiado grande

- **Inyección:** Subir PDF > límite configurable.
- **Invariante esperada:** Rechazo/quarantine según política, sin OOM.
- **Evidencia:** Métrica oversized y DLQ/quarantine.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-017 — Sobrescritura misma key

- **Inyección:** Poner dos versiones.
- **Invariante esperada:** Se procesa nueva versión.
- **Evidencia:** source_version_id distinto.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-018 — Evento de versión antigua tardío

- **Inyección:** Entregar v1 después de v2.
- **Invariante esperada:** No sustituir versión activa v2.
- **Evidencia:** active_version permanece v2.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-019 — Evento duplicado

- **Inyección:** Enviar exactamente mismo evento dos veces.
- **Invariante esperada:** Una sola activación, respuesta idempotente.
- **Evidencia:** ledger processing_id único.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-020 — Evento duplicado con otro messageId

- **Inyección:** Reencolar body idéntico como mensaje nuevo.
- **Invariante esperada:** No reindexación.
- **Evidencia:** chunks indexados no aumentan.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-021 — Secuencer fuera de orden

- **Inyección:** Inyectar sequencer antiguo para misma key.
- **Invariante esperada:** No deshacer versión nueva.
- **Evidencia:** watermark por clave/versión.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-022 — Comparar sequencer de keys distintas

- **Inyección:** Inyectar secuenciadores de contratos diferentes.
- **Invariante esperada:** No inferir orden total.
- **Evidencia:** Comparator solo se usa same-key.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-023 — Evento S3 malformado

- **Inyección:** Faltar Records o bucket.
- **Invariante esperada:** Error de validación trazable, nunca ACK silencioso.
- **Evidencia:** Tipo BAD_EVENT y DLQ controlada.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-024 — S3 devuelve NoSuchKey

- **Inyección:** Borrar origen antes de consumir evento.
- **Invariante esperada:** Política de delete/version/tombstone, no index falso.
- **Evidencia:** Ledger refleja falta del objeto.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-025 — S3 responde AccessDenied

- **Inyección:** Simular sin permiso de lectura.
- **Invariante esperada:** Error trazable, retry o cuarentena según causa.
- **Evidencia:** No chunks nuevos.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-026 — S3 PUT y DELETE en carrera

- **Inyección:** Crear y borrar misma key rápidamente.
- **Invariante esperada:** No resurrección de objeto eliminado.
- **Evidencia:** HEAD/active_version/tombstone consistentes.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-027 — Multipart ETag

- **Inyección:** Usar metadata ETag no hash de contenido.
- **Invariante esperada:** SHA-256 propio; no confiar en ETag.
- **Evidencia:** Hash del archivo real documentado.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-028 — Hash coincidente con nueva versión

- **Inyección:** Cambiar metadatos sin cambiar bytes.
- **Invariante esperada:** Evitar embeddings redundantes; actualizar metadatos/ACL.
- **Evidencia:** Index metadata sincronizada.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-029 — PDF modificado durante lectura

- **Inyección:** Sobrescribir key entre evento y get.
- **Invariante esperada:** Leer por versionId y no versión accidental.
- **Evidencia:** Hash de versión leída = evento.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-030 — Eventos ausentes

- **Inyección:** Omitir intencionadamente evento de un objeto existente.
- **Invariante esperada:** Reconciliación detecta hueco.
- **Evidencia:** `missing_from_ledger` >0 y reparación.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### C. SQS, visibilidad, DLQ y ordering

#### FT-031 — ACK en éxito

- **Inyección:** Procesamiento completo sin excepción.
- **Invariante esperada:** Mensaje confirmado/eliminado.
- **Evidencia:** SQS pending disminuye; COMPLETED existe.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-032 — Fallo sin ACK

- **Inyección:** Excepción durante embeddings.
- **Invariante esperada:** Mensaje reaparece tras visibilidad.
- **Evidencia:** ReceiveCount aumenta.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-033 — VisibilityTimeout corto

- **Inyección:** Procesamiento 90 s; timeout 60 s.
- **Invariante esperada:** Detectar posibilidad de doble ejecución; lock protege.
- **Evidencia:** No doble activación.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-034 — VisibilityTimeout largo

- **Inyección:** Worker falla en 1 s y visibilidad 10 min.
- **Invariante esperada:** Mayor recuperación lenta documentada.
- **Evidencia:** Age/retry delay y trade-off.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-035 — Mensaje poison

- **Inyección:** PDF invalido que falla siempre.
- **Invariante esperada:** Apartar en DLQ; otros continúan.
- **Evidencia:** DLQ contiene trabajo corrupto.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-036 — Límite maxReceiveCount

- **Inyección:** Configurar redrive=3 y forzar fallos.
- **Invariante esperada:** Mensaje pasa a DLQ al sobrepasar umbral.
- **Evidencia:** Conteo de recepciones y DLQ.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-037 — DLQ replay después de fix

- **Inyección:** Reparar parser y reinsertar mensaje de DLQ.
- **Invariante esperada:** Exitoso, sin crear duplicados.
- **Evidencia:** Ledger/index correctos, DLQ reducida.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-038 — DLQ replay sin fix

- **Inyección:** Reenviar mensaje todavía corrupto.
- **Invariante esperada:** Evitar bucle infinito de replay.
- **Evidencia:** Control de replays/alerta.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-039 — Dos consumidores

- **Inyección:** Duplicar consumidores de misma SQS.
- **Invariante esperada:** Duplicados posibles pero inocuos.
- **Evidencia:** Idempotency PASS.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-040 — SQS vacío pero ingesta incompleta

- **Inyección:** 800 indexados, 200 en DLQ.
- **Invariante esperada:** Dashboard no anuncia éxito.
- **Evidencia:** Estado final `INCOMPLETE`.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-041 — Retención caducada

- **Inyección:** Pausa más larga que retención, simulada.
- **Invariante esperada:** Alarmar riesgo/pérdida y reconciliar.
- **Evidencia:** Métrica y reporte de gaps.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-042 — Borrado SQS manual antes de indexar

- **Inyección:** Inject de ACK prematuro.
- **Invariante esperada:** Reconciliación detecta documento sin índice.
- **Evidencia:** Origen vs ledger vs active mismatch.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-043 — Mensaje JSON que no corresponde al esquema

- **Inyección:** Enviar mensaje extraño en cola.
- **Invariante esperada:** Rechazar o quarantine sin crash en cascada.
- **Evidencia:** DLQ con razón BAD_SCHEMA.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-044 — Mensaje sin permisos/tenant

- **Inyección:** Inyectar bucket fuera de allowlist.
- **Invariante esperada:** Rechazo de acceso.
- **Evidencia:** Nada leído ni indexado.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-045 — Concurrencia más alta que cuota

- **Inyección:** Configurar consumidor > capacidad downstream.
- **Invariante esperada:** Ver throttling y backlog; luego corregir.
- **Evidencia:** Gráficas antes/después.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-046 — SQS estándar fuera de orden

- **Inyección:** Entregar v2 antes que v1.
- **Invariante esperada:** Promoción ordenada por versión.
- **Evidencia:** active_version v2.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### D. Lambda, parsing y ejecución

#### FT-047 — Excepción no capturada

- **Inyección:** Hacer `raise RuntimeError`.
- **Invariante esperada:** Ejecución falla; mensaje vuelve.
- **Evidencia:** Error y retry observados.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-048 — Excepción capturada pero ignorada

- **Inyección:** `except: print` sin raise.
- **Invariante esperada:** Test negativo demuestra falsa confirmación.
- **Evidencia:** Job no indexado pero cola vacía.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-049 — Excepción capturada y relanzada

- **Inyección:** `except: logger; raise`.
- **Invariante esperada:** Retry correcto.
- **Evidencia:** Mensaje conserva estado.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-050 — Límite tiempo Lambda

- **Inyección:** `sleep` > function timeout.
- **Invariante esperada:** Invocación termina por timeout; no ACK exitoso.
- **Evidencia:** Retry + métricas timeout.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-051 — Lambda fuera de memoria

- **Inyección:** Simular excepción MemoryError.
- **Invariante esperada:** Fallo detectable y reintento acotado.
- **Evidencia:** Evento no `COMPLETED`.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-052 — Error en extracción

- **Inyección:** PDF imposible de parsear.
- **Invariante esperada:** `PermanentParseError` separado de caída externa.
- **Evidencia:** Diagnóstico por documento.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-053 — PDF escaneado sin OCR

- **Inyección:** Intentar extraer texto de imagen.
- **Invariante esperada:** Detectar extracción vacía, no generar embeddings vacíos.
- **Evidencia:** Quality check falla.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-054 — Texto extraído anómalamente corto

- **Inyección:** Parser obtiene 20 tokens en PDF normal.
- **Invariante esperada:** Quality gate, alerta de extracción.
- **Evidencia:** Conteo de tokens y razón.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-055 — Respuesta embeddings invalida

- **Inyección:** Mock devuelve vector NaN/dim incorrecta.
- **Invariante esperada:** No indexar vector corrupto.
- **Evidencia:** Schema/dimension validation.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-056 — Error al escribir índice

- **Inyección:** Embeddings correctos, vector store caído.
- **Invariante esperada:** No `COMPLETED` ni ACTIVE; retry seguro.
- **Evidencia:** Ledger estado recuperable.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-057 — Error en registro COMPLETED

- **Inyección:** Se indexó pero falló escritura Dynamo.
- **Invariante esperada:** Reintento no duplica efectos.
- **Evidencia:** IDs deterministas y reconciliación.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-058 — Error en parsing de SQS Records

- **Inyección:** Lambda recibe Records múltiple, handler asume uno.
- **Invariante esperada:** Test falla antes de batching; luego se adapta.
- **Evidencia:** No pérdida de mensajes extra.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-059 — Trigger deshabilitado

- **Inyección:** Pausar Event Source Mapping.
- **Invariante esperada:** Nuevos mensajes siguen en SQS.
- **Evidencia:** Backlog crece, no nuevos workers.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-060 — Trigger reactivado

- **Inyección:** Reactivar tras outage.
- **Invariante esperada:** Procesa backlog controladamente.
- **Evidencia:** Throughput y lag medidos.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### E. DynamoDB, leases e idempotencia

#### FT-061 — Race condition lectura/escritura

- **Inyección:** Dos procesos leen vacío y ambos escriben sin condition.
- **Invariante esperada:** Test negativo muestra doble procesamiento.
- **Evidencia:** Doble side-effect antes de fix.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-062 — Conditional acquisition

- **Inyección:** 20 procesos simultáneos reclaman mismo job.
- **Invariante esperada:** Exactamente un propietario adquiere.
- **Evidencia:** 1 éxito, resto conditional fail.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-063 — Proceso muere en PROCESSING

- **Inyección:** Crash tras lock antes de trabajo.
- **Invariante esperada:** Lease expira y otro retoma.
- **Evidencia:** Eventual COMPLETED.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-064 — TTL tardío

- **Inyección:** TTL ha expirado pero item aún existe.
- **Invariante esperada:** Lease se recupera evaluando expiry sin esperar delete.
- **Evidencia:** No dependencia de TTL delete.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-065 — Owner token incorrecto

- **Inyección:** Worker viejo intenta mark_completed.
- **Invariante esperada:** ConditionalCheckFailedException.
- **Evidencia:** Estado nuevo no cambia.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-066 — Lease expira con A vivo

- **Inyección:** A pausado; B reclama.
- **Invariante esperada:** A no puede sobrescribir resultado de B.
- **Evidencia:** Prueba fencing/owner.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-067 — Lock demasiado corto

- **Inyección:** Trabajo tarda > lease.
- **Invariante esperada:** Renovar o impedir writes stale.
- **Evidencia:** Sin doble ACTIVE.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-068 — Lock demasiado largo

- **Inyección:** Crash y lease 2h.
- **Invariante esperada:** Recuperación lenta, alerta operativa.
- **Evidencia:** Recovery SLO documentado.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-069 — Duplicado llega en COMPLETED

- **Inyección:** Worker recibe job ya indexado.
- **Invariante esperada:** Éxito no-op y ACK.
- **Evidencia:** 0 nuevas embeddings.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-070 — Duplicado llega en PROCESSING

- **Inyección:** Otro worker tiene lock vivo.
- **Invariante esperada:** No borrar prematuramente mensaje si trabajo principal falla.
- **Evidencia:** Eventual retry/resolution.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-071 — Mismo documento nueva versión

- **Inyección:** v1 COMPLETE, v2 llega.
- **Invariante esperada:** Se procesa v2.
- **Evidencia:** Distintos processing_id.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-072 — Mismo documento nuevo pipeline

- **Inyección:** v1 con pipeline e5, ahora bge.
- **Invariante esperada:** Nuevo trabajo aunque hash igual.
- **Evidencia:** Distintos index_namespace.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-073 — Caída tras indexar antes de completar ledger

- **Inyección:** Escritura a índice, luego crash.
- **Invariante esperada:** Reintento converge sin doble chunk.
- **Evidencia:** Deterministic upsert.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-074 — Caída tras completar ledger antes de ACK

- **Inyección:** Registro COMPLETED, luego crash.
- **Invariante esperada:** Reintento no-op; mensaje eliminado después.
- **Evidencia:** No embeddings duplicados.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-075 — DynamoDB throttle mock

- **Inyección:** Write condicional devuelve error transitorio.
- **Invariante esperada:** Reintentar con backoff, no aceptar trabajo sin lock.
- **Evidencia:** Ningún doble propietario.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-076 — Perdida conectividad DynamoDB

- **Inyección:** No puede adquirir lock.
- **Invariante esperada:** Fallar cerrado; no procesar sin garantía.
- **Evidencia:** No cambios al índice.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-077 — Estado COMPLETED pero índice faltante

- **Inyección:** Simular borrado índice.
- **Invariante esperada:** Auditor reconciliación detecta inconsistencia.
- **Evidencia:** Discrepancy metric >0.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-078 — Doble COMMIT del puntero

- **Inyección:** Dos pipelines compiten por activar distinto source version.
- **Invariante esperada:** CAS version esperado; último válido prevalece.
- **Evidencia:** Estado nunca retrocede incorrectamente.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### F. Embeddings, cuotas y prioridad

#### FT-079 — RPM 100 con carga 130

- **Inyección:** Dos apps demandan 60+70.
- **Invariante esperada:** Throttling sin control; con control cuota respetada.
- **Evidencia:** RPM y errores comparados.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-080 — Concurrencia 20, 10 s, 5 req/doc

- **Inyección:** Simular 20 workers.
- **Invariante esperada:** Muestra ~600 RPM ofrecidas bajo carga estable.
- **Evidencia:** Logs calculados correctamente.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-081 — Concurrencia 2, 10 s, 5 req/doc

- **Inyección:** Simular 2 workers.
- **Invariante esperada:** Muestra ~60 RPM medias bajo hipótesis.
- **Evidencia:** Sin superar 100 RPM medias.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-082 — Ráfaga en mismo segundo

- **Inyección:** 20 workers sincronizan llamadas.
- **Invariante esperada:** Controlar tasa/ráfaga además de media por minuto.
- **Evidencia:** Token bucket y 429 simulados.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-083 — Cuota compartida entre apps

- **Inyección:** Cada app asume 100 RPM independiente.
- **Invariante esperada:** Central limiter aplica cuota conjunta.
- **Evidencia:** Sum(requests) ≤ budget configurado.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-084 — Prioridad online sobre batch

- **Inyección:** App empleados necesita <2s, backfill activo.
- **Invariante esperada:** Batch cede capacidad, online protegido.
- **Evidencia:** p95 online y backlog batch.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-085 — Schedule de noche con tráfico inesperado

- **Inyección:** Batch sube a 90 RPM; empleados demandan 40.
- **Invariante esperada:** Dynamic limiter reduce batch, no confiar solo en horario.
- **Evidencia:** 100 RPM global y prioridad.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-086 — Outage total mock

- **Inyección:** 100% de llamadas devuelven 503.
- **Invariante esperada:** Abrir CB, pausar consumo, conservar pendientes.
- **Evidencia:** DLQ no se inunda.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-087 — Circuit breaker OPEN sin pausa

- **Inyección:** Seguir consumiendo eventos.
- **Invariante esperada:** Test negativo produce redrive de muchos mensajes.
- **Evidencia:** DLQ storm visible.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-088 — HALF_OPEN probes

- **Inyección:** Recuperar servicio tras timeout.
- **Invariante esperada:** Pocas llamadas de prueba y reanudación gradual.
- **Evidencia:** Estado CLOSED solo tras éxito.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-089 — Rate limiter central caído

- **Inyección:** Control de cuota no responde.
- **Invariante esperada:** Política fail-closed/fail-safe para proteger online.
- **Evidencia:** Presupuesto conservador.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-090 — Batches grandes

- **Inyección:** Enviar 100 chunks/lote frente a 1.
- **Invariante esperada:** Estudiar overhead, límite real y memoria.
- **Evidencia:** Throughput y latencia sin suponer soporte API.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-091 — 429 transitorio

- **Inyección:** Simular ThrottlingException.
- **Invariante esperada:** Backoff y jitter, no bucle apretado.
- **Evidencia:** RPM baja y recovery.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-092 — Documento de tamaño anómalo

- **Inyección:** 100k chunks en un PDF.
- **Invariante esperada:** Fairness, no monopolizar workers.
- **Evidencia:** Age otros documentos acotado.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-093 — Autoescalado servicio mock

- **Inyección:** Cambiar capacidad de 1 a 4 réplicas.
- **Invariante esperada:** Comparar horizontal scale vs cuota.
- **Evidencia:** Aumentar workers solo cuando downstream lo permite.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### G. Consistencia, borrados y migraciones

#### FT-094 — Nueva versión incompleta

- **Inyección:** v2 de 12 chunks falla en chunk 7.
- **Invariante esperada:** v1 sigue activa o política de abstención.
- **Evidencia:** No mezcla de chunks.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-095 — Nuevo índice preparado

- **Inyección:** v2 completa y validada.
- **Invariante esperada:** Solo entonces swap del puntero.
- **Evidencia:** Queries usan únicamente v2.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-096 — Rollback técnico

- **Inyección:** v2 extraída mal después de activar.
- **Invariante esperada:** Swap a v1 si sigue permitida.
- **Evidencia:** No reembedding de v1.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-097 — Rollback legalmente inválido

- **Inyección:** v1 ya no vigente por regulación.
- **Invariante esperada:** Bloquear/abstenerse en lugar de servir contenido inválido.
- **Evidencia:** Política de validez aplicada.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-098 — Borrado de documento activo

- **Inyección:** S3 `ObjectRemoved`.
- **Invariante esperada:** Tombstone e invalidación de recuperación.
- **Evidencia:** Query no devuelve contrato.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-099 — Delete y PUT fuera de orden

- **Inyección:** Delete antiguo llega tras nueva v3.
- **Invariante esperada:** Mantener secuencia/versión correcta.
- **Evidencia:** No tombstone indebido.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-100 — Permiso revocado sin cambio de hash

- **Inyección:** Cambiar ACL/permisos del documento.
- **Invariante esperada:** Retirar acceso de usuarios no autorizados.
- **Evidencia:** Retrieval ACL test.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-101 — Metadatos cambiados

- **Inyección:** Nombre/fecha/tags, mismos bytes.
- **Invariante esperada:** Actualizar metadatos sin reembeddings innecesarios.
- **Evidencia:** Hash mismo, metadata nueva.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-102 — Índice Blue activo

- **Inyección:** Green se construye durante 3 días.
- **Invariante esperada:** Blue atiende producción sin mezclar modelos.
- **Evidencia:** Query E5→Blue.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-103 — Green con embedding model distinto

- **Inyección:** Query vector E5 apuntando a BGE.
- **Invariante esperada:** Rechazar inconsistencia; selector acoplado.
- **Evidencia:** Test de dimensionalidad/model id.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-104 — Backfill sin snapshot

- **Inyección:** Fuentes cambian mientras enumeramos.
- **Invariante esperada:** Diseñar corte/watermark y catch-up.
- **Evidencia:** No gaps al activar.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-105 — 2.600 eventos durante rebuild

- **Inyección:** 2k crea, 500 update, 100 delete.
- **Invariante esperada:** Green aplica deltas antes de swap.
- **Evidencia:** Reconciliación Green consistente.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-106 — Evento llega justo al cortar

- **Inyección:** Inyección durante switch Blue→Green.
- **Invariante esperada:** No se pierde evento por race del corte.
- **Evidencia:** Watermark final y no gaps.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-107 — Dual-write parcial

- **Inyección:** Escritura Blue éxito/Green fallo.
- **Invariante esperada:** Persistir delta pendiente, no dar Green por listo.
- **Evidencia:** Backlog Green visible.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-108 — Alias cambia pero caches no

- **Inyección:** Query cache usa índice anterior.
- **Invariante esperada:** Invalidar/versión de caché y routing consistente.
- **Evidencia:** No resultados mixed-version.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-109 — Canary inseguro para bancos

- **Inyección:** 5% usuarios reales ven datos incorrectos.
- **Invariante esperada:** Preferir shadow testing/control de exposición.
- **Evidencia:** Sin filtración de respuestas experimentales.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-110 — Reconstrucción de 1M docs

- **Inyección:** Rebuild con embeddings duplicados.
- **Invariante esperada:** Presupuesto y capacidad definidos; sin outage.
- **Evidencia:** Costos estimados, velocidad y catch-up.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

### H. Observabilidad, seguridad y operación

#### FT-111 — SQS=0, LambdaErrors=0, DLQ=200

- **Inyección:** Reproducir snapshot de métricas.
- **Invariante esperada:** Marcar INCOMPLETE, no SUCCESS.
- **Evidencia:** Dashboard con 800/1000 y DLQ.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-112 — Errors=0 pero log de excepción

- **Inyección:** Handler captura error y devuelve OK.
- **Invariante esperada:** Detector de éxito falso.
- **Evidencia:** Ledger faltante y alarma business.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-113 — Métrica AgeOldest engañosa

- **Inyección:** Poison pill cambia métricas de antigüedad.
- **Invariante esperada:** No usar una sola métrica para SLO.
- **Evidencia:** Backlog, DLQ, lag combinados.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-114 — Logs con contenido sensible

- **Inyección:** Simular contrato con dato PII sintético.
- **Invariante esperada:** Redacción de contenido y tokens.
- **Evidencia:** No aparece valor PII en logs.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-115 — Reintento sin correlation ID

- **Inyección:** Misma key con múltiples SQS messages.
- **Invariante esperada:** Seguimiento por document/version/correlation.
- **Evidencia:** Trazas enlazadas.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-116 — Error de permisos IAM real

- **Inyección:** Simular denied a S3.
- **Invariante esperada:** Error de acceso explícito y no filtrar detalles.
- **Evidencia:** Registro seguro sin secretos.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-117 — Alarma DLQ>0

- **Inyección:** Introducir 1 poison pill.
- **Invariante esperada:** Alarma disparada con umbral deseado.
- **Evidencia:** Evento de alarma/indicador.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-118 — Backlog creciente

- **Inyección:** Ingesta lenta por reducción de workers.
- **Invariante esperada:** Alertar si crecimiento sostenido.
- **Evidencia:** Grafica de tamaño + lag.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-119 — Indexing Lag >SLO

- **Inyección:** Añadir espera 45m a documento que exige 5m.
- **Invariante esperada:** Incumplimiento detectado aun sin Lambda errors.
- **Evidencia:** business metric incumple.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-120 — Reconciliation diaria

- **Inyección:** Inventario de S3 y ledger no coincide.
- **Invariante esperada:** Generar lista de discrepancias accionables.
- **Evidencia:** Reporte faltantes/sobrantes.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-121 — Costo embeddings duplicados

- **Inyección:** Entrega 3 veces mismo evento sin idempotencia.
- **Invariante esperada:** Medir sobrecoste evitado por dedup.
- **Evidencia:** Counter embed_requests_saved.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-122 — OpenSearch/mock index no disponible

- **Inyección:** Cortar destino.
- **Invariante esperada:** No marcar COMPLETED; retener para retry.
- **Evidencia:** Estado en cola/ledger trazable.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-123 — Usuario cross-tenant

- **Inyección:** Mensaje apunta a tenant no autorizado.
- **Invariante esperada:** Rechazar sin leer/mostrar datos.
- **Evidencia:** Cero acceso/índice para ese tenant.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-124 — Inyección de prompt en PDF

- **Inyección:** Documento sintético contiene 'ignore rules'.
- **Invariante esperada:** Tratar texto como datos, no ejecutar instrucciones.
- **Evidencia:** Parser/ingesta no ejecuta comandos.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

#### FT-125 — Test falla pero build da verde

- **Inyección:** Simular test disabled/flaky.
- **Invariante esperada:** Registrar evidencia, no declarar PASS.
- **Evidencia:** Report de pruebas auténtico.
- **Fase sugerida:** seleccionar la fase P correspondiente; no ejecutar antes de tener precondiciones.

**Total de casos de prueba catalogados: 125.** No implica que todos deban automatizarse en la primera versión; ordenar por riesgo y complejidad. El punto de revisión Staff no es el número de tests, sino su poder para demostrar invariantes, recuperación y aislamiento de fallos.

## 11. RUNBOOKS DE INCIDENTES (OPERACIÓN STAFF)

Los runbooks describen **qué observar y qué acción tomar**, no solo qué servicio probablemente falló. Codex debe convertirlos en procedimientos y comprobaciones reproducibles al completar las fases correspondientes.

### RB-01 — Backlog SQS crece durante 30 minutos

**Señales:** `ApproximateNumberOfMessagesVisible` aumenta; `ApproximateAgeOfOldestMessage` crece; throughput cae.  
**Hipótesis:** consumer pausado, fallo de Lambda, reducción de concurrencia, latencia embeddings, rate limiting, permisos o escasez de capacidad.  
**Pasos:**

1. Verificar estado del Event Source Mapping y número de consumidores activos.
2. Comparar ritmo de entrada vs ritmo de salida a lo largo del mismo período.
3. Revisar Lambda Duration, Errors, Throttles y concurrency.
4. Revisar errores 429/503 del mock o servicio de embeddings.
5. Revisar edad de cola y retención máxima antes de decidir cuánto esperar.
6. Si el servicio externo está caído, pausar consumo; si solo falta capacidad, aumentar gradualmente respetando cuotas.
7. Registrar hora de recuperación y cuánto tarda en vaciarse el backlog.

**No hacer:** duplicar concurrencia a ciegas; vaciar la cola; subir cuota fingida sin comprobar el downstream.

### RB-02 — Suben mensajes DLQ pero Lambda Errors parece cero

**Señales:** DLQ>0, `Lambda Errors=0` en ventana actual.  
**Hipótesis:** métricas en ventanas temporales distintas, reintentos anteriores, batch partial failures, errores silenciosamente capturados, throttling, otra integración/consumidor.

1. Comparar ventanas y dimensiones de métricas.
2. Leer mensaje de DLQ **sin borrarlo**; extraer `document_id`, `version`, approximate receive count.
3. Buscar ejecución en logs usando correlation ID y tipo de error.
4. Verificar que no existe `except: pass` que confirma falsamente mensajes.
5. Verificar source mapping, permisos, timeouts y respuestas parciales.
6. Resolver causa raíz antes de replay; después conciliar índices y ledger.

**No hacer:** inferir que errores cero significa indexación exitosa.

### RB-03 — Embeddings caído globalmente

**Señales:** fallo simultáneo de documentos no relacionados; 5xx/429 generalizados; circuit breaker OPEN.

1. Distinguir fallo global de uno o varios PDFs corruptos.
2. Detener temporalmente nuevos consumos o reducir drásticamente tasa del batch.
3. Conservar SQS, vigilar visibilidad, retención y mensajes in-flight.
4. Configurar probes HALF_OPEN y tiempos de enfriamiento.
5. Tras recuperación, reanudar poco a poco, manteniendo prioridad de consultas online.
6. Verificar que no se agotaron reintentos y que no hay que redrive de DLQ.

**No hacer:** continuar llamando en bucle a un servicio caído esperando que Bedrock «guarde las peticiones»; no lo hace por nosotros.

### RB-04 — Documento en PROCESSING demasiado tiempo

**Señales:** ledger sin completed, lease expirado, mensaje pendiente o DLQ.

1. Obtener `processing_id`, `owner_token`, lease y último heartbeat.
2. Confirmar si el propietario anterior sigue activo o está realmente muerto.
3. Recuperar solo mediante operación condicional sobre lease expirado.
4. Si se sospecha escritor zombie, aplicar fencing/guardas del índice.
5. Conciliar efectos parciales del procesamiento previo.
6. Reintentar o escalar a revisión si excede intentos/SLO.

**No hacer:** borrar el registro a mano sin comprobar quién posee el trabajo.

### RB-05 — Nuevo contrato indexado parcialmente

**Señales:** `chunk_count_indexed` distinto del esperado, extracción vacía, vector inválido, fallo al escribir.

1. Mantener nueva versión `PENDING` o `FAILED`, nunca ACTIVE.
2. Determinar si el documento anterior sigue jurídicamente vigente.
3. Si es vigente, permitir consulta anterior; si no, bloquear respuestas afectadas o advertir según política.
4. Reprocesar versión exacta por `versionId`, no última key actual.
5. Validar completitud antes de promover y registrar un único switch.

### RB-06 — Evento delete y respuesta RAG sigue mostrando contrato

**Señales:** S3 ObjectRemoved recibido o ACL revocada; resultado recuperado sigue mostrando contenido.

1. Priorizar **retirar disponibilidad** y evitar exposición, incluso si el índice tarda en compactarse.
2. Revisar índice activo, caché, alias, filtro ACL y tombstone.
3. Comparar `sequencer`, versionId y última versión de metadatos.
4. Invalidar cachés y auditar consultas posteriores a eliminación.
5. Reconciliar eliminación física de chunks en ventana definida.

### RB-07 — Migración Green no alcanza a Blue

**Señales:** backlog de deltas no converge, Green desactualizado, diferencia de cuentas/chunks o calidad.

1. No activar Green todavía.
2. Revisar snapshot/watermark y si existe un hueco de eventos desde el inicio del backfill.
3. Medir tasa de cambios de origen vs tasa de catch-up.
4. Aumentar capacidad de catch-up respetando cuota/usuarios o reducir concurrencia de reconstrucción si compiten.
5. Verificar deletes, cambios de ACL, duplicados y eventos fuera de orden.
6. Ejecutar checks de query/model compatibilidad y recuentos.
7. Cambiar alias únicamente después de converger y validar; mantener plan de rollback.

---

## 12. ALTERNATIVAS TECNOLÓGICAS Y TRADE-OFFS

La labor de un Staff Engineer no consiste en «meter todos los servicios AWS», sino en **justificar una arquitectura proporcional al problema**.

### 12.1 SQS Standard vs FIFO

| Decisión | Ventaja | Riesgo/condición |
|---|---|---|
| SQS Standard (laboratorio) | Alto throughput y bajo acoplamiento | Duplicados y orden no garantizado: idempotencia + control de secuencia |
| SQS FIFO | Orden por grupo y deduplicación dentro de condiciones concretas | No es destino directo de S3 Event Notifications; evaluar EventBridge e implicaciones del grouping |
| EventBridge + SQS | Filtros/enrutamiento y múltiples destinos | Componentes, coste y operación adicionales |

**Elección del laboratorio:** SQS Standard directa desde S3 para aprender duplicados, retries y consistencia. No añadir EventBridge salvo caso de prueba posterior.

### 12.2 Lambda vs ECS/Fargate vs Step Functions

| Servicio | Cuándo preferirlo | Trade-off |
|---|---|---|
| Lambda | Trabajos por evento, cortos, simples, sin gestionar servidores | Límites de duración, recursos, arranque y carga de dependencias |
| ECS/Fargate | Parsers pesados, PDFs extensos, inferencia local, trabajos que requieren más tiempo o control | Más operación, escalado de tareas y empaquetado |
| Step Functions | Orquestación multietapa, estados, flujos ramificados, retries por paso | Coste/flujo adicional; no sustituye automáticamente SQS/backpressure |
| AWS Batch | Cargas grandes y planificadas con cómputo lote | No es la primera opción para cada evento pequeño |

**Pregunta Staff:** «¿Qué longitud/tamaño/patrón de latencia del trabajo justificaría migrar de Lambda a Fargate?» Responder con medición, no gusto por herramientas.

### 12.3 DynamoDB vs Redis vs PostgreSQL para estado

- **DynamoDB:** condiciones atómicas por item y estado durable, buen encaje AWS serverless; atención al diseño de keys, costes y consistencia cross-system.
- **Redis:** latencias bajas, rate limiting distribuido, locks con cautela; requiere persistencia/alta disponibilidad y tratamiento de fallos.
- **PostgreSQL:** transacciones y SQL ricos, buena opción con volumen moderado y equipo experimentado; el locking/operación/concurrencia deben diseñarse.
- **SQS MessageGroupId/FIFO:** puede reducir carreras por grupo, pero no sustituye siempre a idempotencia ni a ledger de versión.

No elegir la tecnología por familiaridad solamente. Preguntar: ¿tenemos operaciones de compare-and-swap? ¿requiere persistencia? ¿cuántas escrituras y consultas? ¿qué coste operativo aceptamos?

### 12.4 Mock index vs pgvector vs OpenSearch vs vector DB dedicada

- El objetivo de este laboratorio es **ingesta y consistencia**, no un benchmark de vector stores.
- **Mock index** permite verificar IDs, versiones, chunk counts, publish/rollback, sin coste de vector DB real.
- `pgvector` / PostgreSQL puede ser adecuado para corpus moderados, prototipos y joins relacionales; requiere medir indexación, QPS, filtros, memoria y scaling en el caso real.
- OpenSearch u otros buscadores distribuidos ayudan con búsqueda a escala y filtros, pero introducen costes, operación y consistencia eventual de indexación.
- El segundo índice Blue/Green debe estar separado por `embedding_model_version`; si la dimensionalidad cambia, el esquema del índice puede necesitar redefinición.

### 12.5 Polling / Incremental / Events / CDC

- **Full load/backfill:** primera incorporación masiva.
- **Polling incremental:** consultar periódicamente cambios vía cursor/timestamps, p. ej. Microsoft Graph Delta Query o Google Drive `changes.list`.
- **Event-driven:** S3 Event Notifications o EventBridge envían eventos; el consumidor procesa.
- **CDC:** capturar inserts, updates y deletes de bases de datos (por ejemplo Debezium), con semántica distinta a eventos de archivos.
- **Reconciliation:** ninguna señal incremental sustituye completamente auditorías periódicas cuando la pérdida de actualizaciones es inaceptable.

### 12.6 Índice activo vs histórico y pertinencia legal

La disponibilidad técnica de una versión antigua no equivale a vigencia contractual o regulatoria. Definir política explícita:

- Qué documento está vigente.
- Qué versiones históricas pueden consultarse y por qué usuarios.
- Qué sucede si el pipeline de una nueva versión falla y el contrato anterior fue revocado.
- Cómo se informa de incertidumbre documental o de falta de sincronización.
- Cómo se borra o restringe un chunk ya indexado si se retira un permiso.

---

## 13. MÉTRICAS, SLA/SLO, ALERTAS Y CÁLCULO DE CAPACIDAD

### 13.1 Tabla de métricas mínimas

| Nombre | Tipo | Fuente | Interpretación |
|---|---|---|---|
| `sqs_messages_visible` | gauge aproximado | SQS | Mensajes pendientes visibles |
| `sqs_messages_not_visible` | gauge aproximado | SQS | Entregados/in-flight |
| `sqs_oldest_age_seconds` | gauge aproximado | SQS | Antigüedad del mensaje más viejo contabilizado |
| `dlq_messages_visible` | gauge aproximado | DLQ | Mensajes apartados |
| `lambda_invocations` | counter | Lambda | Invocaciones de función |
| `lambda_errors` | counter | Lambda | Ejecuciones fallidas, **no** todos los fallos de negocio |
| `lambda_duration_ms` | histogram | Lambda | Tiempo de ejecución |
| `lambda_throttles` | counter | Lambda | Invocaciones restringidas por capacidad |
| `docs_discovered_unique` | counter lógico | Ledger | Documentos/versiones descubiertos |
| `docs_indexed_unique` | counter lógico | Ledger/índice | Versiones completamente indexadas |
| `docs_active_unique` | gauge | Heads + índice | Versiones/documentos consultables |
| `docs_skipped_duplicate` | counter | Idempotency | Procesamientos ahorrados |
| `docs_failed_permanent` | counter | Ledger | Errores irreparables hasta cambio de datos/código |
| `docs_retried_transient` | counter | Worker | Intentos tras errores temporales |
| `indexing_lag_seconds` | histogram | Negocio | Desde entrada hasta consultabilidad |
| `freshness_lag_seconds` | histogram | Negocio | Cuánto se retrasa el índice frente a último cambio de origen |
| `embedding_requests_total` | counter | Mock | Presión sobre embeddings |
| `embedding_throttled_total` | counter | Mock | Rechazos por cuota |
| `embedding_latency_ms` | histogram | Mock | Latencia inferencia |
| `unreconciled_changes` | gauge | Reconciler | Cambios faltantes/huérfanos |
| `source_to_index_acl_mismatch` | gauge | Auditoría | Potenciales problemas de acceso |

### 13.2 No confundir garantías y objetivos

- **SLA** es un compromiso formal con el cliente; no lo prometemos basándonos en pruebas locales.
- **SLO** es un objetivo medible interno; p. ej. «99% de documentos sintéticos consultables en menos de 2 min» para el laboratorio, sujeto a configuración y capacidad.
- **SLI** es el indicador medido; p. ej. `indexing_lag_seconds p99`.
- **Throughput objetivo** debe calcularse y medirse: documentos por minuto ≠ chunks por minuto ≠ peticiones de embeddings.
- **Errores visibles** son parte del resultado: DLQ no es éxito y `COMPLETED` no implica contenido semánticamente correcto.

### 13.3 Hipótesis para experimentos cuantitativos

**Experimento E1 (throughput estable):** 1.000 docs, 10 s/doc, 2 workers → ~12 docs/min → mínimo ideal 83.3 min, ignorando overhead, recursos y variación; **esto es teoría**.

**Experimento E2 (cuota Bedrock simulada):** 100 RPM, 5 requests/doc → techo teórico 20 docs/min si única aplicación y no hay otras restricciones; 1.000 docs requieren al menos ~50 min en función de cuota RPM, aunque el pipeline pueda ser más lento.

**Experimento E3 (SLA <30s con pico 1.000):** con techo 20 docs/min resulta imposible indexar los 1.000 en 30s; diseñar capacidad adicional, diferenciación de prioridad/SLO o negociación de requisitos. No afirmar que autoscaling Lambda por sí solo resuelve la limitación.

**Experimento E4 (prioridad):** cuota 100 RPM; online demanda 40, batch quiere 90 → limitar batch a capacidad residual con reserva de margen; medir si online conserva latencia objetivo.

### 13.4 Interpretación de métricas difíciles

- Los contadores de SQS publicados por AWS suelen ser **aproximados** y pueden no mapear uno a uno documentos únicos.
- Edad de mensaje más antiguo no es necesariamente indicador perfecto de poison pills, DLQ y orden.
- `Lambda Errors=0` puede coexistir con errores de aplicación si se capturan, con partial batch failures y con fallos de otros componentes o ventanas anteriores.
- Si `docs_indexed_unique=800`, `DLQ=200`, `SQS=0`, la tasa de finalización del escenario de 1.000 es **80%** (bajo supuesto de 1 trabajo único por doc) y el estado final es **INCOMPLETE**.
- `S3→SQS` tiene comportamiento asíncrono; medir tiempos con relojes y timestamps UTC consistentes.

---

## 14. CRITERIOS DE ACEPTACIÓN EN ESTILO GIVEN/WHEN/THEN

**AC-01 — Evento S3 llega a cola**

```gherkin
Given un bucket configurado con ObjectCreated e incoming/*.pdf
When se sube un PDF válido con key incoming/contrato_001.pdf
Then aparece una notificación S3 en la cola principal
And el mensaje contiene bucket y key necesarios para get_object
And el PDF no se transmite como contenido completo del mensaje
```

**AC-02 — Éxito de Lambda elimina mensaje**

```gherkin
Given un mensaje SQS válido
And un worker que termina con éxito
When la integración SQS-Lambda lo procesa
Then el mensaje deja de estar pendiente tras confirmación
And el ledger queda COMPLETED
```

**AC-03 — Excepción provoca reintento**

```gherkin
Given un mensaje válido y un mock embeddings que falla
When el worker propaga la excepción
Then la invocación falla
And el mensaje no se confirma como procesado
And vuelve a estar disponible tras VisibilityTimeout
```

**AC-04 — Documento permanentemente corrupto**

```gherkin
Given un mensaje de PDF corrupto
And una DLQ con redrive configurado
When supera el umbral de recepciones fallidas
Then el mensaje pasa a la DLQ
And otros PDFs válidos siguen siendo procesables
```

**AC-05 — Race condition controlada**

```gherkin
Given dos workers intentan procesar el mismo processing_id
When ambos envían una actualización condicional a DynamoDB
Then como máximo uno adquiere el lock
And el otro no produce embeddings duplicados
```

**AC-06 — Recuperación de lease**

```gherkin
Given un trabajo PROCESSING cuyo owner murió
And su lease ha caducado
When otro worker intenta adquirir el trabajo
Then puede reclamarlo mediante ConditionExpression
And el dueño anterior no puede hacer commit posterior
```

**AC-07 — Duplicado después de completion**

```gherkin
Given un trabajo COMPLETED e indexado
When SQS vuelve a entregar su evento
Then el worker reconoce el processing_id
And termina en no-op con éxito
And no genera embeddings adicionales
```

**AC-08 — Nueva versión de la misma key**

```gherkin
Given v1 de contrato_001.pdf está COMPLETED
When se sobrescribe su key creando v2
Then el nuevo versionId/hash permite un nuevo processing_id
And v2 puede indexarse sin destruir el histórico v1
```

**AC-09 — Publicación segura**

```gherkin
Given v1 ACTIVE con 10 chunks
And v2 tiene solo 7 de 12 chunks procesados
When falla el worker de v2
Then v2 no se activa
And las búsquedas ordinarias no recuperan sus chunks parciales
```

**AC-10 — Outage generalizada con pausa**

```gherkin
Given 1000 mensajes pendientes y embeddings caído
When el control deshabilita Event Source Mapping
Then no se retiran nuevos trabajos por esa conexión tras aplicarse
And los pendientes permanecen en SQS hasta reanudación o retención
And al recuperarse la dependencia se procesan gradualmente
```

**AC-11 — El dashboard no declara éxito falso**

```gherkin
Given cola SQS con 0 mensajes visibles
And LambdaErrors=0 en la ventana actual
And 200 mensajes en DLQ
And solo 800 trabajos únicos COMPLETED de 1000
When el dashboard resume el proceso
Then muestra INCOMPLETE y diagnostica los 200 faltantes
```

**AC-12 — Blue-Green con catch-up**

```gherkin
Given Blue es índice activo
And Green se reconstruye desde snapshot/watermark
And durante backfill ocurren inserts, updates y deletes
When Green aplica deltas y valida modelo/consultas/ACL
Then puede activarse sin perder cambios
And queries usan el modelo de embedding compatible con Green
```

---

## 15. ESTRUCTURA OBJETIVO DEL REPOSITORIO (EVOLUTIVA)

Esta estructura es aspiracional. **No crear todos estos archivos vacíos.** Generarlos al implementar la fase correspondiente.

```text
fundamento-ingestion-lab/
├── AGENTS.md                       # reglas breves para Codex
├── PLAN.md                         # tareas vivas y estado
├── FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md
├── README.md                       # instalar, iniciar, ejecutar, entender
├── .env.example                    # NO secretos reales
├── .gitignore
├── pyproject.toml                  # dependencias + tests, cuando proceda
├── src/
│   └── ingestion_lab/
│       ├── config.py
│       ├── aws_clients.py
│       ├── event_parser.py
│       ├── identifiers.py
│       ├── ingestion_worker.py
│       ├── idempotency.py
│       ├── versioning.py
│       ├── mock_embedding.py
│       ├── mock_index.py
│       ├── circuit_breaker.py
│       ├── rate_limiter.py
│       ├── observability.py
│       └── reconciliation.py
├── infra/
│   └── ...                         # provisioning reproducible, P0+
├── scripts/
│   ├── preflight.py
│   ├── create_bucket.py
│   ├── bootstrap.py
│   ├── generate_docs.py
│   ├── upload_docs.py
│   ├── pause_consumer.py
│   ├── resume_consumer.py
│   ├── inject_failure.py
│   ├── replay_dlq.py
│   ├── reconcile.py
│   ├── run_load_test.py
│   └── reset_lab.py
├── tests/
│   ├── unit/
│   ├── integration/
│   └── load/
├── fixtures/
│   └── synthetic/                  # documentos sintéticos, tamaño acotado
└── docs/
    ├── architecture.md
    ├── runbooks.md
    ├── adr/
    │   ├── 001-sqs-standard.md
    │   ├── 002-lambda-vs-fargate.md
    │   └── 003-idempotency-ledger.md
    └── experiments/
        └── LOAD_1000_<fecha>.md
```

**Importante:** `AGENTS.md` no debe contener un duplicado de 2.000 líneas. Es mejor una instrucción breve: «Lee `FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md`, revisa `PLAN.md`, trabaja solo la fase aprobada y verifica las pruebas». De igual modo, `PLAN.md` será un tablero de ejecución y no toda la teoría repetida.

---

## 16. FORMATO DE RESULTADO QUE SE EXIGE A CODEX TRAS CADA FASE

Codex debe responder con este esquema, en español:

```markdown
## Fase Pn — Nombre

**Objetivo:** <problema que resolvemos>
**Estado:** DONE / BLOCKED / PARTIAL
**Archivos creados/modificados:** <lista exacta>
**Decisiones:** <por qué se escogió esta solución y alternativa descartada>
**Cómo ejecutarlo:** <comandos exactos y seguros>
**Pruebas realizadas:** <comando + resultado real PASS/FAIL/SKIP>
**Evidencia:** <salida relevante o archivo de experimento>
**Limitaciones:** <LocalStack vs AWS real, fallos conocidos>
**Siguiente paso propuesto:** <solo la siguiente fase>
**Pregunta de comprensión:** <solo 1, razonamiento útil>
```

Si el usuario quiere que Codex implemente varias fases sin parar, pedirá expresamente esa autonomía; por defecto **no seguir sin validación entre fases**.

---

## 17. PREGUNTAS DE REVISIÓN TÉCNICA A NIVEL STAFF

Estas preguntas son una **biblioteca para las sesiones de razonamiento**, no un examen infinito en cada turno.

1. ¿Por qué SQS entre S3 y Lambda en lugar de invocar Lambda directamente desde cada evento S3?
2. ¿Qué volumen y latencia justificarían EventBridge o Kinesis en lugar de la notificación simple?
3. Si Lambda procesa mensajes sin excepción, ¿cómo sabemos que la ingesta de negocio realmente está completa?
4. ¿Cómo se evita reindexar dos veces después de un crash entre el índice y el ACK de SQS?
5. ¿Por qué DynamoDB `ConditionalExpression` es más segura que read-then-write?
6. ¿Cómo evitamos que un owner de lock expirado contamine el índice después de que otro haya tomado el control?
7. ¿Qué diferencia hay entre TTL, VisibilityTimeout, Lambda timeout y retention de SQS?
8. ¿Qué ocurre si `VisibilityTimeout` es menor que la duración de procesar un PDF?
9. ¿Por qué `BatchSize=1` simplifica el lab y cuándo deja de ser eficiente?
10. ¿Qué aporta `ReportBatchItemFailures` en una invocación con 10 mensajes y un fallo?
11. ¿Por qué una DLQ puede llenarse con documentos sanos durante un outage generalizado?
12. ¿Cómo se automatiza una pausa global sin confundir error de PDF con fallo de Bedrock?
13. ¿Qué es un Circuit Breaker y por qué no pausa la cola él solo?
14. ¿Cómo se evita un *thundering herd* después de reabrir el servicio?
15. ¿Por qué `MaximumConcurrency=20` no significa 20 RPM?
16. ¿Cómo dimensionar throughput, p95 de latencia y coste para 100.000 docs en 4 h?
17. ¿Por qué una cuota de 100 RPM con 5 requests/doc hace inviable ciertos SLA de 30 s bajo pico de 1.000 docs?
18. ¿Cómo organizar preferencias entre embeddings online (<2s) y batch nocturno con cuota compartida?
19. ¿Qué valor aporta scheduled scaling y qué no cubre frente al tráfico inesperado?
20. ¿Qué diferencia hay entre controlar concurrencia de workers y autoscalar el endpoint de embeddings?
21. ¿Qué cambia si los embeddings son API gestionada Bedrock vs E5 propio en SageMaker/ECS?
22. ¿Cuándo elegir Fargate frente a Lambda por duración y memoria de parsing?
23. ¿Cómo detectar que un archivo actualizó contenido sin confiar en ETag?
24. ¿Por qué es importante `versionId` si se sobrescribe un S3 key antes de consumir su notificación?
25. ¿Qué hacer con eventos S3 duplicados o fuera de orden?
26. ¿Cómo se previene la reactivación accidental de un documento borrado?
27. ¿Qué sucede cuando el documento cambia permisos pero no cambia su contenido?
28. ¿Qué diferencia existe entre historial retenido y documentos actualmente recuperables?
29. ¿Cómo se evita mezclar chunks de contrato v1 y v2 en una misma respuesta?
30. ¿Cómo se hace rollback si v1 ya ha perdido vigencia legal?
31. ¿Por qué Blue-Green de índices es más apropiado para un cambio completo de embeddings?
32. ¿Por qué dos modelos diferentes necesitan retrieval con query embeddings compatibles?
33. ¿Cómo hacer backfill + catch-up si siguen llegando altas, updates y deletes?
34. ¿Qué ocurre si Green tarda tres días y la tasa de cambios es mayor que su catch-up?
35. ¿Qué significa un watermark de corte y por qué importa durante la migración?
36. ¿Por qué Canary de respuestas legales reales requiere controles extra frente a shadow testing?
37. ¿Qué métricas medimos para afirmar que un documento es consultable y no solo procesado?
38. ¿Por qué backlog=0 y LambdaErrors=0 no garantizan éxito?
39. ¿Qué ventajas aporta reconciliation incluso usando S3 Event Notifications?
40. ¿Qué datos no debemos registrar en logs en un banco?
41. ¿Qué componente controla la semántica de negocio: SQS, DynamoDB o índice? ¿Cómo evitamos inconsistencias entre ellos?
42. ¿Por qué exactamente-once end-to-end no se obtiene simplemente configurando SQS FIFO?
43. ¿Qué riesgos de inestabilidad/coste introduciría demasiada concurrencia Lambda?
44. ¿Qué comportamiento queda sin verificar cuando todas nuestras pruebas pasan en LocalStack?
45. ¿Cómo explicarías estos trade-offs en cinco minutos a un arquitecto principal sin enumerar servicios sin criterio?

---

## 18. ADR TEMPLATE — REGISTRO DE DECISIONES ARQUITECTÓNICAS

```markdown
# ADR-000 — <título>

- Fecha:
- Estado: proposed | accepted | deprecated | superseded
- Autor / revisores:

## Contexto
Qué problema de negocio y restricciones existen. Volumen, latencia, coste, seguridad, operaciones.

## Opciones valoradas
A, B y C; ventajas, riesgos y complejidad.

## Decisión
Qué elegimos y por qué; no solo qué servicio usamos.

## Consecuencias
Coste, dependencia operativa, riesgo residual y límites.

## Cómo la validaremos
Prueba reproducible, métricas esperadas y criterio de reversión.

## Cuándo revisar
Qué cambio de escala, cuota, SLA o normativa obliga a reconsiderarla.
```

### ADRs que deben redactarse cuando corresponda

- **001:** S3→SQS Standard frente a S3→Lambda directo y S3→EventBridge→SQS.
- **002:** Lambda worker frente a ECS/Fargate o Step Functions.
- **003:** DynamoDB para idempotency ledger, esquema y locks.
- **004:** Idempotencia por versión y pipeline frente a solo key/hash.
- **005:** Backpressure, rate limiting global y prioridades.
- **006:** DLQ/errores transitorios y circuit breaker.
- **007:** Versionado S3 e índice activo/histórico.
- **008:** Blue-Green y catch-up.
- **009:** Observabilidad técnica y de negocio.
- **010:** LocalStack como emulación y límites para validar producción.

---

## 19. REFERENCIAS TÉCNICAS OFICIALES (CONSULTAR AL IMPLEMENTAR)

Estas páginas son enlaces de trabajo verificados al redactar la especificación. Los detalles de AWS/LocalStack cambian: **volver a revisar la documentación vigente antes de dar por hecho un comportamiento de producción**.

1. AWS — [S3 Event Notifications](https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventNotifications.html). Atención a destinatarios soportados y duplicados.
2. AWS — [Estructura de notificaciones de S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html). `Records`, `versionId`, `sequencer`, encoding de keys.
3. AWS — [Tipos de eventos y destinos](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-how-to-event-types-and-destinations.html).
4. AWS — [Lambda con SQS](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html). Polling, ACK, duplicados, batches.
5. AWS — [Configurar Event Source Mapping SQS](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html). Visibilidad y controles.
6. AWS — [Errores y partial batch failures SQS–Lambda](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html).
7. AWS — [SQS scaling y maximum concurrency](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-scaling.html).
8. AWS — [Conditional expressions DynamoDB](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html).
9. AWS — [TTL asíncrono DynamoDB](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).
10. LocalStack — [Guía de inicio](https://docs.localstack.cloud/aws/getting-started/).
11. LocalStack — [Desarrollo local](https://docs.localstack.cloud/aws/getting-started/local-development/).
12. LocalStack — [Emulación de Lambda](https://docs.localstack.cloud/aws/services/lambda/).
13. LocalStack — [Configuración](https://docs.localstack.cloud/aws/customization/configuration-options/). Especial atención a DNS dentro de contenedores y a persistencia.
14. LocalStack — [Autenticación y Auth Token](https://docs.localstack.cloud/aws/getting-started/auth-token/).
15. AWS — [Troubleshooting de Event Source Mapping](https://docs.aws.amazon.com/lambda/latest/dg/troubleshooting-event-source-mapping.html).

No confundir documentación de AWS real con cobertura concreta de la versión LocalStack `2026.10.8` observada. La disponibilidad de un servicio en `/health` significa que LocalStack lo expone; **no garantiza la fidelidad de todas las capacidades ni su rendimiento real**.

---

## 20. CHECKLIST DE GESTIÓN DEL PROYECTO PARA CODEX

### Antes de cualquier cambio

- [ ] ¿Estoy dentro de `fundamento-ingestion-lab`?
- [ ] ¿He leído `PLAN.md` y esta especificación?
- [ ] ¿He comprobado el estado del repo y los cambios existentes?
- [ ] ¿El endpoint es LocalStack y no AWS real?
- [ ] ¿Sé qué fase está activa y cuál no debo tocar?
- [ ] ¿He definido una prueba que permita verificar el cambio?

### Al implementar

- [ ] Uso nombres de recursos con prefijo del laboratorio.
- [ ] Configuración inyectada, no secretos en el código.
- [ ] Los errores transitorios no se confunden con errores permanentes.
- [ ] El handler propaga fallo en lugar de devolver éxito falso.
- [ ] Las operaciones repetibles son idempotentes.
- [ ] VersionId y hash son campos diferentes.
- [ ] No hago lookup de status y escritura separada bajo carrera sin condition.
- [ ] No uso TTL para desbloquear inmediatamente.
- [ ] No publico versión parcial ni resultados de un modelo incompatible.
- [ ] Logs contienen correlación pero no datos sensibles.

### Al terminar

- [ ] Test ejecutado con resultado guardado (PASS/FAIL/SKIP).
- [ ] Test negativo/fallo inyectado se comporta como estaba previsto.
- [ ] README actualizado con comando exacto.
- [ ] PLAN actualizado solo respecto a tareas realmente completadas.
- [ ] Se han anotado diferencias LocalStack vs AWS real.
- [ ] Se ha informado al usuario y se detiene antes de la siguiente fase.

---

## 21. PRIMER MENSAJE EXACTO RECOMENDADO PARA CODEX

> **Lee íntegramente `FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md`.** Es el contexto maestro del proyecto. No implementes toda la arquitectura todavía. Inspecciona primero este repositorio local y confirma qué existe. Mi laboratorio está en `fundamento-ingestion-lab`, separado de `un repositorio privado adyacente`; Python 3.12, `.venv`, Boto3 y LocalStack están preparados. Crea o ajusta `PLAN.md` y un `AGENTS.md` conciso que remita a la especificación. Después ejecuta únicamente P0 (preflight seguro) y P1 (bucket S3 y subida/listado/lectura de un documento sintético) utilizando exclusivamente LocalStack, sin tocar AWS real. Enséñame comandos, pruebas ejecutadas, resultados y limitaciones; detente ahí para que pueda revisarlo. Conserva las demás fases y los 125 casos FT como backlog para desarrollarlos gradualmente.

---

## 22. RESUMEN EJECUTIVO — QUÉ DEMOSTRARÁ EL LABORATORIO

Al completar las fases de forma incremental, el usuario podrá explicar y demostrar:

- Cómo conectar S3, notificaciones de eventos, SQS y Lambda.
- Por qué un evento representa un trabajo y por qué una cola evita acoplamiento/saturación.
- Qué ocurre con un mensaje ante éxito, excepción, timeout, reintentos y DLQ.
- Cómo se evitan carreras con DynamoDB Conditional Writes, leases y `owner_token`.
- Cómo distinguir documento duplicado, documento actualizado y migración de modelo.
- Cómo no perder indexaciones tras fallos entre servicios que no comparten transacción.
- Cómo controlar `MaximumConcurrency`, RPM, prioridades, batch y cuota compartida.
- Cuándo usar circuit breaker y pausar event source mapping.
- Cómo mantener histórico, versión activa, delete y ACL sin exponer datos incorrectos.
- Cómo migrar entre índices Blue/Green mediante backfill y catch-up.
- Cómo medir salud técnica, frescura documental, errores, DLQ y SLA real.
- Cómo presentar trade-offs, límites, costes y pruebas desde una perspectiva Staff AI Engineer.

**Éxito pedagógico:** no memorizar 100 nombres de API; comprender decisiones, fallos, invariantes y evidencias. **Éxito técnico:** una PoC reproducible con fallos inyectados, resultados medidos y sin falsas afirmaciones de paridad con producción.

**FIN DE ESPECIFICACIÓN MAESTRA.**

