# Traspaso a Codex — cerrar P0 y P1 (y parar)

Lee primero, en este orden: `contexto/FUNDAMENTO_INGESTION_LAB_MASTER_SPEC.md` (§0, §8 P0 y P1, §9, §16, §20), `PLAN.md` y este archivo. Si este archivo contradice la spec, manda la spec; avísame de la contradicción.

## Alcance estricto

Haz **solo P0 y P1**. No crees SQS, Lambda, DynamoDB, notificaciones S3 ni embeddings. Al terminar, informa con el formato de spec §16 y **detente** hasta que yo valide.

No hagas `git commit` ni `git push`. No toques `un repositorio privado adyacente` ni su `.venv`. No lances subagentes ni workflows. Tests de carga: ninguno. Todo contra LocalStack (`http://localhost:4566`), nunca AWS real.

## Qué ya está hecho (no lo rehagas, reubícalo)

Entorno comprobado el 2026-11-20: Python 3.12.14 en `.venv`, boto3 1.44.7, pytest 9.2.0, LocalStack Pro 2026.10.8 con `persistence: disabled`, contenedor `localstack-aws` healthy. Rama `main` sin commits; todo está sin versionar.

| Archivo | Qué contiene hoy |
|---|---|
| `scripts/aws_clients.py` | `client(service)` con endpoint `LAB_ENDPOINT_URL` (por defecto `localhost:4566`), región `us-east-1`, credenciales fijas `test/test`; `validate_endpoint()`; `assert_localstack()` que exige cuenta `000000000000`; excepción `NotLocalStackError` |
| `scripts/phase0_s3_bucket.py` | health + STS + `ensure_bucket()` (head_bucket → create_bucket) + `list_keys()` con paginator |
| `tests/test_phase0_s3.py` | 7 tests: health, identidad, 3 del guard (parametrizados), bucket idempotente, listado con objeto de prueba. Los 7 pasaban |
| `pytest.ini` | `pythonpath = .`, `testpaths = tests` |
| `requirements.txt` | `boto3==1.44.7` y `pytest` sin versión |
| `.gitignore` | `.venv/ __pycache__/ *.pyc .env .DS_Store .pytest_cache/` |
| `README.md` | Solo el título |
| `PLAN.md` | Borrador completo de P0–P16 alineado con la spec. **Sin validar por nadie más que yo** |
| Bucket `fundamento-lab-docs` | Existe en LocalStack ahora mismo (se pierde si se reinicia) |

## Defectos conocidos del código actual (corrígelos en P0/P1)

1. `validate_endpoint` comprueba solo el **host**, no el puerto. Debe aceptar una allowlist explícita `host:puerto`.
2. Las credenciales ya son fijas, pero conviene dejarlo explícito y probar que `AWS_PROFILE`, `AWS_ACCESS_KEY_ID` y `~/.aws` no influyen.
3. `ensure_bucket` hace `head_bucket` y luego `create_bucket`: hay carrera (FT-007) y no distingue `BucketAlreadyOwnedByYou` de otros errores. Observa empíricamente qué hace LocalStack al recrear un bucket propio en `us-east-1` y documéntalo.
4. Con LocalStack apagado, `check_health()` lanza una traza. Debe salir con código ≠ 0 y un diagnóstico claro, sin credenciales (FT-001).
5. El test de FT-002 solo comprueba la excepción. Debe demostrar que **Boto3 no llega a invocarse** (mock sobre `boto3.client`).
6. Los tests de integración fallan si LocalStack no responde. Deben marcarse `integration` y saltarse (SKIP visible, nunca PASS).
7. `pytest` sin versión fijada; no hay formatter/linter.

## Tareas

**P0** (ver PLAN.md P0.1–P0.10): `AGENTS.md` breve que enlace la spec y el plan (sin copiarlos); `src/ingestion_lab/config.py` con endpoint, región y nombres de recursos de spec §4; mover `aws_clients.py` a `src/ingestion_lab/`; `.env.example` sin secretos; `scripts/preflight.py` (muestra `sys.executable`, versiones de Python y boto3, estado de LocalStack y Docker; sale ≠ 0 si algo falla; verifica en **solo lectura** que `un repositorio privado adyacente` está intacto, p. ej. `git --no-optional-locks status`); guard de recursos destructivos que rechace nombres sin prefijo `fundamento-lab-` (FT-008); separar `tests/unit/` y `tests/integration/`; fijar versiones; README de arranque desde cero.

**P1** (PLAN.md P1.1–P1.9): `scripts/create_bucket.py` idempotente; fixture sintético marcado como no parseable en `fixtures/synthetic/`; subir `documento.pdf` local a la key `incoming/contrato_000001.pdf`; listar con `Key`, `Size`, `ETag`, `LastModified`; descargar y comparar SHA-256 con el origen; `get_object` de una key inexistente con `NoSuchKey` gestionado y sin marcar nada `COMPLETED`; `docs/s3-identidad.md` con `Bucket`, `Key`, `Prefix`, `VersionId`, `ETag` y SHA-256 con **salidas reales**, incluido el ETag de una subida multipart (FT-027).

Fallos a inyectar y registrar: FT-001, FT-002, FT-004, FT-005, FT-008, FT-010, FT-011, FT-027, FT-125. FT-003 y FT-009 solo se documentan, no los ejecutes (tumbarían LocalStack/Docker).

## Decisiones provisionales (confírmalas conmigo en tu informe)

- **Versionado (P1.7):** usa un bucket de demo aparte, `fundamento-lab-versioning-demo`; el bucket principal no se versiona hasta P9.
- **Formatter/linter:** `ruff`.
- **Commits:** ninguno por ahora.
- **No** crees `CLAUDE.md`; solo `AGENTS.md`.

## Qué NO está verificado (no lo des por hecho)

- La asignación de los 125 FT a fases en `PLAN.md` es mía y no se contrastó. No cambies fases; si dudas de alguna, apúntalo en el informe.
- Las cifras técnicas de AWS que el plan marca como «verificar» (visibilidad ≥ 6 × timeout de Lambda, `maxReceiveCount` recomendado, rango de `MaximumConcurrency`, variables de endpoint dentro del contenedor Lambda) son para P4, P5 y P7. No las uses ahora.
- Lo que LocalStack haga distinto de AWS real se anota, no se asume.

## Reglas de cierre

- Marca `DONE` o `PASS` en `PLAN.md` solo tras ejecutar la comprobación; añade cada ejecución al «Registro de evidencias».
- No inventes resultados. Si algo se salta o falla, dilo.
- Informe en español con el formato de spec §16, incluyendo la pregunta de comprensión de P0 y la de P1 (una por fase), y propón solo el siguiente paso (P2).
