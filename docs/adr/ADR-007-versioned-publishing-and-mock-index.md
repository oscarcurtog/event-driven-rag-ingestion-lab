# ADR-007 — Versiones de origen y publicación segura

**Estado:** Aceptada para el laboratorio.  
**Fases:** P9 y P10.

## Contexto

Una Key S3 puede tener varias revisiones. SQS puede entregar eventos duplicados o fuera de
orden; por ello una revisión `COMPLETED` no implica que deba ser la visible en recuperación.
Además, el índice puede contener chunks parciales de una versión que falló al procesarse.

## Decisión

- `document_id` identifica la entidad documental; `VersionId` identifica la revisión S3;
  `processing_id` identifica documento + revisión + pipeline.
- El worker lee con `get_object(VersionId=...)`, calcula SHA-256 de esos bytes y registra
  el hash y metadata de origen en el ledger.
- Los chunks y vectores mock se guardan en SQLite, con clave única
  `(document_id, version_id, chunk_id)` e inserciones idempotentes.
- DynamoDB `fundamento-lab-document-heads` conserva por separado `latest_version_id`,
  `active_version_id`, ACL, política de versiones legalmente válidas y tombstone.
- El índice de consulta lee el puntero desde DynamoDB y filtra por esa sola versión y por
  principal autorizado. No expone chunks históricos ni parciales en búsquedas normales.
- La promoción usa una escritura condicional que exige owner token vigente, lease válido,
  `expected_active_version`, ausencia de tombstone y pertenencia a la allowlist legal.
- El rollback usa la misma transición CAS. No se permite restaurar una versión eliminada de
  la política legal. Un tombstone revoca consultas, invalida la lease de publicación y bloquea
  la resurrección mediante una publicación normal.

## Consecuencias

- La versión anterior sigue consultable mientras la siguiente está incompleta.
- Las escrituras parciales permanecen como datos históricos/huérfanos en el mock index, pero
  no se devuelven hasta cambiar el puntero.
- Cambiar la ACL actualiza el selector sin reindexar ni cambiar el hash del contenido.
- SQLite y la allowlist legal simplificada son herramientas didácticas; no se proponen como
  vector store o motor de políticas productivo.
- El demo P10 invoca directamente la operación de tombstone tras crear un DeleteMarker S3;
  el cableado de notificaciones `ObjectRemoved` queda para una fase de integración posterior.
