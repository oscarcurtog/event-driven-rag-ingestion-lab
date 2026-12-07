"""Operaciones condicionales del ledger de trabajos de ingesta."""

from datetime import datetime, timezone

from botocore.exceptions import ClientError


class StaleOwnerError(RuntimeError):
    """El token ya no es propietario del lease y no puede finalizar el trabajo."""


def _now_iso(now_epoch: int) -> str:
    return datetime.fromtimestamp(now_epoch, tz=timezone.utc).isoformat()


def acquire_lock(
    table,
    *,
    processing_id: str,
    owner_token: str,
    lease_seconds: int,
    now_epoch: int,
    metadata: dict,
) -> dict:
    """Adquiere o recupera un lease en una sola escritura atómica DynamoDB."""
    if lease_seconds <= 0:
        raise ValueError("lease_seconds debe ser positivo")
    now_iso = _now_iso(now_epoch)
    try:
        response = table.update_item(
            Key={"processing_id": processing_id},
            UpdateExpression=(
                "SET #status=:processing, owner_token=:owner, lock_expires_at_epoch=:lease, "
                "attempt_count_app=if_not_exists(attempt_count_app, :zero) + :one, "
                "created_at=if_not_exists(created_at, :now_iso), updated_at=:now_iso, "
                "document_id=:document_id, #bucket=:bucket, #key=:key, "
                "source_revision=:source_revision, identity_basis=:identity_basis, "
                "pipeline_version=:pipeline_version"
            ),
            ConditionExpression=(
                "attribute_not_exists(processing_id) OR #status=:retryable OR "
                "(#status=:processing AND lock_expires_at_epoch <= :now)"
            ),
            ExpressionAttributeNames={"#status": "status", "#bucket": "bucket", "#key": "key"},
            ExpressionAttributeValues={
                ":processing": "PROCESSING",
                ":retryable": "RETRYABLE",
                ":owner": owner_token,
                ":lease": now_epoch + lease_seconds,
                ":now": now_epoch,
                ":now_iso": now_iso,
                ":zero": 0,
                ":one": 1,
                ":document_id": metadata["document_id"],
                ":bucket": metadata["bucket"],
                ":key": metadata["key"],
                ":source_revision": metadata["source_revision"],
                ":identity_basis": metadata["identity_basis"],
                ":pipeline_version": metadata["pipeline_version"],
            },
            ReturnValues="ALL_NEW",
        )
        return {"state": "ACQUIRED", "item": response["Attributes"]}
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise

    existing = table.get_item(Key={"processing_id": processing_id}, ConsistentRead=True).get("Item")
    if not existing:
        raise RuntimeError("La condición falló pero el item no aparece en lectura consistente")
    if existing.get("status") == "COMPLETED":
        return {"state": "COMPLETED", "item": existing}
    if existing.get("status") == "PROCESSING":
        return {"state": "IN_PROGRESS", "item": existing}
    raise RuntimeError(f"Estado de ledger no esperado: {existing.get('status')}")


def mark_completed(
    table,
    *,
    processing_id: str,
    owner_token: str,
    content_sha256: str,
    now_epoch: int,
    source_metadata: dict | None = None,
) -> dict:
    """Finaliza solo si el mismo owner todavía tiene el lease."""
    now_iso = _now_iso(now_epoch)
    try:
        update_expression = (
            "SET #status=:completed, content_sha256=:sha, completed_at=:now_iso, "
            "updated_at=:now_iso, lock_expires_at_epoch=:zero"
        )
        values = {
            ":completed": "COMPLETED",
            ":processing": "PROCESSING",
            ":owner": owner_token,
            ":sha": content_sha256,
            ":now_iso": now_iso,
            ":zero": 0,
        }
        if source_metadata is not None:
            update_expression += ", source_metadata=:source_metadata"
            values[":source_metadata"] = source_metadata
        return table.update_item(
            Key={"processing_id": processing_id},
            UpdateExpression=update_expression,
            ConditionExpression="#status=:processing AND owner_token=:owner",
            ExpressionAttributeNames={"#status": "status"},
            ExpressionAttributeValues=values,
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise StaleOwnerError("El worker perdió el lease; no puede marcar COMPLETED") from exc
        raise


def mark_retryable(
    table,
    *,
    processing_id: str,
    owner_token: str,
    error_code: str,
    now_epoch: int,
) -> dict:
    """Deja el fallo visible sin borrar contadores ni la identidad del trabajo."""
    try:
        return table.update_item(
            Key={"processing_id": processing_id},
            UpdateExpression=(
                "SET #status=:retryable, last_error_code=:error, updated_at=:now_iso, "
                "lock_expires_at_epoch=:zero"
            ),
            ConditionExpression="#status=:processing AND owner_token=:owner",
            ExpressionAttributeNames={"#status": "status"},
            ExpressionAttributeValues={
                ":retryable": "RETRYABLE",
                ":processing": "PROCESSING",
                ":owner": owner_token,
                ":error": error_code,
                ":now_iso": _now_iso(now_epoch),
                ":zero": 0,
            },
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise StaleOwnerError(
                "El worker perdió el lease; no puede registrar RETRYABLE"
            ) from exc
        raise
