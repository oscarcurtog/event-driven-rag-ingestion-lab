"""Cambios CAS del puntero de versión activa, ACL y tombstone para P10."""

from datetime import datetime, timezone

from botocore.exceptions import ClientError

from ingestion_lab.version_order import normalize_sequencer


class PublishConflict(RuntimeError):
    """Owner, versión esperada, tombstone o política legal ya no permiten el cambio."""


def begin_publish(table, *, document_id: str, owner_token: str, now_epoch: int, lease_seconds: int):
    if lease_seconds <= 0:
        raise ValueError("lease_seconds debe ser positivo")
    try:
        return table.update_item(
            Key={"document_id": document_id},
            UpdateExpression="SET publish_owner_token=:owner, publish_lease_expires_at=:until",
            ConditionExpression=(
                "(attribute_not_exists(publish_lease_expires_at) OR publish_lease_expires_at <= :now) "
                "AND (attribute_not_exists(tombstone) OR tombstone=:false)"
            ),
            ExpressionAttributeValues={
                ":owner": owner_token,
                ":until": now_epoch + lease_seconds,
                ":now": now_epoch,
                ":false": False,
            },
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise PublishConflict("Lease ocupado o tombstone: no se inicia la publicación") from exc
        raise


def promote_active_version(
    table,
    *,
    document_id: str,
    version_id: str,
    content_sha256: str,
    chunk_count: int,
    expected_active_version: str | None,
    owner_token: str,
    now_epoch: int,
    allowed_principals: list[str] | None = None,
) -> dict:
    """Publica el puntero solo con owner vigente, CAS, no tombstone y política legal."""
    if chunk_count <= 0:
        raise ValueError("No se puede publicar una versión sin chunks")
    expected = (
        "attribute_not_exists(active_version_id)"
        if expected_active_version is None
        else "active_version_id=:expected"
    )
    values = {
        ":owner": owner_token,
        ":version": version_id,
        ":sha": content_sha256,
        ":count": chunk_count,
        ":now": now_epoch,
        ":false": False,
        ":principals": allowed_principals or [],
        ":updated": datetime.now(timezone.utc).isoformat(),
    }
    if expected_active_version is not None:
        values[":expected"] = expected_active_version
    try:
        return table.update_item(
            Key={"document_id": document_id},
            UpdateExpression=(
                "SET active_version_id=:version, active_content_sha256=:sha, "
                "active_chunk_count=:count, "
                "allowed_principals=if_not_exists(allowed_principals, :principals), "
                "published_at=:updated, updated_at=:updated "
                "REMOVE publish_owner_token, publish_lease_expires_at"
            ),
            ConditionExpression=(
                "publish_owner_token=:owner AND publish_lease_expires_at > :now AND "
                f"({expected}) AND (attribute_not_exists(tombstone) OR tombstone=:false) AND "
                "contains(legally_valid_versions, :version)"
            ),
            ExpressionAttributeValues=values,
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise PublishConflict(
                "Publicación rechazada: owner/lease obsoleto, versión activa cambió, "
                "tombstone o versión no legal"
            ) from exc
        raise


def update_active_acl(
    table, *, document_id: str, expected_active_version: str, principals: list[str]
) -> dict:
    try:
        return table.update_item(
            Key={"document_id": document_id},
            UpdateExpression=(
                "SET allowed_principals=:principals, "
                "acl_revision=if_not_exists(acl_revision, :zero) + :one, updated_at=:updated"
            ),
            ConditionExpression=(
                "active_version_id=:expected AND "
                "(attribute_not_exists(tombstone) OR tombstone=:false)"
            ),
            ExpressionAttributeValues={
                ":principals": principals,
                ":expected": expected_active_version,
                ":false": False,
                ":zero": 0,
                ":one": 1,
                ":updated": datetime.now(timezone.utc).isoformat(),
            },
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise PublishConflict(
                "ACL no actualizada: versión activa cambió o está tombstoned"
            ) from exc
        raise


def tombstone_document(
    table,
    *,
    document_id: str,
    expected_active_version: str,
    delete_version_id: str,
    delete_sequencer: str,
) -> dict:
    """Revoca búsquedas y avanza watermark en una escritura condicional."""
    sequence = normalize_sequencer(delete_sequencer)
    try:
        return table.update_item(
            Key={"document_id": document_id},
            UpdateExpression=(
                "SET tombstone=:true, delete_version_id=:delete_version, "
                "latest_sequencer=:seq, updated_at=:updated "
                "REMOVE publish_owner_token, publish_lease_expires_at"
            ),
            ConditionExpression=(
                "active_version_id=:active AND "
                "(attribute_not_exists(tombstone) OR tombstone=:false) AND "
                "(attribute_not_exists(latest_sequencer) OR latest_sequencer < :seq)"
            ),
            ExpressionAttributeValues={
                ":true": True,
                ":false": False,
                ":active": expected_active_version,
                ":delete_version": delete_version_id,
                ":seq": sequence,
                ":updated": datetime.now(timezone.utc).isoformat(),
            },
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise PublishConflict("Delete antiguo/conflictivo: tombstone no aplicado") from exc
        raise
