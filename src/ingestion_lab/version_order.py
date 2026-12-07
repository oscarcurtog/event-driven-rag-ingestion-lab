"""Watermark S3 por documento; el sequencer solo ordena eventos de la misma key."""

from botocore.exceptions import ClientError

SEQUENCER_WIDTH = 128


def normalize_sequencer(value: str) -> str:
    """Devuelve hexadecimal de ancho fijo para comparar lexicográficamente en DynamoDB."""
    if not value or len(value) > SEQUENCER_WIDTH:
        raise ValueError("Sequencer vacío o demasiado largo")
    try:
        int(value, 16)
    except ValueError as exc:
        raise ValueError("Sequencer debe ser hexadecimal") from exc
    return value.upper().zfill(SEQUENCER_WIDTH)


def is_stale_event(table, *, document_id: str, sequencer: str | None) -> bool:
    """Solo compara con el watermark del mismo document_id (bucket+key)."""
    if not sequencer:
        return False
    item = table.get_item(Key={"document_id": document_id}, ConsistentRead=True).get("Item")
    if not item or "latest_sequencer" not in item:
        return False
    return normalize_sequencer(sequencer) < item["latest_sequencer"]


def advance_document_head(
    table,
    *,
    document_id: str,
    key: str,
    sequencer: str | None,
    version_id: str | None,
    content_sha256: str,
    updated_at: str,
) -> str:
    """Avanza el último evento procesado mediante CAS; nunca hace retroceder el watermark."""
    if not sequencer:
        return "NO_SEQUENCER"
    normalized = normalize_sequencer(sequencer)
    try:
        table.update_item(
            Key={"document_id": document_id},
            UpdateExpression=(
                "SET latest_sequencer=:seq, latest_version_id=:version, #key=:key, "
                "latest_content_sha256=:sha, updated_at=:updated"
            ),
            ConditionExpression=(
                "attribute_not_exists(latest_sequencer) OR latest_sequencer < :seq"
            ),
            ExpressionAttributeNames={"#key": "key"},
            ExpressionAttributeValues={
                ":seq": normalized,
                ":version": version_id or "null",
                ":key": key,
                ":sha": content_sha256,
                ":updated": updated_at,
            },
        )
        return "ADVANCED"
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return "UNCHANGED"
        raise
