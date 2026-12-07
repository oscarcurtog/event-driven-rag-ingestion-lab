"""Cálculos mínimos para recibos del índice y estado operativo del laboratorio."""

from botocore.exceptions import ClientError


def record_index_receipt(
    table,
    *,
    processing_id: str,
    document_id: str,
    bucket: str,
    key: str,
    source_revision: str,
    content_sha256: str,
    chunks: int,
    indexed_at: str,
) -> dict:
    """Registra de forma idempotente que el mock terminó sus embeddings."""
    item = {
        "processing_id": processing_id,
        "document_id": document_id,
        "bucket": bucket,
        "key": key,
        "source_revision": source_revision,
        "content_sha256": content_sha256,
        "chunk_count": chunks,
        "indexed_at": indexed_at,
    }
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(processing_id)")
        return {"created": True, **item}
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
    existing = table.get_item(Key={"processing_id": processing_id}, ConsistentRead=True).get("Item")
    if not existing or any(existing.get(field) != item[field] for field in item):
        raise RuntimeError("El recibo existente del índice no coincide con este procesamiento")
    return {"created": False, **existing}


def dashboard_state(
    *,
    visible: int,
    in_flight: int,
    oldest_age_seconds: int | None,
    dlq_visible: int,
    completed: int,
    indexed: int,
    failed: int = 0,
    lag_slo_seconds: int = 120,
    indexing_lag_seconds: int | None = None,
    lambda_errors: int | None = None,
) -> dict:
    """Deriva una señal simple; los contadores SQS son aproximados."""
    reasons = []
    if dlq_visible:
        reasons.append("DLQ_NOT_EMPTY")
    if completed != indexed:
        reasons.append("LEDGER_INDEX_MISMATCH")
    if failed:
        reasons.append("DOCUMENT_FAILURES")
    if indexing_lag_seconds is not None and indexing_lag_seconds > lag_slo_seconds:
        reasons.append("INDEXING_LAG_OVER_SLO")
    if oldest_age_seconds is not None and oldest_age_seconds > lag_slo_seconds:
        reasons.append("QUEUE_OLDEST_AGE_OVER_SLO")
    if visible or in_flight:
        reasons.append("QUEUE_BACKLOG")
    return {
        "status": "INCOMPLETE" if reasons else "HEALTHY",
        "reasons": reasons,
        "sqs_messages_visible": visible,
        "sqs_messages_not_visible": in_flight,
        "sqs_oldest_age_seconds": oldest_age_seconds,
        "dlq_messages_visible": dlq_visible,
        "docs_indexed_unique": indexed,
        "docs_completed_unique": completed,
        "docs_failed": failed,
        "indexing_lag_slo_seconds": lag_slo_seconds,
        "indexing_lag_seconds": indexing_lag_seconds,
        "lambda_errors": lambda_errors,
    }
