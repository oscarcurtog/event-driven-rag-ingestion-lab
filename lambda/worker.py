"""Worker Lambda con lease DynamoDB para hacer idempotente el procesamiento."""

import hashlib
import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import unquote_plus
from uuid import uuid4

from ingestion_lab.aws_clients import client, resource
from ingestion_lab.circuit_breaker import DynamoCircuitBreaker
from ingestion_lab.config import CIRCUIT_BREAKER_TABLE, INDEX
from ingestion_lab.identifiers import (
    make_document_id,
    make_processing_id,
    make_source_revision,
)
from ingestion_lab.ledger import acquire_lock, mark_completed, mark_retryable
from ingestion_lab.mock_embedding import EmbeddingConfig, MockEmbeddingError, MockEmbeddingService
from ingestion_lab.observability import record_index_receipt
from ingestion_lab.version_order import advance_document_head, is_stale_event


class PermanentParseError(Exception):
    """El contenido del objeto no puede procesarse y repetirlo no lo arreglará."""


class TransientEmbeddingError(Exception):
    """Una dependencia temporal falló; los embeddings se incorporan en P7."""


class WorkInProgressError(Exception):
    """Otro worker tiene un lease vigente; este mensaje debe volver a intentarse."""


def _process_sqs_records(records, process_one_message, *, report_batch_item_failures: bool):
    """Aplica la semántica SQS: error de lote o lista explícita de mensajes fallidos."""
    if not report_batch_item_failures:
        for message in records:
            process_one_message(message)
        return None

    failures = []
    for message in records:
        message_id = message.get("messageId")
        if not message_id:
            raise ValueError("El record SQS no contiene messageId")
        try:
            process_one_message(message)
        except Exception as exc:
            failures.append({"itemIdentifier": message_id})
            print(
                json.dumps(
                    {
                        "status": "sqs_message_failed",
                        "message_id": message_id,
                        "error_type": type(exc).__name__,
                    },
                    sort_keys=True,
                )
            )
    return {"batchItemFailures": failures}


def process_document(
    s3,
    bucket: str,
    key: str,
    *,
    embedding_service=None,
    circuit_breaker=None,
    processing_id="local",
    version_id=None,
) -> dict:
    request = {"Bucket": bucket, "Key": key}
    if version_id:
        request["VersionId"] = version_id
    response = s3.get_object(**request)
    with response["Body"] as stream:
        body = stream.read()
    if not body.startswith(b"%PDF-"):
        raise PermanentParseError("El objeto no tiene una cabecera PDF válida")
    result = {"size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}
    if "Metadata" in response:
        result["source_metadata"] = response["Metadata"]
    if embedding_service:
        probe_token = circuit_breaker.before_call() if circuit_breaker else None
        if probe_token:
            print(json.dumps({"status": "circuit_probe_started", "processing_id": processing_id}))
        try:
            result["embedding"] = embedding_service.embed_document(body, processing_id)
        except MockEmbeddingError as exc:
            if circuit_breaker and exc.retryable:
                state = circuit_breaker.record_failure(probe_token)
                print(
                    json.dumps(
                        {
                            "status": "circuit_dependency_failure",
                            "processing_id": processing_id,
                            "provider_status": exc.status_code,
                            "circuit_state": state["state"],
                            "consecutive_failures": int(state["consecutive_failures"]),
                        },
                        sort_keys=True,
                    )
                )
            raise
        else:
            if circuit_breaker:
                circuit_breaker.record_success(probe_token)
                if probe_token:
                    print(
                        json.dumps(
                            {"status": "circuit_probe_succeeded", "processing_id": processing_id}
                        )
                    )
    return result


def _process_batch(event, context):
    s3 = client("s3")
    table = resource("dynamodb").Table(os.environ["LAB_LEDGER_TABLE"])
    document_heads = resource("dynamodb").Table(os.environ["LAB_DOCUMENT_HEADS_TABLE"])
    quota_table = resource("dynamodb").Table(os.environ["LAB_EMBEDDING_QUOTA_TABLE"])
    circuit_table = resource("dynamodb").Table(
        os.environ.get("LAB_CIRCUIT_BREAKER_TABLE", CIRCUIT_BREAKER_TABLE)
    )
    index_table = resource("dynamodb").Table(os.environ.get("LAB_INDEX_TABLE", INDEX))
    embedding_service = MockEmbeddingService(quota_table, EmbeddingConfig.from_environment())
    circuit_breaker = DynamoCircuitBreaker(
        circuit_table,
        failure_threshold=int(os.environ.get("LAB_CIRCUIT_FAILURE_THRESHOLD", "3")),
        cooldown_seconds=int(os.environ.get("LAB_CIRCUIT_COOLDOWN_SECONDS", "5")),
        probe_lease_seconds=int(os.environ.get("LAB_CIRCUIT_PROBE_LEASE_SECONDS", "30")),
    )
    pipeline_version = os.environ["LAB_PIPELINE_VERSION"]
    lease_seconds = int(os.environ["LAB_LEDGER_LEASE_SECONDS"])
    processed, duplicates, stale_events = 0, 0, 0

    for message in event.get("Records", []):
        body = json.loads(message["body"])
        for record in body.get("Records", []):
            bucket = record["s3"]["bucket"]["name"]
            object_event = record["s3"]["object"]
            key = unquote_plus(object_event["key"])
            if bucket != os.environ["LAB_BUCKET"]:
                raise ValueError("Bucket fuera del laboratorio")
            if not key.startswith("incoming/") or not key.endswith(".pdf"):
                raise ValueError("Key fuera del filtro esperado")
            key_hash = hashlib.sha256(key.encode("utf-8")).hexdigest()
            document_id = make_document_id(bucket, key)
            source_revision, identity_basis = make_source_revision(
                version_id=object_event.get("versionId"),
                etag=object_event.get("eTag") or object_event.get("etag"),
            )
            processing_id = make_processing_id(document_id, source_revision, pipeline_version)
            version_id = object_event.get("versionId")
            sequencer = object_event.get("sequencer")
            if is_stale_event(document_heads, document_id=document_id, sequencer=sequencer):
                stale_events += 1
                print(
                    json.dumps(
                        {
                            "status": "stale_event_ignored",
                            "document_id": document_id,
                            "key_hash": key_hash,
                            "version_id": version_id,
                            "sequencer": sequencer,
                        },
                        sort_keys=True,
                    )
                )
                continue
            attempt_id = context.aws_request_id
            owner_token = f"{attempt_id}:{uuid4().hex}"
            identity = {
                "event_id": message["messageId"],
                "attempt_id": attempt_id,
                "document_id": document_id,
                "processing_id": processing_id,
                "bucket": bucket,
                "key_hash": key_hash,
                "source_revision": source_revision,
                "source_version_id": version_id,
                "sequencer": sequencer,
                "pipeline_version": pipeline_version,
                "correlation_id": message["messageId"],
                "trace_id": getattr(context, "aws_request_id", None),
            }
            metadata = {
                "document_id": document_id,
                "bucket": bucket,
                "key": key,
                "source_revision": source_revision,
                "identity_basis": identity_basis,
                "pipeline_version": pipeline_version,
            }
            now_epoch = int(datetime.now(timezone.utc).timestamp())
            started_at = time.monotonic()
            print(
                json.dumps(
                    {
                        "status": "processing_started",
                        "phase": "download_and_embed",
                        "duration_ms": 0,
                        **identity,
                    },
                    sort_keys=True,
                )
            )
            lock = acquire_lock(
                table,
                processing_id=processing_id,
                owner_token=owner_token,
                lease_seconds=lease_seconds,
                now_epoch=now_epoch,
                metadata=metadata,
            )
            if lock["state"] == "COMPLETED":
                head_result = advance_document_head(
                    document_heads,
                    document_id=document_id,
                    key=key,
                    sequencer=sequencer,
                    version_id=version_id,
                    content_sha256=lock["item"].get("content_sha256", ""),
                    updated_at=datetime.now(timezone.utc).isoformat(),
                )
                duplicates += 1
                print(
                    json.dumps(
                        {"status": "duplicate_completed", "head_update": head_result, **identity},
                        sort_keys=True,
                    )
                )
                continue
            if lock["state"] == "IN_PROGRESS":
                print(json.dumps({"status": "processing_busy", **identity}, sort_keys=True))
                raise WorkInProgressError("El lease del otro worker sigue vigente")

            try:
                result = process_document(
                    s3,
                    bucket,
                    key,
                    embedding_service=embedding_service,
                    circuit_breaker=circuit_breaker,
                    processing_id=processing_id,
                    version_id=version_id,
                )
                receipt = record_index_receipt(
                    index_table,
                    processing_id=processing_id,
                    document_id=document_id,
                    bucket=bucket,
                    key=key,
                    source_revision=source_revision,
                    content_sha256=result["sha256"],
                    chunks=result.get("embedding", {}).get("chunks", 0),
                    indexed_at=datetime.now(timezone.utc).isoformat(),
                )
                completed = mark_completed(
                    table,
                    processing_id=processing_id,
                    owner_token=owner_token,
                    content_sha256=result["sha256"],
                    now_epoch=int(datetime.now(timezone.utc).timestamp()),
                    source_metadata=result.get("source_metadata"),
                )
                head_result = advance_document_head(
                    document_heads,
                    document_id=document_id,
                    key=key,
                    sequencer=sequencer,
                    version_id=version_id,
                    content_sha256=result["sha256"],
                    updated_at=datetime.now(timezone.utc).isoformat(),
                )
            except Exception as exc:
                try:
                    retryable = mark_retryable(
                        table,
                        processing_id=processing_id,
                        owner_token=owner_token,
                        error_code=type(exc).__name__,
                        now_epoch=int(datetime.now(timezone.utc).timestamp()),
                    )
                    retry_state = retryable["status"]
                except Exception as ledger_exc:
                    retry_state = f"ledger_update_failed:{type(ledger_exc).__name__}"
                print(
                    json.dumps(
                        {
                            "status": "processing_failed",
                            "phase": "download_embed_or_persist",
                            "duration_ms": int((time.monotonic() - started_at) * 1000),
                            **identity,
                            "error_type": type(exc).__name__,
                            "ledger_state": retry_state,
                        },
                        sort_keys=True,
                    )
                )
                raise

            processed += 1
            result.update(
                {
                    **identity,
                    "status": completed["status"],
                    "attempt_count_app": int(completed["attempt_count_app"]),
                    "sha256": result["sha256"],
                    "head_update": head_result,
                    "index_receipt_created": receipt["created"],
                    "phase": "completed",
                    "duration_ms": int((time.monotonic() - started_at) * 1000),
                    "embedding_metrics": embedding_service.metrics(),
                }
            )
            print(
                json.dumps(
                    {
                        "status": "processing_completed",
                        "phase": "completed",
                        "duration_ms": int((time.monotonic() - started_at) * 1000),
                        "size_bytes": result["size_bytes"],
                        "chunk_count": result.get("embedding", {}).get("chunks", 0),
                        "embedding_requests": result.get("embedding", {}).get(
                            "embedding_requests", 0
                        ),
                        "index_receipt_created": receipt["created"],
                        "embedding_metrics": result.get("embedding_metrics", {}),
                        **identity,
                    },
                    sort_keys=True,
                )
            )
    return {"processed": processed, "duplicates": duplicates, "stale_events": stale_events}


def handler(event, context):
    """Procesa lote completo o devuelve fallos por mensaje SQS si está habilitado."""
    if os.environ.get("LAB_REPORT_BATCH_ITEM_FAILURES", "false").lower() not in {
        "1",
        "true",
        "yes",
    }:
        return _process_batch(event, context)

    # SQS confirma/retiene mensajes completos, no los Records S3 anidados.
    return _process_sqs_records(
        event.get("Records", []),
        lambda message: _process_batch({"Records": [message]}, context),
        report_batch_item_failures=True,
    )
