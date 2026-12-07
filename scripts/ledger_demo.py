"""Demuestra locks DynamoDB concurrentes y deduplicación desde el worker Lambda."""

import hashlib
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, resource
from ingestion_lab.config import (
    BUCKET,
    LEDGER,
    LEDGER_LEASE_SECONDS,
    PIPELINE_VERSION,
    QUEUE,
    WORKER,
)
from ingestion_lab.dynamodb_ops import ensure_ledger_table
from ingestion_lab.identifiers import make_document_id, make_processing_id, make_source_revision
from ingestion_lab.ledger import StaleOwnerError, acquire_lock, mark_completed
from scripts.preflight import ROOT
from scripts.preflight import main as preflight

LOG_GROUP = f"/aws/lambda/{WORKER}"


def wait_mapping(lam, mapping_id: str, expected: str) -> None:
    deadline = time.time() + 30
    while time.time() < deadline:
        state = lam.get_event_source_mapping(UUID=mapping_id)["State"]
        if state == expected:
            return
        time.sleep(1)
    raise TimeoutError(f"El Event Source Mapping no alcanzó el estado {expected}")


def queue_counts(sqs, queue_url: str) -> dict:
    return sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]


def demonstrate_lock_race(table, lease_seconds: int) -> None:
    suffix = uuid4().hex
    doc_id = make_document_id(BUCKET, f"incoming/race-{suffix}.pdf")
    processing_id = make_processing_id(doc_id, f"demo:{suffix}", PIPELINE_VERSION)
    metadata = {
        "document_id": doc_id,
        "bucket": BUCKET,
        "key": f"incoming/race-{suffix}.pdf",
        "source_revision": f"demo:{suffix}",
        "identity_basis": "synthetic_race_demo",
        "pipeline_version": PIPELINE_VERSION,
    }
    now_epoch = int(time.time())

    def contender(index: int) -> dict:
        return acquire_lock(
            table,
            processing_id=processing_id,
            owner_token=f"worker-{index}-{uuid4().hex}",
            lease_seconds=lease_seconds,
            now_epoch=now_epoch,
            metadata=metadata,
        )

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(contender, range(20)))
    owners = [result["item"]["owner_token"] for result in results if result["state"] == "ACQUIRED"]
    print(f"Contendientes concurrentes=20; locks adquiridos={len(owners)}; bloqueados=19")
    if len(owners) != 1:
        raise RuntimeError(f"Se esperaba un único propietario, se obtuvieron {len(owners)}")

    recovered = acquire_lock(
        table,
        processing_id=processing_id,
        owner_token="recovery-owner",
        lease_seconds=lease_seconds,
        now_epoch=now_epoch + lease_seconds + 1,
        metadata=metadata,
    )
    print(f"Recuperación tras lease expirado={recovered['state']}")
    if recovered["state"] != "ACQUIRED":
        raise RuntimeError("El segundo worker no recuperó el lease expirado")
    try:
        mark_completed(
            table,
            processing_id=processing_id,
            owner_token=owners[0],
            content_sha256="stale-owner-must-not-commit",
            now_epoch=now_epoch + lease_seconds + 2,
        )
    except StaleOwnerError:
        print("Finalización del propietario obsoleto=RECHAZADA")
    else:
        raise RuntimeError("El propietario viejo pudo finalizar después de perder el lease")
    final = mark_completed(
        table,
        processing_id=processing_id,
        owner_token="recovery-owner",
        content_sha256="synthetic-race-demo",
        now_epoch=now_epoch + lease_seconds + 3,
    )
    print(
        f"Ledger carrera: status={final['status']} attempt_count_app={final['attempt_count_app']}"
    )


def invoke_worker(lam, event: dict) -> dict:
    response = lam.invoke(
        FunctionName=WORKER,
        InvocationType="RequestResponse",
        Payload=json.dumps(event).encode("utf-8"),
    )
    payload = json.loads(response["Payload"].read())
    if response.get("FunctionError"):
        raise RuntimeError(f"Invocación Lambda fallida: {payload}")
    return payload


def main() -> int:
    if preflight():
        return 1
    assert_localstack()
    sqs, s3 = client("sqs"), client("s3")
    lam, logs = client("lambda"), client("logs")
    table_info = ensure_ledger_table(client("dynamodb"))
    table = resource("dynamodb").Table(LEDGER)
    print(f"Ledger={table_info['TableName']} estado={table_info['TableStatus']}")

    queue_url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    before = queue_counts(sqs, queue_url)
    if (
        before.get("ApproximateNumberOfMessages", "0") != "0"
        or before.get("ApproximateNumberOfMessagesNotVisible", "0") != "0"
    ):
        raise RuntimeError(f"La cola debe estar vacía para aislar la demo: {before}")

    mappings = lam.list_event_source_mappings(FunctionName=WORKER)["EventSourceMappings"]
    if len(mappings) != 1:
        raise RuntimeError(f"Se esperaba exactamente un mapping para {WORKER}; hay {len(mappings)}")
    mapping_id = mappings[0]["UUID"]
    was_enabled = mappings[0]["State"] == "Enabled"
    if was_enabled:
        lam.update_event_source_mapping(UUID=mapping_id, Enabled=False)
        wait_mapping(lam, mapping_id, "Disabled")

    started_ms = int(time.time() * 1000)
    try:
        demonstrate_lock_race(table, LEDGER_LEASE_SECONDS)

        key = f"incoming/p6-ledger-{uuid4().hex}.pdf"
        s3.upload_file(
            str(ROOT / "fixtures/synthetic/documento-valido.pdf"),
            BUCKET,
            key,
            ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "true"}},
        )
        head = s3.head_object(Bucket=BUCKET, Key=key)
        object_details = {
            "key": key,
            "eTag": head["ETag"].strip('"'),
            "size": head["ContentLength"],
        }
        if head.get("VersionId"):
            object_details["versionId"] = head["VersionId"]
        s3_record = {
            "eventSource": "aws:s3",
            "eventName": "ObjectCreated:Put",
            "eventTime": datetime.now(timezone.utc).isoformat(),
            "s3": {
                "bucket": {"name": BUCKET},
                "object": object_details,
            },
        }
        s3_event = {"Records": [s3_record]}
        manual_first = {
            "Records": [
                {
                    "messageId": f"manual-{uuid4().hex}",
                    "body": json.dumps(s3_event),
                }
            ]
        }
        manual_duplicate = {
            "Records": [
                {
                    "messageId": f"manual-{uuid4().hex}",
                    "body": json.dumps(s3_event),
                }
            ]
        }
        print(f"S3 subida Bucket={BUCKET} Key={key}; ETag={head['ETag']}")
        first = invoke_worker(lam, manual_first)
        duplicate = invoke_worker(lam, manual_duplicate)
        print(f"Primera invocación Lambda={first}")
        print(f"Duplicado con otro MessageId={duplicate}")
        if first.get("processed") != 1 or duplicate.get("duplicates") != 1:
            raise RuntimeError("El segundo evento no fue reconocido como duplicado COMPLETED")

        source_revision, identity_basis = make_source_revision(
            version_id=head.get("VersionId"), etag=head["ETag"]
        )
        processing_id = make_processing_id(
            make_document_id(BUCKET, key), source_revision, PIPELINE_VERSION
        )
        item = table.get_item(Key={"processing_id": processing_id}, ConsistentRead=True)["Item"]
        print(
            f"Ledger documento: status={item['status']} "
            f"attempt_count_app={item['attempt_count_app']} "
            f"identity_basis={item['identity_basis']}"
        )

        if was_enabled:
            lam.update_event_source_mapping(UUID=mapping_id, Enabled=True)
            wait_mapping(lam, mapping_id, "Enabled")
            deadline = time.time() + 45
            while time.time() < deadline:
                counts = queue_counts(sqs, queue_url)
                if (
                    counts.get("ApproximateNumberOfMessages", "0") == "0"
                    and counts.get("ApproximateNumberOfMessagesNotVisible", "0") == "0"
                ):
                    break
                time.sleep(1)
            else:
                raise TimeoutError(f"El ESM no drenó su duplicado: {counts}")
            matching = []
            key_hash = hashlib.sha256(key.encode()).hexdigest()
            deadline = time.time() + 15
            while time.time() < deadline:
                matching = logs.filter_log_events(
                    logGroupName=LOG_GROUP,
                    startTime=started_ms - 1000,
                    interleaved=True,
                ).get("events", [])
                matching = [
                    entry
                    for entry in matching
                    if key_hash in entry.get("message", "")
                    and '"status": "duplicate_completed"' in entry.get("message", "")
                ]
                if matching:
                    break
                time.sleep(1)
            print(f"Evento S3 original consumido por ESM como duplicado={bool(matching)}")
            if not matching:
                raise RuntimeError("La cola se vació pero no apareció log de duplicate_completed")
            print("Cola final visible=0 in-flight=0; ESM=Enabled")
        else:
            print("Mapping quedó deshabilitado porque ya estaba así al iniciar la práctica")
    finally:
        if was_enabled:
            state = lam.get_event_source_mapping(UUID=mapping_id)["State"]
            if state != "Enabled":
                lam.update_event_source_mapping(UUID=mapping_id, Enabled=True)
                wait_mapping(lam, mapping_id, "Enabled")
    return 0


if __name__ == "__main__":
    sys.exit(main())
