"""Prueba visible de SQS batch parcial con cuatro éxitos y un fallo controlado."""

import json
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4

from ingestion_lab.aws_clients import client, guard_resource, resource
from ingestion_lab.config import (
    P11_BATCH_SIZE,
    P11_BUCKET,
    P11_WORKER,
    SQS_VISIBILITY_TIMEOUT_SECONDS,
)
from ingestion_lab.identifiers import make_document_id, make_processing_id, make_source_revision
from ingestion_lab.s3_ops import ensure_bucket
from ingestion_lab.sqs_ops import ensure_queue
from scripts.deploy_lambda import deploy
from scripts.preflight import main as preflight


def queue_counts(sqs, queue_url: str) -> dict[str, int]:
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return {
        "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
        "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
    }


def wait_mapping(lam, mapping_id: str, expected: str, timeout: int = 30) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        mapping = lam.get_event_source_mapping(UUID=mapping_id)
        if mapping.get("State") == expected:
            return mapping
        if mapping.get("State") == "Failed":
            raise RuntimeError(
                f"Event Source Mapping falló: {mapping.get('StateTransitionReason')}"
            )
        time.sleep(0.5)
    raise TimeoutError(f"El mapping no alcanzó State={expected}")


def wait_for_outcome(sqs, source_url: str, dlq_url: str, table, processing_ids: list[str]) -> dict:
    deadline = time.monotonic() + max(150, SQS_VISIBILITY_TIMEOUT_SECONDS * 5)
    while time.monotonic() < deadline:
        counts = queue_counts(sqs, source_url)
        dlq_counts = queue_counts(sqs, dlq_url)
        items = [
            table.get_item(Key={"processing_id": item_id}, ConsistentRead=True).get("Item")
            for item_id in processing_ids
        ]
        all_ledger_rows_exist = all(items)
        if not all_ledger_rows_exist:
            time.sleep(1)
            continue
        expected_statuses = all(
            item.get("status") == ("RETRYABLE" if index == 3 else "COMPLETED")
            for index, item in enumerate(items)
        )
        if (
            counts == {"visible": 0, "in_flight": 0}
            and dlq_counts["visible"] == 1
            and all_ledger_rows_exist
            and expected_statuses
        ):
            return {"source": counts, "dlq": dlq_counts, "ledger": items}
        time.sleep(1)
    raise TimeoutError(
        f"P11 no alcanzó estado final: source={queue_counts(sqs, source_url)}; "
        f"dlq={queue_counts(sqs, dlq_url)}"
    )


def main() -> int:
    if preflight():
        return 1
    s3, sqs = client("s3"), client("sqs")
    bucket = P11_BUCKET
    ensure_bucket(s3, bucket)
    run_id = uuid4().hex[:8]
    source_name = f"fundamento-lab-p11-q-{run_id}"
    dlq_name = f"fundamento-lab-p11-dlq-{run_id}"
    guard_resource(source_name)
    guard_resource(dlq_name)
    source = ensure_queue(sqs, source_name)
    dead_letter = ensure_queue(sqs, dlq_name)
    sqs.set_queue_attributes(
        QueueUrl=dead_letter["QueueUrl"],
        Attributes={"VisibilityTimeout": "30", "MessageRetentionPeriod": "1209600"},
    )
    sqs.set_queue_attributes(
        QueueUrl=source["QueueUrl"],
        Attributes={
            "VisibilityTimeout": str(SQS_VISIBILITY_TIMEOUT_SECONDS),
            "MessageRetentionPeriod": "345600",
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dead_letter["QueueArn"], "maxReceiveCount": "3"}
            ),
        },
    )
    source_url, dlq_url = source["QueueUrl"], dead_letter["QueueUrl"]

    deploy(
        run_preflight=False,
        function_name=P11_WORKER,
        bucket_name=bucket,
        queue_name=source_name,
        batch_size=P11_BATCH_SIZE,
        report_batch_item_failures=True,
        batch_window_seconds=1,
        mapping_enabled=False,
    )
    lam = client("lambda")
    queue_arn = sqs.get_queue_attributes(QueueUrl=source_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    mappings = lam.list_event_source_mappings(FunctionName=P11_WORKER, EventSourceArn=queue_arn)[
        "EventSourceMappings"
    ]
    if len(mappings) != 1:
        raise RuntimeError(f"Se esperaba un mapping P11 aislado; encontrados={len(mappings)}")
    mapping_id = mappings[0]["UUID"]
    mapping = lam.get_event_source_mapping(UUID=mapping_id)
    if int(
        mapping.get("BatchSize", 0)
    ) != P11_BATCH_SIZE or "ReportBatchItemFailures" not in mapping.get(
        "FunctionResponseTypes", []
    ):
        raise RuntimeError(f"El mapping no refleja la configuración P11 esperada: {mapping}")

    # Cargar el lote mientras el consumidor está pausado para que los cinco mensajes estén listos.
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=False)
    wait_mapping(lam, mapping_id, "Disabled")
    now = datetime.now(timezone.utc).isoformat()
    items = []
    for index in range(1, 6):
        key = f"incoming/p11-{run_id}-{index}.pdf"
        body = b"not-a-pdf\n" if index == 4 else f"%PDF-1.4\nP11 sample {index}\n%%EOF".encode()
        uploaded = s3.put_object(Bucket=bucket, Key=key, Body=body)
        record = {
            "eventName": "ObjectCreated:Put",
            "eventTime": now,
            "s3": {
                "bucket": {"name": bucket},
                "object": {"key": key, "eTag": uploaded["ETag"].strip('"')},
            },
        }
        response = sqs.send_message(
            QueueUrl=source_url, MessageBody=json.dumps({"Records": [record]})
        )
        document_id = make_document_id(bucket, key)
        source_revision, _basis = make_source_revision(version_id=None, etag=uploaded["ETag"])
        items.append(
            {
                "position": index,
                "message_id": response["MessageId"],
                "document_id": document_id,
                "processing_id": make_processing_id(document_id, source_revision, "emb-v1"),
                "expected": "RETRYABLE" if index == 4 else "COMPLETED",
            }
        )

    queue_state = queue_counts(sqs, source_url)
    if queue_state != {"visible": 5, "in_flight": 0}:
        raise RuntimeError(
            f"El mapping estaba pausado pero los cinco mensajes no están visibles: {queue_state}"
        )
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=True)
    wait_mapping(lam, mapping_id, "Enabled")
    final = wait_for_outcome(
        sqs,
        source_url,
        dlq_url,
        resource("dynamodb").Table("fundamento-lab-ingestion-state"),
        [item["processing_id"] for item in items],
    )
    attempts = [int(item["attempt_count_app"]) for item in final["ledger"]]
    if attempts != [1, 1, 1, 3, 1]:
        raise AssertionError(f"Intentos inesperados; esperado [1,1,1,3,1], recibido={attempts}")
    print(
        json.dumps(
            {
                "result": "PASS",
                "run_id": run_id,
                "queue": source_name,
                "mapping": {
                    "batch_size": mapping["BatchSize"],
                    "function_response_types": mapping["FunctionResponseTypes"],
                },
                "messages": items,
                "queue_before_enable": queue_state,
                "attempt_count_app": attempts,
                "queue_final": final["source"],
                "dlq_final": final["dlq"],
                "behavior": "4 mensajes COMPLETED una vez; solo mensaje 4 reintentado y enviado a DLQ",
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
