"""Muestra un fallo repetido movido a DLQ y un documento correcto que sí se procesa."""

import hashlib
import json
import sys
import time
from uuid import uuid4

from ingestion_lab.aws_clients import client
from ingestion_lab.config import (
    BUCKET,
    DLQ_MAX_RECEIVE_COUNT,
    SQS_VISIBILITY_TIMEOUT_SECONDS,
    WORKER,
)
from ingestion_lab.sqs_ops import configure_redrive
from scripts.preflight import ROOT
from scripts.preflight import main as preflight

LOG_GROUP = f"/aws/lambda/{WORKER}"
MAX_RECEIVE_COUNT = DLQ_MAX_RECEIVE_COUNT


def logs_for(logs, start_ms: int) -> list[dict]:
    return logs.filter_log_events(
        logGroupName=LOG_GROUP, startTime=start_ms - 1000, interleaved=True
    ).get("events", [])


def main() -> int:
    if preflight():
        return 1

    sqs, s3, logs = client("sqs"), client("s3"), client("logs")
    setup = configure_redrive(sqs, max_receive_count=MAX_RECEIVE_COUNT)
    dlq_counts = sqs.get_queue_attributes(
        QueueUrl=setup["QueueUrl"], AttributeNames=["ApproximateNumberOfMessages"]
    )["Attributes"]
    dlq_before = int(dlq_counts["ApproximateNumberOfMessages"])

    source_attrs = sqs.get_queue_attributes(
        QueueUrl=setup["SourceQueueUrl"],
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    if (
        source_attrs.get("ApproximateNumberOfMessages", "0") != "0"
        or source_attrs.get("ApproximateNumberOfMessagesNotVisible", "0") != "0"
    ):
        raise RuntimeError(f"La cola principal no está vacía antes de la demo: {source_attrs}")

    poison_key = f"incoming/poison-{uuid4().hex}.pdf"
    good_key = f"incoming/p5-good-{uuid4().hex}.pdf"
    started_ms = int(time.time() * 1000)
    bad_fixture = ROOT / "fixtures/synthetic/documento.pdf"
    good_fixture = ROOT / "fixtures/synthetic/documento-valido.pdf"
    s3.upload_file(
        str(bad_fixture),
        BUCKET,
        poison_key,
        ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "false"}},
    )
    s3.upload_file(
        str(good_fixture),
        BUCKET,
        good_key,
        ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "false"}},
    )
    print(f"PDF corrupto existente Bucket={BUCKET} Key={poison_key}")
    print(f"Subida correcta Bucket={BUCKET} Key={good_key}")
    print(
        f"RedrivePolicy maxReceiveCount={MAX_RECEIVE_COUNT}; "
        f"VisibilityTimeout={SQS_VISIBILITY_TIMEOUT_SECONDS}s"
    )
    print("Esperando PDF bueno procesado y PDF corrupto en DLQ (hasta 150s)...")

    success_seen = False
    good_key_hash = hashlib.sha256(good_key.encode()).hexdigest()
    poison_key_hash = hashlib.sha256(poison_key.encode()).hexdigest()
    dlq_count = 0
    deadline = time.time() + 150
    while time.time() < deadline:
        for entry in logs_for(logs, started_ms):
            message = entry.get("message", "")
            if good_key_hash in message and '"status": "processing_completed"' in message:
                success_seen = True
        counts = sqs.get_queue_attributes(
            QueueUrl=setup["QueueUrl"],
            AttributeNames=["ApproximateNumberOfMessages"],
        )["Attributes"]
        dlq_count = int(counts["ApproximateNumberOfMessages"])
        if success_seen and dlq_count > dlq_before:
            break
        time.sleep(2)

    failure_logs = [
        entry["message"]
        for entry in logs_for(logs, started_ms)
        if poison_key_hash in entry.get("message", "") and "PermanentParseError" in entry["message"]
    ]
    print(f"PDF correcto procesado por Lambda={success_seen}")
    print(f"Fallo permanente registrado en logs={bool(failure_logs)}")
    print(f"Mensajes visibles en DLQ={dlq_count}")
    if not success_seen or dlq_count <= dlq_before or not failure_logs:
        raise RuntimeError("No se observaron ambos resultados dentro del plazo")

    received = sqs.receive_message(
        QueueUrl=setup["QueueUrl"],
        MaxNumberOfMessages=10,
        WaitTimeSeconds=1,
        VisibilityTimeout=30,
        AttributeNames=["All"],
        MessageAttributeNames=["All"],
    ).get("Messages", [])
    message = None
    for candidate in received:
        candidate_body = json.loads(candidate["Body"])
        candidate_key = candidate_body["Records"][0]["s3"]["object"]["key"]
        if candidate_key == poison_key:
            message = candidate
        else:
            sqs.change_message_visibility(
                QueueUrl=setup["QueueUrl"],
                ReceiptHandle=candidate["ReceiptHandle"],
                VisibilityTimeout=0,
            )
    if message is None:
        raise RuntimeError("El mensaje corrupto llegó a la DLQ pero no pudo inspeccionarse")
    body = json.loads(message["Body"])
    dlq_key = body["Records"][0]["s3"]["object"]["key"]
    print(f"DLQ MessageId={message['MessageId']} Key={dlq_key}")
    print(f"DLQ attributes: {message.get('Attributes', {})}")
    sqs.change_message_visibility(
        QueueUrl=setup["QueueUrl"], ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0
    )
    print(
        f"DLQ inicial={dlq_before}; final={dlq_count}; mensaje conservado y visible para inspección."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
